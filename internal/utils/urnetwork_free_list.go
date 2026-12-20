package utils

import (
	"math"
	mathrand "math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
)

// urnetwork: a FreeList holds up to a count of free items that a collection
// doesn't take, in front of a sync.Pool that takes the rest (URNETWORK.md, "A
// message's scratch"). The count is the list's own times the process's scale
// (SetFreeListScale), which a process sizes from its memory budget.
//
// A collection empties every sync.Pool: it drops what the pool held two
// collections ago, and the first Get or Put on each pool after it allocates
// the pool's per-P array again (sync.(*Pool).pinSlow) and its first chain
// links (sync.(*poolChain).pushHead). So a connection that sends and receives
// through pools allocates for its messages again after every collection, and
// what the pools hold is bounded by nothing but the collections. The free list
// keeps the items a connection's messages cycle through across collections,
// up to its count, and only what doesn't fit goes to the pool, as all of it
// did.
//
// A Get that finds the free list empty and makes a new item also makes as
// many as the list ever made, or its least growth (GrowAtLeast) when that is
// more, into the list, up to its room: a working set that grows makes its
// items in a few steps, and keeps as many again as its largest, so a set that
// varies from message to message gets its items from the list.
//
// Its items are split over a few shards, each behind its own lock, so
// goroutines that get and put at once mostly take different locks. Safe for
// concurrent use.
type FreeList[T any] struct {
	shards [freeListShardCount]freeListShard[T]
	// the items the shards hold, changed under the shard's lock, so never
	// below zero
	count atomic.Int64
	// the items beyond the shards' room, and new ones
	pool sync.Pool
	// the items made, for the shards and by the pool
	made    atomic.Int64
	newItem func() *T
	// the items the shards hold at most, the list's count at the process's
	// scale (SetFreeListScale)
	maxCount atomic.Int64
	// the list's count, at scale 1: the shards' room
	defaultCount int64
	// the items a miss makes ahead at least (GrowAtLeast)
	minGrow int64
	// the items Prefill made
	prefilled int64
	// the list's name and the heap an item retains, once it is registered
	// (Register)
	name          string
	itemByteCount func(item *T) int64
	// the heap the shards' items retain, once it is registered: an item's is
	// added as it enters a shard and taken as it leaves, under the shard's
	// lock, so never below zero
	byteCount atomic.Int64
}

const freeListShardCount = 4

type freeListShard[T any] struct {
	stateLock sync.Mutex
	items     []*T
	// keeps the shards' locks on separate cache lines
	_ [64]byte
}

// NewFreeList returns a free list of up to maxCount items, split evenly over
// its shards, which makes a new item with newItem when it holds none.
func NewFreeList[T any](maxCount int, newItem func() *T) *FreeList[T] {
	l := &FreeList[T]{newItem: newItem}
	l.pool.New = func() any {
		l.made.Add(1)
		return newItem()
	}
	shardCount := max(1, maxCount/freeListShardCount)
	for i := range l.shards {
		l.shards[i].items = make([]*T, 0, shardCount)
	}
	l.defaultCount = int64(freeListShardCount * shardCount)
	l.maxCount.Store(l.defaultCount)
	return l
}

// Get takes a free item, or a new one.
func (l *FreeList[T]) Get() *T {
	if 0 < l.count.Load() {
		start := mathrand.Uint32N(freeListShardCount)
		// a first pass skips a shard another goroutine holds, and a second
		// waits for it while the shards still hold an item
		for pass := 0; pass < 2 && 0 < l.count.Load(); pass += 1 {
			for i := range uint32(freeListShardCount) {
				shard := &l.shards[(start+i)%freeListShardCount]
				if pass == 0 {
					if !shard.stateLock.TryLock() {
						continue
					}
				} else {
					shard.stateLock.Lock()
				}
				if n := len(shard.items); 0 < n {
					item := shard.items[n-1]
					shard.items[n-1] = nil
					shard.items = shard.items[:n-1]
					l.count.Add(-1)
					if l.itemByteCount != nil {
						l.byteCount.Add(-l.itemByteCount(item))
					}
					shard.stateLock.Unlock()
					return item
				}
				shard.stateLock.Unlock()
			}
		}
	}
	made := l.made.Load()
	item := l.pool.Get().(*T)
	if made != l.made.Load() {
		// a new item: make as many as were made, into the list
		for range max(made, l.minGrow) {
			if l.maxCount.Load() <= l.count.Load() || !l.tryPut(l.makeItem()) {
				break
			}
		}
	}
	return item
}

func (l *FreeList[T]) makeItem() *T {
	l.made.Add(1)
	return l.newItem()
}

// Put gives back item, which the caller must not use afterwards.
func (l *FreeList[T]) Put(item *T) {
	if !l.tryPut(item) {
		l.pool.Put(item)
	}
}

// Puts item in a shard with room, and reports whether one had room: a place
// within the list's count is taken first, so the list never holds more than
// its count, which may have been lowered since (SetFreeListScale).
func (l *FreeList[T]) tryPut(item *T) bool {
	for {
		count := l.count.Load()
		if l.maxCount.Load() <= count {
			return false
		}
		if l.count.CompareAndSwap(count, count+1) {
			break
		}
	}
	start := mathrand.Uint32N(freeListShardCount)
	// a first pass skips a shard another goroutine holds, and a second waits
	// for it
	for pass := range 2 {
		for i := range uint32(freeListShardCount) {
			shard := &l.shards[(start+i)%freeListShardCount]
			if pass == 0 {
				if !shard.stateLock.TryLock() {
					continue
				}
			} else {
				shard.stateLock.Lock()
			}
			if len(shard.items) < cap(shard.items) {
				if l.itemByteCount != nil {
					l.byteCount.Add(l.itemByteCount(item))
				}
				shard.items = append(shard.items, item)
				shard.stateLock.Unlock()
				return true
			}
			shard.stateLock.Unlock()
		}
	}
	l.count.Add(-1)
	return false
}

// GrowAtLeast sets the items a Get that finds the list empty makes ahead at
// least, for a working set known to grow to that many at once once it grows
// at all. Returns the list.
func (l *FreeList[T]) GrowAtLeast(n int) *FreeList[T] {
	l.minGrow = int64(n)
	return l
}

// Prefill makes items into the list until it holds n, up to its room, for
// items a process gets so seldom that the first may come long after it
// started, which a list that made none ahead would then make. Returns the list.
func (l *FreeList[T]) Prefill(n int) *FreeList[T] {
	l.prefilled = max(l.prefilled, int64(n))
	for l.count.Load() < int64(n) && l.count.Load() < l.maxCount.Load() {
		if !l.tryPut(l.makeItem()) {
			break
		}
	}
	return l
}

// Count returns the items the free list holds, the pool's aside.
func (l *FreeList[T]) Count() int {
	return int(l.count.Load())
}

// MaxCount returns the items the free list holds at most, at the process's
// scale.
func (l *FreeList[T]) MaxCount() int {
	return int(l.maxCount.Load())
}

// Register names the list and the heap one of its items retains, and puts it
// in the process's lists, which SetFreeListScale sizes and FreeListHeld and
// FreeListStats count. itemByteCount reads an item as it enters the list and
// again as it leaves, with a lock held, when nothing else uses it: it returns
// what the allocator gave for the item and all that it alone keeps, with what
// it grew in use (AllocatedByteCount), the same both times, and allocates
// nothing. A list is registered once, after GrowAtLeast and Prefill, before
// any other use. Returns the list.
func (l *FreeList[T]) Register(name string, itemByteCount func(item *T) int64) *FreeList[T] {
	freeListRegistry.stateLock.Lock()
	defer freeListRegistry.stateLock.Unlock()
	l.name = name
	l.itemByteCount = itemByteCount
	// what it prefilled
	for i := range l.shards {
		for _, item := range l.shards[i].items {
			l.byteCount.Add(itemByteCount(item))
		}
	}
	l.applyScale(freeListRegistry.scaleWithLock())
	freeListRegistry.lists = append(freeListRegistry.lists, l)
	return l
}

// The fewest items a list holds at most at any scale, and its least growth
// and what it prefilled when they are more, up to its own count: a
// connection's steady working set fits.
const freeListFloorCount = 4

// Sets the list's count at a scale.
func (l *FreeList[T]) applyScale(scale float64) {
	floor := min(l.defaultCount, max(freeListFloorCount, l.minGrow, l.prefilled))
	scaled := int64(math.Round(float64(l.defaultCount) * scale))
	l.maxCount.Store(min(l.defaultCount, max(floor, scaled)))
}

func (l *FreeList[T]) stat() FreeListStat {
	return FreeListStat{
		Name:         l.name,
		Count:        int(l.count.Load()),
		MaxCount:     int(l.maxCount.Load()),
		DefaultCount: int(l.defaultCount),
		ByteCount:    l.byteCount.Load(),
	}
}

// AllocatedByteCount returns the heap the allocator takes for an object of
// byteCount bytes without pointers, its size class, which an object with
// pointers of up to 512 bytes takes too. It allocates one to learn it, so call
// it once for a size, and not for each item.
func AllocatedByteCount(byteCount int) int64 {
	// a nil slice grown to n bytes takes the size class for n
	return int64(cap(slices.Grow([]byte(nil), byteCount)))
}

// A registered free list (FreeList.Register).
type registeredFreeList interface {
	applyScale(scale float64)
	stat() FreeListStat
}

// The process's registered free lists and their scale.
type freeListRegistryState struct {
	stateLock sync.Mutex
	lists     []registeredFreeList
	// in (0, 1]; 0 is 1
	scale float64
}

var freeListRegistry freeListRegistryState

func (self *freeListRegistryState) scaleWithLock() float64 {
	if self.scale == 0 {
		return 1
	}
	return self.scale
}

// FreeListStat is what one registered free list holds.
type FreeListStat struct {
	Name string
	// the items it holds now, and the heap they retain: the allocator's size
	// classes for what each item keeps, with what it grew in use
	Count     int
	ByteCount int64
	// the items it holds at most, at the process's scale and at scale 1
	MaxCount     int
	DefaultCount int
}

// SetFreeListScale sets the process's free list scale: each registered list
// holds at most its count times scale, rounded, and no fewer than its floor
// (freeListFloorCount, its least growth, what it prefilled). A scale outside
// (0, 1] is 1, every list's own count. A list that holds more than its new
// count keeps what it holds until Gets take it; Puts beyond the count go to
// its sync.Pool, and nothing waits.
func SetFreeListScale(scale float64) {
	if !(0 < scale && scale <= 1) {
		scale = 1
	}
	freeListRegistry.stateLock.Lock()
	defer freeListRegistry.stateLock.Unlock()
	freeListRegistry.scale = scale
	for _, l := range freeListRegistry.lists {
		l.applyScale(scale)
	}
}

// FreeListScale returns the process's free list scale.
func FreeListScale() float64 {
	freeListRegistry.stateLock.Lock()
	defer freeListRegistry.stateLock.Unlock()
	return freeListRegistry.scaleWithLock()
}

// FreeListHeld returns the items the registered free lists hold now, and the
// heap they retain (FreeListStat.ByteCount), allocating nothing.
func FreeListHeld() (count int, byteCount int64) {
	freeListRegistry.stateLock.Lock()
	defer freeListRegistry.stateLock.Unlock()
	for _, l := range freeListRegistry.lists {
		stat := l.stat()
		count += stat.Count
		byteCount += stat.ByteCount
	}
	return count, byteCount
}

// FreeListStats returns what each registered free list holds, in the order
// they were registered.
func FreeListStats() []FreeListStat {
	freeListRegistry.stateLock.Lock()
	defer freeListRegistry.stateLock.Unlock()
	stats := make([]FreeListStat, 0, len(freeListRegistry.lists))
	for _, l := range freeListRegistry.lists {
		stats = append(stats, l.stat())
	}
	return stats
}
