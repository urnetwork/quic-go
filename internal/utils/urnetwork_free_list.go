package utils

import (
	mathrand "math/rand/v2"
	"sync"
	"sync/atomic"
)

// urnetwork: a FreeList holds up to a fixed count of free items that a
// collection doesn't take, in front of a sync.Pool that takes the rest
// (URNETWORK.md, "A message's scratch").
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
	// the items the shards hold at most
	maxCount int64
	// the items a miss makes ahead at least (GrowAtLeast)
	minGrow int64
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
	l.maxCount = int64(freeListShardCount * shardCount)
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
			if l.maxCount <= l.count.Load() || !l.tryPut(l.makeItem()) {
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

// Puts item in a shard with room, and reports whether one had room.
func (l *FreeList[T]) tryPut(item *T) bool {
	start := mathrand.Uint32N(freeListShardCount)
	// a first pass skips a shard another goroutine holds, and a second waits
	// for it while the shards have room
	for pass := 0; pass < 2 && l.count.Load() < l.maxCount; pass += 1 {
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
				shard.items = append(shard.items, item)
				l.count.Add(1)
				shard.stateLock.Unlock()
				return true
			}
			shard.stateLock.Unlock()
		}
	}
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
	for l.count.Load() < int64(n) && l.count.Load() < l.maxCount {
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
