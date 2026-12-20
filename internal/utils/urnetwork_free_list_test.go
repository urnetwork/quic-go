package utils

// urnetwork: the free list in front of a sync.Pool (urnetwork_free_list.go).

import (
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type freeListTestItem struct {
	id int
}

func newFreeListTestList(maxCount int) (*FreeList[freeListTestItem], *int) {
	made := 0
	var madeLock sync.Mutex
	return NewFreeList(maxCount, func() *freeListTestItem {
		madeLock.Lock()
		defer madeLock.Unlock()
		made += 1
		return &freeListTestItem{id: made}
	}), &made
}

// The items put back are got again after collections, which empty a
// sync.Pool, and no new one is made for them.
func TestUrnetworkFreeListKeepsItsItemsAcrossCollections(t *testing.T) {
	l, made := newFreeListTestList(16)
	items := make([]*freeListTestItem, 4)
	for i := range items {
		items[i] = l.Get()
	}
	// the first Get made one, and as many as were made before it, none; each
	// later miss made as many again, into the list
	madeBefore := *made
	for _, item := range items {
		l.Put(item)
	}
	held := l.Count()
	require.LessOrEqual(t, 4, held)
	runtime.GC()
	runtime.GC()
	for range held {
		require.NotNil(t, l.Get())
	}
	require.Equal(t, madeBefore, *made, "a Get after collections made a new item")
	require.Zero(t, l.Count())
}

// The list holds at most its count, and what doesn't fit goes to the pool.
func TestUrnetworkFreeListHoldsAtMostItsCount(t *testing.T) {
	l, _ := newFreeListTestList(8)
	for i := range 20 {
		l.Put(&freeListTestItem{id: -i})
	}
	require.Equal(t, 8, l.Count())
}

// A Get that makes a new item also makes as many as were made, into the list,
// up to its room.
func TestUrnetworkFreeListGrowsAheadOfAMiss(t *testing.T) {
	l, made := newFreeListTestList(8)
	l.Get()
	require.Equal(t, 1, *made)
	require.Zero(t, l.Count())
	l.Get()
	// a second miss: one for the Get, and one into the list
	require.Equal(t, 3, *made)
	require.Equal(t, 1, l.Count())
	l.Get()
	l.Get()
	// the third took the list's, the fourth missed: one, and three into the
	// list
	require.Equal(t, 7, *made)
	require.Equal(t, 3, l.Count())
	for range 4 {
		l.Get()
	}
	// three taken, a miss: one, and seven made into the list's eight places
	require.Equal(t, 15, *made)
	require.Equal(t, 7, l.Count())
	for range 8 {
		l.Get()
	}
	// seven taken, a miss: one, and the list filled, eight
	require.Equal(t, 24, *made)
	require.Equal(t, 8, l.Count())
}

// Goroutines that get and put at once keep the count of what the list holds.
func TestUrnetworkFreeListConcurrentGetAndPut(t *testing.T) {
	l, _ := newFreeListTestList(32)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var held []*freeListTestItem
			for i := range 1000 {
				if i%3 == 2 {
					for _, item := range held {
						l.Put(item)
					}
					held = held[:0]
				} else {
					held = append(held, l.Get())
				}
			}
			for _, item := range held {
				l.Put(item)
			}
		})
	}
	wg.Wait()
	count := l.Count()
	require.LessOrEqual(t, count, 32)
	for range count {
		require.NotNil(t, l.Get())
	}
	require.Zero(t, l.Count())
}

// A miss makes at least its least growth ahead, up to the list's room.
func TestUrnetworkFreeListGrowsAtLeast(t *testing.T) {
	l, made := newFreeListTestList(8)
	require.Same(t, l, l.GrowAtLeast(5))
	l.Get()
	require.Equal(t, 6, *made)
	require.Equal(t, 5, l.Count())
	for range 6 {
		l.Get()
	}
	// five taken, a miss: one, and six made ahead, as many as were made
	require.Equal(t, 13, *made)
	require.Equal(t, 6, l.Count())
}

// Prefill makes items into the list up to the count asked, within its room,
// and a Get then makes none.
func TestUrnetworkFreeListPrefill(t *testing.T) {
	l, made := newFreeListTestList(8)
	require.Same(t, l, l.Prefill(3))
	require.Equal(t, 3, *made)
	require.Equal(t, 3, l.Count())
	l.Get()
	require.Equal(t, 3, *made)
	l.Prefill(100)
	require.Equal(t, 8, l.Count())
	require.Equal(t, 9, *made)
}

// A registered list's count follows the process's scale down to its floor
// and back; a list that holds more than a lowered count keeps it until Gets
// take it, and gives what is put back beyond the count to its pool.
func TestUrnetworkFreeListFollowsTheScale(t *testing.T) {
	t.Cleanup(func() {
		SetFreeListScale(1)
	})
	l, _ := newFreeListTestList(64)
	l.GrowAtLeast(12).Register("test items", func(*freeListTestItem) int64 { return 10 })
	require.Equal(t, 64, l.MaxCount())
	for range 64 {
		l.Put(&freeListTestItem{})
	}
	require.Equal(t, 64, l.Count())

	SetFreeListScale(0.25)
	require.Equal(t, 16, l.MaxCount())
	// it keeps what it held, and takes nothing more
	require.Equal(t, 64, l.Count())
	l.Put(&freeListTestItem{})
	require.Equal(t, 64, l.Count())
	for range 60 {
		l.Get()
	}
	require.Equal(t, 4, l.Count())
	for range 20 {
		l.Put(&freeListTestItem{})
	}
	require.Equal(t, 16, l.Count())

	// the floor: its least growth
	SetFreeListScale(0.01)
	require.Equal(t, 12, l.MaxCount())

	SetFreeListScale(1)
	require.Equal(t, 64, l.MaxCount())
	var found bool
	for _, stat := range FreeListStats() {
		if stat.Name == "test items" {
			found = true
			require.Equal(t, 16, stat.Count)
			require.Equal(t, int64(160), stat.ByteCount)
		}
	}
	require.True(t, found)
}

// A registered list counts the bytes each item it holds retains, its own
// prefilled ones too, as items of different sizes enter and leave it, several
// goroutines at once.
func TestUrnetworkFreeListCountsWhatEachItemRetains(t *testing.T) {
	type item struct{ byteCount int64 }
	l := NewFreeList(16, func() *item { return &item{byteCount: 3} }).Prefill(5).Register(
		"items of their own sizes", func(i *item) int64 { return i.byteCount })
	held := func() int64 {
		// the last registered, as an earlier run of the test left its own
		stats := FreeListStats()
		stat := stats[len(stats)-1]
		require.Equal(t, "items of their own sizes", stat.Name)
		return stat.ByteCount
	}
	require.Equal(t, int64(5*3), held())

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 1000 {
				// each grows in use, as a sent packet's frame slices do
				taken := l.Get()
				taken.byteCount = max(taken.byteCount, int64(i%100))
				l.Put(taken)
			}
		})
	}
	wg.Wait()
	byteCount := held()
	var want int64
	for 0 < l.Count() {
		want += l.Get().byteCount
	}
	require.Equal(t, want, byteCount)
	require.Zero(t, held())
}
