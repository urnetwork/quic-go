package quic

import "github.com/urnetwork/quic-go/v2026/internal/utils"

// urnetwork: the process's free lists of packet buffers, STREAM frames, sent
// packets, DATAGRAM buffers and frames and window update frames
// (utils.FreeList) hold at most their counts times a scale the process sizes
// from its memory budget (URNETWORK.md, "A message's scratch").

// FreeListStat is what one of quic-go's free lists holds: its name, the items
// it holds now and the heap they retain, and the items it holds at most at the
// process's scale and at scale 1.
type FreeListStat = utils.FreeListStat

// SetFreeListScale sets the scale of quic-go's free lists for the process:
// each holds at most its count times scale, rounded, and no fewer than its
// floor, the few items a connection's steady working set needs. A scale
// outside (0, 1] is 1, the lists' own counts, which a process that never calls
// it keeps. A list that holds more than its new count keeps what it holds
// until Gets take it, items given back beyond the count go to its sync.Pool,
// and nothing waits. Safe for concurrent use.
func SetFreeListScale(scale float64) {
	utils.SetFreeListScale(scale)
}

// FreeListScale returns the scale of quic-go's free lists.
func FreeListScale() float64 {
	return utils.FreeListScale()
}

// FreeListHeld returns the items quic-go's free lists hold now and the heap
// they retain, allocating nothing, for a process that counts what it retains:
// each item at the allocator's size classes, with what it grew in use, as a
// sent packet's frame slices do.
func FreeListHeld() (count int, byteCount int64) {
	return utils.FreeListHeld()
}

// FreeListStats returns what each of quic-go's free lists holds.
func FreeListStats() []FreeListStat {
	return utils.FreeListStats()
}
