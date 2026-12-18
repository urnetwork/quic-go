package quic

// urnetwork: the scale of quic-go's free lists (urnetwork_free_list_scale.go).

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The process's scale bounds what quic-go's free lists hold: at half, each
// holds at most half its count, or its floor, and the items given back beyond
// that go to its sync.Pool; FreeListHeld counts what they hold; back at 1, the
// counts are the lists' own again.
func TestUrnetworkFreeListScaleBoundsWhatTheListsHold(t *testing.T) {
	t.Cleanup(func() {
		SetFreeListScale(1)
	})
	defaults := map[string]int{
		"packet buffers":         64,
		"large packet buffers":   16,
		"STREAM frames":          64,
		"sent packets":           256,
		"DATAGRAM buffers":       64,
		"DATAGRAM frames":        64,
		"MAX_DATA frames":        64,
		"MAX_STREAM_DATA frames": 64,
	}
	halves := map[string]int{
		"packet buffers": 32,
		// the floor: what a send queue, its write and a batch hold
		"large packet buffers":   10,
		"STREAM frames":          32,
		"sent packets":           128,
		"DATAGRAM buffers":       32,
		"DATAGRAM frames":        32,
		"MAX_DATA frames":        32,
		"MAX_STREAM_DATA frames": 32,
	}
	requireMaxCounts := func(want map[string]int) {
		t.Helper()
		got := map[string]int{}
		for _, stat := range FreeListStats() {
			got[stat.Name] = stat.MaxCount
			require.Equal(t, defaults[stat.Name], stat.DefaultCount, stat.Name)
		}
		require.Equal(t, want, got)
	}

	SetFreeListScale(0.5)
	require.Equal(t, 0.5, FreeListScale())
	requireMaxCounts(halves)

	// more packet buffers given back than the list holds at half
	buffers := make([]*packetBuffer, 100)
	for i := range buffers {
		buffers[i] = getPacketBuffer()
	}
	for _, buffer := range buffers {
		buffer.Release()
	}
	require.Equal(t, 32, bufferFreeList.Count())
	count, byteCount := FreeListHeld()
	var statCount int
	var statByteCount int64
	for _, stat := range FreeListStats() {
		require.Equal(t, int64(stat.Count)*stat.ItemByteCount, stat.ByteCount, stat.Name)
		statCount += stat.Count
		statByteCount += stat.ByteCount
	}
	require.Equal(t, statCount, count)
	require.Equal(t, statByteCount, byteCount)
	require.LessOrEqual(t, int64(32*1452), byteCount)

	// back at 1, the lists' own counts, and a scale out of range is 1
	SetFreeListScale(1)
	requireMaxCounts(defaults)
	SetFreeListScale(0)
	require.Equal(t, float64(1), FreeListScale())
	requireMaxCounts(defaults)
}
