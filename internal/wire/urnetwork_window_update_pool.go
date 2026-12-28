package wire

import (
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
)

// urnetwork: free MAX_DATA and MAX_STREAM_DATA frames, the window updates a
// connection and its streams send as data is read, kept across collections,
// up to a count, in front of sync.Pools that take the rest (utils.FreeList,
// URNETWORK.md, "A message's scratch"). An update is got where it is queued
// and put back once the packet that carried it is acknowledged
// (PutWindowUpdateFrame); one lost is queued again, the same frame, and one
// never acknowledged is left to the collector. 64 of each, a few bytes each;
// a connection sends its first only once a window's worth of data is read,
// so a few are made as the process starts (Prefill).
const (
	windowUpdateFrameFreeListCount   = 64
	windowUpdateFrameFreeListPrefill = 8
)

var (
	maxDataFrameFreeList = utils.NewFreeList(windowUpdateFrameFreeListCount, func() *MaxDataFrame {
		return &MaxDataFrame{}
	}).Prefill(windowUpdateFrameFreeListPrefill).Register("MAX_DATA frames", func(*MaxDataFrame) int64 { return maxDataFrameByteCount })
	maxStreamDataFrameFreeList = utils.NewFreeList(windowUpdateFrameFreeListCount, func() *MaxStreamDataFrame {
		return &MaxStreamDataFrame{}
	}).Prefill(windowUpdateFrameFreeListPrefill).Register("MAX_STREAM_DATA frames", func(*MaxStreamDataFrame) int64 { return maxStreamDataFrameByteCount })

	// the heap a frame retains
	maxDataFrameByteCount       = utils.AllocatedByteCount(int(unsafe.Sizeof(MaxDataFrame{})))
	maxStreamDataFrameByteCount = utils.AllocatedByteCount(int(unsafe.Sizeof(MaxStreamDataFrame{})))
)

// GetMaxDataFrame returns a free MAX_DATA frame for maximumData.
func GetMaxDataFrame(maximumData protocol.ByteCount) *MaxDataFrame {
	f := maxDataFrameFreeList.Get()
	f.MaximumData = maximumData
	return f
}

// GetMaxStreamDataFrame returns a free MAX_STREAM_DATA frame.
func GetMaxStreamDataFrame(streamID protocol.StreamID, maximumStreamData protocol.ByteCount) *MaxStreamDataFrame {
	f := maxStreamDataFrameFreeList.Get()
	f.StreamID = streamID
	f.MaximumStreamData = maximumStreamData
	return f
}

// PutWindowUpdateFrame gives back f when it is a MAX_DATA or MAX_STREAM_DATA
// frame, which nothing may use afterwards; any other frame is left alone.
func PutWindowUpdateFrame(f Frame) {
	switch f := f.(type) {
	case *MaxDataFrame:
		*f = MaxDataFrame{}
		maxDataFrameFreeList.Put(f)
	case *MaxStreamDataFrame:
		*f = MaxStreamDataFrame{}
		maxStreamDataFrameFreeList.Put(f)
	}
}
