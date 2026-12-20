package wire

import (
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
)

// urnetwork: free STREAM frames are kept across collections, up to a count,
// in front of a sync.Pool that takes the rest (utils.FreeList, URNETWORK.md,
// "A message's scratch"): 64, each with a buffer of 1,452 bytes, about 93 KiB,
// more than a connection's sends and receives of a few streams hold at once.
const streamFrameFreeListCount = 64

var pool = utils.NewFreeList(streamFrameFreeListCount, func() *StreamFrame {
	return &StreamFrame{
		Data:     make([]byte, 0, protocol.MaxPacketBufferSize),
		fromPool: true,
	}
}).Register("STREAM frames", protocol.MaxPacketBufferSize+int(unsafe.Sizeof(StreamFrame{})))

func GetStreamFrame() *StreamFrame {
	f := pool.Get()
	return f
}

func putStreamFrame(f *StreamFrame) {
	if !f.fromPool {
		return
	}
	if protocol.ByteCount(cap(f.Data)) != protocol.MaxPacketBufferSize {
		panic("wire.PutStreamFrame called with packet of wrong size!")
	}
	pool.Put(f)
}
