package quic

import (
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
)

type packetBuffer struct {
	Data []byte

	// refCount counts how many packets Data is used in.
	// It doesn't support concurrent use.
	// It is > 1 when used for coalesced packet.
	refCount int
}

// Split increases the refCount.
// It must be called when a packet buffer is used for more than one packet,
// e.g. when splitting coalesced packets.
func (b *packetBuffer) Split() {
	b.refCount++
}

// Decrement decrements the reference counter.
// It doesn't put the buffer back into the pool.
func (b *packetBuffer) Decrement() {
	b.refCount--
	if b.refCount < 0 {
		panic("negative packetBuffer refCount")
	}
}

// MaybeRelease puts the packet buffer back into the pool,
// if the reference counter already reached 0.
func (b *packetBuffer) MaybeRelease() {
	// only put the packetBuffer back if it's not used any more
	if b.refCount == 0 {
		b.putBack()
	}
}

// Release puts back the packet buffer into the pool.
// It should be called when processing is definitely finished.
func (b *packetBuffer) Release() {
	b.Decrement()
	if b.refCount != 0 {
		panic("packetBuffer refCount not zero")
	}
	b.putBack()
}

// Len returns the length of Data
func (b *packetBuffer) Len() protocol.ByteCount { return protocol.ByteCount(len(b.Data)) }
func (b *packetBuffer) Cap() protocol.ByteCount { return protocol.ByteCount(cap(b.Data)) }

func (b *packetBuffer) putBack() {
	if cap(b.Data) == protocol.MaxPacketBufferSize {
		bufferFreeList.Put(b)
		return
	}
	if cap(b.Data) == protocol.MaxLargePacketBufferSize {
		largeBufferFreeList.Put(b)
		return
	}
	panic("putPacketBuffer called with packet of wrong size!")
}

// urnetwork: free packet buffers are kept across collections, up to a count,
// in front of a sync.Pool that takes the rest (utils.FreeList, URNETWORK.md,
// "A message's scratch"): 64 of 1,452 bytes, about 93 KiB, more than a
// connection's sends, receives and reads in a batch hold at once, and 16
// large ones of 20 KiB for GSO batches, as many as two connections' send
// queues hold. A connection that holds any holds a send queue's worth at
// once, and a socket read in batches a batch's worth, so the first miss
// makes that many ahead (GrowAtLeast): 16 buffers, and the 10 large ones a
// send queue, its write and the batch being packed hold.
const (
	bufferFreeListCount       = 64
	bufferFreeListGrowth      = 16
	largeBufferFreeListCount  = 16
	largeBufferFreeListGrowth = sendQueueCapacity + 2
)

var (
	bufferFreeList = utils.NewFreeList(bufferFreeListCount, func() *packetBuffer {
		return &packetBuffer{Data: make([]byte, 0, protocol.MaxPacketBufferSize)}
	}).GrowAtLeast(bufferFreeListGrowth).Register(
		"packet buffers",
		func(*packetBuffer) int64 { return bufferByteCount },
	)
	largeBufferFreeList = utils.NewFreeList(largeBufferFreeListCount, func() *packetBuffer {
		return &packetBuffer{Data: make([]byte, 0, protocol.MaxLargePacketBufferSize)}
	}).GrowAtLeast(largeBufferFreeListGrowth).Register(
		"large packet buffers",
		func(*packetBuffer) int64 { return largeBufferByteCount },
	)

	// the heap a buffer retains: its data's, never grown (putBack), and its own
	bufferByteCount      = utils.AllocatedByteCount(protocol.MaxPacketBufferSize) + packetBufferByteCount
	largeBufferByteCount = utils.AllocatedByteCount(protocol.MaxLargePacketBufferSize) + packetBufferByteCount

	packetBufferByteCount = utils.AllocatedByteCount(int(unsafe.Sizeof(packetBuffer{})))
)

func getPacketBuffer() *packetBuffer {
	buf := bufferFreeList.Get()
	buf.refCount = 1
	buf.Data = buf.Data[:0]
	return buf
}

func getLargePacketBuffer() *packetBuffer {
	buf := largeBufferFreeList.Get()
	buf.refCount = 1
	buf.Data = buf.Data[:0]
	return buf
}
