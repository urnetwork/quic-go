package ackhandler

import (
	"slices"
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
)

type packetWithPacketNumber struct {
	PacketNumber protocol.PacketNumber
	*packet
}

// A Packet is a packet
type packet struct {
	SendTime        monotime.Time
	StreamFrames    []StreamFrame
	Frames          []Frame
	LargestAcked    protocol.PacketNumber // InvalidPacketNumber if the packet doesn't contain an ACK
	Length          protocol.ByteCount
	EncryptionLevel protocol.EncryptionLevel

	IsPathMTUProbePacket bool // We don't report the loss of Path MTU probe packets to the congestion controller.

	includedInBytesInFlight bool
	isPathProbePacket       bool
}

func (p *packet) Outstanding() bool {
	return !p.IsPathMTUProbePacket && !p.isPathProbePacket && p.IsAckEliciting()
}

func (p *packet) IsAckEliciting() bool {
	return len(p.StreamFrames) > 0 || len(p.Frames) > 0
}

// urnetwork: the frames a packet's slices, and the packer's, have room for
// when they are made: a packet's control and STREAM frames, and a DATAGRAM,
// seldom number more (URNETWORK.md, "A message's scratch").
const PacketFramesCap = 4

// urnetwork: free packets are kept across collections, up to a count, in
// front of a sync.Pool that takes the rest (utils.FreeList, URNETWORK.md, "A
// message's scratch"): 256, about 76 KiB with their slices as they are made,
// as many as a connection has in flight on a fast path.
const packetFreeListCount = 256

var packetPool = utils.NewFreeList(packetFreeListCount, func() *packet {
	// urnetwork: with room for a packet's frames (PacketFramesCap)
	return &packet{
		StreamFrames: make([]StreamFrame, 0, PacketFramesCap),
		Frames:       make([]Frame, 0, PacketFramesCap),
	}
}).Register("sent packets", (*packet).retainedByteCount)

var packetByteCount = utils.AllocatedByteCount(int(unsafe.Sizeof(packet{})))

// urnetwork: the heap a free packet retains: its own and its slices', as large
// as they grew. A slice's capacity fills its size class (emptyPacketFrames), to
// within a frame.
func (p *packet) retainedByteCount() int64 {
	return packetByteCount +
		int64(cap(p.Frames))*int64(unsafe.Sizeof(Frame{})) +
		int64(cap(p.StreamFrames))*int64(unsafe.Sizeof(StreamFrame{}))
}

// urnetwork: a packet's slice of frames, emptied, with room for count frames:
// its own when it has that room, or a new one that fills the allocator's size
// class for them.
func emptyPacketFrames[T any](frames []T, count int) []T {
	if count <= cap(frames) {
		return frames[:0]
	}
	return slices.Grow([]T(nil), max(count, PacketFramesCap))
}

func getPacket() *packet {
	p := packetPool.Get()
	// urnetwork: a packet keeps the slices it grew (putPacket)
	p.StreamFrames = p.StreamFrames[:0]
	p.Frames = p.Frames[:0]
	p.LargestAcked = 0
	p.Length = 0
	p.EncryptionLevel = protocol.EncryptionLevel(0)
	p.SendTime = 0
	p.IsPathMTUProbePacket = false
	p.includedInBytesInFlight = false
	p.isPathProbePacket = false
	return p
}

// We currently only return Packets back into the pool when they're acknowledged (not when they're lost).
// This simplifies the code, and gives the vast majority of the performance benefit we can gain from using the pool.
func putPacket(p *packet) {
	// urnetwork: the packet keeps its slices, emptied, for its next use, so
	// registering a sent packet copies its frames into them and allocates
	// none (sentPacketHandler.SentPacket, URNETWORK.md, "A message's scratch")
	clear(p.Frames)
	clear(p.StreamFrames)
	p.Frames = p.Frames[:0]
	p.StreamFrames = p.StreamFrames[:0]
	packetPool.Put(p)
}
