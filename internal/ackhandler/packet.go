package ackhandler

import (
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
// message's scratch"): 256, about 76 KiB with their slices, as many as a
// connection has in flight on a fast path.
const packetFreeListCount = 256

var packetPool = utils.NewFreeList(packetFreeListCount, func() *packet {
	// urnetwork: with room for a packet's frames (PacketFramesCap)
	return &packet{
		StreamFrames: make([]StreamFrame, 0, PacketFramesCap),
		Frames:       make([]Frame, 0, PacketFramesCap),
	}
}).Register(
	"sent packets",
	int(unsafe.Sizeof(packet{})+PacketFramesCap*(unsafe.Sizeof(Frame{})+unsafe.Sizeof(StreamFrame{}))),
)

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
