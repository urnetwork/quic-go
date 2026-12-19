package quic

import (
	"context"

	"github.com/urnetwork/quic-go/v2026/internal/ackhandler"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
)

// A SendFlightHook follows the frames a connection sends through their
// acknowledgement or loss, without qlog. Config.SendFlightHook makes one for
// each connection. URnetwork's send flight (connect
// installQuicSendFlightWithLimits) releases the STREAM and DATAGRAM data it
// retains by what the hook hears, for the connection's whole life.
//
// quic-go builds each qlog event of a traced connection before a recorder sees
// it, several allocations a packet, so a qlog trace kept only to follow the
// connection's sent, acknowledged and lost frames costs that for as long as
// the connection lives. The hook is told the same, as plain values: none of
// its calls allocates, and a connection with a hook and no Config.Tracer
// builds no qlog event.
//
// The hook is called where qlog records the events it mirrors, in the same
// order, with what those events carry that the send flight reads, so a hook
// and a trace of the same connection hear its loss recovery at the same
// points:
//   - SentPacket: packet_sent of a 1-RTT packet, before its loss recovery
//     registers it;
//   - ReceivedPacket: packet_received of a 1-RTT packet, once its frames are
//     handled;
//   - LostPacket: packet_lost of a 1-RTT packet;
//   - LossTimerUpdated: loss_timer_updated;
//   - PTOCountUpdated: pto_count_updated;
//   - MetricsUpdated: metrics_updated;
//   - MTUUpdated: mtu_updated;
//   - Closed: connection_closed.
//
// Its calls are made on the connection's run loop, one at a time. They must
// not block, and must not call a method of the connection that waits for the
// run loop. A SendFlightPacket and the slices it holds are the connection's,
// valid only during the call. Recording a connection's handshake only
// (HandshakeOnlyTrace) doesn't stop the hook.
type SendFlightHook interface {
	// a 1-RTT packet is sent, with all its frames, before its loss recovery
	// registers it
	SentPacket(packet *SendFlightPacket)
	// a 1-RTT packet was received and its frames handled; its ACK and
	// STOP_SENDING frames, in order. A packet whose handling failed still
	// lists every frame it holds, as qlog does, and the connection then
	// closes.
	ReceivedPacket(packet *SendFlightPacket)
	// loss recovery declared an ack-eliciting 1-RTT packet lost, by the
	// reordering or the time threshold. A probe timeout's or a path
	// migration's move of a packet's frames to retransmission is not
	// reported, as qlog reports neither.
	LostPacket(packetNumber int64)
	// the loss detection timer was set, cancelled or expired; ptoExpired when
	// what expired was the probe timeout of the 1-RTT packet number space
	LossTimerUpdated(ptoExpired bool)
	PTOCountUpdated(ptoCount uint32)
	// one of loss recovery's metrics changed (RTTs, the congestion window,
	// the bytes or the packets in flight). packetsInFlight is the count of
	// outstanding packets of every packet number space when it changed since
	// the previous update, and 0 when it did not.
	MetricsUpdated(packetsInFlight int)
	// path MTU discovery found a larger MTU
	MTUUpdated(mtu int)
	// the connection closed, unless it is recreated (version negotiation, a
	// Retry), in which case the new connection gets a hook of its own
	Closed()
}

// A packet of a SendFlightHook call.
type SendFlightPacket struct {
	PacketNumber int64
	// the packet's size in bytes, its header included
	Length int
	Frames []SendFlightFrame
}

// The kind of a SendFlightFrame. A SentPacket lists every frame of the
// packet, by these kinds; a ReceivedPacket only its ACK and STOP_SENDING
// frames.
type SendFlightFrameType uint8

const (
	// an ack-eliciting frame with no kind of its own here, such as CRYPTO,
	// MAX_DATA or PATH_CHALLENGE
	SendFlightOtherFrame SendFlightFrameType = iota
	SendFlightAckFrame
	SendFlightConnectionCloseFrame
	SendFlightPingFrame
	SendFlightStreamFrame
	SendFlightDatagramFrame
	// RESET_STREAM, or RESET_STREAM_AT with ReliableSize
	SendFlightResetStreamFrame
	SendFlightStopSendingFrame
)

// A frame of a SendFlightPacket. A field the kind doesn't have is zero.
type SendFlightFrame struct {
	Type SendFlightFrameType
	// STREAM, RESET_STREAM, STOP_SENDING
	StreamID StreamID
	// STREAM: the offset of its data
	Offset int64
	// STREAM, DATAGRAM: the length of its data
	Length int64
	// STREAM
	Fin bool
	// RESET_STREAM_AT: the data the reset still delivers; 0 for RESET_STREAM
	ReliableSize int64
	// a received ACK: its ranges, the largest first
	AckRanges []SendFlightAckRange
}

// A range of packet numbers a received ACK acknowledges, Smallest through
// Largest.
type SendFlightAckRange struct {
	Smallest int64
	Largest  int64
}

// SendFlightHook returns the connection's hook, made by
// Config.SendFlightHook, or nil.
func (c *Conn) SendFlightHook() SendFlightHook {
	return c.sendFlightHook
}

// The connection's hook state: the hook, and the packet and frames of its
// calls, which the connection reuses, so a call allocates nothing once they
// have grown to a packet's frames. Sending and receiving have their own, as
// a packet can be sent while a received one's frames are handled.
type sendFlightHookState struct {
	sendFlightHook         SendFlightHook
	sendFlightSentPacket   SendFlightPacket
	sendFlightReceived     SendFlightPacket
	sendFlightAckRanges    []SendFlightAckRange
	sendFlightAckRangeEnds []int
}

// Makes the connection's hook, if the config has a hook factory, and hands it
// to the connection's loss recovery. Called by the constructors once the sent
// packet handler is built, with the context and connection ID the
// connection's Config.Tracer gets.
func (c *Conn) initSendFlightHook(ctx context.Context, connID ConnectionID) {
	if c.config.SendFlightHook == nil {
		return
	}
	c.sendFlightHook = c.config.SendFlightHook(ctx, c.perspective == protocol.PerspectiveClient, connID)
	if c.sendFlightHook != nil {
		ackhandler.SetSendFlightHook(c.sentPacketHandler, c.sendFlightHook)
		// room for a usual packet's frames and an ACK of a few ranges, about
		// 0.5 KiB; a larger packet grows them once
		c.sendFlightSentPacket.Frames = make([]SendFlightFrame, 0, 4)
		c.sendFlightReceived.Frames = make([]SendFlightFrame, 0, 2)
		c.sendFlightAckRanges = make([]SendFlightAckRange, 0, 4)
		c.sendFlightAckRangeEnds = make([]int, 0, 2)
	}
}

// Tells the hook of a 1-RTT packet sent, with its frames in qlog's order: the
// ACK, the control and DATAGRAM frames, the STREAM frames.
func (c *Conn) sendFlightSent(p shortHeaderPacket, size protocol.ByteCount) {
	packet := &c.sendFlightSentPacket
	frames := packet.Frames[:0]
	if p.Ack != nil {
		frames = append(frames, SendFlightFrame{Type: SendFlightAckFrame})
	}
	for _, f := range p.Frames {
		frames = append(frames, sendFlightFrame(f.Frame))
	}
	for _, f := range p.StreamFrames {
		frames = append(frames, sendFlightFrame(f.Frame))
	}
	packet.PacketNumber = int64(p.PacketNumber)
	packet.Length = int(size)
	packet.Frames = frames
	c.sendFlightHook.SentPacket(packet)
	clear(frames)
}

func sendFlightFrame(frame wire.Frame) SendFlightFrame {
	switch f := frame.(type) {
	case *wire.StreamFrame:
		return SendFlightFrame{
			Type:     SendFlightStreamFrame,
			StreamID: f.StreamID,
			Offset:   int64(f.Offset),
			Length:   int64(f.DataLen()),
			Fin:      f.Fin,
		}
	case *wire.DatagramFrame:
		return SendFlightFrame{Type: SendFlightDatagramFrame, Length: int64(len(f.Data))}
	case *wire.ResetStreamFrame:
		return SendFlightFrame{Type: SendFlightResetStreamFrame, StreamID: f.StreamID, ReliableSize: int64(f.ReliableSize)}
	case *wire.StopSendingFrame:
		return SendFlightFrame{Type: SendFlightStopSendingFrame, StreamID: f.StreamID}
	case *wire.PingFrame:
		return SendFlightFrame{Type: SendFlightPingFrame}
	case *wire.ConnectionCloseFrame:
		return SendFlightFrame{Type: SendFlightConnectionCloseFrame}
	case *wire.AckFrame:
		return SendFlightFrame{Type: SendFlightAckFrame}
	default:
		return SendFlightFrame{Type: SendFlightOtherFrame}
	}
}

// Notes the number and size of a 1-RTT packet received, before its frames
// are handled, for the hook, and drops what was collected of a packet whose
// frames didn't parse, which the hook doesn't hear of, as qlog doesn't.
func (c *Conn) sendFlightReceivedHeader(pn protocol.PacketNumber, size protocol.ByteCount) {
	if c.sendFlightHook != nil {
		c.sendFlightReceived.PacketNumber = int64(pn)
		c.sendFlightReceived.Length = int(size)
		c.sendFlightReceived.Frames = c.sendFlightReceived.Frames[:0]
		c.sendFlightAckRanges = c.sendFlightAckRanges[:0]
		c.sendFlightAckRangeEnds = c.sendFlightAckRangeEnds[:0]
	}
}

// Whether handleFrames collects the received packet's frames for the hook:
// a 1-RTT packet of a connection with a hook.
func (c *Conn) sendFlightReceiving(encLevel protocol.EncryptionLevel) bool {
	return c.sendFlightHook != nil && encLevel == protocol.Encryption1RTT
}

// Collects a received frame for the hook, as handleFrames parses it, before
// handling it: an ACK (its ranges copied, as the frame parser reuses its ACK
// frame) or a STOP_SENDING.
func (c *Conn) sendFlightReceivedFrame(frame wire.Frame) {
	switch f := frame.(type) {
	case *wire.AckFrame:
		for _, r := range f.AckRanges {
			c.sendFlightAckRanges = append(c.sendFlightAckRanges, SendFlightAckRange{Smallest: int64(r.Smallest), Largest: int64(r.Largest)})
		}
		c.sendFlightAckRangeEnds = append(c.sendFlightAckRangeEnds, len(c.sendFlightAckRanges))
		c.sendFlightReceived.Frames = append(c.sendFlightReceived.Frames, SendFlightFrame{Type: SendFlightAckFrame})
	case *wire.StopSendingFrame:
		c.sendFlightReceived.Frames = append(c.sendFlightReceived.Frames, SendFlightFrame{Type: SendFlightStopSendingFrame, StreamID: f.StreamID})
	}
}

// Tells the hook of a received 1-RTT packet, once its frames are handled, and
// empties what was collected.
func (c *Conn) sendFlightReceivedPacket() {
	packet := &c.sendFlightReceived
	start := 0
	ack := 0
	for i := range packet.Frames {
		if packet.Frames[i].Type == SendFlightAckFrame {
			end := c.sendFlightAckRangeEnds[ack]
			packet.Frames[i].AckRanges = c.sendFlightAckRanges[start:end:end]
			start = end
			ack++
		}
	}
	c.sendFlightHook.ReceivedPacket(packet)
	clear(packet.Frames)
	packet.Frames = packet.Frames[:0]
	c.sendFlightAckRanges = c.sendFlightAckRanges[:0]
	c.sendFlightAckRangeEnds = c.sendFlightAckRangeEnds[:0]
}
