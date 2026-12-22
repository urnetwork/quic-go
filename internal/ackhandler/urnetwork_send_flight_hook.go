package ackhandler

// The loss recovery calls of a connection's send flight hook
// (quic.SendFlightHook, which has these methods among its own; URNETWORK.md).
// The sent packet handler makes each as a packet stops owning its frames,
// before it hands them on, and builds no event for it.
type SendFlightHook interface {
	// an ack-eliciting 1-RTT packet declared lost by the reordering or the
	// time threshold, where qlog records packet_lost
	LostPacket(packetNumber int64)
	// an outstanding 1-RTT packet a probe timeout (QueueProbePacket) or a path
	// migration (MigratedPath) took the frames of; qlog records neither
	MovedPacket(packetNumber int64)
}

// Hands h the connection's send flight hook. Called on the connection's run
// loop, which owns h, as the connection is built. A SentPacketHandler this
// package didn't build, such as a test's mock, is left as it is.
func SetSendFlightHook(h SentPacketHandler, hook SendFlightHook) {
	if sentPacketHandler, ok := h.(*sentPacketHandler); ok {
		sentPacketHandler.sendFlightHook = hook
	}
}
