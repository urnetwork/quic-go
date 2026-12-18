package ackhandler

// The loss recovery calls of a connection's send flight hook
// (quic.SendFlightHook, which has these methods among its own; URNETWORK.md).
// The sent packet handler makes each where it records the qlog event of the
// same name, in the same order, whether or not it has a recorder, and builds
// no event for it.
type SendFlightHook interface {
	// an ack-eliciting 1-RTT packet declared lost by the reordering or the
	// time threshold (packet_lost)
	LostPacket(packetNumber int64)
	// loss_timer_updated; ptoExpired when the 1-RTT probe timeout expired
	LossTimerUpdated(ptoExpired bool)
	// pto_count_updated
	PTOCountUpdated(ptoCount uint32)
	// metrics_updated: the packets in flight when they changed, else 0
	MetricsUpdated(packetsInFlight int)
}

// Hands h the connection's send flight hook. Called on the connection's run
// loop, which owns h, as the connection is built. A SentPacketHandler this
// package didn't build, such as a test's mock, is left as it is.
func SetSendFlightHook(h SentPacketHandler, hook SendFlightHook) {
	if sentPacketHandler, ok := h.(*sentPacketHandler); ok {
		sentPacketHandler.sendFlightHook = hook
	}
}
