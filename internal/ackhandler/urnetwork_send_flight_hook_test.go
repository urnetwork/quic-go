package ackhandler

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
	"github.com/urnetwork/quic-go/v2026/qlog"
	"github.com/urnetwork/quic-go/v2026/qlogwriter"

	"github.com/stretchr/testify/require"
)

// urnetwork: the loss recovery calls of the send flight hook
// (quic.SendFlightHook), which the sent packet handler makes where it records
// the qlog events they mirror, whether or not it has a recorder.

// What a handler's hook and its recorder heard, in order: each mirrored event
// and each hook call written the same way, the hook's calls marked.
type sendFlightHookTestLog struct {
	entries []string
	// the packet numbers the test sent, in order: a call names a packet by
	// its index here, as each handler skips packet numbers at random
	sent []protocol.PacketNumber
}

func (self *sendFlightHookTestLog) packet(pn int64) string {
	if i := slices.Index(self.sent, protocol.PacketNumber(pn)); 0 <= i {
		return fmt.Sprintf("#%d", i)
	}
	return fmt.Sprintf("pn %d", pn)
}

type sendFlightHookTestHook struct {
	log *sendFlightHookTestLog
}

func (self *sendFlightHookTestHook) LostPacket(packetNumber int64) {
	self.log.entries = append(self.log.entries, "hook lost "+self.log.packet(packetNumber))
}

func (self *sendFlightHookTestHook) LossTimerUpdated(ptoExpired bool) {
	self.log.entries = append(self.log.entries, fmt.Sprintf("hook timer %t", ptoExpired))
}

func (self *sendFlightHookTestHook) PTOCountUpdated(ptoCount uint32) {
	self.log.entries = append(self.log.entries, fmt.Sprintf("hook pto count %d", ptoCount))
}

func (self *sendFlightHookTestHook) MetricsUpdated(packetsInFlight int) {
	self.log.entries = append(self.log.entries, fmt.Sprintf("hook metrics %d", packetsInFlight))
}

// A recorder that writes the events the hook mirrors to the log.
type sendFlightHookTestRecorder struct {
	log *sendFlightHookTestLog
}

func (self *sendFlightHookTestRecorder) RecordEvent(event qlogwriter.Event) {
	switch e := event.(type) {
	case qlog.PacketLost:
		if e.Header.PacketType == qlog.PacketType1RTT {
			self.log.entries = append(self.log.entries, "qlog lost "+self.log.packet(int64(e.Header.PacketNumber)))
		}
	case qlog.LossTimerUpdated:
		ptoExpired := e.Type == qlog.LossTimerUpdateTypeExpired && e.TimerType == qlog.TimerTypePTO && e.EncLevel == protocol.Encryption1RTT
		self.log.entries = append(self.log.entries, fmt.Sprintf("qlog timer %t", ptoExpired))
	case qlog.PTOCountUpdated:
		self.log.entries = append(self.log.entries, fmt.Sprintf("qlog pto count %d", e.PTOCount))
	case qlog.MetricsUpdated:
		self.log.entries = append(self.log.entries, fmt.Sprintf("qlog metrics %d", e.PacketsInFlight))
	}
}

func (self *sendFlightHookTestRecorder) Close() error {
	return nil
}

// A server's handler, with the hook and, when recorded, the recorder.
func newSendFlightHookTestHandler(log *sendFlightHookTestLog, recorded bool) SentPacketHandler {
	var recorder qlogwriter.Recorder
	if recorded {
		recorder = &sendFlightHookTestRecorder{log: log}
	}
	rttStats := utils.NewRTTStats()
	rttStats.UpdateRTT(100*time.Millisecond, 0)
	sph := NewSentPacketHandler(0, 1200, rttStats, &utils.ConnectionStats{}, true, false, nil, protocol.PerspectiveServer, recorder, utils.DefaultLogger)
	SetSendFlightHook(sph, &sendFlightHookTestHook{log: log})
	return sph
}

// Takes a handler through its loss recovery: a confirmed handshake, packets
// lost by the reordering threshold, by the time threshold on an ACK and on
// the loss timer, probe timeouts with their probes and the ACK that ends
// them, and a path migration.
func driveSendFlightHookTestHandler(t *testing.T, sph SentPacketHandler, log *sendFlightHookTestLog, start monotime.Time) {
	t.Helper()
	now := start
	send := func(count int) []protocol.PacketNumber {
		var pns []protocol.PacketNumber
		for range count {
			pn := sph.PopPacketNumber(protocol.Encryption1RTT)
			sph.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, []Frame{{Frame: &wire.PingFrame{}}}, protocol.Encryption1RTT, protocol.ECNNon, 1200, false, false)
			log.sent = append(log.sent, pn)
			pns = append(pns, pn)
			now = now.Add(time.Millisecond)
		}
		return pns
	}
	ack := func(pns ...protocol.PacketNumber) {
		_, err := sph.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns...)}, protocol.Encryption1RTT, now)
		require.NoError(t, err)
	}

	sph.DropPackets(protocol.EncryptionInitial, now)
	sph.DropPackets(protocol.EncryptionHandshake, now)
	// three lost by the reordering threshold
	pns := send(10)
	now = now.Add(100 * time.Millisecond)
	ack(pns[3:]...)
	// one lost by the time threshold, on the ACK of a later one
	pns = send(2)
	now = now.Add(time.Second)
	ack(pns[1])
	// one lost when the loss timer expires
	pns = send(1)
	now = now.Add(100 * time.Millisecond)
	pns = append(pns, send(1)...)
	ack(pns[1])
	now = sph.GetLossDetectionTimeout()
	require.NoError(t, sph.OnLossDetectionTimeout(now))
	// two probe timeouts, each probe moving the oldest packet
	send(3)
	for range 2 {
		now = sph.GetLossDetectionTimeout()
		require.NoError(t, sph.OnLossDetectionTimeout(now))
		require.True(t, sph.QueueProbePacket(protocol.Encryption1RTT))
		send(1)
	}
	// the ACK of everything outstanding ends them
	now = now.Add(10 * time.Millisecond)
	ack(log.sent...)
	send(2)
	sph.MigratedPath(now, 1200)
}

// The hook hears every loss recovery event the recorder records, the same,
// right after it; and a handler with no recorder makes the same hook calls,
// so the hook doesn't depend on a recorder (the metrics compared with the
// previous update included).
func TestUrnetworkSentPacketHandlerSendFlightHookMirrorsQlog(t *testing.T) {
	start := monotime.Now()
	recordedLog := &sendFlightHookTestLog{}
	driveSendFlightHookTestHandler(t, newSendFlightHookTestHandler(recordedLog, true), recordedLog, start)
	entries := recordedLog.entries
	require.NotEmpty(t, entries)
	require.Zero(t, len(entries)%2, entries)
	var hookCalls []string
	for i := 0; i < len(entries); i += 2 {
		qlogEvent, isQlog := strings.CutPrefix(entries[i], "qlog ")
		hookCall, isHook := strings.CutPrefix(entries[i+1], "hook ")
		require.True(t, isQlog && isHook, "entries %d and %d: %q, %q", i, i+1, entries[i], entries[i+1])
		require.Equal(t, qlogEvent, hookCall, "entry %d", i)
		hookCalls = append(hookCalls, hookCall)
	}
	for _, want := range []string{"lost #0", "lost #1", "lost #2", "lost #10", "lost #12", "timer true", "pto count 1", "pto count 2", "pto count 0", "timer false"} {
		require.Contains(t, hookCalls, want)
	}
	require.True(t, slices.ContainsFunc(hookCalls, func(call string) bool {
		return strings.HasPrefix(call, "metrics ") && call != "metrics 0"
	}))

	hookOnlyLog := &sendFlightHookTestLog{}
	driveSendFlightHookTestHandler(t, newSendFlightHookTestHandler(hookOnlyLog, false), hookOnlyLog, start)
	var hookOnlyCalls []string
	for _, entry := range hookOnlyLog.entries {
		hookCall, isHook := strings.CutPrefix(entry, "hook ")
		require.True(t, isHook, entry)
		hookOnlyCalls = append(hookOnlyCalls, hookCall)
	}
	require.Equal(t, hookCalls, hookOnlyCalls)

	SetSendFlightHook(nil, &sendFlightHookTestHook{log: hookOnlyLog})
}

type sendFlightHookTestNoop struct{}

func (sendFlightHookTestNoop) LostPacket(int64)       {}
func (sendFlightHookTestNoop) LossTimerUpdated(bool)  {}
func (sendFlightHookTestNoop) PTOCountUpdated(uint32) {}
func (sendFlightHookTestNoop) MetricsUpdated(int)     {}

// A handler with a hook and no recorder allocates what one with neither does
// for a packet sent and acknowledged: the hook's calls build no event.
func TestUrnetworkSentPacketHandlerSendFlightHookAllocatesNothing(t *testing.T) {
	allocations := func(hook SendFlightHook) float64 {
		rttStats := utils.NewRTTStats()
		rttStats.UpdateRTT(100*time.Millisecond, 0)
		sph := NewSentPacketHandler(0, 1200, rttStats, &utils.ConnectionStats{}, true, false, nil, protocol.PerspectiveServer, nil, utils.DefaultLogger)
		if hook != nil {
			SetSendFlightHook(sph, hook)
		}
		now := monotime.Now()
		sph.DropPackets(protocol.EncryptionInitial, now)
		sph.DropPackets(protocol.EncryptionHandshake, now)
		frames := []Frame{{Frame: &wire.PingFrame{}}}
		ack := &wire.AckFrame{AckRanges: make([]wire.AckRange, 1)}
		exchange := func() {
			pn := sph.PopPacketNumber(protocol.Encryption1RTT)
			sph.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, frames, protocol.Encryption1RTT, protocol.ECNNon, 1200, false, false)
			now = now.Add(10 * time.Millisecond)
			ack.AckRanges[0] = wire.AckRange{Smallest: pn, Largest: pn}
			_, err := sph.ReceivedAck(ack, protocol.Encryption1RTT, now)
			if err != nil {
				t.Fatal(err)
			}
		}
		for range 10 {
			exchange()
		}
		return testing.AllocsPerRun(100, exchange)
	}
	require.Equal(t, allocations(nil), allocations(sendFlightHookTestNoop{}))
}
