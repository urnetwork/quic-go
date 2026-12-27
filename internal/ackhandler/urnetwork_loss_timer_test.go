package ackhandler

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"

	"github.com/stretchr/testify/require"
)

// After each timeout the loss detection timer is ahead, and the path probe and then
// the packet are lost at their times.
func TestSentPacketHandlerTimerMovesOnWithAPathProbe(t *testing.T) {
	const rtt = 800 * time.Millisecond
	rttStats := utils.NewRTTStats()
	for range 50 {
		rttStats.UpdateRTT(rtt, 0)
	}
	sph := NewSentPacketHandler(0, 1200, rttStats, &utils.ConnectionStats{}, true, false, nil, protocol.PerspectiveServer, nil, utils.DefaultLogger)
	start := monotime.Now()
	sph.DropPackets(protocol.EncryptionInitial, start)
	sph.DropPackets(protocol.EncryptionHandshake, start)

	var packets packetTracker
	send := func(at monotime.Time, isPathProbe bool) protocol.PacketNumber {
		pn := sph.PopPacketNumber(protocol.Encryption1RTT)
		sph.SentPacket(at, pn, protocol.InvalidPacketNumber, nil, []Frame{packets.NewPingFrame(pn)}, protocol.Encryption1RTT, protocol.ECNNon, 1200, false, isPathProbe)
		return pn
	}
	probe := send(start, true)
	sent := start.Add(150 * time.Millisecond)
	unanswered, answered := send(sent, false), send(sent, false)
	_, err := sph.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(answered)}, protocol.Encryption1RTT, sent.Add(rtt))
	require.NoError(t, err)

	lostAt := map[protocol.PacketNumber]time.Duration{}
	for len(lostAt) < 2 {
		at := sph.GetLossDetectionTimeout()
		require.False(t, at.IsZero(), "the timer is not set, and a packet is outstanding")
		packets.Lost = packets.Lost[:0]
		require.NoError(t, sph.OnLossDetectionTimeout(at))
		for _, pn := range packets.Lost {
			lostAt[pn] = at.Sub(start)
		}
		next := sph.GetLossDetectionTimeout()
		require.True(t, next.IsZero() || next.After(at), "the timer stays at %s after its timeout", at.Sub(start))
	}
	require.Equal(t, map[protocol.PacketNumber]time.Duration{
		probe:      pathProbePacketLossTimeout,
		unanswered: 150*time.Millisecond + rtt*9/8,
	}, lostAt)
}

// Random sequences of packets, probes, losses and migrations over links whose round trip
// time is steady or not: no timer of a packet number space fires twice at one time.
// Different ones do: a packet is lost, and the probe timeout that waited for this has
// passed as well. The timer is set while a packet has a loss time.
func TestSentPacketHandlerTimerMovesOn(t *testing.T) {
	for seed := range uint64(500) {
		r := rand.New(rand.NewPCG(seed, 0))
		perspective := protocol.PerspectiveClient
		if seed%2 == 0 {
			perspective = protocol.PerspectiveServer
		}
		rtt := time.Millisecond + time.Duration(r.Int64N(int64(1500*time.Millisecond)))
		jitter := time.Duration(0)
		if seed%8 < 2 {
			jitter = rtt
		}
		sph := NewSentPacketHandler(0, 1200, utils.NewRTTStats(), &utils.ConnectionStats{}, true, false, nil, perspective, nil, utils.DefaultLogger)
		now := monotime.Now()
		var packets packetTracker
		type sentPacket struct {
			pn      protocol.PacketNumber
			ackedAt monotime.Time
		}
		// the packets that arrive
		unacked := map[protocol.EncryptionLevel][]sentPacket{}
		levels := []protocol.EncryptionLevel{protocol.EncryptionInitial, protocol.EncryptionHandshake, protocol.Encryption1RTT}
		drop := func() {
			sph.DropPackets(levels[0], now)
			delete(unacked, levels[0])
			levels = levels[1:]
		}
		if seed%4 < 2 {
			drop()
			drop()
		}
		send := func(encLevel protocol.EncryptionLevel, isMTUProbe, isPathProbe bool) {
			pn := sph.PopPacketNumber(encLevel)
			sph.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, []Frame{packets.NewPingFrame(pn)}, encLevel, protocol.ECNNon, 1200, isMTUProbe, isPathProbe)
			if r.IntN(5) != 0 {
				ackedAt := now.Add(rtt + time.Duration(r.Float64()*float64(jitter)))
				unacked[encLevel] = append(unacked[encLevel], sentPacket{pn, ackedAt})
			}
		}
		sendProbes := func() {
			for {
				switch sph.SendMode(now) {
				case SendPTOInitial:
					send(protocol.EncryptionInitial, false, false)
				case SendPTOHandshake:
					send(protocol.EncryptionHandshake, false, false)
				case SendPTOAppData:
					send(protocol.Encryption1RTT, false, false)
				default:
					return
				}
			}
		}
		nextAck := func() (at monotime.Time, encLevel protocol.EncryptionLevel) {
			for _, level := range levels {
				for _, p := range unacked[level] {
					if at.IsZero() || p.ackedAt.Before(at) {
						at, encLevel = p.ackedAt, level
					}
				}
			}
			return at, encLevel
		}
		ack := func(encLevel protocol.EncryptionLevel) {
			var left []sentPacket
			var acked []protocol.PacketNumber
			for _, p := range unacked[encLevel] {
				if p.ackedAt.After(now) {
					left = append(left, p)
				} else {
					acked = append(acked, p.pn)
				}
			}
			unacked[encLevel] = left
			_, err := sph.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(acked...)}, encLevel, now)
			require.NoError(t, err)
		}
		for range 400 {
			switch op := r.IntN(100); {
			case op < 50:
				encLevel := levels[r.IntN(len(levels))]
				confirmed := len(levels) == 1
				if mode := sph.SendMode(now); mode == SendAny || mode == SendPacingLimited {
					kind := r.IntN(6)
					send(encLevel, confirmed && kind == 0, confirmed && kind == 1)
				}
			case op < 52:
				if len(levels) > 1 {
					drop()
				} else if r.IntN(4) == 0 {
					sph.MigratedPath(now, 1200)
				}
			default:
				until := now.Add(time.Duration(r.ExpFloat64() * float64(rtt/4)))
				fired := map[alarmTimer]bool{}
				for {
					at := sph.GetLossDetectionTimeout()
					lossTime, _ := sph.(*sentPacketHandler).getLossTimeAndSpace()
					require.False(t, at.IsZero() && !lossTime.IsZero(), "seed %d: a packet has a loss time, and the timer is not set", seed)
					ackedAt, encLevel := nextAck()
					if !ackedAt.IsZero() && !ackedAt.After(until) && (at.IsZero() || ackedAt.Before(at)) {
						now = max(now, ackedAt)
						ack(encLevel)
						clear(fired)
						continue
					}
					if at.IsZero() || at.After(until) {
						break
					}
					if at.After(now) {
						now = at
						clear(fired)
					}
					timer := sph.(*sentPacketHandler).alarm
					timer.Time = 0
					require.False(t, fired[timer], "seed %d: the %s timer (%s) stays at its time", seed, timer.TimerType, timer.EncryptionLevel)
					fired[timer] = true
					require.NoError(t, sph.OnLossDetectionTimeout(now))
					sendProbes()
				}
				now = until
			}
		}
	}
}
