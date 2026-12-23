package ackhandler

// urnetwork: the sent packet history reuses its array (appendPacket,
// URNETWORK.md, "A message's scratch").

import (
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"

	"github.com/stretchr/testify/require"
)

// Packets that leave as they come, a few in flight at a time, as a message
// exchange sends and acknowledges them, are tracked as before, and once the
// history's array holds them it allocates nothing for them: where its array
// would grow, it moves them back to the array's start.
func TestUrnetworkSentPacketHistoryReusesItsArray(t *testing.T) {
	hist := newSentPacketHistory(true)
	packets := make([]*packet, 8)
	for i := range packets {
		packets[i] = &packet{Frames: []Frame{{}}}
	}
	// the packets in flight are [oldest, next)
	var oldest, next protocol.PacketNumber
	step := func() {
		// send three, acknowledge all but the last two
		for range 3 {
			hist.SentPacket(next, packets[int(next)%len(packets)])
			next += 1
		}
		for next-oldest > 2 {
			if err := hist.Remove(oldest); err != nil {
				t.Fatal(err)
			}
			oldest += 1
		}
	}
	requireTracked := func() {
		var tracked []protocol.PacketNumber
		for pn := range hist.Packets() {
			tracked = append(tracked, pn)
		}
		require.Equal(t, []protocol.PacketNumber{oldest, oldest + 1}, tracked)
		first, _ := hist.FirstOutstanding()
		require.Equal(t, oldest, first)
	}
	for range 100 {
		step()
	}
	requireTracked()
	require.Zero(t, testing.AllocsPerRun(1000, step))
	requireTracked()
}
