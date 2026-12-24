package wire

// urnetwork: the parser's DATAGRAM frame (FrameParser.ParseDatagramFrame,
// URNETWORK.md, "A message's scratch").

import (
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"

	"github.com/stretchr/testify/require"
)

// The parser returns its own frame, reused, whose Data is the packet's, up to
// the frame's end, and copies nothing.
func TestUrnetworkParseDatagramFrameReusesTheFrameOverThePacket(t *testing.T) {
	parser := NewFrameParser(true, false, false)
	packet, err := (&DatagramFrame{DataLenPresent: true, Data: []byte("foobar")}).Append(nil, protocol.Version1)
	require.NoError(t, err)
	packet, err = (&DatagramFrame{DataLenPresent: false, Data: []byte("baz")}).Append(packet, protocol.Version1)
	require.NoError(t, err)

	frameType, l, err := parser.ParseType(packet, protocol.Encryption1RTT)
	require.NoError(t, err)
	first, n, err := parser.ParseDatagramFrame(frameType, packet[l:], protocol.Version1)
	require.NoError(t, err)
	require.True(t, first.DataLenPresent)
	require.Equal(t, []byte("foobar"), first.Data)
	require.Same(t, &packet[l+1], &first.Data[0])
	require.Equal(t, len(first.Data), cap(first.Data))
	rest := packet[l+n:]

	frameType, l, err = parser.ParseType(rest, protocol.Encryption1RTT)
	require.NoError(t, err)
	second, _, err := parser.ParseDatagramFrame(frameType, rest[l:], protocol.Version1)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.False(t, second.DataLenPresent)
	require.Equal(t, []byte("baz"), second.Data)
	require.Same(t, &rest[l], &second.Data[0])

	require.Zero(t, testing.AllocsPerRun(100, func() {
		if _, _, err := parser.ParseDatagramFrame(frameType, rest[l:], protocol.Version1); err != nil {
			t.Fatal(err)
		}
	}))
}
