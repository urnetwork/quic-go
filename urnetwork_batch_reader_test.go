//go:build darwin || linux || freebsd

package quic

// urnetwork: an oobConn over a *net.UDPConn reads and writes its packets
// without allocating (urnetwork_batch_reader.go, URNETWORK.md, "A message's
// scratch").

import (
	"bytes"
	"net"
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"

	"github.com/stretchr/testify/require"
)

// A socket wrapped to cap its buffers, as connect wraps its carriers', that
// names its UDP socket (NetUDPConner).
type urnetworkCappedTestConn struct {
	*net.UDPConn
}

func (self *urnetworkCappedTestConn) NetUDPConn() *net.UDPConn {
	return self.UDPConn
}

// A socket wrapped with its own WriteMsgUDP, which names no UDP socket.
type urnetworkWriteMsgTestConn struct {
	*net.UDPConn
	writes int
}

func (self *urnetworkWriteMsgTestConn) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (n, oobn int, err error) {
	self.writes += 1
	return self.UDPConn.WriteMsgUDP(b, oob, addr)
}

// Packets written and read between two loopback sockets through oobConns, as
// a connection's transport sends and receives them, carry their payloads and
// senders' addresses, and once the free buffers hold the packets in flight,
// allocate nothing, over a *net.UDPConn and over a wrapper that names its
// socket: x/net's ReadBatch made a new net.UDPAddr for each packet read, and
// WriteMsgUDP a new socket address for each one written.
func TestUrnetworkOobConnReadsAndWritesWithoutAllocating(t *testing.T) {
	for _, network := range []struct {
		name string
		ip   net.IP
		wrap func(*net.UDPConn) OOBCapablePacketConn
	}{
		{"udp4", net.IPv4(127, 0, 0, 1), func(c *net.UDPConn) OOBCapablePacketConn { return c }},
		{"udp6", net.IPv6loopback, func(c *net.UDPConn) OOBCapablePacketConn { return c }},
		{"udp4 wrapped", net.IPv4(127, 0, 0, 1), func(c *net.UDPConn) OOBCapablePacketConn {
			return &urnetworkCappedTestConn{UDPConn: c}
		}},
	} {
		senderSocket, err := net.ListenUDP("udp", &net.UDPAddr{IP: network.ip})
		if err != nil {
			t.Logf("%s: %v", network.name, err)
			continue
		}
		defer senderSocket.Close()
		receiverSocket, err := net.ListenUDP("udp", &net.UDPAddr{IP: network.ip})
		require.NoError(t, err)
		defer receiverSocket.Close()
		sender, err := newConn(network.wrap(senderSocket), true)
		require.NoError(t, err)
		receiver, err := newConn(network.wrap(receiverSocket), true)
		require.NoError(t, err)

		to := receiverSocket.LocalAddr().(*net.UDPAddr)
		from := senderSocket.LocalAddr().(*net.UDPAddr)
		payload := bytes.Repeat([]byte{0xa5}, 1200)
		exchange := func() {
			// a batch's worth, read as they come
			for range batchSize {
				if _, err := sender.WritePacket(payload, to, nil, 0, protocol.ECNUnsupported); err != nil {
					t.Fatal(err)
				}
			}
			for range batchSize {
				p, err := receiver.ReadPacket()
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(payload, p.data) {
					t.Fatalf("%s: read %d bytes, not the payload", network.name, len(p.data))
				}
				addr := p.remoteAddr.(*net.UDPAddr)
				if !addr.IP.Equal(from.IP) || addr.Port != from.Port {
					t.Fatalf("%s: read from %v, sent from %v", network.name, addr, from)
				}
				p.buffer.Release()
			}
		}
		for range 4 {
			exchange()
		}
		require.Zero(t, testing.AllocsPerRun(100, exchange), network.name)
	}
}

// A wrapper that names no UDP socket is written through its own WriteMsgUDP,
// as before.
func TestUrnetworkOobConnWritesThroughAWrappersWriteMsgUDP(t *testing.T) {
	senderSocket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer senderSocket.Close()
	receiverSocket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer receiverSocket.Close()
	wrapped := &urnetworkWriteMsgTestConn{UDPConn: senderSocket}
	sender, err := newConn(wrapped, true)
	require.NoError(t, err)
	_, err = sender.WritePacket([]byte("foobar"), receiverSocket.LocalAddr(), nil, 0, protocol.ECNUnsupported)
	require.NoError(t, err)
	require.Equal(t, 1, wrapped.writes)
}
