package quic

// urnetwork: a packet the system has no room for is lost, and its connection
// goes on (URNETWORK.md, "A packet the system has no room for").

import (
	"context"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/internal/protocol"
	"github.com/urnetwork/quic-go/testutils/simnet"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// The error of a refused write, as the net package returns it.
func sendTestWriteErr(errno syscall.Errno) error {
	return &net.OpError{Op: "write", Net: "udp", Err: os.NewSyscallError("sendmsg", errno)}
}

// The packets after the ones the system had no room for go out, and the lost
// ones are counted.
func TestUrnetworkSendQueueGoesOnWithoutRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewMockSendConn(gomock.NewController(t))
		q := newSendQueue(c)

		written := false
		gomock.InOrder(
			c.EXPECT().Write([]byte("first"), gomock.Any(), gomock.Any()).Return(sendTestWriteErr(syscall.ENOBUFS)),
			c.EXPECT().Write([]byte("second"), gomock.Any(), gomock.Any()).Return(sendTestWriteErr(syscall.Errno(10055))),
			c.EXPECT().Write([]byte("third"), gomock.Any(), gomock.Any()).DoAndReturn(
				func([]byte, uint16, protocol.ECN) error { written = true; return nil },
			),
		)

		startCount := SendNoRoomCount()
		runErr := make(chan error, 1)
		go func() { runErr <- q.Run() }()
		for _, packet := range []string{"first", "second", "third"} {
			q.Send(getPacketWithContents([]byte(packet)), 0, protocol.ECNNon)
			synctest.Wait()
		}
		q.Close()
		require.NoError(t, <-runErr)
		require.True(t, written)
		require.Equal(t, uint64(2), SendNoRoomCount()-startCount)
	})
}

// Every other error still ends the queue, and with it the connection, at once.
func TestUrnetworkSendQueueEndsOnEveryOtherError(t *testing.T) {
	for _, errno := range []syscall.Errno{
		syscall.EPERM, syscall.EACCES, syscall.EBADF, syscall.EINVAL, syscall.ENOMEM, syscall.EAGAIN,
		syscall.EHOSTUNREACH, syscall.ENETUNREACH, syscall.ENETDOWN, syscall.EADDRNOTAVAIL, syscall.ECONNREFUSED,
	} {
		synctest.Test(t, func(t *testing.T) {
			c := NewMockSendConn(gomock.NewController(t))
			q := newSendQueue(c)
			c.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any()).Return(sendTestWriteErr(errno))
			startCount := SendNoRoomCount()
			q.Send(getPacketWithContents([]byte("packet")), 0, protocol.ECNNon)
			require.ErrorIs(t, q.Run(), errno)
			require.Equal(t, startCount, SendNoRoomCount())
		})
	}
}

// A socket whose interface queue is full for as many writes as refuse holds.
type noRoomTestConn struct {
	net.PacketConn
	refuse  atomic.Int64
	refused atomic.Int64
}

func (c *noRoomTestConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if 0 <= c.refuse.Add(-1) {
		c.refused.Add(1)
		return 0, sendTestWriteErr(syscall.ENOBUFS)
	}
	return c.PacketConn.WriteTo(b, addr)
}

// A client connected to a server over a simulated network, with the timeouts of
// a platform transport, the client's socket and the server's connection.
func noRoomTestDial(t *testing.T) (*Conn, *noRoomTestConn, *Conn) {
	t.Helper()
	clientAddr := &net.UDPAddr{IP: net.IPv4(1, 0, 0, 1), Port: 9001}
	serverAddr := &net.UDPAddr{IP: net.IPv4(1, 0, 0, 2), Port: 9002}
	network := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
	settings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
	clientConn := &noRoomTestConn{PacketConn: network.NewEndpoint(clientAddr, settings)}
	serverConn := network.NewEndpoint(serverAddr, settings)
	require.NoError(t, network.Start())
	t.Cleanup(func() { network.Close() })

	serverTls, clientTls := connGroupTestTls(t)
	config := &Config{MaxIdleTimeout: 20 * time.Second, KeepAlivePeriod: 5 * time.Second}
	serverTransport := &Transport{Conn: serverConn}
	t.Cleanup(func() { serverTransport.Close() })
	listener, err := serverTransport.Listen(serverTls, config)
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	clientTransport := &Transport{Conn: clientConn}
	t.Cleanup(func() { clientTransport.Close() })
	client, err := clientTransport.Dial(t.Context(), serverAddr, clientTls, config)
	require.NoError(t, err)
	t.Cleanup(func() { client.CloseWithError(0, "") })
	server, err := listener.Accept(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { server.CloseWithError(0, "") })
	return client, clientConn, server
}

// A connection outlives a full queue in the middle of an upload, and delivers
// what was lost in it.
func TestUrnetworkConnectionOutlivesAFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, clientConn, server := noRoomTestDial(t)
		message := make([]byte, 64*1024)
		for i := range message {
			message[i] = byte(i)
		}
		stream, err := client.OpenUniStream()
		require.NoError(t, err)
		const refuse = 3
		clientConn.refuse.Store(refuse)
		_, err = stream.Write(message)
		require.NoError(t, err)
		require.NoError(t, stream.Close())

		receiveStream, err := server.AcceptUniStream(t.Context())
		require.NoError(t, err)
		received, err := io.ReadAll(receiveStream)
		require.NoError(t, err)
		require.Equal(t, message, received)
		require.Equal(t, int64(refuse), clientConn.refused.Load())
	})
}

// A queue that stays full ends the connection as a path that went silent does,
// by its idle timeout, and the writes until then are only the probes of loss
// recovery.
func TestUrnetworkConnectionEndsOnAQueueThatStaysFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, clientConn, _ := noRoomTestDial(t)
		// the handshake's last acknowledgements
		time.Sleep(time.Second)
		stream, err := client.OpenUniStream()
		require.NoError(t, err)
		clientConn.refuse.Store(1 << 40)
		started := time.Now()
		go stream.Write(make([]byte, 1024*1024))

		<-client.Context().Done()
		var idleTimeoutErr *IdleTimeoutError
		require.ErrorAs(t, context.Cause(client.Context()), &idleTimeoutErr)
		elapsed := time.Since(started)
		require.InDelta(t, 20, elapsed.Seconds(), 1)
		refused := clientConn.refused.Load()
		t.Logf("the connection ended after %s and %d writes", elapsed, refused)
		// the initial window of 32 packets, and two for each probe timeout,
		// which doubles
		require.LessOrEqual(t, refused, int64(32+2*12))
	})
}
