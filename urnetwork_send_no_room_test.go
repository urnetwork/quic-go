package quic

// urnetwork: a packet the system has no room for is lost, and its connection
// goes on (URNETWORK.md, "A packet the system has no room for").

import (
	"context"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/testutils/simnet"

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

// A send queue whose socket refuses a packet for want of room while full is set.
type noRoomTestSendConn struct {
	sendConn
	full atomic.Bool
	// room for a packet, and none for a batch
	batchesFull atomic.Bool
	errs        []error
	writes      []string
}

func (c *noRoomTestSendConn) Write(b []byte, gsoSize uint16, _ protocol.ECN) error {
	c.writes = append(c.writes, string(b))
	batch := 0 < gsoSize && int(gsoSize) < len(b)
	if !c.full.Load() && !(batch && c.batchesFull.Load()) {
		return nil
	}
	err := sendTestWriteErr(syscall.ENOBUFS)
	c.errs = append(c.errs, err)
	return err
}

// Runs a send queue on conn. send queues a packet and waits until it is written
// or refused; done gives the queue's end.
func runNoRoomTestSendQueue(conn *noRoomTestSendConn) (q sender, send func(packet string), done chan error) {
	q = newSendQueue(conn)
	done = make(chan error, 1)
	go func() { done <- q.Run() }()
	return q, func(packet string) {
		q.Send(getPacketWithContents([]byte(packet)), 0, protocol.ECNNon)
		synctest.Wait()
	}, done
}

// A queue that stays full ends at the limit, counted from the first refusal and
// with its error, whatever is written in between. The first packet is tried once
// more, and nothing else.
func TestUrnetworkSendQueueEndsAtTheLimitWithoutRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.full.Store(true)
		_, send, done := runNoRoomTestSendQueue(conn)
		started := time.Now()
		startCount := SendNoRoomCount()
		send("first")
		time.Sleep(3 * time.Second)
		send("second")
		time.Sleep(sendNoRoomLimit - 3*time.Second - time.Millisecond)
		synctest.Wait()
		require.Empty(t, done)
		err := <-done
		require.Equal(t, sendNoRoomLimit, time.Since(started))
		require.Same(t, conn.errs[0], err)
		require.Equal(t, []string{"first", "second", "first"}, conn.writes)
		require.Equal(t, uint64(3), SendNoRoomCount()-startCount)
	})
}

// A packet that gets through just before the limit starts it anew.
func TestUrnetworkSendQueueStartsTheLimitAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.full.Store(true)
		_, send, done := runNoRoomTestSendQueue(conn)
		send("first")
		time.Sleep(sendNoRoomLimit - time.Millisecond)
		conn.full.Store(false)
		send("through")
		conn.full.Store(true)
		time.Sleep(5 * time.Second)
		started := time.Now()
		send("second")
		time.Sleep(sendNoRoomLimit - time.Millisecond)
		synctest.Wait()
		require.Empty(t, done)
		err := <-done
		require.Equal(t, sendNoRoomLimit, time.Since(started))
		require.Same(t, conn.errs[1], err)
		require.Equal(t, []string{"first", "through", "second", "second"}, conn.writes)
	})
}

// A refused packet with nothing to send after it does not end the queue once
// there is room: the packet itself, tried again at the limit, shows it.
func TestUrnetworkSendQueueOutlivesALoneRefusedPacket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.full.Store(true)
		q, send, done := runNoRoomTestSendQueue(conn)
		send("first")
		conn.full.Store(false)
		time.Sleep(10 * sendNoRoomLimit)
		synctest.Wait()
		require.Empty(t, done)
		send("next")
		q.Close()
		require.NoError(t, <-done)
		require.Equal(t, []string{"first", "first", "next"}, conn.writes)
	})
}

// A socket whose interface queue is full for as many writes as refuse holds. It
// receives all the while, as an interface with a full output queue does.
type noRoomTestConn struct {
	net.PacketConn
	refuse   atomic.Int64
	refused  atomic.Int64
	received atomic.Int64
}

func (c *noRoomTestConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(b)
	if err == nil {
		c.received.Add(1)
	}
	return n, addr, err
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
// noRoomHook, when set, is the client's.
func noRoomTestDial(t *testing.T, noRoomHook func()) (*Conn, *noRoomTestConn, *Conn) {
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
	clientConfig := config.Clone()
	clientConfig.SendNoRoomHook = noRoomHook
	client, err := clientTransport.Dial(t.Context(), serverAddr, clientTls, clientConfig)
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
		client, clientConn, server := noRoomTestDial(t, nil)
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

// A connection outlives a queue that is full for most of the limit, and then
// delivers what was lost in it.
func TestUrnetworkConnectionOutlivesAQueueFullAlmostToTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, clientConn, server := noRoomTestDial(t, nil)
		time.Sleep(time.Second)
		message := make([]byte, 64*1024)
		for i := range message {
			message[i] = byte(i)
		}
		stream, err := client.OpenUniStream()
		require.NoError(t, err)
		clientConn.refuse.Store(1 << 40)
		go func() {
			stream.Write(message)
			stream.Close()
		}()
		time.Sleep(sendNoRoomLimit - time.Second)
		require.Positive(t, clientConn.refused.Load())
		clientConn.refuse.Store(0)

		receiveStream, err := server.AcceptUniStream(t.Context())
		require.NoError(t, err)
		received, err := io.ReadAll(receiveStream)
		require.NoError(t, err)
		require.Equal(t, message, received)
		require.NoError(t, client.Context().Err())
	})
}

// A queue that stays full ends the connection at the limit, with the first
// refusal's error, although the peer, which hears nothing, goes on sending. The
// writes until then are loss recovery's probes, the keepalives and the
// acknowledgements, not a loop. The connection's hook hears of each.
func TestUrnetworkConnectionEndsOnAQueueThatStaysFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hookCalls atomic.Int64
		client, clientConn, _ := noRoomTestDial(t, func() { hookCalls.Add(1) })
		// the handshake's last acknowledgements
		time.Sleep(time.Second)
		stream, err := client.OpenUniStream()
		require.NoError(t, err)
		require.Zero(t, hookCalls.Load())
		startReceived := clientConn.received.Load()
		clientConn.refuse.Store(1 << 40)
		started := time.Now()
		go stream.Write(make([]byte, 1024*1024))

		<-client.Context().Done()
		elapsed := time.Since(started)
		require.ErrorIs(t, context.Cause(client.Context()), syscall.ENOBUFS)
		refused := clientConn.refused.Load()
		received := clientConn.received.Load() - startReceived
		t.Logf("the connection ended after %s, %d packets that came and %d writes", elapsed, received, refused)
		// the first write is the upload's, at once
		require.InDelta(t, sendNoRoomLimit.Seconds(), elapsed.Seconds(), 0.1)
		// the initial window of 32 packets, two for each probe timeout, which is
		// at least the 35 ms of the round trip and the peer's acknowledgement
		// delay and doubles, so 7 of them, a keepalive and the one after the
		// peer's, one for each packet that came, and the last try
		require.LessOrEqual(t, refused, 32+2*7+2+received+1)
		require.Equal(t, refused, hookCalls.Load())
	})
}

// Three packets of a batch, the last one short, and the first of them.
func noRoomTestBatch() (batch string, first string) {
	first = strings.Repeat("a", 1200)
	return first + strings.Repeat("b", 1200) + strings.Repeat("c", 300), first
}

func sendNoRoomTestBatch(q sender, batch string) {
	buf := getLargePacketBuffer()
	buf.Data = append(buf.Data, batch...)
	q.Send(buf, 1200, protocol.ECNNon)
	synctest.Wait()
}

// Of a refused batch the queue keeps the first packet alone, and tries that one
// at the limit: a batch can be 20 KB.
func TestUrnetworkSendQueueKeepsOnePacketOfABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.full.Store(true)
		q, _, done := runNoRoomTestSendQueue(conn)
		batch, first := noRoomTestBatch()
		sendNoRoomTestBatch(q, batch)
		conn.full.Store(false)
		time.Sleep(2 * sendNoRoomLimit)
		synctest.Wait()
		q.Close()
		require.NoError(t, <-done)
		require.Equal(t, []string{batch, first}, conn.writes)
	})
}

// A queue with room for a packet and none for a batch does not end the
// connection: the one packet tried at the limit gets through. Each refused batch
// is still counted, for the process and for the connection's hook.
func TestUrnetworkSendQueueOutlivesAQueueThatRefusesBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.batchesFull.Store(true)
		q := newSendQueue(conn).(*sendQueue)
		var hookCount atomic.Int64
		q.noRoomHook = func() { hookCount.Add(1) }
		done := make(chan error, 1)
		go func() { done <- q.Run() }()
		startCount := SendNoRoomCount()
		batch, first := noRoomTestBatch()
		wantWrites := []string{}
		for round := range int64(3) {
			sendNoRoomTestBatch(q, batch)
			require.Equal(t, round+1, hookCount.Load())
			time.Sleep(sendNoRoomLimit + time.Millisecond)
			synctest.Wait()
			require.Empty(t, done, "round %d", round)
			wantWrites = append(wantWrites, batch, first)
		}
		q.Close()
		require.NoError(t, <-done)
		require.Equal(t, wantWrites, conn.writes)
		require.Equal(t, int64(3), hookCount.Load())
		require.Equal(t, uint64(3), SendNoRoomCount()-startCount)
	})
}

// A queue that is full for a single packet too ends the connection at the limit,
// with the refused batch's error.
func TestUrnetworkSendQueueEndsAtTheLimitAfterARefusedBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &noRoomTestSendConn{}
		conn.full.Store(true)
		q, send, done := runNoRoomTestSendQueue(conn)
		started := time.Now()
		startCount := SendNoRoomCount()
		batch, first := noRoomTestBatch()
		sendNoRoomTestBatch(q, batch)
		time.Sleep(3 * time.Second)
		send("second")
		time.Sleep(sendNoRoomLimit - 3*time.Second - time.Millisecond)
		synctest.Wait()
		require.Empty(t, done)
		err := <-done
		require.Equal(t, sendNoRoomLimit, time.Since(started))
		require.Same(t, conn.errs[0], err)
		require.Equal(t, []string{batch, "second", first}, conn.writes)
		require.Equal(t, uint64(3), SendNoRoomCount()-startCount)
	})
}
