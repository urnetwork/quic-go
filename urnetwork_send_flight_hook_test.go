package quic

// urnetwork: the send flight hook (URNETWORK.md, "A send flight hook"), over
// connections on a simulated network in a synctest bubble, and its calls'
// allocations.

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/ackhandler"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
	"github.com/urnetwork/quic-go/v2026/qlog"
	"github.com/urnetwork/quic-go/v2026/qlogwriter"
	"github.com/urnetwork/quic-go/v2026/testutils/simnet"

	"github.com/stretchr/testify/require"
)

// One call of a hook, or the qlog event it mirrors, written the same way for
// both.
type sendFlightHookTestEntry struct {
	hook bool
	call string
}

// What a connection's hook and its qlog trace heard, in the order they heard
// it. The trace keeps only the events the hook mirrors.
type sendFlightHookTestLog struct {
	stateLock sync.Mutex
	entries   []sendFlightHookTestEntry
}

func (self *sendFlightHookTestLog) add(hook bool, call string) {
	self.stateLock.Lock()
	defer self.stateLock.Unlock()
	self.entries = append(self.entries, sendFlightHookTestEntry{hook: hook, call: call})
}

func (self *sendFlightHookTestLog) snapshot() []sendFlightHookTestEntry {
	self.stateLock.Lock()
	defer self.stateLock.Unlock()
	return append([]sendFlightHookTestEntry{}, self.entries...)
}

// The hook's calls, by their text.
func (self *sendFlightHookTestLog) hookCalls() []string {
	var calls []string
	for _, entry := range self.snapshot() {
		if entry.hook {
			calls = append(calls, entry.call)
		}
	}
	return calls
}

func sendFlightHookTestFrames(frames []SendFlightFrame) string {
	var b strings.Builder
	for _, frame := range frames {
		switch frame.Type {
		case SendFlightAckFrame:
			b.WriteString(" ack")
			for _, r := range frame.AckRanges {
				fmt.Fprintf(&b, "[%d-%d]", r.Smallest, r.Largest)
			}
		case SendFlightConnectionCloseFrame:
			b.WriteString(" close")
		case SendFlightPingFrame:
			b.WriteString(" ping")
		case SendFlightStreamFrame:
			fmt.Fprintf(&b, " stream(%d,%d,%d,%t)", frame.StreamID, frame.Offset, frame.Length, frame.Fin)
		case SendFlightDatagramFrame:
			fmt.Fprintf(&b, " datagram(%d)", frame.Length)
		case SendFlightResetStreamFrame:
			fmt.Fprintf(&b, " reset(%d,%d)", frame.StreamID, frame.ReliableSize)
		case SendFlightStopSendingFrame:
			fmt.Fprintf(&b, " stop(%d)", frame.StreamID)
		default:
			b.WriteString(" other")
		}
	}
	return b.String()
}

// A hook that writes its calls to a log.
type sendFlightHookTestHook struct {
	log *sendFlightHookTestLog
}

var _ SendFlightHook = (*sendFlightHookTestHook)(nil)

func (self *sendFlightHookTestHook) SentPacket(packet *SendFlightPacket) {
	self.log.add(true, fmt.Sprintf("sent %d %d%s", packet.PacketNumber, packet.Length, sendFlightHookTestFrames(packet.Frames)))
}

func (self *sendFlightHookTestHook) ReceivedPacket(packet *SendFlightPacket) {
	self.log.add(true, fmt.Sprintf("received %d %d%s", packet.PacketNumber, packet.Length, sendFlightHookTestFrames(packet.Frames)))
}

func (self *sendFlightHookTestHook) LostPacket(packetNumber int64) {
	self.log.add(true, fmt.Sprintf("lost %d", packetNumber))
}

func (self *sendFlightHookTestHook) MovedPacket(packetNumber int64) {
	self.log.add(true, fmt.Sprintf("moved %d", packetNumber))
}

func (self *sendFlightHookTestHook) MTUUpdated(mtu int) {
	self.log.add(true, fmt.Sprintf("mtu %d", mtu))
}

func (self *sendFlightHookTestHook) Closed() {
	self.log.add(true, "closed")
}

// A qlog trace that writes the events the hook mirrors to a log, as the hook
// writes its calls.
type sendFlightHookTestTrace struct {
	log *sendFlightHookTestLog
}

// qlogwriter.Trace
func (self *sendFlightHookTestTrace) AddProducer() qlogwriter.Recorder {
	return self
}

// qlogwriter.Trace
func (self *sendFlightHookTestTrace) SupportsSchemas(schema string) bool {
	return schema == qlog.EventSchema
}

// qlogwriter.Recorder
func (self *sendFlightHookTestTrace) Close() error {
	return nil
}

// The kinds of a qlog packet's frames, as the hook names them. A received
// packet's are its ACK and STOP_SENDING frames only.
func sendFlightHookTestQlogFrames(frames []qlog.Frame, received bool) []SendFlightFrame {
	var hookFrames []SendFlightFrame
	for _, frame := range frames {
		switch f := frame.Frame.(type) {
		case *qlog.AckFrame:
			hookFrame := SendFlightFrame{Type: SendFlightAckFrame}
			if received {
				for _, r := range f.AckRanges {
					hookFrame.AckRanges = append(hookFrame.AckRanges, SendFlightAckRange{Smallest: int64(r.Smallest), Largest: int64(r.Largest)})
				}
			}
			hookFrames = append(hookFrames, hookFrame)
		case *qlog.StopSendingFrame:
			hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightStopSendingFrame, StreamID: f.StreamID})
		case *qlog.ConnectionCloseFrame:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightConnectionCloseFrame})
			}
		case *qlog.PingFrame:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightPingFrame})
			}
		case *qlog.StreamFrame:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightStreamFrame, StreamID: f.StreamID, Offset: f.Offset, Length: f.Length, Fin: f.Fin})
			}
		case *qlog.DatagramFrame:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightDatagramFrame, Length: f.Length})
			}
		case *qlog.ResetStreamFrame:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightResetStreamFrame, StreamID: f.StreamID, ReliableSize: int64(f.ReliableSize)})
			}
		default:
			if !received {
				hookFrames = append(hookFrames, SendFlightFrame{Type: SendFlightOtherFrame})
			}
		}
	}
	return hookFrames
}

// qlogwriter.Recorder
func (self *sendFlightHookTestTrace) RecordEvent(event qlogwriter.Event) {
	switch e := event.(type) {
	case qlog.PacketSent:
		if e.Header.PacketType == qlog.PacketType1RTT {
			self.log.add(false, fmt.Sprintf("sent %d %d%s", e.Header.PacketNumber, e.Raw.Length, sendFlightHookTestFrames(sendFlightHookTestQlogFrames(e.Frames, false))))
		}
	case qlog.PacketReceived:
		if e.Header.PacketType == qlog.PacketType1RTT {
			self.log.add(false, fmt.Sprintf("received %d %d%s", e.Header.PacketNumber, e.Raw.Length, sendFlightHookTestFrames(sendFlightHookTestQlogFrames(e.Frames, true))))
		}
	case qlog.PacketLost:
		if e.Header.PacketType == qlog.PacketType1RTT {
			self.log.add(false, fmt.Sprintf("lost %d", e.Header.PacketNumber))
		}
	case qlog.MTUUpdated:
		self.log.add(false, fmt.Sprintf("mtu %d", e.Value))
	case qlog.ConnectionClosed:
		self.log.add(false, "closed")
	}
}

// Requires that each event the trace kept is followed at once by the hook's
// call for it, and every hook call follows its event, but for the packets
// moved, which qlog doesn't record: the hook heard what qlog recorded, at the
// same points.
func requireSendFlightHookMirrorsQlog(t *testing.T, name string, log *sendFlightHookTestLog) {
	t.Helper()
	entries := slices.DeleteFunc(log.snapshot(), func(entry sendFlightHookTestEntry) bool {
		return entry.hook && strings.HasPrefix(entry.call, "moved ")
	})
	require.NotEmpty(t, entries, name)
	require.Zero(t, len(entries)%2, "%s: %d entries", name, len(entries))
	for i := 0; i < len(entries); i += 2 {
		require.False(t, entries[i].hook, "%s: hook call %d without its qlog event: %s", name, i, entries[i].call)
		require.True(t, entries[i+1].hook, "%s: qlog event %d without its hook call: %s", name, i+1, entries[i+1].call)
		require.Equal(t, entries[i].call, entries[i+1].call, "%s: entry %d", name, i)
	}
}

// Whether a call of calls has the prefix and holds every one of the parts.
func sendFlightHookTestHas(calls []string, prefix string, parts ...string) bool {
	for _, call := range calls {
		if !strings.HasPrefix(call, prefix) {
			continue
		}
		found := true
		for _, part := range parts {
			if !strings.Contains(call, part) {
				found = false
				break
			}
		}
		if found {
			return true
		}
	}
	return false
}

// Drops the client's packets as the test's phase says: in the loss phase the
// first two that carry data, in the blackhole phase all of them.
type sendFlightHookTestRouter struct {
	simnet.PerfectRouter
	client    net.Addr
	phase     atomic.Int32
	lossDrops atomic.Int32
}

const (
	sendFlightHookTestPhaseNone = iota
	sendFlightHookTestPhaseLoss
	sendFlightHookTestPhaseBlackhole
)

func (self *sendFlightHookTestRouter) SendPacket(p simnet.Packet) error {
	if p.From.String() == self.client.String() {
		switch self.phase.Load() {
		case sendFlightHookTestPhaseLoss:
			if 1000 < len(p.Data) && self.lossDrops.Add(1) <= 2 {
				return nil
			}
		case sendFlightHookTestPhaseBlackhole:
			return nil
		}
	}
	return self.PerfectRouter.SendPacket(p)
}

// Over a simulated network whose router drops data packets and then blackholes
// the client, so the client's packets are lost, retransmitted and probed for:
// each connection's hook hears every event of the kinds it mirrors that the
// connection's qlog trace records, the same, right after it, for STREAM,
// DATAGRAM, RESET_STREAM and STOP_SENDING frames, ACKs, losses and the close;
// and the packets the probe timeouts moved.
func TestUrnetworkSendFlightHookHearsWhatQlogRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clientLog := &sendFlightHookTestLog{}
		serverLog := &sendFlightHookTestLog{}
		config := func(log *sendFlightHookTestLog) *Config {
			return &Config{
				EnableDatagrams: true,
				MaxIdleTimeout:  time.Minute,
				Tracer: func(context.Context, bool, ConnectionID) qlogwriter.Trace {
					return &sendFlightHookTestTrace{log: log}
				},
				SendFlightHook: func(context.Context, bool, ConnectionID) SendFlightHook {
					return &sendFlightHookTestHook{log: log}
				},
			}
		}

		clientAddr := &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 9001}
		router := &sendFlightHookTestRouter{client: clientAddr}
		network := &simnet.Simnet{Router: router}
		linkSettings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
		clientPacketConn := network.NewEndpoint(clientAddr, linkSettings)
		serverPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.2"), Port: 9002}, linkSettings)
		require.NoError(t, network.Start())
		defer func() {
			require.NoError(t, clientPacketConn.Close())
			require.NoError(t, serverPacketConn.Close())
			require.NoError(t, network.Close())
		}()

		serverTls, clientTls := handshakeTraceTestTls(t)
		ln, err := Listen(serverPacketConn, serverTls, config(serverLog))
		require.NoError(t, err)
		defer ln.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		clientConn, err := Dial(ctx, clientPacketConn, serverPacketConn.LocalAddr(), clientTls, config(clientLog))
		require.NoError(t, err)
		serverConn, err := ln.Accept(ctx)
		require.NoError(t, err)

		// the server reads each stream whole, and stops one marked 's'
		streamRead := make(chan int64, 8)
		go func() {
			for {
				stream, err := serverConn.AcceptStream(ctx)
				if err != nil {
					return
				}
				go func() {
					marker := make([]byte, 1)
					if _, err := io.ReadFull(stream, marker); err != nil {
						return
					}
					if marker[0] == 's' {
						stream.CancelRead(2)
						return
					}
					// a stream the client reset is no stream read whole
					if n, err := io.Copy(io.Discard, stream); err == nil {
						streamRead <- n + 1
					}
				}()
			}
		}()
		go func() {
			for {
				if _, err := serverConn.ReceiveDatagram(ctx); err != nil {
					return
				}
			}
		}()
		write := func(marker byte, byteCount int) *Stream {
			stream, err := clientConn.OpenStreamSync(ctx)
			require.NoError(t, err)
			data := make([]byte, byteCount)
			data[0] = marker
			_, err = stream.Write(data)
			require.NoError(t, err)
			return stream
		}
		readWhole := func(byteCount int) {
			select {
			case n := <-streamRead:
				require.EqualValues(t, byteCount, n)
			case <-ctx.Done():
				t.Fatal("the server did not read the stream")
			}
		}

		// two data packets lost, found lost by the later ones' ACKs, and
		// retransmitted; DATAGRAMs beside them
		router.phase.Store(sendFlightHookTestPhaseLoss)
		stream := write('d', 20*1024)
		for range 5 {
			require.NoError(t, clientConn.SendDatagram(make([]byte, 500)))
		}
		require.NoError(t, stream.Close())
		readWhole(20 * 1024)
		router.phase.Store(sendFlightHookTestPhaseNone)

		// a stream the client resets, and one the server stops
		stream = write('r', 3*1024)
		stream.CancelWrite(1)
		stream = write('s', 2*1024)
		select {
		case <-stream.Context().Done():
		case <-ctx.Done():
			t.Fatal("the server's STOP_SENDING did not arrive")
		}

		// the client's packets blackholed while it sends: its probe timeouts
		// fire and their probes are lost, until the path comes back
		router.phase.Store(sendFlightHookTestPhaseBlackhole)
		stream = write('b', 4*1024)
		require.NoError(t, stream.Close())
		time.Sleep(2 * time.Second)
		router.phase.Store(sendFlightHookTestPhaseNone)
		readWhole(4 * 1024)

		require.NoError(t, clientConn.CloseWithError(0, ""))
		select {
		case <-serverConn.Context().Done():
		case <-ctx.Done():
			t.Fatal("the server did not see the close")
		}
		synctest.Wait()

		requireSendFlightHookMirrorsQlog(t, "client", clientLog)
		requireSendFlightHookMirrorsQlog(t, "server", serverLog)
		calls := clientLog.hookCalls()
		for _, want := range []struct {
			prefix string
			parts  []string
		}{
			{"sent", []string{" stream("}},
			{"sent", []string{" datagram(500)"}},
			{"sent", []string{" reset("}},
			{"sent", []string{" ack"}},
			{"received", []string{" ack["}},
			{"received", []string{" stop("}},
			{"lost", nil},
			{"moved", nil},
			{"closed", nil},
		} {
			require.True(t, sendFlightHookTestHas(calls, want.prefix, want.parts...), "the client's hook never heard %q with %q", want.prefix, want.parts)
		}
		require.True(t, sendFlightHookTestHas(serverLog.hookCalls(), "sent", " stop("))
	})
}

// A hook that stalls the connection's run loop once, as a process that gets no
// CPU does, at the next packet the connection receives.
type sendFlightHookTestStallHook struct {
	sendFlightHookTestHook
	stall atomic.Int64
}

func (self *sendFlightHookTestStallHook) ReceivedPacket(packet *SendFlightPacket) {
	self.sendFlightHookTestHook.ReceivedPacket(packet)
	time.Sleep(time.Duration(self.stall.Swap(0)))
}

// A client whose only outstanding packet is a DATAGRAM receives a packet and
// stalls until both the ACK it owes and its probe timeout are due. The probe
// timeout takes the DATAGRAM's packet, whose frame is dropped, and its first
// probe holds only the ACK: the hook hears which packet was moved, before the
// probe.
func TestUrnetworkSendFlightHookHearsWhatAnAckOnlyProbeMoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clientLog := &sendFlightHookTestLog{}
		clientHook := &sendFlightHookTestStallHook{sendFlightHookTestHook: sendFlightHookTestHook{log: clientLog}}
		clientAddr := &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 9001}
		router := &sendFlightHookTestRouter{client: clientAddr}
		network := &simnet.Simnet{Router: router}
		linkSettings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
		clientPacketConn := network.NewEndpoint(clientAddr, linkSettings)
		serverPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.2"), Port: 9002}, linkSettings)
		require.NoError(t, network.Start())
		defer func() {
			require.NoError(t, clientPacketConn.Close())
			require.NoError(t, serverPacketConn.Close())
			require.NoError(t, network.Close())
		}()

		serverTls, clientTls := handshakeTraceTestTls(t)
		ln, err := Listen(serverPacketConn, serverTls, &Config{EnableDatagrams: true, MaxIdleTimeout: time.Minute, DisablePathMTUDiscovery: true})
		require.NoError(t, err)
		defer ln.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		clientConn, err := Dial(ctx, clientPacketConn, serverPacketConn.LocalAddr(), clientTls, &Config{
			EnableDatagrams:         true,
			MaxIdleTimeout:          time.Minute,
			DisablePathMTUDiscovery: true,
			SendFlightHook: func(context.Context, bool, ConnectionID) SendFlightHook {
				return clientHook
			},
		})
		require.NoError(t, err)
		serverConn, err := ln.Accept(ctx)
		require.NoError(t, err)
		// the handshake's packets are acknowledged
		time.Sleep(time.Second)
		synctest.Wait()
		before := len(clientLog.hookCalls())

		defer func() {
			router.phase.Store(sendFlightHookTestPhaseNone)
			clientConn.CloseWithError(0, "")
			<-serverConn.Context().Done()
		}()

		router.phase.Store(sendFlightHookTestPhaseBlackhole)
		require.NoError(t, clientConn.SendDatagram(make([]byte, 500)))
		synctest.Wait()
		clientHook.stall.Store(int64(500 * time.Millisecond))
		require.NoError(t, serverConn.SendDatagram(make([]byte, 100)))
		time.Sleep(time.Second)
		synctest.Wait()

		calls := clientLog.hookCalls()[before:]
		sent := slices.IndexFunc(calls, func(call string) bool { return strings.HasSuffix(call, " datagram(500)") })
		require.NotEqual(t, -1, sent, "%v", calls)
		var datagramPn, datagramLength int
		_, err = fmt.Sscanf(calls[sent], "sent %d %d", &datagramPn, &datagramLength)
		require.NoError(t, err)
		moved := slices.Index(calls, fmt.Sprintf("moved %d", datagramPn))
		require.Greater(t, moved, sent, "%v", calls)
		require.Less(t, moved+1, len(calls), "%v", calls)
		require.True(t, strings.HasPrefix(calls[moved+1], "sent ") && strings.HasSuffix(calls[moved+1], " ack"), "the probe after the move was not an ACK alone: %v", calls)
	})
}

// A trace of the handshake only drops its recorders as the handshake
// completes; the hook doesn't, and hears the established connection, its
// close included.
func TestUrnetworkSendFlightHookOutlivesAHandshakeOnlyTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &sendFlightHookTestLog{}
		trace := &handshakeTraceTestHandshakeOnlyTrace{handshakeTraceTestTrace: &handshakeTraceTestTrace{}, handshakeOnly: true}
		network := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
		linkSettings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
		clientPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 9001}, linkSettings)
		serverPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.2"), Port: 9002}, linkSettings)
		require.NoError(t, network.Start())
		defer func() {
			require.NoError(t, clientPacketConn.Close())
			require.NoError(t, serverPacketConn.Close())
			require.NoError(t, network.Close())
		}()

		serverTls, clientTls := handshakeTraceTestTls(t)
		ln, err := Listen(serverPacketConn, serverTls, &Config{MaxIdleTimeout: time.Minute})
		require.NoError(t, err)
		defer ln.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		clientConn, err := Dial(ctx, clientPacketConn, serverPacketConn.LocalAddr(), clientTls, &Config{
			MaxIdleTimeout: time.Minute,
			Tracer: func(context.Context, bool, ConnectionID) qlogwriter.Trace {
				return trace
			},
			SendFlightHook: func(context.Context, bool, ConnectionID) SendFlightHook {
				return &sendFlightHookTestHook{log: log}
			},
		})
		require.NoError(t, err)
		serverConn, err := ln.Accept(ctx)
		require.NoError(t, err)
		synctest.Wait()
		_, closeCount, _ := trace.snapshot()
		require.Equal(t, 1, closeCount, "the handshake-only trace did not close as the handshake completed")
		before := len(log.hookCalls())

		stream, err := clientConn.OpenStreamSync(ctx)
		require.NoError(t, err)
		_, err = stream.Write(make([]byte, 10*1024))
		require.NoError(t, err)
		require.NoError(t, stream.Close())
		serverStream, err := serverConn.AcceptStream(ctx)
		require.NoError(t, err)
		n, err := io.Copy(io.Discard, serverStream)
		require.NoError(t, err)
		require.EqualValues(t, 10*1024, n)
		// the server's ACKs reach the client
		time.Sleep(time.Second)
		require.NoError(t, clientConn.CloseWithError(0, ""))
		select {
		case <-serverConn.Context().Done():
		case <-ctx.Done():
			t.Fatal("the server did not see the close")
		}
		synctest.Wait()

		_, _, eventsAfterClose := trace.snapshot()
		require.Zero(t, eventsAfterClose, "the handshake-only trace recorded the established connection")
		calls := log.hookCalls()[before:]
		require.True(t, sendFlightHookTestHas(calls, "sent", " stream("), "the hook heard no STREAM frame sent after the handshake")
		require.True(t, sendFlightHookTestHas(calls, "received", " ack["), "the hook heard no ACK after the handshake")
		require.Contains(t, calls, "closed")
	})
}

// The hook factory is called once a connection, with the arguments its
// Tracer gets; the connection returns the hook it made. Without a factory,
// or with one that makes none, a connection has no hook and works.
func TestUrnetworkSendFlightHookIsPerConnection(t *testing.T) {
	require.NotNil(t, populateConfig(&Config{SendFlightHook: func(context.Context, bool, ConnectionID) SendFlightHook { return nil }}).SendFlightHook)
	synctest.Test(t, func(t *testing.T) {
		type call struct {
			isClient bool
			connId   ConnectionID
			hook     SendFlightHook
		}
		var stateLock sync.Mutex
		tracerCalls := map[bool]ConnectionID{}
		hookCalls := []call{}
		config := func(makeHook bool) *Config {
			return &Config{
				MaxIdleTimeout: time.Minute,
				Tracer: func(_ context.Context, isClient bool, connId ConnectionID) qlogwriter.Trace {
					stateLock.Lock()
					defer stateLock.Unlock()
					tracerCalls[isClient] = connId
					return nil
				},
				SendFlightHook: func(_ context.Context, isClient bool, connId ConnectionID) SendFlightHook {
					stateLock.Lock()
					defer stateLock.Unlock()
					if !makeHook {
						hookCalls = append(hookCalls, call{isClient: isClient, connId: connId})
						return nil
					}
					hook := &sendFlightHookTestHook{log: &sendFlightHookTestLog{}}
					hookCalls = append(hookCalls, call{isClient: isClient, connId: connId, hook: hook})
					return hook
				},
			}
		}
		network := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
		linkSettings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
		clientPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 9001}, linkSettings)
		serverPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.2"), Port: 9002}, linkSettings)
		require.NoError(t, network.Start())
		defer func() {
			require.NoError(t, clientPacketConn.Close())
			require.NoError(t, serverPacketConn.Close())
			require.NoError(t, network.Close())
		}()
		serverTls, clientTls := handshakeTraceTestTls(t)
		ln, err := Listen(serverPacketConn, serverTls, config(false))
		require.NoError(t, err)
		defer ln.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		clientConn, err := Dial(ctx, clientPacketConn, serverPacketConn.LocalAddr(), clientTls, config(true))
		require.NoError(t, err)
		serverConn, err := ln.Accept(ctx)
		require.NoError(t, err)
		// a stream each way works without a server hook
		stream, err := clientConn.OpenStreamSync(ctx)
		require.NoError(t, err)
		_, err = stream.Write([]byte("hook"))
		require.NoError(t, err)
		require.NoError(t, stream.Close())
		serverStream, err := serverConn.AcceptStream(ctx)
		require.NoError(t, err)
		data, err := io.ReadAll(serverStream)
		require.NoError(t, err)
		require.Equal(t, "hook", string(data))

		stateLock.Lock()
		defer stateLock.Unlock()
		require.Len(t, hookCalls, 2)
		for _, c := range hookCalls {
			require.Equal(t, tracerCalls[c.isClient], c.connId, "the hook factory got another connection ID than the tracer")
		}
		require.True(t, hookCalls[0].isClient)
		require.Same(t, hookCalls[0].hook, clientConn.SendFlightHook())
		require.False(t, hookCalls[1].isClient)
		require.Nil(t, serverConn.SendFlightHook())
		require.NoError(t, clientConn.CloseWithError(0, ""))
		select {
		case <-serverConn.Context().Done():
		case <-ctx.Done():
			t.Fatal("the server did not see the close")
		}
		synctest.Wait()
	})
}

// A hook that does nothing.
type sendFlightHookTestNoop struct{}

func (sendFlightHookTestNoop) SentPacket(*SendFlightPacket)     {}
func (sendFlightHookTestNoop) ReceivedPacket(*SendFlightPacket) {}
func (sendFlightHookTestNoop) LostPacket(int64)                 {}
func (sendFlightHookTestNoop) MovedPacket(int64)                {}
func (sendFlightHookTestNoop) MTUUpdated(int)                   {}
func (sendFlightHookTestNoop) Closed()                          {}

// Telling the hook of a sent packet, and collecting and telling it of a
// received one, allocates nothing once the connection's scratch has grown.
func TestUrnetworkSendFlightHookCallsAllocateNothing(t *testing.T) {
	c := &Conn{}
	c.sendFlightHook = sendFlightHookTestNoop{}
	sent := shortHeaderPacket{
		PacketNumber: 7,
		Ack:          &wire.AckFrame{AckRanges: []wire.AckRange{{Smallest: 1, Largest: 3}}},
		Frames: []ackhandler.Frame{
			{Frame: &wire.DatagramFrame{Data: make([]byte, 500)}},
			{Frame: &wire.ResetStreamFrame{StreamID: 4}},
			{Frame: &wire.MaxDataFrame{MaximumData: 1 << 20}},
			{Frame: &wire.PingFrame{}},
		},
		StreamFrames: []ackhandler.StreamFrame{
			{Frame: &wire.StreamFrame{StreamID: 0, Offset: 1200, Data: make([]byte, 1000), Fin: true}},
		},
	}
	ack := &wire.AckFrame{AckRanges: []wire.AckRange{{Smallest: 9, Largest: 12}, {Smallest: 2, Largest: 7}}}
	stop := &wire.StopSendingFrame{StreamID: 8}
	ping := &wire.PingFrame{}
	require.True(t, c.sendFlightReceiving(protocol.Encryption1RTT))
	exchange := func() {
		c.sendFlightSent(sent, 1252)
		c.sendFlightReceivedHeader(5, 60)
		c.sendFlightReceivedFrame(ack)
		c.sendFlightReceivedFrame(ping)
		c.sendFlightReceivedFrame(stop)
		c.sendFlightReceivedFrame(ack)
		c.sendFlightReceivedPacket()
	}
	exchange()
	require.Zero(t, testing.AllocsPerRun(100, exchange))

	// what the hook heard is the packets' frames
	log := &sendFlightHookTestLog{}
	c.sendFlightHook = &sendFlightHookTestHook{log: log}
	exchange()
	require.Equal(t, []string{
		"sent 7 1252 ack datagram(500) reset(4,0) other ping stream(0,1200,1000,true)",
		"received 5 60 ack[9-12][2-7] stop(8) ack[9-12][2-7]",
	}, log.hookCalls())
	// a packet whose frames didn't parse is never heard, and the next one
	// holds its own frames only
	c.sendFlightReceivedHeader(6, 70)
	c.sendFlightReceivedFrame(stop)
	c.sendFlightReceivedHeader(7, 80)
	c.sendFlightReceivedFrame(ack)
	c.sendFlightReceivedPacket()
	require.Equal(t, "received 7 80 ack[9-12][2-7]", log.hookCalls()[2])
	require.False(t, c.sendFlightReceiving(protocol.EncryptionHandshake))
	require.False(t, (&Conn{}).sendFlightReceiving(protocol.Encryption1RTT))
}
