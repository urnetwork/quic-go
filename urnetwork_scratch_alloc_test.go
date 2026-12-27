package quic

// urnetwork: what an established connection allocates for each message it
// sends and receives (URNETWORK.md, "A message's scratch"). An established
// client and server on a simulated network in a synctest bubble exchange
// messages, a stream message each way or a DATAGRAM each way, with every
// allocation sampled (runtime.MemProfileRate 1); a test reads the bytes
// allocated under the functions it names over the messages, after warm-up
// messages that grew the connections' buffers and pools. Both endpoints run
// in the test's process, and both are counted.

import (
	"context"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/v2026/testutils/simnet"

	"github.com/stretchr/testify/require"
)

// The messages a measure warms up with, and the messages it counts.
const (
	scratchAllocTestWarmCount = 32
	scratchAllocTestCount     = 64
)

// A stream message: larger than a packet, so a Write waits for the packets to
// leave, as connect's carriers write their transfer frames.
const scratchAllocTestStreamMessageByteCount = 4096

// A DATAGRAM message.
const scratchAllocTestDatagramByteCount = 500

// The bytes allocated over the counted messages, by allocation stack.
type scratchAllocTestProfile struct {
	records []runtime.MemProfileRecord
}

// The runtime's own allocations a measure can't attribute to the code that
// calls into it: a sudog for a goroutine that blocks, when its P's cache and
// the central one are empty.
var scratchAllocTestRuntimeFuncs = []string{"runtime.acquireSudog"}

// The standard library packages whose frames an allocation is attributed past,
// to the code that called them.
var scratchAllocTestStdPrefixes = []string{"runtime.", "internal/", "time.", "sync."}

// The bytes allocated under any function named in funcs (a frame's function
// name containing it), but for the runtime's own
// (scratchAllocTestRuntimeFuncs), and a report of the stacks for a failure's
// message. With direct, only the stacks whose first frame past the standard
// library (scratchAllocTestStdPrefixes) is one of funcs count: what the
// function allocates itself, through the runtime, time or sync, and not what
// the functions it calls allocate.
func (self scratchAllocTestProfile) under(direct bool, funcs ...string) (int64, string) {
	var total int64
	var report []string
	for _, record := range self.records {
		frames := runtime.CallersFrames(record.Stack())
		var names []string
		matched := false
		runtimeOwn := false
		attributed := false
		for {
			frame, more := frames.Next()
			names = append(names, frame.Function)
			if slices.Contains(scratchAllocTestRuntimeFuncs, frame.Function) {
				runtimeOwn = true
			}
			std := slices.ContainsFunc(scratchAllocTestStdPrefixes, func(prefix string) bool {
				return strings.HasPrefix(frame.Function, prefix)
			})
			if !direct || !attributed && !std {
				for _, f := range funcs {
					if strings.Contains(frame.Function, f) {
						matched = true
					}
				}
			}
			if !std {
				attributed = true
			}
			if !more {
				break
			}
		}
		if !matched || runtimeOwn {
			continue
		}
		total += record.AllocBytes
		report = append(report, fmt.Sprintf("%d B: %s", record.AllocBytes, strings.Join(names[:min(len(names), 6)], " < ")))
	}
	sort.Strings(report)
	return total, strings.Join(report, "\n")
}

// Reads the process's allocation profile, published by a collection.
func readScratchAllocTestProfile() map[[32]uintptr]runtime.MemProfileRecord {
	runtime.GC()
	var records []runtime.MemProfileRecord
	n, _ := runtime.MemProfile(nil, true)
	for {
		records = make([]runtime.MemProfileRecord, n+64)
		var ok bool
		n, ok = runtime.MemProfile(records, true)
		if ok {
			records = records[:n]
			break
		}
	}
	stacks := map[[32]uintptr]runtime.MemProfileRecord{}
	for _, record := range records {
		stacks[record.Stack0] = record
	}
	return stacks
}

// The allocations of count calls of op, after warm calls of it.
func measureScratchAllocTest(warm int, count int, op func()) scratchAllocTestProfile {
	for range warm {
		op()
	}
	before := readScratchAllocTestProfile()
	for range count {
		op()
	}
	after := readScratchAllocTestProfile()
	var profile scratchAllocTestProfile
	for stack, record := range after {
		if previous, ok := before[stack]; ok {
			record.AllocBytes -= previous.AllocBytes
			record.AllocObjects -= previous.AllocObjects
		}
		if 0 < record.AllocBytes {
			profile.records = append(profile.records, record)
		}
	}
	slices.SortFunc(profile.records, func(a, b runtime.MemProfileRecord) int {
		return int(b.AllocBytes - a.AllocBytes)
	})
	return profile
}

// Samples every allocation for the test. Restored at cleanup.
func sampleEveryScratchAllocTestAllocation(t *testing.T) {
	previous := runtime.MemProfileRate
	runtime.MemProfileRate = 1
	t.Cleanup(func() {
		runtime.MemProfileRate = previous
	})
}

// An established client and server connection, with the server's side
// echoing what the client sends, on a simulated network in the test's
// synctest bubble. Closed at the end of the bubble's function by close.
type scratchAllocTestPair struct {
	client *Conn
	server *Conn
	close  func()
}

func newScratchAllocTestPair(t *testing.T, ctx context.Context) *scratchAllocTestPair {
	network := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
	linkSettings := simnet.NodeBiDiLinkSettings{Latency: 5 * time.Millisecond}
	clientPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 9001}, linkSettings)
	serverPacketConn := network.NewEndpoint(&net.UDPAddr{IP: net.ParseIP("192.0.2.2"), Port: 9002}, linkSettings)
	require.NoError(t, network.Start())

	config := &Config{
		MaxIdleTimeout:       time.Minute,
		KeepAlivePeriod:      5 * time.Second,
		EnableDatagrams:      true,
		HandshakeIdleTimeout: 10 * time.Second,
	}
	serverTls, clientTls := handshakeTraceTestTls(t)
	ln, err := Listen(serverPacketConn, serverTls, config)
	require.NoError(t, err)
	clientConn, err := Dial(ctx, clientPacketConn, serverPacketConn.LocalAddr(), clientTls, config)
	require.NoError(t, err)
	serverConn, err := ln.Accept(ctx)
	require.NoError(t, err)
	var closeOnce sync.Once
	return &scratchAllocTestPair{
		client: clientConn,
		server: serverConn,
		close: func() {
			closeOnce.Do(func() {
				clientConn.CloseWithError(0, "")
				serverConn.CloseWithError(0, "")
				ln.Close()
				clientPacketConn.Close()
				serverPacketConn.Close()
				network.Close()
			})
		},
	}
}

// A received DATAGRAM given back to the connection once read, when the
// connection takes it back.
func releaseScratchAllocTestDatagram(conn *Conn, datagram []byte) {
	if releaser, ok := any(conn).(interface{ ReleaseDatagram([]byte) }); ok {
		releaser.ReleaseDatagram(datagram)
	}
}

// Measures stream messages: the client writes one on its stream under a
// write deadline, the server reads it whole under a read deadline and writes
// it back, and the client reads it whole, as connect's carriers set a
// deadline for each read and write.
func measureScratchAllocTestStream(t *testing.T) scratchAllocTestProfile {
	sampleEveryScratchAllocTestAllocation(t)
	var profile scratchAllocTestProfile
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pair := newScratchAllocTestPair(t, ctx)
		defer pair.close()

		stream, err := pair.client.OpenStreamSync(ctx)
		require.NoError(t, err)
		echoed := make(chan error, 1)
		go func() {
			echoed <- func() error {
				serverStream, err := pair.server.AcceptStream(ctx)
				if err != nil {
					return err
				}
				message := make([]byte, scratchAllocTestStreamMessageByteCount)
				for {
					serverStream.SetReadDeadline(time.Now().Add(10 * time.Second))
					if _, err := io.ReadFull(serverStream, message); err != nil {
						return err
					}
					serverStream.SetWriteDeadline(time.Now().Add(10 * time.Second))
					if _, err := serverStream.Write(message); err != nil {
						return err
					}
				}
			}()
		}()

		message := make([]byte, scratchAllocTestStreamMessageByteCount)
		echo := make([]byte, scratchAllocTestStreamMessageByteCount)
		profile = measureScratchAllocTest(scratchAllocTestWarmCount, scratchAllocTestCount, func() {
			stream.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := stream.Write(message); err != nil {
				t.Fatal(err)
			}
			stream.SetReadDeadline(time.Now().Add(10 * time.Second))
			if _, err := io.ReadFull(stream, echo); err != nil {
				t.Fatal(err)
			}
		})
		cancel()
		pair.close()
		<-echoed
	})
	return profile
}

// Measures DATAGRAMs: the client sends one, the server receives it and sends
// it back, and the client receives it.
func measureScratchAllocTestDatagram(t *testing.T) scratchAllocTestProfile {
	sampleEveryScratchAllocTestAllocation(t)
	var profile scratchAllocTestProfile
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pair := newScratchAllocTestPair(t, ctx)
		defer pair.close()

		echoed := make(chan error, 1)
		go func() {
			echoed <- func() error {
				for {
					datagram, err := pair.server.ReceiveDatagram(ctx)
					if err != nil {
						return err
					}
					err = pair.server.SendDatagram(datagram)
					releaseScratchAllocTestDatagram(pair.server, datagram)
					if err != nil {
						return err
					}
				}
			}()
		}()

		message := make([]byte, scratchAllocTestDatagramByteCount)
		profile = measureScratchAllocTest(scratchAllocTestWarmCount, scratchAllocTestCount, func() {
			if err := pair.client.SendDatagram(message); err != nil {
				t.Fatal(err)
			}
			datagram, err := pair.client.ReceiveDatagram(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(datagram) != len(message) {
				t.Fatalf("received %d bytes, sent %d", len(datagram), len(message))
			}
			releaseScratchAllocTestDatagram(pair.client, datagram)
		})
		cancel()
		pair.close()
		<-echoed
	})
	return profile
}

// Fails unless the profile's bytes under funcs are zero.
func requireNoScratchAllocUnder(t *testing.T, what string, profile scratchAllocTestProfile, funcs ...string) {
	t.Helper()
	byteCount, report := profile.under(false, funcs...)
	if byteCount != 0 {
		t.Fatalf("%s: %d messages allocated %d bytes (%.0f a message) under %v:\n%s",
			what, scratchAllocTestCount, byteCount, float64(byteCount)/scratchAllocTestCount, funcs, report)
	}
}

// Fails unless the profile's bytes that funcs allocate themselves are zero.
func requireNoScratchAllocBy(t *testing.T, what string, profile scratchAllocTestProfile, funcs ...string) {
	t.Helper()
	byteCount, report := profile.under(true, funcs...)
	if byteCount != 0 {
		t.Fatalf("%s: %d messages allocated %d bytes (%.0f a message) in %v:\n%s",
			what, scratchAllocTestCount, byteCount, float64(byteCount)/scratchAllocTestCount, funcs, report)
	}
}

// The run loop's timers are armed for each message's deadlines without
// allocating (resetTimer, connLoopTimers). Upstream's arming allocated a timer
// for each new deadline, several a message.
func TestUrnetworkScratchAllocConnTimer(t *testing.T) {
	requireNoScratchAllocUnder(t, "stream", measureScratchAllocTestStream(t), "quic-go.(*Conn).resetTimer")
	requireNoScratchAllocUnder(t, "datagram", measureScratchAllocTestDatagram(t), "quic-go.(*Conn).resetTimer")
}

// A stream's Read, Peek and Write that wait under a deadline arm the stream's
// timer, kept for its later calls, and allocate nothing for it. Upstream made a
// timer for each call that waited, and deferred its stop in a closure.
func TestUrnetworkScratchAllocStreamDeadlineTimer(t *testing.T) {
	requireNoScratchAllocBy(t, "stream", measureScratchAllocTestStream(t),
		"quic-go.(*SendStream).write", "quic-go.(*ReceiveStream).readImpl", "quic-go.(*ReceiveStream).peekImpl")
}

// A received STREAM frame is queued for reading with its pooled frame's
// callback, made once for the frame, and allocates nothing. Upstream passed
// the frame's PutBack method value, a closure allocated for each frame.
func TestUrnetworkScratchAllocReceivedStreamFrame(t *testing.T) {
	requireNoScratchAllocBy(t, "stream", measureScratchAllocTestStream(t), "quic-go.(*ReceiveStream).handleStreamFrameImpl")
}

// The packet buffers, STREAM frames and sent packets a connection's messages
// cycle through are kept across collections (utils.FreeList): after one,
// nothing is allocated for them, by a pool or for new ones. A sync.Pool,
// which every collection empties, allocated its per-P array and its chain
// again, and new items, for the first messages after each.
func TestUrnetworkScratchAllocFreeLists(t *testing.T) {
	requireNoScratchAllocUnder(t, "stream", measureScratchAllocTestStream(t), "sync.(*Pool)")
	requireNoScratchAllocUnder(t, "datagram", measureScratchAllocTestDatagram(t), "sync.(*Pool)")
}

// A sent packet's frames are composed in the packer's slices, copied into the
// free packet's own as the packet is registered, and the sent packet history
// reuses its array: nothing is allocated for them. Upstream composed each
// packet's frames in new slices, which the packet then held, and the
// history's array shrank from its front and was grown again.
func TestUrnetworkScratchAllocSentPacketFrames(t *testing.T) {
	funcs := []string{
		"quic-go.(*framer).Append", "quic-go.(*framer).appendControlFrames",
		"quic-go.(*packetPacker).composeNextPacket", "quic-go.(*packetPacker).maybeGetAppDataPacket",
		"ackhandler.(*sentPacketHistory)", "ackhandler.(*sentPacketHandler).SentPacket",
	}
	requireNoScratchAllocBy(t, "stream", measureScratchAllocTestStream(t), funcs...)
	requireNoScratchAllocBy(t, "datagram", measureScratchAllocTestDatagram(t), funcs...)
}

// A DATAGRAM sent and received allocates nothing for its payload: SendDatagram
// copies it into a free frame's buffer, given back once the packet is
// acknowledged or lost, the parser hands the connection the payload where the
// packet holds it, and the received payload is copied into a free buffer,
// given back by ReleaseDatagram. Upstream copied the payload three times into
// new slices: to queue it, to parse it and to hand it on.
func TestUrnetworkScratchAllocDatagramPayloads(t *testing.T) {
	requireNoScratchAllocBy(t, "datagram", measureScratchAllocTestDatagram(t),
		"quic-go.(*Conn).SendDatagram", "wire.parseDatagramFrame", "wire.(*FrameParser).ParseDatagramFrame",
		"quic-go.(*datagramQueue).HandleDatagramFrame", "quic-go.(*datagramQueue).Receive")
}

// The window updates a connection and its streams send as data is read come
// free and go back once acknowledged, the ones received are parsed into the
// parser's own frames, and an MTU probe is packed in the packer's slice:
// nothing is allocated for them. Upstream made a new frame for each update
// sent and received, and a new slice for each probe.
func TestUrnetworkScratchAllocWindowUpdates(t *testing.T) {
	requireNoScratchAllocBy(t, "stream", measureScratchAllocTestStream(t),
		"quic-go.(*ReceiveStream).getControlFrame", "quic-go.(*Conn).sendPackets",
		"wire.parseMaxStreamDataFrame", "wire.parseMaxDataFrame", "wire.(*FrameParser).ParseLessCommonFrame",
		"quic-go.(*packetPacker).PackMTUProbePacket")
}
