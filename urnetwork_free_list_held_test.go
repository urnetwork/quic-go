package quic

// urnetwork: what FreeListHeld reports is the heap the free lists retain
// (urnetwork_free_list_scale.go).

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/ackhandler"
	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"

	"github.com/stretchr/testify/require"
)

const freeListHeldTestChildEnv = "URNETWORK_QUIC_FREE_LIST_HELD_TEST_CHILD"

// Runs the calling test alone in a fresh process of the test binary, whose
// live heap is the test's own, unless it already runs in one; reports whether
// it did, and the caller returns.
func freeListHeldTestInFreshProcess(t *testing.T) bool {
	t.Helper()
	if os.Getenv(freeListHeldTestChildEnv) != "" {
		return false
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, executable, "-test.run=^"+t.Name()+"$", "-test.v", "-test.count=1")
	command.Env = append(os.Environ(), freeListHeldTestChildEnv+"=1")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, output)
	}
	t.Logf("%s", output)
	return true
}

// Sends count packets of frameCount control frames and streamFrameCount
// STREAM frames through a sent packet handler, and acknowledges each, which
// gives the packets back.
func sendAndAcknowledgeFreeListHeldTestPackets(t *testing.T, count int, frameCount int, streamFrameCount int) {
	t.Helper()
	handler := ackhandler.NewSentPacketHandler(0, 1200, utils.NewRTTStats(), &utils.ConnectionStats{}, true, false, nil,
		protocol.PerspectiveClient, nil, utils.DefaultLogger)
	frames := make([]ackhandler.Frame, frameCount)
	for i := range frames {
		frames[i] = ackhandler.Frame{Frame: &wire.PingFrame{}, Handler: emptyHandler{}}
	}
	streamFrames := make([]ackhandler.StreamFrame, streamFrameCount)
	for i := range streamFrames {
		streamFrames[i] = ackhandler.StreamFrame{Frame: &wire.StreamFrame{}, Handler: emptyHandler{}}
	}
	now := monotime.Now()
	packetNumbers := make([]protocol.PacketNumber, count)
	for i := range packetNumbers {
		packetNumbers[i] = handler.PopPacketNumber(protocol.Encryption1RTT)
		handler.SentPacket(now, packetNumbers[i], protocol.InvalidPacketNumber, streamFrames, frames,
			protocol.Encryption1RTT, protocol.ECNNon, 1200, false, false)
	}
	for _, packetNumber := range packetNumbers {
		_, err := handler.ReceivedAck(
			&wire.AckFrame{AckRanges: []wire.AckRange{{Smallest: packetNumber, Largest: packetNumber}}},
			protocol.Encryption1RTT, now.Add(10*time.Millisecond))
		require.NoError(t, err)
	}
}

// Each list, filled to its count with items as a connection leaves them,
// reports the heap it retains. The lists reported the bytes an item asks for,
// not the allocator's size class for them, and a sent packet as it is made,
// not with the frame slices it grew.
func TestUrnetworkFreeListHeldIsTheHeapTheListsRetain(t *testing.T) {
	if freeListHeldTestInFreshProcess(t) {
		return
	}
	// a thread the runtime starts takes 5 KiB of the heap: one P needs no more
	// of them while a list is measured
	runtime.GOMAXPROCS(1)
	liveHeap := func() int64 {
		// a sync.Pool keeps its items for one more collection
		for range 3 {
			runtime.GC()
		}
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	// items in use at once, then all given back
	cycle := func(count int, get func() (put func())) {
		puts := make([]func(), count)
		for i := range puts {
			puts[i] = get()
		}
		for _, put := range puts {
			put()
		}
	}
	lists := []struct {
		name string
		fill func(count int)
		// what an item may retain beyond what its list reports
		itemSlackByteCount int64
	}{
		{name: "packet buffers", fill: func(count int) {
			cycle(count, func() func() { return getPacketBuffer().Release })
		}},
		{name: "large packet buffers", fill: func(count int) {
			cycle(count, func() func() { return getLargePacketBuffer().Release })
		}},
		{name: "STREAM frames", fill: func(count int) {
			// as a received frame goes back
			cycle(count, func() func() { return wire.GetStreamFrame().PutBackFunc() })
		}},
		{name: "DATAGRAM buffers", fill: func(count int) {
			cycle(count, func() func() {
				buffer := getDatagramBuffer(100)
				return func() { putDatagramBuffer(buffer) }
			})
		}},
		{name: "DATAGRAM frames", fill: func(count int) {
			cycle(count, func() func() {
				frame := getDatagramFrame(nil)
				return func() { putDatagramFrame(frame) }
			})
		}},
		{name: "MAX_DATA frames", fill: func(count int) {
			cycle(count, func() func() {
				frame := wire.GetMaxDataFrame(1)
				return func() { wire.PutWindowUpdateFrame(frame) }
			})
		}},
		{name: "MAX_STREAM_DATA frames", fill: func(count int) {
			cycle(count, func() func() {
				frame := wire.GetMaxStreamDataFrame(1, 1)
				return func() { wire.PutWindowUpdateFrame(frame) }
			})
		}},
		// a packet's slices as they are made, then grown to more frames than
		// they were made for, and then to classes that whole frames don't
		// fill, past 512 bytes, where an object with pointers has an 8-byte
		// header too: each slice is less than a frame and a header short
		{name: "sent packets", fill: func(count int) {
			sendAndAcknowledgeFreeListHeldTestPackets(t, count, 2, 2)
		}},
		{name: "sent packets", fill: func(count int) {
			sendAndAcknowledgeFreeListHeldTestPackets(t, count, 7, 11)
		}},
		{name: "sent packets", fill: func(count int) {
			sendAndAcknowledgeFreeListHeldTestPackets(t, count, 25, 60)
		}, itemSlackByteCount: int64(unsafe.Sizeof(ackhandler.Frame{}) + unsafe.Sizeof(ackhandler.StreamFrame{}) + 2*8)},
	}
	// read once all are taken, as a log line allocates
	measures := make([]struct{ retained, reported, slack int64 }, len(lists))
	liveHeap()
	for i, c := range lists {
		maxCount := 0
		for _, stat := range FreeListStats() {
			if stat.Name == c.name {
				maxCount = stat.MaxCount
			}
		}
		require.NotZero(t, maxCount, c.name)

		_, reportedBefore := FreeListHeld()
		heapBefore := liveHeap()
		c.fill(maxCount)
		measures[i].retained = liveHeap() - heapBefore
		measures[i].slack = int64(maxCount) * c.itemSlackByteCount
		_, reportedAfter := FreeListHeld()
		measures[i].reported = reportedAfter - reportedBefore
	}
	for i, c := range lists {
		retained, reported := measures[i].retained, measures[i].reported
		t.Logf("%s: retained %d bytes more, reported %d", c.name, retained, reported)
		// one packet buffer's size class, 1,536 bytes, for what else the process
		// allocates, over the whole list
		if difference := retained - reported; difference < -1536 || 1536+measures[i].slack < difference {
			t.Errorf("%s: the list retains %d bytes more than before it was filled, and reports %d more", c.name, retained, reported)
		}
	}
}
