package quic

// urnetwork: the packer composes an 0-RTT or 1-RTT packet's frames in slices
// of its own (packetPacker.appDataFrames), which keep nothing of a packet once
// the next one is composed (URNETWORK.md, "A message's scratch").

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/urnetwork/quic-go/v2026/internal/ackhandler"
	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/wire"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// Streams whose last frames left in one packet are unreachable once they are
// closed and acknowledged, while their connection lives on. The packer's
// slice kept the packet's STREAM frames, whose handlers are the streams, past
// its length, until a packet with as many frames or the connection's end.
func TestUrnetworkPackerKeepsNoClosedStream(t *testing.T) {
	const streamCount = 8
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pair := newScratchAllocTestPair(t, ctx)
		defer pair.close()
		// the handshake's packets, and their acknowledgements
		time.Sleep(time.Second)

		// the streams' frames wait for the framer, so one packet carries them
		streams := func() []weak.Pointer[SendStream] {
			pair.client.framer.controlFrameMutex.Lock()
			defer pair.client.framer.controlFrameMutex.Unlock()
			var streams []weak.Pointer[SendStream]
			for range streamCount {
				stream, err := pair.client.OpenUniStream()
				require.NoError(t, err)
				_, err = stream.Write([]byte("message"))
				require.NoError(t, err)
				require.NoError(t, stream.Close())
				streams = append(streams, weak.Make(stream))
			}
			return streams
		}()
		time.Sleep(time.Second)
		// the connection's goroutines wait, so the test may read its state
		synctest.Wait()
		require.LessOrEqual(t, streamCount, cap(pair.client.packer.(*packetPacker).appDataStreamFrames),
			"no packet carried the streams' frames together")
		require.Empty(t, pair.client.streamsMap.outgoingUniStreams.streams, "the streams are not acknowledged")

		// twice, as a collection keeps a sync.Pool's items for one more
		runtime.GC()
		runtime.GC()
		reachable := 0
		for _, stream := range streams {
			if stream.Value() != nil {
				reachable += 1
			}
		}
		require.Zero(t, reachable, "closed and acknowledged streams still reachable from the connection")
	})
}

// Composing a packet, an ACK-only one and an MTU probe included, first drops
// the frames of the packet before, which the connection has registered.
func TestUrnetworkPackerDropsThePacketBefore(t *testing.T) {
	// the frames the packer's slices hold, past their lengths too
	held := func(packer *packetPacker) int {
		count := 0
		for _, frame := range packer.appDataFrames[:cap(packer.appDataFrames)] {
			if frame.Frame != nil || frame.Handler != nil {
				count += 1
			}
		}
		for _, frame := range packer.appDataStreamFrames[:cap(packer.appDataStreamFrames)] {
			if frame.Frame != nil || frame.Handler != nil {
				count += 1
			}
		}
		return count
	}
	for _, c := range []struct {
		name string
		next func(tp *testPacketPacker) error
		// the next packet's own frames
		held int
	}{
		{name: "ACK-only packet", next: func(tp *testPacketPacker) error {
			tp.ackFramer.EXPECT().GetAckFrame(protocol.Encryption1RTT, gomock.Any(), true).Return(
				&wire.AckFrame{AckRanges: []wire.AckRange{{Smallest: 1, Largest: 2}}})
			_, buffer, err := tp.packer.PackAckOnlyPacket(protocol.MaxByteCount, monotime.Now(), protocol.Version1)
			buffer.Release()
			return err
		}},
		{name: "nothing to pack", next: func(tp *testPacketPacker) error {
			tp.framer.EXPECT().HasData().Return(false)
			tp.ackFramer.EXPECT().GetAckFrame(protocol.Encryption1RTT, gomock.Any(), true)
			buffer := getPacketBuffer()
			defer buffer.Release()
			_, err := tp.packer.AppendPacket(buffer, protocol.MaxByteCount, monotime.Now(), protocol.Version1)
			if err == errNothingToPack {
				return nil
			}
			return err
		}},
		{name: "MTU probe", held: 1, next: func(tp *testPacketPacker) error {
			_, buffer, err := tp.packer.PackMTUProbePacket(
				ackhandler.Frame{Frame: &wire.PingFrame{}, Handler: emptyHandler{}}, 1300, protocol.Version1)
			buffer.Release()
			return err
		}},
	} {
		mockCtrl := gomock.NewController(t)
		tp := newTestPacketPacker(t, mockCtrl, protocol.PerspectiveServer)
		tp.pnManager.EXPECT().PeekPacketNumber(protocol.Encryption1RTT).Return(protocol.PacketNumber(0x42), protocol.PacketNumberLen2).AnyTimes()
		tp.pnManager.EXPECT().PopPacketNumber(protocol.Encryption1RTT).Return(protocol.PacketNumber(0x42)).AnyTimes()
		tp.sealingManager.EXPECT().Get1RTTSealer().Return(newMockShortHeaderSealer(mockCtrl), nil).AnyTimes()
		tp.framer.EXPECT().HasData().Return(true)
		tp.ackFramer.EXPECT().GetAckFrame(protocol.Encryption1RTT, gomock.Any(), false)
		controlFrames := make([]ackhandler.Frame, 3)
		for i := range controlFrames {
			controlFrames[i] = ackhandler.Frame{Frame: &wire.PingFrame{}, Handler: emptyHandler{}}
		}
		streamFrames := make([]ackhandler.StreamFrame, 11)
		for i := range streamFrames {
			streamFrames[i] = ackhandler.StreamFrame{
				Frame:   &wire.StreamFrame{StreamID: protocol.StreamID(4 * i), Data: []byte("message"), DataLenPresent: true},
				Handler: emptyHandler{},
			}
		}
		expectAppendFrames(tp.framer, controlFrames, streamFrames)
		buffer := getPacketBuffer()
		p, err := tp.packer.AppendPacket(buffer, protocol.MaxByteCount, monotime.Now(), protocol.Version1)
		require.NoError(t, err)
		buffer.Release()
		// the packet returned still holds its frames, for the connection to
		// register
		require.Equal(t, controlFrames, p.Frames, c.name)
		require.Equal(t, streamFrames, p.StreamFrames, c.name)

		require.NoError(t, c.next(tp), c.name)
		if count := held(tp.packer); count != c.held {
			t.Errorf("%s: the packer's slices hold %d frames after it, want %d", c.name, count, c.held)
		}
	}
}
