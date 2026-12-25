package quic

// urnetwork: DATAGRAM payloads in free buffers (datagram_queue.go,
// URNETWORK.md, "A message's scratch").

import (
	"bytes"
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"

	"github.com/stretchr/testify/require"
)

// A received payload is the application's until it gives it back: payloads
// received after it, before and after others are given back, never share its
// buffer, and one given back is handed out again. Until the application gives
// one back, payloads are received into slices of their length, as before.
func TestUrnetworkDatagramReceivedIsTheApplicationsUntilReleased(t *testing.T) {
	queue := newDatagramQueue(func() {}, utils.DefaultLogger)
	conn := &Conn{datagramQueue: queue}
	receive := func(payload []byte) []byte {
		// the frame's payload is the packet's, as the parser hands it on
		packet := append([]byte(nil), payload...)
		queue.HandleDatagramFrame(&wire.DatagramFrame{Data: packet})
		clear(packet)
		data, err := queue.Receive(t.Context())
		require.NoError(t, err)
		return data
	}
	// received before any was given back: a slice of its length
	first := receive([]byte("first"))
	require.Equal(t, []byte("first"), first)
	require.Equal(t, len(first), cap(first))
	before := datagramBufferFreeList.Count()
	conn.ReleaseDatagram(first)
	require.Equal(t, before, datagramBufferFreeList.Count())

	// after: free buffers
	kept := receive([]byte("kept"))
	require.Equal(t, int(protocol.MaxPacketBufferSize), cap(kept))
	for i := range 2 * datagramBufferFreeListCount {
		data := receive(bytes.Repeat([]byte{byte(i)}, 100))
		require.Equal(t, bytes.Repeat([]byte{byte(i)}, 100), data)
		require.NotSame(t, &kept[:1][0], &data[:1][0])
		if i%4 == 0 {
			conn.ReleaseDatagram(data)
		}
	}
	require.Equal(t, []byte("kept"), kept)
	// a payload the application gave back is in a free buffer again
	before = datagramBufferFreeList.Count()
	require.Less(t, before, datagramBufferFreeListCount)
	conn.ReleaseDatagram(kept)
	require.Equal(t, before+1, datagramBufferFreeList.Count())
	// a slice not from a free buffer is left alone
	conn.ReleaseDatagram(make([]byte, 10))
	require.Equal(t, before+1, datagramBufferFreeList.Count())
}

// A frame SendDatagram queued goes back with its buffer once the packet that
// carried it is acknowledged or lost, or once it is discarded unsent.
func TestUrnetworkDatagramSentFrameIsGivenBack(t *testing.T) {
	payload := bytes.Repeat([]byte{7}, 200)
	for _, giveBack := range []func(queue *datagramQueue, f *wire.DatagramFrame){
		func(queue *datagramQueue, f *wire.DatagramFrame) { queue.Pop(); datagramFrameHandler{}.OnAcked(f) },
		func(queue *datagramQueue, f *wire.DatagramFrame) { queue.Pop(); datagramFrameHandler{}.OnLost(f) },
		func(queue *datagramQueue, f *wire.DatagramFrame) { queue.Discard() },
	} {
		queue := newDatagramQueue(func() {}, utils.DefaultLogger)
		f := getDatagramFrame(payload)
		require.True(t, f.DataLenPresent)
		require.Equal(t, payload, f.Data)
		require.Equal(t, int(protocol.MaxPacketBufferSize), cap(f.Data))
		require.NoError(t, queue.Add(f))
		require.Same(t, f, queue.Peek())
		frames, buffers := datagramFrameFreeList.Count(), datagramBufferFreeList.Count()
		giveBack(queue, f)
		require.Nil(t, queue.Peek())
		require.Equal(t, frames+1, datagramFrameFreeList.Count())
		require.Equal(t, buffers+1, datagramBufferFreeList.Count())
		require.Nil(t, f.Data)
	}
	// a payload larger than a buffer gets one of its own, never kept
	large := getDatagramFrame(make([]byte, protocol.MaxPacketBufferSize+1))
	buffers := datagramBufferFreeList.Count()
	putDatagramFrame(large)
	require.Equal(t, buffers, datagramBufferFreeList.Count())
}
