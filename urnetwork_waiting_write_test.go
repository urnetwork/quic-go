package quic

// urnetwork: the end of a connection ends a Write that still waits after Close
// (URNETWORK.md, "A Write that waits at Close").

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
	"github.com/urnetwork/quic-go/v2026/testutils/simnet"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// Close must not be called beside a Write. Where it is, the end of the connection
// ends the Write, which waits for the packer, or for flow control credit after a
// part of it was sent.
func TestUrnetworkWriteWaitingAtCloseEndsWithTheConnection(t *testing.T) {
	for _, sentByteCount := range []protocol.ByteCount{0, 1000} {
		synctest.Test(t, func(t *testing.T) {
			const streamID protocol.StreamID = 1337
			mockSender := NewMockStreamSender(gomock.NewController(t))
			mockSender.EXPECT().onHasStreamData(streamID, gomock.Any()).AnyTimes()
			str := newSendStream(
				context.Background(),
				streamID,
				mockSender,
				newTestStreamFlowControllerWithSendWindow(streamID, sentByteCount),
				false,
			)

			type writeResult struct {
				n   int
				err error
			}
			results := make(chan writeResult, 1)
			go func() {
				n, err := str.Write(make([]byte, 6000))
				results <- writeResult{n: n, err: err}
			}()
			synctest.Wait()
			if sentByteCount > 0 {
				frame, _, _ := str.popStreamFrame(protocol.MaxByteCount, protocol.Version1)
				require.NotNil(t, frame.Frame)
				require.Equal(t, sentByteCount, frame.Frame.DataLen())
			}

			require.NoError(t, str.Close())
			synctest.Wait()
			select {
			case result := <-results:
				t.Fatalf("the write returned at the close: %d, %v", result.n, result.err)
			default:
			}

			str.closeForShutdown(assert.AnError)
			synctest.Wait()
			select {
			case result := <-results:
				require.ErrorIs(t, result.err, assert.AnError)
				require.Equal(t, int(sentByteCount), result.n)
			default:
				// lets the write's goroutine and the bubble end
				str.SetWriteDeadline(time.Now())
				t.Fatalf("the write still waits after the connection ended, with %d bytes sent before", sentByteCount)
			}

			// the stream stays closed, and sends nothing more
			_, err := str.Write([]byte("foobar"))
			require.ErrorIs(t, err, assert.AnError)
			require.NoError(t, str.Close())
			frame, _, hasMore := str.popStreamFrame(protocol.MaxByteCount, protocol.Version1)
			require.Nil(t, frame.Frame)
			require.False(t, hasMore)
		})
	}
}

// The STREAM frames the process's free list holds.
func heldTestStreamFrameCount(t *testing.T) int {
	t.Helper()
	for _, stat := range FreeListStats() {
		if stat.Name == "STREAM frames" {
			return stat.Count
		}
	}
	t.Fatal("no free list of STREAM frames")
	return 0
}

// The frames a stream holds when its connection ends beside a Write that waits
// after Close, one lost and queued to be sent again and one not sent yet, go
// back to the free list once each, the frame still in flight does not, and the
// stream touches none of them again.
func TestUrnetworkWriteWaitingAtCloseReturnsItsFramesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const streamID protocol.StreamID = 1337
		mockSender := NewMockStreamSender(gomock.NewController(t))
		mockSender.EXPECT().onHasStreamData(streamID, gomock.Any()).AnyTimes()
		mockSender.EXPECT().onHasStreamControlFrame(streamID, gomock.Any()).AnyTimes()
		mockSender.EXPECT().onStreamCompleted(streamID).AnyTimes()
		str := newSendStream(
			context.Background(),
			streamID,
			mockSender,
			newTestStreamFlowControllerWithSendWindow(streamID, protocol.MaxByteCount),
			false,
		)
		pop := func() *wire.StreamFrame {
			_, err := str.Write(make([]byte, 1000))
			require.NoError(t, err)
			frame, _, _ := str.popStreamFrame(protocol.MaxByteCount, protocol.Version1)
			require.NotNil(t, frame.Frame)
			return frame.Frame
		}
		lost, inFlight := pop(), pop()
		_, err := str.Write(make([]byte, 1000))
		require.NoError(t, err)
		notSent := str.nextFrame
		require.NotNil(t, notSent)
		(*sendStreamAckHandler)(str).OnLost(lost)

		writeErr := make(chan error, 1)
		go func() {
			_, err := str.Write(make([]byte, 6000))
			writeErr <- err
		}()
		synctest.Wait()
		require.NoError(t, str.Close())

		// room in the list for what comes back
		for 0 < heldTestStreamFrameCount(t) {
			wire.GetStreamFrame()
		}
		str.closeForShutdown(assert.AnError)
		synctest.Wait()
		select {
		case err := <-writeErr:
			require.ErrorIs(t, err, assert.AnError)
		default:
			str.SetWriteDeadline(time.Now())
			t.Fatal("the write still waits after the connection ended")
		}
		require.Equal(t, 2, heldTestStreamFrameCount(t))
		frames := []*wire.StreamFrame{wire.GetStreamFrame(), wire.GetStreamFrame()}
		require.ElementsMatch(t, []*wire.StreamFrame{lost, notSent}, frames)
		require.NotContains(t, frames, inFlight)

		// The frames are another stream's now. The race detector sees any use
		// the ended one makes of them.
		var wg sync.WaitGroup
		wg.Go(func() {
			for i := range 1000 {
				for _, frame := range frames {
					frame.Data = frame.Data[:protocol.MaxPacketBufferSize]
					frame.StreamID, frame.Offset = 4, protocol.ByteCount(i)
					for j := range frame.Data {
						frame.Data[j] = byte(i)
					}
				}
			}
		})
		held := heldTestStreamFrameCount(t)
		for range 100 {
			str.closeForShutdown(assert.AnError)
			str.SetWriteDeadline(time.Now())
			_, err := str.Write(make([]byte, 100))
			require.ErrorIs(t, err, assert.AnError)
			require.NoError(t, str.Close())
			frame, _, hasMore := str.popStreamFrame(protocol.MaxByteCount, protocol.Version1)
			require.Nil(t, frame.Frame)
			require.False(t, hasMore)
			str.handleStopSendingFrame(&wire.StopSendingFrame{StreamID: streamID, ErrorCode: 1})
			str.CancelWrite(1)
		}
		wg.Wait()
		require.Equal(t, held, heldTestStreamFrameCount(t))
	})
}

// Connections that lose packets end at many moments beside Writes that wait
// after Close: every Write returns, and what later connections send in the
// frames given back is what they wrote.
func TestUrnetworkWriteWaitingAtCloseEndsWithALossyConnection(t *testing.T) {
	const streamCount = 8
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	for _, end := range []time.Duration{0, 1, 7, 12, 20, 33, 50, 80, 150, 300, 700, 2000} {
		synctest.Test(t, func(t *testing.T) {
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
			ln, err := Listen(serverPacketConn, serverTls, &Config{
				MaxIdleTimeout:             time.Minute,
				InitialStreamReceiveWindow: 16 * 1024,
				MaxStreamReceiveWindow:     16 * 1024,
			})
			require.NoError(t, err)
			defer ln.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			clientTransport := &Transport{Conn: clientPacketConn}
			defer clientTransport.Close()
			dial := func() (*Conn, *Conn) {
				client, err := clientTransport.Dial(ctx, serverPacketConn.LocalAddr(), clientTls, &Config{MaxIdleTimeout: time.Minute})
				require.NoError(t, err)
				server, err := ln.Accept(ctx)
				require.NoError(t, err)
				return client, server
			}

			// the server reads nothing, and the client's first data packets are lost
			client, server := dial()
			router.phase.Store(sendFlightHookTestPhaseLoss)
			var streams []*Stream
			writeErrs := make(chan error, streamCount)
			for range streamCount {
				stream, err := client.OpenStream()
				require.NoError(t, err)
				streams = append(streams, stream)
				go func() {
					_, err := stream.Write(payload)
					writeErrs <- err
				}()
			}
			synctest.Wait()
			for _, stream := range streams {
				require.NoError(t, stream.Close())
			}
			time.Sleep(end * time.Millisecond)
			router.phase.Store(sendFlightHookTestPhaseBlackhole)
			time.Sleep(end * time.Millisecond)
			client.CloseWithError(0, "")
			synctest.Wait()
			waitingCount := streamCount - len(writeErrs)
			for range len(writeErrs) {
				var closeErr *ApplicationError
				require.ErrorAs(t, <-writeErrs, &closeErr)
			}
			for _, stream := range streams {
				stream.SetWriteDeadline(time.Now())
			}
			router.phase.Store(sendFlightHookTestPhaseNone)
			server.CloseWithError(0, "")
			require.Zero(t, waitingCount, "writes still wait after the connection ended")

			client, server = dial()
			defer client.CloseWithError(0, "")
			defer server.CloseWithError(0, "")
			var wg sync.WaitGroup
			for range streamCount {
				wg.Go(func() {
					stream, err := client.OpenStreamSync(ctx)
					if !assert.NoError(t, err) {
						return
					}
					_, err = stream.Write(payload)
					assert.NoError(t, err)
					assert.NoError(t, stream.Close())
				})
				wg.Go(func() {
					stream, err := server.AcceptStream(ctx)
					if !assert.NoError(t, err) {
						return
					}
					read, err := io.ReadAll(stream)
					assert.NoError(t, err)
					assert.True(t, bytes.Equal(payload, read), "the later connection's %d bytes differ", len(read))
				})
			}
			wg.Wait()
		})
	}
}
