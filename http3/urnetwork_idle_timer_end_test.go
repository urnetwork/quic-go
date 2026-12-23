package http3

// urnetwork: a server connection's idle timer ends with its connection
// (URNETWORK.md). Upstream left it running, and re-armed it where the last
// request stream ended after the connection, so the timer kept an ended
// connection, with all that its streams had received, in memory for up to
// Server.IdleTimeout.

import (
	"context"
	"io"
	"net"
	"net/http"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/urnetwork/quic-go/v2026"

	"github.com/stretchr/testify/require"
)

// the bound on one step of this test; it never waits it out on success
const urnetworkIdleTimerEndStepTimeout = 10 * time.Second

// An ended connection is garbage as soon as its handler has returned, long
// before the idle timeout, whether its last request stream ended before the
// connection or after it.
//
// The runtime can keep a stopped timer for the whole time it was armed for, so
// the test holds the timer itself, and the connection must go nevertheless.
func TestUrnetworkIdleTimerEndsWithTheConnection(t *testing.T) {
	for _, test := range []struct {
		name string
		// the handler returns only once the connection has ended
		afterConnection bool
	}{
		{name: "last stream before the connection"},
		{name: "last stream after the connection", afterConnection: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			packetConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer packetConn.Close()
			ln, err := quic.Listen(packetConn, getTLSConfig(), &quic.Config{})
			require.NoError(t, err)
			defer ln.Close()
			ctx, cancel := context.WithTimeout(context.Background(), urnetworkIdleTimerEndStepTimeout)
			defer cancel()
			clientConn, err := quic.DialAddr(ctx, ln.Addr().String(), getTLSClientConfig(), &quic.Config{})
			require.NoError(t, err)
			defer clientConn.CloseWithError(0, "")

			// closed when the server's connection has ended
			connEnded := make(chan (<-chan struct{}), 1)
			handling := make(chan struct{})
			server := &Server{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(handling)
					if test.afterConnection {
						<-<-connEnded
					}
				}),
				IdleTimeout: time.Hour,
			}
			served := make(chan struct{})
			// only the serving goroutine holds the connection
			conn, idleTimer := func() (weak.Pointer[quic.Conn], *time.Timer) {
				serverConn, err := ln.Accept(ctx)
				require.NoError(t, err)
				rawConn, err := server.NewRawServerConn(serverConn)
				require.NoError(t, err)
				connEnded <- serverConn.Context().Done()
				go func() {
					defer close(served)
					stream, err := serverConn.AcceptStream(ctx)
					if err != nil {
						return
					}
					rawConn.HandleRequestStream(stream)
					<-serverConn.Context().Done()
				}()
				return weak.Make(serverConn), rawConn.idleTimer
			}()
			defer runtime.KeepAlive(idleTimer)

			requested := make(chan error, 1)
			go func() {
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost/", nil)
				if err != nil {
					requested <- err
					return
				}
				response, err := (&Transport{}).NewClientConn(clientConn).RoundTrip(request)
				if err == nil {
					// the server ends the stream before it sends the end
					_, err = io.ReadAll(response.Body)
				}
				requested <- err
			}()
			<-handling
			if !test.afterConnection {
				require.NoError(t, <-requested)
			}
			require.NoError(t, clientConn.CloseWithError(0, ""))
			select {
			case <-served:
			case <-ctx.Done():
				t.Fatal("the server did not see the connection's end")
			}

			for conn.Value() != nil {
				select {
				case <-ctx.Done():
					t.Fatal("the ended connection is still held")
				case <-time.After(10 * time.Millisecond):
				}
				runtime.GC()
			}
		})
	}
}
