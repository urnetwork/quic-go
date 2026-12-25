package quic

// urnetwork: Accept returns a connection that completed its handshake, although
// it ended before the server queued it (URNETWORK.md, "A connection that ends
// before it is queued").

import (
	"context"
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"

	"github.com/stretchr/testify/require"
)

// urnetworkEndedConn is a connection that has ended, and was ready to be accepted
// before that or never.
func urnetworkEndedConn(acceptEarly bool, wasReady bool) *wrappedConn {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ready := make(chan struct{})
	if wasReady {
		close(ready)
	}
	hooks := &connTestHooks{context: func() context.Context { return ctx }}
	if acceptEarly {
		hooks.earlyConnReady = func() <-chan struct{} { return ready }
	} else {
		hooks.handshakeComplete = func() <-chan struct{} { return ready }
	}
	return &wrappedConn{testHooks: hooks}
}

// urnetworkQueueServer is a server with only what handleNewConn uses: no socket
// and no goroutine.
func urnetworkQueueServer(acceptEarly bool) *baseServer {
	return &baseServer{
		acceptEarlyConns: acceptEarly,
		errorChan:        make(chan struct{}),
		connQueue:        make(chan *Conn, protocol.MaxAcceptQueueSize),
	}
}

// testUrnetworkQueuesEndedConns hands the server as many ended connections as its
// queue holds. A select that takes one of two ready cases at random would have to
// pick the right one for each of them.
func testUrnetworkQueuesEndedConns(t *testing.T, acceptEarly bool) {
	t.Helper()
	server := urnetworkQueueServer(acceptEarly)
	for range protocol.MaxAcceptQueueSize {
		server.handleNewConn(urnetworkEndedConn(acceptEarly, true))
	}
	require.Len(t, server.connQueue, protocol.MaxAcceptQueueSize)
}

func TestUrnetworkListenerAcceptsConnectionsThatEnded(t *testing.T) {
	testUrnetworkQueuesEndedConns(t, false)
}

func TestUrnetworkEarlyListenerAcceptsConnectionsThatEnded(t *testing.T) {
	testUrnetworkQueuesEndedConns(t, true)
}

// A connection that ended before it was ready stays out of the queue.
func TestUrnetworkConnectionsThatFailedAreNotAccepted(t *testing.T) {
	for _, acceptEarly := range []bool{false, true} {
		server := urnetworkQueueServer(acceptEarly)
		server.handleNewConn(urnetworkEndedConn(acceptEarly, false))
		require.Empty(t, server.connQueue)
	}
}
