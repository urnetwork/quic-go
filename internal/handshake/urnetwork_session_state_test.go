package handshake

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"

	"github.com/stretchr/testify/require"
)

// urnetworkClientConfigWithSession returns a client config whose cache holds
// one session, of a server that accepts 0-RTT.
func urnetworkClientConfigWithSession(t *testing.T) *tls.Config {
	t.Helper()
	clientConf, serverConf := getTLSConfigs()
	cache := newMockClientSessionCache()
	clientConf.ClientSessionCache = cache
	_, _, clientErr, _, _, serverErr := handshakeWithTLSConf(
		t,
		clientConf, serverConf,
		utils.NewRTTStats(), utils.NewRTTStats(),
		&wire.TransportParameters{ActiveConnectionIDLimit: 2},
		&wire.TransportParameters{ActiveConnectionIDLimit: 2, InitialMaxData: 1337},
		true,
	)
	require.NoError(t, clientErr)
	require.NoError(t, serverErr)
	select {
	case <-cache.puts:
	case <-time.After(5 * time.Second):
		t.Fatal("didn't receive a session ticket")
	}
	// the mock's Put waits for a reader, which the connections these tests close
	// halfway would never get
	clientConf.ClientSessionCache = cache.cache
	return clientConf
}

// urnetworkResumingClient starts a client's handshake and holds it at the
// event that hands it the session it resumes.
func urnetworkResumingClient(t *testing.T, clientConf *tls.Config, enable0RTT bool) (*cryptoSetup, tls.QUICEvent) {
	t.Helper()
	client := NewCryptoSetupClient(
		protocol.ConnectionID{},
		&wire.TransportParameters{ActiveConnectionIDLimit: 2},
		clientConf,
		enable0RTT,
		utils.NewRTTStats(),
		nil,
		utils.DefaultLogger.WithPrefix("client"),
		protocol.Version1,
	).(*cryptoSetup)
	t.Cleanup(func() { client.Close() })
	require.NoError(t, client.conn.Start(context.Background()))
	for {
		ev := client.conn.NextEvent()
		if ev.Kind == tls.QUICResumeSession {
			return client, ev
		}
		require.NotEqual(t, tls.QUICNoEvent, ev.Kind, "the client resumes no session")
		require.NoError(t, client.handleEvent(ev))
	}
}

// urnetworkFinishClientHello handles what follows the event a client was held
// at, up to its complete ClientHello.
func urnetworkFinishClientHello(client *cryptoSetup) error {
	for {
		ev := client.conn.NextEvent()
		if err := client.handleEvent(ev); err != nil {
			return err
		}
		if ev.Kind == tls.QUICNoEvent {
			return nil
		}
	}
}

func urnetworkDoes0RTT(client *cryptoSetup) bool {
	return client.zeroRTTSealer != nil && client.zeroRTTParameters != nil
}

// urnetwork: a connection that asks for 0-RTT gets it although another one,
// which resumes the same session at the same time, does without, whichever of
// the two is first.
func TestUrnetworkConnectionKeeps0RTTBesideOneWithout(t *testing.T) {
	for _, withoutFirst := range []bool{true, false} {
		clientConf := urnetworkClientConfigWithSession(t)
		with, withEvent := urnetworkResumingClient(t, clientConf, true)
		without, withoutEvent := urnetworkResumingClient(t, clientConf, false)

		if withoutFirst {
			require.NoError(t, without.handleEvent(withoutEvent))
			require.NoError(t, with.handleEvent(withEvent))
		} else {
			require.NoError(t, with.handleEvent(withEvent))
			require.NoError(t, without.handleEvent(withoutEvent))
		}
		require.NoError(t, urnetworkFinishClientHello(with))
		require.NoError(t, urnetworkFinishClientHello(without))

		if !urnetworkDoes0RTT(with) {
			t.Errorf("the connection that asked for 0-RTT does without (the other one first: %t)", withoutFirst)
		}
		if without.zeroRTTSealer != nil {
			t.Errorf("the connection without 0-RTT has 0-RTT keys (it was first: %t)", withoutFirst)
		}
	}
}

// urnetwork: connections that resume the same session at the same time each
// have a state of their own, which they write at once here. The race detector
// reports a write to a shared one, unless both come at the very same moment.
func TestUrnetworkConnectionsResumeOneSessionAtOnce(t *testing.T) {
	clientConf := urnetworkClientConfigWithSession(t)
	first, firstEvent := urnetworkResumingClient(t, clientConf, true)
	second, secondEvent := urnetworkResumingClient(t, clientConf, true)
	if firstEvent.SessionState == secondEvent.SessionState {
		t.Error("the connections share one session state")
	}

	release := make(chan struct{})
	errs := make([]error, 2)
	var done sync.WaitGroup
	for i, resume := range []func() error{
		func() error { return first.handleEvent(firstEvent) },
		func() error { return second.handleEvent(secondEvent) },
	} {
		done.Go(func() {
			<-release
			errs[i] = resume()
		})
	}
	close(release)
	done.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, urnetworkFinishClientHello(first))
	require.NoError(t, urnetworkFinishClientHello(second))
	require.True(t, urnetworkDoes0RTT(first))
	require.True(t, urnetworkDoes0RTT(second))
}

// urnetwork: the state a connection resumes with is a copy that holds all of
// the cached one, ticket included, and the caller's config keeps its cache.
func TestUrnetworkResumedSessionStateIsACompleteCopy(t *testing.T) {
	clientConf := urnetworkClientConfigWithSession(t)
	cache := clientConf.ClientSessionCache
	cachedSession, ok := cache.Get(clientConf.ServerName)
	require.True(t, ok)
	cachedTicket, cachedState, err := cachedSession.ResumptionState()
	require.NoError(t, err)
	require.True(t, cachedState.EarlyData)
	cachedBytes, err := cachedState.Bytes()
	require.NoError(t, err)

	conf := urnetworkConfigForClient(clientConf)
	require.Same(t, cache, clientConf.ClientSessionCache)
	session, ok := conf.ClientSessionCache.Get(clientConf.ServerName)
	require.True(t, ok)
	ticket, state, err := session.ResumptionState()
	require.NoError(t, err)
	require.NotSame(t, cachedState, state)
	require.Equal(t, cachedTicket, ticket)
	stateBytes, err := state.Bytes()
	require.NoError(t, err)
	require.Equal(t, cachedBytes, stateBytes)

	// a session the cache doesn't hold, and a config without a cache
	_, ok = conf.ClientSessionCache.Get("unknown.example")
	require.False(t, ok)
	withoutCache := &tls.Config{}
	require.Same(t, withoutCache, urnetworkConfigForClient(withoutCache))
}
