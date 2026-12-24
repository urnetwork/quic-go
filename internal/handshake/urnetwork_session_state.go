package handshake

import "crypto/tls"

// urnetworkSessionStatePerConnection is a client's session cache that hands
// each connection a session state of its own.
//
// crypto/tls hands every connection that resumes a session the one state its
// cache holds. A connection that does without 0-RTT says so by setting that
// state's EarlyData to false, and crypto/tls then reads it to decide whether to
// offer 0-RTT. With one state for all, connections that resume the same session
// at the same time race on it, and one that does without 0-RTT takes it from
// the others.
type urnetworkSessionStatePerConnection struct {
	tls.ClientSessionCache
}

// Get returns the cached session with a copy of its state. Only EarlyData of
// the copy is written, so what the state points to stays shared.
func (c urnetworkSessionStatePerConnection) Get(sessionKey string) (*tls.ClientSessionState, bool) {
	session, ok := c.ClientSessionCache.Get(sessionKey)
	if !ok || session == nil {
		return session, ok
	}
	ticket, state, err := session.ResumptionState()
	if err != nil || state == nil {
		return session, ok
	}
	ownState := *state
	ownSession, err := tls.NewResumptionState(ticket, &ownState)
	if err != nil {
		return nil, false
	}
	return ownSession, true
}

// urnetworkConfigForClient returns the config of one client connection, which
// resumes sessions of conf's cache with a state of its own. conf stays as it is.
func urnetworkConfigForClient(conf *tls.Config) *tls.Config {
	if conf == nil || conf.ClientSessionCache == nil {
		return conf
	}
	conf = conf.Clone()
	conf.ClientSessionCache = urnetworkSessionStatePerConnection{conf.ClientSessionCache}
	return conf
}
