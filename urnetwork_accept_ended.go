package quic

// urnetworkIsClosed reports whether c is closed, without waiting for it.
//
// baseServer.handleNewConn asks it whether a connection that has ended was ready
// to be accepted before. It waits for either, and once both have happened its
// select takes one at random (URNETWORK.md, "A connection that ends before it is
// queued").
func urnetworkIsClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
