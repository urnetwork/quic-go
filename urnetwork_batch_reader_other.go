//go:build darwin || freebsd

package quic

import (
	"net"
	"syscall"

	"golang.org/x/net/ipv4"
)

// urnetwork: the batch reader of an oobConn over a *net.UDPConn on darwin and
// freebsd, where x/net's ReadBatch reads one message with recvmsg: one
// message read with ReadMsgUDPAddrPort, which allocates nothing (URNETWORK.md,
// "A message's scratch"). Not safe for concurrent use, as an oobConn reads on
// one goroutine.
type urnetworkBatchReader struct {
	conn  *net.UDPConn
	addrs urnetworkSenderAddrCache
}

var _ batchConn = &urnetworkBatchReader{}

// A socket read directly (urnetworkNetUDPConn), or nil for x/net to read.
func newUrnetworkBatchReader(c OOBCapablePacketConn, _ syscall.RawConn) batchConn {
	conn := urnetworkNetUDPConn(c)
	if conn == nil {
		return nil
	}
	return &urnetworkBatchReader{conn: conn}
}

func (r *urnetworkBatchReader) ReadBatch(ms []ipv4.Message, _ int) (int, error) {
	n, oobn, flags, addrPort, err := r.conn.ReadMsgUDPAddrPort(ms[0].Buffers[0], ms[0].OOB)
	if err != nil {
		return 0, err
	}
	ms[0].N = n
	ms[0].NN = oobn
	ms[0].Flags = flags
	ms[0].Addr = r.addrs.addrOfAddrPort(addrPort)
	return 1, nil
}
