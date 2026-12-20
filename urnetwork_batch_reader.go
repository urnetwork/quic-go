//go:build darwin || linux || freebsd

package quic

import (
	"bytes"
	"net"
	"net/netip"
	"strconv"
	"unsafe"

	"golang.org/x/sys/unix"
)

// urnetwork: an oobConn reads its socket through a batch reader of its own
// (newUrnetworkBatchReader), not golang.org/x/net's ReadBatch, which parses
// the sender's address of every packet into a new net.UDPAddr, two
// allocations a packet (URNETWORK.md, "A message's scratch"). It reads the
// same messages into the same buffers with the same system call, recvmmsg on
// Linux and recvmsg elsewhere, as x/net does, and reports the same errors, and
// hands on the address of the last sender again while packets come from it.

// NetUDPConner is a packet conn that wraps a *net.UDPConn and leaves its
// reads and writes to it, such as one that only caps the socket's buffer
// sizes: quic-go reads and writes the socket it returns directly, as it does a
// *net.UDPConn, where it calls the wrapper's ReadMsgUDP and WriteMsgUDP
// otherwise.
type NetUDPConner interface {
	NetUDPConn() *net.UDPConn
}

// The *net.UDPConn a packet conn is read and written through directly: the
// conn itself, or the one it returns as a NetUDPConner, or nil.
func urnetworkNetUDPConn(c any) *net.UDPConn {
	switch c := c.(type) {
	case *net.UDPConn:
		return c
	case NetUDPConner:
		return c.NetUDPConn()
	}
	return nil
}

// The sender's address of the last packet read, as x/net makes it: a
// net.UDPAddr with a 4-byte IP for an IPv4 socket address and a 16-byte one
// for an IPv6 one, and the zone named by its interface when it has one. The
// address is shared, as a net.Addr is never written to.
type urnetworkSenderAddrCache struct {
	// the raw socket address of the last packet, on Linux
	name    [unsafe.Sizeof(unix.RawSockaddrInet6{})]byte
	nameLen int
	// the address of the last packet, elsewhere
	addrPort netip.AddrPort
	addr     *net.UDPAddr
}

// The address of a raw socket address, the last one again when it is the
// same, else a new one made from it.
func (self *urnetworkSenderAddrCache) addrOf(name []byte) net.Addr {
	if self.addr != nil && self.nameLen == len(name) && bytes.Equal(self.name[:len(name)], name) {
		return self.addr
	}
	addr := urnetworkParseSockaddr(name)
	if addr == nil || len(self.name) < len(name) {
		return addr
	}
	self.nameLen = copy(self.name[:], name)
	self.addr = addr
	return addr
}

// The address of an address and port, the last one again when it is the
// same, else a new one made from it, as x/net makes one from the socket
// address: an IPv4 one with a 4-byte IP, else a 16-byte one.
func (self *urnetworkSenderAddrCache) addrOfAddrPort(addrPort netip.AddrPort) net.Addr {
	if self.addr != nil && self.addrPort == addrPort {
		return self.addr
	}
	addr := addrPort.Addr()
	var ip net.IP
	if addr.Is4() {
		ip4 := addr.As4()
		ip = append(make(net.IP, 0, net.IPv4len), ip4[:]...)
	} else {
		ip16 := addr.As16()
		ip = append(make(net.IP, 0, net.IPv6len), ip16[:]...)
	}
	self.addrPort = addrPort
	self.addr = &net.UDPAddr{IP: ip, Port: int(addrPort.Port()), Zone: addr.Zone()}
	return self.addr
}

// Parses a raw IPv4 or IPv6 socket address, or returns nil.
func urnetworkParseSockaddr(name []byte) *net.UDPAddr {
	if len(name) < 2 {
		return nil
	}
	family := (*unix.RawSockaddrAny)(unsafe.Pointer(&name[0])).Addr.Family
	switch {
	case family == unix.AF_INET && int(unsafe.Sizeof(unix.RawSockaddrInet4{})) <= len(name):
		sa := (*unix.RawSockaddrInet4)(unsafe.Pointer(&name[0]))
		port := (*[2]byte)(unsafe.Pointer(&sa.Port))
		ip := make(net.IP, net.IPv4len)
		copy(ip, sa.Addr[:])
		return &net.UDPAddr{IP: ip, Port: int(port[0])<<8 | int(port[1])}
	case family == unix.AF_INET6 && int(unsafe.Sizeof(unix.RawSockaddrInet6{})) <= len(name):
		sa := (*unix.RawSockaddrInet6)(unsafe.Pointer(&name[0]))
		port := (*[2]byte)(unsafe.Pointer(&sa.Port))
		ip := make(net.IP, net.IPv6len)
		copy(ip, sa.Addr[:])
		var zone string
		if sa.Scope_id != 0 {
			zone = urnetworkZoneName(int(sa.Scope_id))
		}
		return &net.UDPAddr{IP: ip, Port: int(port[0])<<8 | int(port[1]), Zone: zone}
	}
	return nil
}

// The name of the interface with the index, or the index in decimal, as x/net
// names a zone.
func urnetworkZoneName(index int) string {
	if ifi, err := net.InterfaceByIndex(index); err == nil {
		return ifi.Name
	}
	return strconv.Itoa(index)
}
