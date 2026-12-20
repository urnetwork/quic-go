//go:build linux

package quic

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/net/ipv4"
	"golang.org/x/sys/unix"
)

// urnetwork: the batch reader of an oobConn over a *net.UDPConn on Linux:
// recvmmsg into the messages' buffers, as x/net's ReadBatch, with its own
// headers, made once (URNETWORK.md, "A message's scratch"). Not safe for
// concurrent use, as an oobConn reads on one goroutine.
type urnetworkBatchReader struct {
	rawConn syscall.RawConn
	headers [batchSize]urnetworkMmsghdr
	iovecs  [batchSize]unix.Iovec
	names   [batchSize]unix.RawSockaddrInet6
	// the call the read function makes, and its result
	count int
	flags int
	n     int
	errno syscall.Errno
	read  func(fd uintptr) bool
	addrs urnetworkSenderAddrCache
}

// struct mmsghdr, laid out as the kernel's: Go pads it to its alignment as C
// does.
type urnetworkMmsghdr struct {
	Hdr unix.Msghdr
	Len uint32
}

var _ batchConn = &urnetworkBatchReader{}

// On Linux every socket an oobConn reads, as x/net reads them all through
// their raw conn.
func newUrnetworkBatchReader(_ OOBCapablePacketConn, rawConn syscall.RawConn) batchConn {
	r := &urnetworkBatchReader{rawConn: rawConn}
	r.read = func(fd uintptr) bool {
		n, _, errno := unix.Syscall6(
			unix.SYS_RECVMMSG,
			fd,
			uintptr(unsafe.Pointer(&r.headers[0])),
			uintptr(r.count),
			uintptr(r.flags),
			0,
			0,
		)
		// wait for the socket to be readable, as x/net does (ioComplete)
		if r.flags&unix.MSG_DONTWAIT == 0 && (errno == unix.EAGAIN || errno == unix.EWOULDBLOCK) {
			return false
		}
		r.n = int(n)
		r.errno = errno
		return true
	}
	return r
}

func (r *urnetworkBatchReader) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	count := min(len(ms), batchSize)
	for i := range count {
		buffer := ms[i].Buffers[0]
		iovec := &r.iovecs[i]
		iovec.Base = unsafe.SliceData(buffer)
		iovec.SetLen(len(buffer))
		header := &r.headers[i]
		header.Hdr = unix.Msghdr{}
		header.Hdr.Name = (*byte)(unsafe.Pointer(&r.names[i]))
		header.Hdr.Namelen = uint32(unsafe.Sizeof(r.names[i]))
		header.Hdr.Iov = iovec
		header.Hdr.SetIovlen(1)
		if oob := ms[i].OOB; 0 < len(oob) {
			header.Hdr.Control = unsafe.SliceData(oob)
			header.Hdr.SetControllen(len(oob))
		}
		header.Len = 0
	}
	r.count = count
	r.flags = flags
	r.n = 0
	r.errno = 0
	if err := r.rawConn.Read(r.read); err != nil {
		return 0, err
	}
	if r.errno != 0 {
		return r.n, os.NewSyscallError("recvmmsg", r.errno)
	}
	for i := range r.n {
		header := &r.headers[i]
		ms[i].N = int(header.Len)
		ms[i].NN = int(header.Hdr.Controllen)
		ms[i].Flags = int(header.Hdr.Flags)
		name := unsafe.Slice((*byte)(unsafe.Pointer(&r.names[i])), header.Hdr.Namelen)
		ms[i].Addr = r.addrs.addrOf(name)
	}
	return r.n, nil
}
