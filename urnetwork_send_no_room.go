package quic

import (
	"errors"
	"sync/atomic"
	"syscall"
)

// The packets of this process that the system had no room for
// (SendNoRoomCount).
var sendNoRoomCount atomic.Uint64

// SendNoRoomCount is the number of writes of this process's connections that
// the system refused because it had no room for the packet at that moment. Each
// is a lost packet to its connection (isSendNoRoomErr).
func SendNoRoomCount() uint64 {
	return sendNoRoomCount.Load()
}

// isSendNoRoomErr reports whether a write failed only because the system had no
// room for the packet at that moment. The packet is lost, as in any full queue
// on its path, and the socket is fine. Darwin and the BSDs return ENOBUFS when
// the output queue of the interface is full, where Linux drops the packet
// without an error. 10055 is winsock's WSAENOBUFS; no other system returns it.
func isSendNoRoomErr(err error) bool {
	return errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.Errno(10055))
}
