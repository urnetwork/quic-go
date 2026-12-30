package quic

import (
	"bytes"
	"errors"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/urnetwork/quic-go/v2026/internal/protocol"
)

// sendNoRoomLimit is how long the system may refuse every packet of a
// connection for want of room before the connection ends, with the error of the
// first. It ends at once on any other error, and a queue that stays full is no
// better: the peer goes on sending into the connection, so the idle timeout,
// which counts from the last packet that came, is many times as far away, and
// only a new dial helps.
//
// The connection has to end before its owner gives up on what it carries. A
// window client of connect ends an exit, and every flow on it, 12 s after the
// exit's last acknowledgement while its connection is up and reads
// (WarmAckTimeout), and a connection that has ended stops that clock. With this
// limit an exit last heard up to 7 s before the first refusal outlives it.
// connect also moves the clock on at each refusal (Config.SendNoRoomHook), which
// covers an exit last heard before that.
//
// A slow link is not what the limit finds. Its queue is full, but it moves: at
// 64 kbit/s a full packet leaves every 160 ms, 30 of them within the limit, and
// one of them that makes room for one of this connection's starts it anew. A
// mobile link that stands still for a few seconds, between two cells, fits in
// it too.
//
// The limit takes any packet for a sign that the queue moves. If only small ones
// get through and full ones are refused each time, every small one starts it
// anew, and the connection goes on as on a path that loses full packets: loss
// recovery and the idle timeout decide about it. The write tried again at the
// limit is one packet, also where the refused one was a batch.
const sendNoRoomLimit = 5 * time.Second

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

// sendNoRoom is a send queue's run of packets that the system had no room for,
// from the first one refused to the next one that gets through. The zero value
// is no run. It keeps the first packet: a connection may have nothing else to
// send until the limit, and that packet, tried once more, then tells whether the
// queue is still full. Only the send queue's Run uses it.
type sendNoRoom struct {
	// the connection's Config.SendNoRoomHook, nil for none
	hook func()
	// fires at the limit of the run, nil outside of one
	limit <-chan time.Time
	timer *time.Timer
	// the first refusal's error, and a copy of its packet: of a batch, which can
	// be 20 KB where the system segments it, the first packet
	err  error
	data []byte
	ecn  protocol.ECN
}

// refused counts a refused packet, and begins the run with it if there is none.
func (r *sendNoRoom) refused(err error, e queueEntry) {
	r.count()
	if r.limit != nil {
		return
	}
	r.err = err
	// the queue releases the packet's buffer. One packet tells as well as its
	// batch whether there is room: loss recovery sends them all again.
	data := e.buf.Data
	if 0 < e.gsoSize {
		data = data[:min(len(data), int(e.gsoSize))]
	}
	r.data, r.ecn = bytes.Clone(data), e.ecn
	r.timer = time.NewTimer(sendNoRoomLimit)
	r.limit = r.timer.C
}

// count counts a refused packet for the process, and tells the hook.
func (r *sendNoRoom) count() {
	sendNoRoomCount.Add(1)
	if r.hook != nil {
		r.hook()
	}
}

// tryAgain writes the first packet once more at the limit. The run is over if it
// gets through, and the connection if it doesn't: the error is the first
// refusal's then, or the write's own if that is another one.
func (r *sendNoRoom) tryAgain(conn sendConn) error {
	err := conn.Write(r.data, 0, r.ecn)
	if err != nil && !isSendMsgSizeErr(err) {
		if isSendNoRoomErr(err) {
			r.count()
			return r.err
		}
		return err
	}
	r.end()
	return nil
}

// end ends the run: a packet got through, or the queue ends.
func (r *sendNoRoom) end() {
	if r.limit == nil {
		return
	}
	r.timer.Stop()
	*r = sendNoRoom{hook: r.hook}
}

// newSendQueue makes a send queue on the connection's current socket that tells
// Config.SendNoRoomHook of its refused packets.
func (c *Conn) newSendQueue() sender {
	q := newSendQueue(c.conn).(*sendQueue)
	q.noRoomHook = c.config.SendNoRoomHook
	return q
}
