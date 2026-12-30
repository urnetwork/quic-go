package quic

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/urnetwork/quic-go/v2026/internal/ackhandler"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/utils/ringbuffer"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
)

// The queue lengths a Config leaves unset (URNETWORK.md).
const (
	maxDatagramSendQueueLenDefault = 32
	maxDatagramRcvQueueLenDefault  = 128

	// the defaults under their upstream names
	maxDatagramSendQueueLen = maxDatagramSendQueueLenDefault
	maxDatagramRcvQueueLen  = maxDatagramRcvQueueLenDefault
)

type datagramQueue struct {
	sendMx     sync.Mutex
	sendQueue  ringbuffer.RingBuffer[*wire.DatagramFrame]
	sendMaxLen int
	sent       chan struct{} // used to notify Add that a datagram was dequeued

	rcvMx sync.Mutex
	// urnetwork: a ring, where a slice moved forward grew again
	rcvQueue  ringbuffer.RingBuffer[[]byte]
	rcvMaxLen int
	// urnetwork: the application gave a payload back (Conn.ReleaseDatagram),
	// so payloads are received into free buffers (HandleDatagramFrame)
	rcvReleases atomic.Bool
	rcvd        chan struct{} // used to notify Receive that a new datagram was received
	// urnetwork: told of each frame the full receive queue drops
	// (Config.DatagramReceiveDropped), nil for none
	rcvDropped func(byteCount int)

	closeErr error
	closed   chan struct{}

	hasData func()

	logger utils.Logger
}

func newDatagramQueue(hasData func(), logger utils.Logger) *datagramQueue {
	return newDatagramQueueWithLimits(hasData, logger, maxDatagramSendQueueLenDefault, maxDatagramRcvQueueLenDefault)
}

// newDatagramQueueWithLimits takes a connection's configured queue lengths,
// Config.MaxDatagramSendQueueLen and Config.MaxDatagramReceiveQueueLen. A
// nonpositive length takes its default.
func newDatagramQueueWithLimits(hasData func(), logger utils.Logger, sendMaxLen int, rcvMaxLen int) *datagramQueue {
	if sendMaxLen <= 0 {
		sendMaxLen = maxDatagramSendQueueLenDefault
	}
	if rcvMaxLen <= 0 {
		rcvMaxLen = maxDatagramRcvQueueLenDefault
	}
	return &datagramQueue{
		hasData:    hasData,
		sendMaxLen: sendMaxLen,
		rcvMaxLen:  rcvMaxLen,
		rcvd:       make(chan struct{}, 1),
		sent:       make(chan struct{}, 1),
		closed:     make(chan struct{}),
		logger:     logger,
	}
}

// Add queues a new DATAGRAM frame for sending.
// Up to the send queue length (32 by default) DATAGRAM frames will be queued.
// Once that limit is reached, Add blocks until the queue size has reduced.
func (h *datagramQueue) Add(f *wire.DatagramFrame) error {
	h.sendMx.Lock()

	for {
		if h.sendQueue.Len() < h.sendMaxLen {
			h.sendQueue.PushBack(f)
			h.sendMx.Unlock()
			h.hasData()
			return nil
		}
		select {
		case <-h.sent: // drain the queue so we don't loop immediately
		default:
		}
		h.sendMx.Unlock()
		select {
		case <-h.closed:
			return h.closeErr
		case <-h.sent:
		}
		h.sendMx.Lock()
	}
}

// Peek gets the next DATAGRAM frame for sending.
// If actually sent out, Pop needs to be called before the next call to Peek.
func (h *datagramQueue) Peek() *wire.DatagramFrame {
	h.sendMx.Lock()
	defer h.sendMx.Unlock()
	if h.sendQueue.Empty() {
		return nil
	}
	return h.sendQueue.PeekFront()
}

func (h *datagramQueue) Pop() {
	h.sendMx.Lock()
	defer h.sendMx.Unlock()
	_ = h.sendQueue.PopFront()
	select {
	case h.sent <- struct{}{}:
	default:
	}
}

// urnetwork: Discard pops the next DATAGRAM frame, which is not sent, and
// gives it back with its payload (putDatagramFrame).
func (h *datagramQueue) Discard() {
	h.sendMx.Lock()
	f := h.sendQueue.PopFront()
	select {
	case h.sent <- struct{}{}:
	default:
	}
	h.sendMx.Unlock()
	putDatagramFrame(f)
}

// HandleDatagramFrame handles a received DATAGRAM frame.
// urnetwork: the payload is copied, only when the queue has room for it,
// into a free datagram buffer (getDatagramBuffer) once the application has
// given one back (Conn.ReleaseDatagram), and into a new slice of its length,
// as upstream did, until then: an application that never gives one back
// holds no buffer larger than its payloads. f's Data may be the packet's.
func (h *datagramQueue) HandleDatagramFrame(f *wire.DatagramFrame) {
	var queued bool
	h.rcvMx.Lock()
	if h.rcvQueue.Len() < h.rcvMaxLen {
		var data []byte
		if h.rcvReleases.Load() {
			data = getDatagramBuffer(len(f.Data))
		} else {
			data = make([]byte, len(f.Data))
		}
		copy(data, f.Data)
		h.rcvQueue.PushBack(data)
		queued = true
		select {
		case h.rcvd <- struct{}{}:
		default:
		}
	}
	h.rcvMx.Unlock()
	if !queued && h.logger.Debug() {
		h.logger.Debugf("Discarding received DATAGRAM frame (%d bytes payload)", len(f.Data))
	}
	if !queued && h.rcvDropped != nil {
		h.rcvDropped(len(f.Data))
	}
}

// Receive gets a received DATAGRAM frame.
func (h *datagramQueue) Receive(ctx context.Context) ([]byte, error) {
	for {
		h.rcvMx.Lock()
		if !h.rcvQueue.Empty() {
			data := h.rcvQueue.PopFront()
			h.rcvMx.Unlock()
			return data, nil
		}
		h.rcvMx.Unlock()
		select {
		case <-h.rcvd:
			continue
		case <-h.closed:
			return nil, h.closeErr
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (h *datagramQueue) CloseWithError(e error) {
	h.closeErr = e
	close(h.closed)
}

// urnetwork: DATAGRAM payloads are copied into free buffers, and the frames
// that send them come free, so a DATAGRAM sent or received allocates nothing
// (URNETWORK.md, "A message's scratch"):
//   - SendDatagram copies the payload into a buffer of a free frame
//     (getDatagramFrame), which goes back with its buffer once the packet that
//     carried it is acknowledged or lost (datagramFrameHandler), or once it is
//     discarded unsent (Discard);
//   - a received payload is copied into a free buffer (HandleDatagramFrame),
//     once the application has given one back, which ReceiveDatagram returns,
//     and which ReleaseDatagram takes back once the application is done with
//     it; a buffer the application keeps is its own, as every received
//     payload was.
//
// A buffer holds the largest packet's payload: a DATAGRAM frame fits in one
// packet. A larger payload gets a buffer of its own size, which is never kept.
type datagramBuffer [protocol.MaxPacketBufferSize]byte

// The free datagram buffers and frames kept across collections, up to a
// count, in front of sync.Pools that take the rest (utils.FreeList): 64
// buffers of 1,452 bytes, about 93 KiB, more than a connection's queues of 32
// to send and the payloads a reader holds at once, and 64 frames.
const (
	datagramBufferFreeListCount = 64
	datagramFrameFreeListCount  = 64
)

var (
	datagramBufferFreeList = utils.NewFreeList(datagramBufferFreeListCount, func() *datagramBuffer {
		return new(datagramBuffer)
	}).Register("DATAGRAM buffers", func(*datagramBuffer) int64 { return datagramBufferByteCount })
	datagramFrameFreeList = utils.NewFreeList(datagramFrameFreeListCount, func() *wire.DatagramFrame {
		return &wire.DatagramFrame{}
	}).Register("DATAGRAM frames", func(*wire.DatagramFrame) int64 { return datagramFrameByteCount })

	// the heap a buffer and a frame retain, a free frame holding no buffer
	// (putDatagramFrame)
	datagramBufferByteCount = utils.AllocatedByteCount(len(datagramBuffer{}))
	datagramFrameByteCount  = utils.AllocatedByteCount(int(unsafe.Sizeof(wire.DatagramFrame{})))
)

// A buffer of n bytes for a DATAGRAM payload, free when one holds n.
func getDatagramBuffer(n int) []byte {
	if len(datagramBuffer{}) < n {
		return make([]byte, n)
	}
	return datagramBufferFreeList.Get()[:n]
}

// Gives back a payload's buffer: one getDatagramBuffer took free, which the
// caller must not use afterwards. Any other slice is left to the collector.
func putDatagramBuffer(b []byte) {
	if cap(b) != len(datagramBuffer{}) {
		return
	}
	datagramBufferFreeList.Put((*datagramBuffer)(b[:cap(b)]))
}

// A frame to send a copy of p, with DataLenPresent set.
func getDatagramFrame(p []byte) *wire.DatagramFrame {
	f := datagramFrameFreeList.Get()
	f.DataLenPresent = true
	f.Data = getDatagramBuffer(len(p))
	copy(f.Data, p)
	return f
}

// Gives back a frame and its payload's buffer, which nothing may use
// afterwards.
func putDatagramFrame(f *wire.DatagramFrame) {
	putDatagramBuffer(f.Data)
	*f = wire.DatagramFrame{}
	datagramFrameFreeList.Put(f)
}

// The handler of a sent DATAGRAM frame, which is never retransmitted: the
// frame goes back once the packet that carried it is acknowledged or lost.
type datagramFrameHandler struct{}

var _ ackhandler.FrameHandler = datagramFrameHandler{}

func (datagramFrameHandler) OnAcked(f wire.Frame) {
	putDatagramFrame(f.(*wire.DatagramFrame))
}

func (datagramFrameHandler) OnLost(f wire.Frame) {
	putDatagramFrame(f.(*wire.DatagramFrame))
}
