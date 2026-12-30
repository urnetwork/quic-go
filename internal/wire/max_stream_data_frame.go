package wire

import (
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/quicvarint"
)

// A MaxStreamDataFrame is a MAX_STREAM_DATA frame
type MaxStreamDataFrame struct {
	StreamID          protocol.StreamID
	MaximumStreamData protocol.ByteCount
}

func parseMaxStreamDataFrame(b []byte, v protocol.Version) (*MaxStreamDataFrame, int, error) {
	frame := &MaxStreamDataFrame{}
	l, err := parseMaxStreamDataFrameInto(frame, b, v)
	if err != nil {
		return nil, 0, err
	}
	return frame, l, nil
}

// urnetwork: parses a MAX_STREAM_DATA frame into frame (FrameParser's own,
// URNETWORK.md, "A message's scratch").
func parseMaxStreamDataFrameInto(frame *MaxStreamDataFrame, b []byte, _ protocol.Version) (int, error) {
	startLen := len(b)
	sid, l, err := quicvarint.Parse(b)
	if err != nil {
		return 0, replaceUnexpectedEOF(err)
	}
	b = b[l:]
	offset, l, err := quicvarint.Parse(b)
	if err != nil {
		return 0, replaceUnexpectedEOF(err)
	}
	b = b[l:]

	frame.StreamID = protocol.StreamID(sid)
	frame.MaximumStreamData = protocol.ByteCount(offset)
	return startLen - len(b), nil
}

func (f *MaxStreamDataFrame) Append(b []byte, _ protocol.Version) ([]byte, error) {
	b = append(b, byte(FrameTypeMaxStreamData))
	b = quicvarint.Append(b, uint64(f.StreamID))
	b = quicvarint.Append(b, uint64(f.MaximumStreamData))
	return b, nil
}

// Length of a written frame
func (f *MaxStreamDataFrame) Length(protocol.Version) protocol.ByteCount {
	return 1 + protocol.ByteCount(quicvarint.Len(uint64(f.StreamID))+quicvarint.Len(uint64(f.MaximumStreamData)))
}
