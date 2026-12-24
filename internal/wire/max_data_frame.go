package wire

import (
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/quicvarint"
)

// A MaxDataFrame carries flow control information for the connection
type MaxDataFrame struct {
	MaximumData protocol.ByteCount
}

// parseMaxDataFrame parses a MAX_DATA frame
func parseMaxDataFrame(b []byte, v protocol.Version) (*MaxDataFrame, int, error) {
	frame := &MaxDataFrame{}
	l, err := parseMaxDataFrameInto(frame, b, v)
	if err != nil {
		return nil, 0, err
	}
	return frame, l, nil
}

// urnetwork: parses a MAX_DATA frame into frame (FrameParser's own,
// URNETWORK.md, "A message's scratch").
func parseMaxDataFrameInto(frame *MaxDataFrame, b []byte, _ protocol.Version) (int, error) {
	byteOffset, l, err := quicvarint.Parse(b)
	if err != nil {
		return 0, replaceUnexpectedEOF(err)
	}
	frame.MaximumData = protocol.ByteCount(byteOffset)
	return l, nil
}

func (f *MaxDataFrame) Append(b []byte, _ protocol.Version) ([]byte, error) {
	b = append(b, byte(FrameTypeMaxData))
	b = quicvarint.Append(b, uint64(f.MaximumData))
	return b, nil
}

// Length of a written frame
func (f *MaxDataFrame) Length(_ protocol.Version) protocol.ByteCount {
	return 1 + protocol.ByteCount(quicvarint.Len(uint64(f.MaximumData)))
}
