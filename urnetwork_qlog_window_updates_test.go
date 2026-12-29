package quic

// urnetwork: the window updates a qlog event holds are its own
// (toQlogFrame). A received MAX_DATA or MAX_STREAM_DATA frame is the frame
// parser's, reused for the next one it parses, and a sent one is zeroed and
// handed out again once acknowledged (URNETWORK.md, "A message's scratch"),
// while a recorder may encode an event after either, in its own goroutine.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/urnetwork/quic-go/v2026/internal/monotime"
	"github.com/urnetwork/quic-go/v2026/internal/protocol"
	"github.com/urnetwork/quic-go/v2026/internal/utils"
	"github.com/urnetwork/quic-go/v2026/internal/wire"
	"github.com/urnetwork/quic-go/v2026/qlog"
	"github.com/urnetwork/quic-go/v2026/qlogwriter"

	"github.com/stretchr/testify/require"
)

// A server connection that knows its peer's transport parameters, so a received
// MAX_STREAM_DATA opens its stream, as after a handshake.
func newQlogWindowUpdatesTestConn(t *testing.T) *Conn {
	t.Helper()
	conn := newServerTestConnection(t, nil, nil, false).conn
	conn.peerParams = &wire.TransportParameters{}
	return conn
}

func appendQlogWindowUpdatesTestFrames(t *testing.T, frames ...wire.Frame) []byte {
	t.Helper()
	var data []byte
	for _, frame := range frames {
		var err error
		data, err = frame.Append(data, protocol.Version1)
		require.NoError(t, err)
	}
	return data
}

// Two window updates of a kind in one received packet are logged each with its
// own values. They were the parser's one frame of the kind, logged twice with
// the last one's.
func TestUrnetworkQlogWindowUpdatesOfOneReceivedPacket(t *testing.T) {
	conn := newQlogWindowUpdatesTestConn(t)
	data := appendQlogWindowUpdatesTestFrames(t,
		&wire.MaxStreamDataFrame{StreamID: 0, MaximumStreamData: 1001},
		&wire.MaxDataFrame{MaximumData: 2001},
		&wire.MaxStreamDataFrame{StreamID: 4, MaximumStreamData: 1002},
		&wire.MaxDataFrame{MaximumData: 2002},
	)
	var logged []qlog.Frame
	_, _, _, err := conn.handleFrames(data, protocol.ConnectionID{}, protocol.Encryption1RTT,
		func(frames []qlog.Frame) { logged = frames }, monotime.Now())
	require.NoError(t, err)
	require.Equal(t, []qlog.Frame{
		{Frame: &qlog.MaxStreamDataFrame{StreamID: 0, MaximumStreamData: 1001}},
		{Frame: &qlog.MaxDataFrame{MaximumData: 2001}},
		{Frame: &qlog.MaxStreamDataFrame{StreamID: 4, MaximumStreamData: 1002}},
		{Frame: &qlog.MaxDataFrame{MaximumData: 2002}},
	}, logged)
}

// A sent window update's event keeps its values once the packet is
// acknowledged, which zeroes the frame and hands it out again. The event held
// the frame itself.
func TestUrnetworkQlogWindowUpdatesSentAndAcknowledged(t *testing.T) {
	maxData := wire.GetMaxDataFrame(2001)
	maxStreamData := wire.GetMaxStreamDataFrame(4, 1001)
	logged := []qlog.Frame{toQlogFrame(maxData), toQlogFrame(maxStreamData)}
	wire.PutWindowUpdateFrame(maxData)
	wire.PutWindowUpdateFrame(maxStreamData)
	require.Equal(t, []qlog.Frame{
		{Frame: &qlog.MaxDataFrame{MaximumData: 2001}},
		{Frame: &qlog.MaxStreamDataFrame{StreamID: 4, MaximumStreamData: 1001}},
	}, logged)
}

// A recorder that encodes its events in its own goroutine (qlogwriter.FileSeq)
// writes each received packet's window updates with their own values, and races
// with no later packet's parse: run with -race. The packets are fewer than the
// recorder's queue holds, so no send waits for the recorder's reads, which
// would order them before the parses that follow.
func TestUrnetworkQlogWindowUpdatesRecordedAsPacketsArrive(t *testing.T) {
	const packetCount = 40
	conn := newQlogWindowUpdatesTestConn(t)
	var output bytes.Buffer
	trace := qlogwriter.NewFileSeq(utils.NewBufferedWriteCloser(bufio.NewWriter(&output), io.NopCloser(nil)))
	recorder := trace.AddProducer()
	go trace.Run()
	var want []string
	for i := range packetCount {
		maxData := protocol.ByteCount(2000 + i)
		maxStreamData := protocol.ByteCount(1000 + i)
		data := appendQlogWindowUpdatesTestFrames(t,
			&wire.MaxDataFrame{MaximumData: maxData},
			&wire.MaxStreamDataFrame{StreamID: 0, MaximumStreamData: maxStreamData},
		)
		_, _, _, err := conn.handleFrames(data, protocol.ConnectionID{}, protocol.Encryption1RTT,
			func(frames []qlog.Frame) {
				recorder.RecordEvent(qlog.PacketReceived{Frames: frames})
			}, monotime.Now())
		require.NoError(t, err)
		want = append(want, fmt.Sprintf("max_data %d, max_stream_data %d", maxData, maxStreamData))
	}
	// waits for the recorder to write what it was given
	require.NoError(t, recorder.Close())

	var got []string
	for _, record := range bytes.Split(output.Bytes(), []byte{qlogwriter.RecordSeparator}) {
		var event struct {
			Data struct {
				Frames []struct {
					Type    string `json:"frame_type"`
					Maximum int64  `json:"maximum"`
				} `json:"frames"`
			} `json:"data"`
		}
		if len(record) == 0 {
			continue
		}
		require.NoError(t, json.Unmarshal(record, &event))
		if frames := event.Data.Frames; len(frames) == 2 {
			got = append(got, fmt.Sprintf("%s %d, %s %d", frames[0].Type, frames[0].Maximum, frames[1].Type, frames[1].Maximum))
		}
	}
	require.Equal(t, want, got)
}
