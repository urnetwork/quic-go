# URnetwork's quic-go

This repository is URnetwork's fork of quic-go, the module
`github.com/urnetwork/quic-go`. It is upstream `github.com/quic-go/quic-go
v0.61.0` (module zip `h1:ui88A53s8MSVYLC56en0KQ17HARk+9986Dn0SBfKNvA=`)
with:

- these narrowly scoped changes, each described below:
  - the run loop timer, in `connection.go` with the added
    `urnetwork_conn_timers.go`;
  - one GOAWAY per connection in a graceful http3 shutdown, in
    `http3/server.go`;
  - the header phase of an http3 request stream, in `http3/server.go` with
    `http3/server_conn.go`;
  - the end of an http3 connection's idle timer, in `http3/server_conn.go`;
  - one transport over a group of sockets, the added
    `urnetwork_conn_group.go`;
  - per-connection queue limits, and a hook for the DATAGRAMs a full receive
    queue drops, in `interface.go`, `config.go`, `datagram_queue.go` and
    `connection.go`, with `config_test.go`;
  - a trace of the handshake only, the added `urnetwork_handshake_trace.go`
    and `urnetwork_stop_recording.go` in `internal/ackhandler`,
    `internal/congestion` and `internal/handshake`, with one call in
    `connection.go`;
  - a CONNECTION_CLOSE from a canceled dial, in `transport.go`;
  - a connection that ends before it is queued for Accept, in `server.go`
    with the added `urnetwork_accept_ended.go`;
  - a packet the system has no room for, the added
    `urnetwork_send_no_room.go`, in `send_queue.go`;
  - a Write that waits at Close, in `send_stream.go`;
  - a census of timer changes, the added `urnetwork_timer_census.go`, with
    its counts in `receive_stream.go`, `send_stream.go`, `connection.go` and
    `http3/server_conn.go`;
  - a send flight hook, the added `urnetwork_send_flight_hook.go` and
    `internal/ackhandler/urnetwork_send_flight_hook.go`, with its calls in
    `connection.go`, `connection_logging.go`, `mtu_discoverer.go` and
    `internal/ackhandler/sent_packet_handler.go`, and its config field in
    `interface.go`, `config.go` and `config_test.go`;
  - a message's scratch: the deadline timer of a stream, in
    `send_stream.go` and `receive_stream.go`; a received STREAM frame's
    callback, in `receive_stream.go` and `internal/wire/stream_frame.go`;
    free lists that collections don't empty, the added
    `internal/utils/urnetwork_free_list.go`, in front of the pools of
    `buffer_pool.go`, `internal/wire/pool.go` and
    `internal/ackhandler/packet.go`; a sent packet's frame slices and the
    sent packet history's array, in `packet_packer.go`,
    `internal/ackhandler/packet.go`, `sent_packet_handler.go` and
    `sent_packet_history.go`; DATAGRAM payloads in free buffers, in
    `datagram_queue.go`, `connection.go` (`SendDatagram`, the added
    `Conn.ReleaseDatagram`), `packet_packer.go`,
    `internal/wire/datagram_frame.go` and `internal/wire/frame_parser.go`;
    window updates and MTU probes, the added
    `internal/wire/urnetwork_window_update_pool.go`, in `receive_stream.go`,
    `connection.go`, `retransmission_queue.go`, `packet_packer.go`,
    `internal/wire/frame_parser.go`, `max_data_frame.go` and
    `max_stream_data_frame.go`, with `FreeList.Prefill`, and copied for qlog
    in `connection_logging.go`;
    a socket read and written with no address allocated, the added
    `urnetwork_batch_reader.go`, `urnetwork_batch_reader_linux.go` and
    `urnetwork_batch_reader_other.go`, in `sys_conn_oob.go`;
    free list counts sized from the process's memory budget, the added
    `urnetwork_free_list_scale.go` (`SetFreeListScale`, `FreeListHeld`,
    `FreeListStats`), in `internal/utils/urnetwork_free_list.go` and each
    list's `Register`, their items' heap from a copy of the runtime's size
    classes, the added `internal/utils/urnetwork_size_classes.go`;
  - two upstream corrections of the loss detection timer that came after
    v0.61.0, in `internal/ackhandler/sent_packet_handler.go`;
  - a session state of its own for each client connection, the added
    `internal/handshake/urnetwork_session_state.go`, with one call in
    `internal/handshake/crypto_setup.go`;
  - the qlog code version read for the first trace header, not at init, in
    `qlogwriter/trace.go`;
- its own module path. Every internal import names
  `github.com/urnetwork/quic-go`, as do the mockgen directives, the lint
  config, the fuzzing and interop scripts and the qlog version lookup in
  `qlogwriter/trace.go`. A module that imports this one builds it whatever
  replace lines its consumers have, which a fork under upstream's path
  cannot do: Go ignores a dependency's replacements. Upstream
  `github.com/quic-go/quic-go` can sit beside it in one build, as a separate
  package, for libraries that import it;
- `go 1.27.4` in `go.mod`, the release toolchain of every URnetwork module
  (upstream declares `go 1.25.0`);
- upstream's `.github/` and its two nested CI modules,
  `integrationtests/fips` and `integrationtests/gomodvendor`, removed. Only
  upstream's workflows ran them, and the module zip never held them.

The tests of the changes are the added `urnetwork_conn_timer_test.go`,
`urnetwork_scratch_alloc_test.go`,
`urnetwork_conn_group_test.go`, `urnetwork_conn_group_oob_test.go`,
`urnetwork_conn_group_linux_test.go`, `urnetwork_queue_limits_test.go`,
`urnetwork_handshake_trace_test.go`,
`urnetwork_canceled_dial_close_test.go`, `urnetwork_timer_census_test.go`,
`urnetwork_send_flight_hook_test.go`, `urnetwork_send_no_room_test.go`,
`urnetwork_waiting_write_test.go`,
`urnetwork_accept_ended_test.go`,
`http3/urnetwork_graceful_goaway_test.go`,
`http3/urnetwork_idle_timer_end_test.go`,
`http3/urnetwork_read_header_timeout_test.go` and
`http3/urnetwork_timer_census_test.go`; `go test -run
'^TestUrnetwork' . ./http3/` runs them, and `go test -run '^TestUrnetwork'
./internal/...` the trace's in the internal packages. The upstream MIT license and source
headers are preserved. Upstream's `README.md`, `SECURITY.md` and
`FUZZING.md` are unchanged and describe upstream, and links to upstream
issues stay upstream's.

The changes were made in the server's `third_party/quic-go` (2026-11-04 to
2026-11-19) and in connect's copy of it (the queue limits, 2026-11-20); each
is one commit here, with the original date, and its tree is the copy's.

## Using it

A URnetwork main module requires the fork at `v0.0.0` and replaces it with
the sibling checkout, as it does glog:

```
require github.com/urnetwork/quic-go v0.0.0

replace github.com/urnetwork/quic-go => ../quic-go
```

and imports `github.com/urnetwork/quic-go`, `github.com/urnetwork/quic-go/http3`
and so on. Every main module that builds a module importing the fork needs
the replace and the `../quic-go` checkout: Go ignores a dependency's
replacements.

## Releases

The release (the build repository's `all/run.sh`) handles this repository as
it handles glog. It pulls `main`, branches `v<version>`, renames the module in
place to `github.com/urnetwork/quic-go/v2026` and rewrites the internal
imports to match, then commits and tags `v<version>` (for example
`v2026.11.21-1104000000`) and pushes the branch and tag before it edits
connect. Each published module that requires the fork then drops its replace
and requires `github.com/urnetwork/quic-go/v2026` at that version, so a
consumer of a published connect or SDK resolves the fork from the tag with no
replace of its own. `main` itself is never tagged.

## Updating from upstream

Bring a newer upstream tag in from the `upstream` remote onto `main`, keep
the changes below and the module path (new upstream files need their imports
renamed), and run the tests here, `go test -short ./...` among them.

## The run loop timer

A connection's run loop calls `maybeResetTimer` on each iteration, and
upstream re-arms the loop's timer with `c.timer.Reset(monotime.Until(deadline))`
whether the deadline changed or not. The loop waits on the timer's channel in
a select, so the channel timer is in the runtime's timer heap while the loop
waits, and stays there between waits until it fires or its time passes. A
`Reset` of a timer in the heap to another time makes its P scan every timer in
the heap once that time comes (`runtime.(*timers).adjust`), and the loop's
deadlines are often a few milliseconds out. In a connect process, with about
32,000 timers per P, these resets were 37–54% of the re-arms that cause those
scans (CPUOPT4 Part A §3.4). Arming a new timer for each new deadline instead,
as this fork first did, allocated a timer, about 200 bytes, three to four
times for each message a connection sent and received (connect's
`memory_bound_scratch_transport_test.go`, 2026-12-18).

So the loop keeps up to four timers (`connLoopTimers`, in the added
`urnetwork_conn_timers.go`) and waits on one of them, the active timer, which
is never armed later than the loop's deadline:

- `resetTimer(deadline)` replaces the three `Reset` calls in
  `maybeResetTimer`. A deadline at or after the active timer's keeps the timer
  as it is: it fires at the deadline, or before it, for a deadline the loop no
  longer waits for.
- The run loop asks `fired` when it receives from the active timer's channel.
  A fire for an earlier deadline than the loop's wakes the loop for nothing: it
  goes back to the top of the loop, as a wake on a received packet that
  processed none does, re-arms the timer for its deadline and waits on. The
  loop's work after a wait runs only for the deadline it waited for.
- A timer that fired is re-armed with `Reset`: the fire took it out of the
  heap, so the `Reset` is an insert when the loop waits on it.
- A deadline earlier than the active timer's parks the active timer as it is,
  unwatched, and waits on another: one parked for that deadline; else one
  whose time passed a millisecond ago or more, which its P has taken out of
  its heap at its next timer check, re-armed; else the parked one armed latest
  before the deadline, which fires early for nothing; else a new timer, while
  the set holds fewer than four; else the active timer is `Reset` for the
  deadline, the one case that may set off a scan, as upstream's every re-arm
  could.
- The loop stops every timer it keeps as it ends.

So the loop wakes for each deadline at the instant it did, and its work then
is the same; no deadline computation or wake-up condition changes, and a timer
never fires after the loop's deadline. A connection holds up to four timers
where it held one, and the loop may wake early for nothing, at most once each
time it armed a timer, as a deadline moved later before it came. A message
round trip arms no new timer once a connection has the timers its deadlines
use.

### Tests

`urnetwork_conn_timer_test.go`, run with `go test -run '^TestUrnetwork' .` at
the repository root:

- under virtual time, a loop like the connection's, with deadlines that stay,
  move earlier or later, are already due or far out, and events that wake the
  loop first, re-arming as the run loop does on a fire for nothing, wakes for
  its deadline at the same instants with `resetTimer` as with upstream's
  `Reset`, over 100 seeds of 1,000 iterations, and wakes for nothing in some;
- a later deadline keeps the timer; earlier ones wait on new timers up to
  four, then the active one is moved; a timer that fired is re-armed and fires
  at its deadline; a parked timer before the deadline is waited on, and its
  early fire is reported stale; a parked timer whose time passed is armed
  again.

`urnetwork_scratch_alloc_test.go` (`TestUrnetworkScratchAllocConnTimer`): an
established client and server on a simulated network in a synctest bubble
exchange 64 stream messages of 4 KiB and 64 DATAGRAMs of 500 bytes, each way,
after 32 to warm up, with every allocation sampled; nothing is allocated under
`resetTimer`. Arming a new timer for each deadline allocated 1,038 bytes a
stream message there.

## One GOAWAY per connection in a graceful http3 shutdown

`Server.handleConn` accepts a connection's request streams on the server's
grace context until a graceful shutdown (`Shutdown`) cancels it. The accept
then fails, and the loop's graceful branch starts a goroutine that writes a
GOAWAY on the control stream and switches the accept to the server's close
context, so later streams are refused while the requests in flight finish.

quic-go closes a closing connection's streams before it cancels the
connection's context. Between the two, an accept fails at once while the
connection's context and the close context are both live, and upstream's loop
took the graceful branch again on every pass: another GOAWAY writer each time,
for as long as the window stayed open. Every connection that closes during a
graceful shutdown passes through that window: the client closing after the
GOAWAY, the idle timeout, or a transport destroyed under it. The window stays
open while the transport's close holds its mutex over its destroy fan-out, and
while every core is busy, which the spinning loops make worse. URnetwork's alt
had an exit burst of at least 700k goroutines this way (10-24 to 10-26), and
the connect front's drain (server LBALT.md D12) shuts each api connection down
gracefully while its transport is live.

The change, in `http3/server.go`: once the graceful branch has run, so the
GOAWAY was sent and the accept waits on the close context, an accept failure
with the close context live can only be the connection closing, and the loop
ends as it does once the connection's context is canceled, with the same error
classification. A second GOAWAY is never created. Nothing changes before a
graceful shutdown, or for a close of the server.

### Tests

`http3/urnetwork_graceful_goaway_test.go`, run with
`go test -run '^TestUrnetwork' ./http3/` at the repository root. A server recorder
holds the connection inside its close window (quic-go records the close between
closing the streams and canceling the context) and counts the GOAWAYs the
server creates. After a graceful shutdown's GOAWAY, the client closes its
connection in one test and the server's transport loses its socket in the
other. `ServeQUICConn` must return while the window is held, with one GOAWAY;
upstream's loop creates a second one at once and never returns while held.

The upstream http3 suite passes with this change: `go test -short ./http3/...`
here, under `GOFLAGS=-trimpath`, skipping the six tests that read source paths
at run time (`TestErrorCodes`, `TestServerAltSvcFromUnixSocket`,
`TestServerClosing`, `TestServerConcurrentServeAndClose`,
`TestServerImmediateGracefulShutdown`, `TestServerListenAndServeErrors`).

## The header phase of an http3 request stream

`RawServerConn.handleRequestStream` stops the connection's idle timer when a
request stream starts, parses the stream's first frame, and reads the
HEADERS frame's field section into a buffer of the length the frame
announces, up to `MaxHeaderBytes`. Upstream did both with no deadline. A
stream that announced a length and sent nothing more held its goroutine and
that buffer, and with the idle timer stopped its connection too, for as long
as the peer acked the connection's PINGs, which the connect front's public
QUIC config sends, so the QUIC idle timeout never fired either. An
unauthenticated address could pin about 7 MiB and 100 goroutines per api
connection to the front this way (server LBALT final review).

The change, in `http3/server.go` and `http3/server_conn.go`:

- `Server.ReadHeaderTimeout`, passed to each `RawServerConn`. When positive,
  a request stream's read deadline is set to the stream's start plus the
  timeout before its first frame is parsed, and cleared once the request is
  parsed, before the handler runs, which bounds its own reads of the body. A
  stream past it takes the existing `H3_REQUEST_INCOMPLETE` path, its
  goroutine ends, and with no stream left the idle timer re-arms. The bound
  also covers unknown frames skipped before the HEADERS frame.
- `readHeaderBlock` reads the field section through an `io.LimitReader` of
  the announced length with `io.ReadAll`, so the buffer grows with the bytes
  that arrive, at most about twice what was received, rather than taking the
  announced length up front. A stream that ends first is
  `io.ErrUnexpectedEOF`, on the same error path as before.

With `ReadHeaderTimeout` unset, only the read of the field section changes.

### Tests

`http3/urnetwork_read_header_timeout_test.go`, run with
`go test -run '^TestUrnetwork' ./http3/` at the repository root:

- a stream that sends only a HEADERS frame's type and announced length is
  reset with `H3_REQUEST_INCOMPLETE` once `ReadHeaderTimeout` passes, and its
  handler never runs; upstream never resets it;
- a handler that reads its body only after waiting out `ReadHeaderTimeout`
  still reads it whole, so the deadline ends with the parsed request;
- a field section announcing 64 KiB of which ten bytes arrive never asks for a
  read larger than 4 KiB, where upstream asked for 64 KiB at once; a whole
  section is read exactly, and a stream that ends first is an error.

The upstream http3 suite passes with this change: `go test -count=1
./http3/...` here, with no `-trimpath`, since some of its tests read source
paths at run time.

## The end of an http3 connection's idle timer

`RawServerConn` arms the connection's idle timer when it starts and when its
last request stream ends. Upstream stops it only for a new stream and in
`RawServerConn.CloseWithError`. So a connection that ended any other way, its
peer's close or the QUIC idle timeout, left the timer pending, and a last
stream that ended after the connection armed it again. The pending timer kept
the ended connection in memory, with all that its streams had received and
nobody had read, for up to `Server.IdleTimeout`.

The change, in `http3/server_conn.go`: the timer stops when the connection's
context ends, and `onStreamsEmpty` stops it again where that context has ended
already. The runtime can keep a stopped timer, with its function, for the whole
time it was armed for, so the function reaches the connection only through a
pointer that is cleared at that stop. While the connection lives the timer is
unchanged.

### Tests

`http3/urnetwork_idle_timer_end_test.go`: with an idle timeout of one hour, an
ended connection is garbage once its handler has returned, whether its last
request stream ended before the connection or after it, while the test holds
the stopped timer, as the runtime can. Upstream still holds the connection
after ten seconds in both, and so does a timer that is only stopped.

## One transport over a group of sockets

`ConnGroup`, in the added `urnetwork_conn_group.go`, is the packet conn of one
`Transport` over several UDP sockets bound to one local address and port, such
as the sockets of one SO_REUSEPORT group. No upstream file changes.

The kernel spreads a reuseport group's flows over its sockets by a hash of
each flow's 4-tuple, and moves most of them whenever a socket leaves or joins
the group; a NAT rebinding moves one. With a `Transport` per socket, a moved
flow reaches a transport that doesn't hold its connection IDs, and the client
reconnects only after its idle timeout. The connect front (server LBALT.md
D22 (b), LBALT-IMPL.md §8) serves each group of its public sockets on the
QUIC port through one `ConnGroup` and one `Transport`, so a moved flow keeps
its connection.

A plain `net.PacketConn` fan-in would lose quic-go's per-socket paths, since
`Transport` wraps any conn that isn't OOB-capable as a basic conn, and its oob
conn reads one socket through that socket's `SyscallConn`. `ConnGroup` keeps
them:

- `ConnGroup.Add` wraps each socket as `Transport.init` wraps the conn it is
  given (`wrapConn`): the 7 MiB buffers, the DF bit, ECN and packet info
  reception, batched reads and the GSO probe, so a `*net.UDPConn` is read and
  written through its own oob conn. Each socket is read on its own goroutine
  into one queue of 256 packets; `ConnGroup` implements `rawConn`, so
  `Transport` uses it as it is, and its one listen loop reads the queue.
- A write goes out through one live socket, picked by a seeded hash of the
  destination address and port, so one flow leaves through one socket while
  the group's sockets stay the same. The GSO segment size, the ECN marking and
  the packet info pass to that socket's own write unchanged, and so does every
  error but one: a socket closed under the write (`net.ErrClosed`) is skipped
  for the next. With no socket left the packet is dropped, as the network
  drops one, since a write error ends the connection that wrote; once the
  group is closed, writes fail with `net.ErrClosed`.
- A socket whose read fails leaves the group at once, and its
  `ConnGroupMember` reports the error (`Done`, `Err`); temporary errors are
  retried, as `Transport.listen` retries them. `Add` brings in a replacement
  while the transport serves. `ConnGroupMember.Close` removes and closes one
  socket, and `ConnGroup.Close` every socket.
- The group's capabilities (DF, GSO, ECN) are its first socket's, and a socket
  with others is refused: a connection reads them when it starts, and a GSO
  batch must never reach a socket without GSO.
- The group never closes on its own. `Transport.Close` stops its listen loop
  with a read deadline in the past, as on a socket, and the group keeps its
  sockets until it is closed itself.

### Tests

`urnetwork_conn_group_test.go`, `urnetwork_conn_group_oob_test.go` (darwin,
linux, freebsd) and `urnetwork_conn_group_linux_test.go`, run with
`go test -run '^TestUrnetwork' .` at the repository root. A relay stands in for the
kernel's choice of socket, and for a NAT, so a flow moves between sockets
bound to distinct ports when a test says, whatever the platform's reuseport
delivery:

- a connection keeps echoing when its flow moves to another socket of the
  group, and again after a rebinding changes its source port as well;
- a socket whose reads fail reports the error and leaves the write set, and
  the connection it carried goes on through a sibling;
- one destination's writes leave through one socket, then through another
  once that socket is lost, are dropped without an error with no socket left,
  and fail once the group is closed; a socket closed under a write is skipped;
- a write passes its GSO size, ECN marking and packet info to its socket, and
  a group reports its first socket's capabilities and refuses a socket with
  others;
- every socket is read through its oob conn, with the ECN bits of each
  datagram, and the group's capabilities are a lone socket's;
- `Transport.Close` over the group leaves its sockets read on, and closing the
  group ends them, and its reads, with `net.ErrClosed`;
- on Linux, a GSO batch leaves as segments of the asked size where the kernel
  supports GSO (not run on darwin).

Each fails when its behavior is taken out of `urnetwork_conn_group.go`. The
upstream suite passes with this addition: `go test -short .` here ran 747
tests.

## Per-connection queue limits

A connection holds three queues whose lengths upstream fixes:

- the packets it has received and its run loop has not processed yet, at
  most `protocol.MaxConnUnprocessedPackets`, 256, each in a 1452-byte
  packet buffer;
- the DATAGRAM frames queued for sending, 32, each a copy of the payload;
- the received DATAGRAM frames that `ReceiveDatagram` has not read, 128,
  each a copy of the payload.

At full-size packets that is about 384 KiB of unprocessed packets and
240 KiB of DATAGRAMs that one connection may hold, whatever its flow-control
windows. A phone runs a QUIC connection per peer, six to ten of them in one
memory budget that charges each connection what it can hold (connect
`transport_h3_memory.go`, server LBALTOPT2 R20), so the apps set smaller
queues.

The change:

- `Config.MaxUnprocessedPackets`, `Config.MaxDatagramSendQueueLen` and
  `Config.MaxDatagramReceiveQueueLen`, in `interface.go`. Zero or negative
  takes upstream's length, so a config that does not set them behaves as
  upstream does. `populateConfig` copies them and fills the defaults
  (`config.go`). An unprocessed-packet limit below 32 is raised to 32, one
  more than `protocol.Max0RTTQueueLen`, so a server hands a new connection
  every 0-RTT packet it buffered for it, as upstream requires of the
  constant.
- `connection.go`: `handlePacket` drops a packet beyond the connection's
  limit where it compared with the constant, and the connection builds its
  DATAGRAM queue with its configured lengths.
- `datagram_queue.go`: the queue keeps its two lengths, which
  `newDatagramQueueWithLimits` takes; `newDatagramQueue` keeps upstream's.
  The constants keep their upstream names as the defaults.

A full receive queue drops the newest DATAGRAM frame, and upstream says so only
in a debug log line. An application that reads late, as connect's DATAGRAM
reader does while its client has no room, must count what it lost there.
`Config.DatagramReceiveDropped` is called for each frame dropped, with its
payload's length, on the connection's run loop once the queue's lock is
released. Nothing changes for a connection without it.

### Tests

`urnetwork_queue_limits_test.go`, run with `go test -run '^TestUrnetwork' .`
at the repository root:

- a config that leaves the limits unset, or sets them negative, gets 256, 32
  and 128; set limits are kept; an unprocessed-packet limit of 1 becomes 32;
- a connection's DATAGRAM queue takes its config's lengths, and upstream's
  without them;
- a send queue of three admits three frames and blocks the fourth until one
  leaves; a receive queue of five keeps five of seven frames, and tells of the
  two it drops, with their lengths, and of no other, without an allocation;
- a function told of a drop can read the connection's DATAGRAMs and statistics;
- a connection with a limit of 40 keeps 40 unprocessed packets and drops the
  41st, as upstream drops the 257th.

`config_test.go` lists the fields in `configWithNonZeroNonFunctionFields`,
which fails on a field it does not know, checks the defaults of the three
lengths in `TestConfigDefaultValues`, and that a config's clone and its
populated copy keep the function in `TestConfigClone`.

## A trace of the handshake only

quic-go builds each event of a traced connection, a qlog event with its
frames and, for a long header packet, the datagram's checksum, before it
hands the event to the connection's recorder, so a trace pays that whatever
it keeps. The connect front classifies its whodis handshakes that fail from
a trace of each whodis connection (server `connect/front_quic_trace.go`), and
it wants nothing of an established connection: there, the events cost about
four allocations a packet for the connection's whole life.

`HandshakeOnlyTrace`, in the added `urnetwork_handshake_trace.go`, is an
optional interface of the `qlogwriter.Trace` that `Config.Tracer` returns:
`HandshakeOnly() bool`. When the handshake completes, the connection's
`handleHandshakeComplete` (`connection.go`, one deferred call that runs
before `HandshakeComplete` closes) asks it, on the run loop. When it reports
true:

- the connection's sent packet handler, its congestion controller and its ECN
  tracker (`ackhandler.StopRecording`, which `congestion.StopRecording`
  serves), its crypto setup and 1-RTT keys (`handshake.StopRecording`) and
  its path MTU discoverer drop the recorder, each in an added
  `urnetwork_stop_recording.go` or the new file, so none of them builds an
  event from then on; a congestion controller built after a path migration
  takes the handler's recorder, which is then none;
- the connection drops its own recorder and closes it, under
  `receivedPacketMx`, since `handlePacket` reads and records through it on
  the transport's goroutine under that lock. `run` then finds no recorder to
  close, and the connection records no `ConnectionClosed`.

A trace that doesn't implement the interface, or reports false, records the
connection's whole life as before, and an untraced connection is untouched.
An http3 producer, which http3 adds only to a trace that supports its schema,
is http3's and keeps recording.

### Tests

`urnetwork_handshake_trace_test.go`, run with `go test -run '^TestUrnetwork'
.`, and `urnetwork_stop_recording_test.go` in `internal/ackhandler`,
`internal/congestion` and `internal/handshake`:

- over real connections on loopback, a handshake-only trace on a server and
  on a client records the handshake, is closed once when it completes,
  before `HandshakeComplete`, and gets no event for 100 KB of data, the
  path MTU discovery or the close;
- a trace without `HandshakeOnly`, and one reporting false, gets 1-RTT
  packets after the handshake, RTT samples and the close, an event for every
  packet the connection sent (`ConnectionStats().PacketsSent`), and is closed
  once, with the connection;
- `endHandshakeOnlyTrace` drops the recorder of every part of a connection,
  the path MTU discoverer's included, which loopback may never exercise;
  each part then records nothing, and a trace that doesn't opt in keeps
  every recorder;
- each `StopRecording` stops its part's events, a congestion controller
  built after a migration included, and leaves a part of another type.

Each fails when its stop is taken out. `BenchmarkUrnetworkHandshakeOnlyTrace`
streams 1000-byte writes to a server: a handshake-only trace allocates what
an untraced connection does (16 to 17 allocations and about 690 bytes a
write) and gets no event, where a trace of every event costs 20 to 21
allocations and about 1,060 bytes, with 1.3 to 1.4 events a write.
## A canceled dial closes

`Transport.doDial` waits for the handshake, the dial's context, or the end of
the connection's run loop. When the context ended first, upstream destroyed
the connection (`conn.destroy(nil)`), which sends nothing. A server that had
the client's Initial then held the handshake until its handshake idle timeout.
URnetwork's clients cancel dials routinely: a race's losers, an api request
another route answered, a carrier a better one preempted. On the lb_alt front
about 98% of whodis handshakes failed, 97% of those by the front's idle
timeout, while the same clients completed QUIC on 443 (server, 2026-11-21).

The change, in `transport.go`:

- A canceled dial closes the connection as a local close does: `closeLocal`
  with application error 0. As for any local close, quic-go sends a
  CONNECTION_CLOSE once the connection's first packet is out, and nothing
  before, when the server holds no state. In the Initial and Handshake packet
  spaces it goes out as a transport CONNECTION_CLOSE with APPLICATION_ERROR
  (RFC 9000 §10.2.3), which the server records as the peer's close, the
  front's `peer_closed`.
- The run loop writes the close, as it writes every close. The canceled dial
  waits for the run loop at most `canceledDialCloseWait` (100 ms) and returns
  `context.Cause(ctx)` as before. A write that blocks longer, on a full socket
  buffer or a paced packet conn such as connect's DNS translation, completes on
  the run loop after the dial returns; `Transport.Close` waits for it, as it
  waits for every connection's run loop.
- The closed connection keeps its connection IDs for three PTOs and answers
  late packets with the close, as after any local close. Upstream's destroy
  removed them at once.

Nothing changes for a dial that completes or fails on its own.

### Tests

`urnetwork_canceled_dial_close_test.go`, run with `go test -run '^TestUrnetwork' .`
at the repository root. A relay forwards the client's datagrams to an early
listener and drops the server's, so the server holds a handshake the client
can never complete:

- a dial canceled once the server has accepted the early connection ends that
  connection with the client's APPLICATION_ERROR close, marked remote; upstream
  leaves it open until the idle timeout, 60 s here;
- with every socket write from the cancellation on blocked, the dial still
  returns, the server sees no close while the write is held, and sees the
  client's close once it is released; upstream writes no close, and a wait on
  the run loop with no bound never returns.

## A connection that ends before it is queued

For each new connection the server starts a goroutine that waits until the
handshake completes (for a `ListenEarly`, until the connection is ready), or the
connection ends, and then queues it for `Accept`. On a busy host the goroutine
can run only after both have happened, and its select then takes one of the two
at random. So it was chance whether `Accept` returned a connection that its
client closed right after the handshake. One that ends while it waits in the
queue is always returned.

The change, in `server.go`: when the connection has ended, the goroutine asks
whether it was ready before that, and then queues it. One that ended before it
was ready stays out of the queue, as before.

### Tests

`urnetwork_accept_ended_test.go`: as many connections as the queue holds, each
completed and then ended, are all queued, for a `Listen` and for a
`ListenEarly`; one that ended before it was ready is not. Upstream's
`TestClosedConnectionsInAcceptQueue` accepts such a connection. Here it waits
for the server to complete the handshake and to process the close, in place of a
fixed 25 ms.

## A packet the system has no room for

macOS and iOS refuse a UDP write with ENOBUFS while the output queue of the
interface is full, and Windows has WSAENOBUFS; Linux drops the packet without
an error. Upstream ends the connection on every write error but EMSGSIZE, so a
queue that was full for a moment in an upload closed the connection. The send
queue now takes a write refused for want of room as a lost packet
(`isSendNoRoomErr`): loss recovery sends it again, and congestion control slows
down. Every other error still ends the connection at once. A queue that
stays full for 5 s ends it too (`sendNoRoomLimit`), with the error of the first
refusal: its idle timeout counts from the last packet that came, and the peer
goes on sending until its own, so without the limit an upload stood still for up
to 47 s with 20 s on both ends. The limit is that short because a window client
of connect gives up an exit 12 s after its last acknowledgement while the exit's
connection is up. A packet that gets through starts the limit anew, and at the
limit the first refused packet is written once more, so a connection that has
nothing else to send isn't ended for a queue that is free again. Of a refused
batch (GSO, up to 20 KB) only the first packet is kept and written once more: it
tells as well whether there is room, and loss recovery sends all of them again. A
queue with room for a packet and none for a batch so keeps the connection.
`SendNoRoomCount` counts these packets for the process, and a connection's
`Config.SendNoRoomHook` is called for each of its own.

### Tests

`urnetwork_send_no_room_test.go`, on a fake clock: the send queue goes on after
the two errors and counts them, and ends on eleven others; it ends at the limit
with the first error, starts the limit anew after a packet that gets through, and
outlives a lone refused packet. Of a refused batch it keeps one packet: it
outlives a queue that refuses batches alone, with each refusal counted, and ends
at the limit when a single packet is refused too. A connection over a simulated
network outlives three refused writes in an upload, and a queue that is full for
4 s, and delivers all of it; one whose every write is refused ends at the limit,
with its writes counted, each told to the connection's hook.

The tests inject the error. It is from the systems' documentation and code, not
from the field: 24 s of writes to loopback on macOS, 4.2 million packets with
three sizes of the socket's send buffer, never got it, and no interface's queue
was filled. `SendNoRoomCount` tells whether it happens.

## A Write that waits at Close

A stream's `Close` must not be called beside its `Write`. Where it is, a Write
still waiting at Close was not woken by the end of the connection, because
upstream stores the connection's error only for a stream that wasn't closed. The
end of the connection now ends such a Write too, with its error
(`closeForShutdown` in `send_stream.go`), and gives back the frames the stream
still held, as it does for a stream that wasn't closed. A Close beside a Write
is still wrong: until the connection ends, the Write goes on waiting, and the
stream's end follows the Write's data.

### Tests

`urnetwork_waiting_write_test.go`: a Write that waits after Close, before and
after a part of it was sent, returns the connection's error; the stream's
frames, one lost and queued to be sent again and one not sent yet, go back to
the free list once each, the frame in flight doesn't, and the stream touches
none of them afterwards, which the race detector checks; and connections over a
simulated network that lose packets end at twelve moments beside such Writes,
every Write returns, and what later connections send in those frames arrives
intact.

## A census of timer changes

A Reset of a Go runtime timer that is pending, or still in its P's heap as a
zombie, marks the timer modified, and once the earliest modified deadline on a
P passes, that P's next timer check walks its whole heap
(`runtime.(*timers).adjust`). A P's walks therefore follow the shortest
horizons among its frequent modifications, not their CPU, so a CPU profile
can't name what sets them off. On 2026-11-23 the connect processes of one
block walked their heaps for 7.4–13.8% of their CPU, against 2.1–2.3% on the
other blocks (server CPUOPT7.md §10.3.1). The census counts, on a sample, the
changes quic-go makes to runtime timers on its hot paths, by where it makes
them and how far ahead each changed timer is due, so the server's counters can
name the sources (server CPUOPT7.md §11).

The change:

- `urnetwork_timer_census.go` adds `TimerCensus`, a sample period (a positive
  power of two) and a `Record` function; `SetTimerCensus`, which installs one
  for the process or removes it; `TimerCensusSite`, a fixed set of four sites;
  and `TimerCensusReset` and `TimerCensusStop`, which the counted code and
  `http3` call. Without a census a counted change costs an atomic load. With
  one, the change is sampled from the calling thread's random source
  (`math/rand/v2`), with no lock or allocation, and only a sampled change
  calls `Record`, with the sample period as its count.
- A stream's Read, Peek and Write (`receive_stream.go`, `send_stream.go`)
  count each Reset of the call's deadline timer, with the time then left to
  the deadline, and the timer's stop as the call returns when it is still
  pending. The stream keeps its timer for its later calls (see a message's
  scratch below): the timer its first wait ever creates is an insert, and
  isn't counted, and a later call's first wait Resets it, counted. Every Reset
  is counted as a possible modification, though one after
  a wait that never blocked, because a wake was already queued (such as the
  wake `SetReadDeadline` leaves), finds the timer in no heap and is an insert;
  the census can't tell the two apart.
- The run loop timer (`connLoopTimers`): `resetTimer` counts the `Reset` of a
  timer that may still be in a heap, the active timer moved when every timer
  is in use or a parked one whose time passed, with the time then left to the
  deadline (see the run loop timer above). A kept timer, one that fired and is
  re-armed, and a new one count nothing.
- An http3 server connection's idle timer (`http3/server_conn.go`) counts the
  Reset when the connection's last request stream ends, with the idle timeout,
  and the stops of a pending timer when a request stream starts and in
  `CloseWithError`.
- A stop is counted only when `Stop` reports the timer pending.

Not counted, as neither hot nor a move of a pending timer: the run loop
timer's stop as the run loop ends, once a connection; a path probe's timer,
stopped and replaced each probe; the closed connection's retirement
`AfterFunc` and a canceled dial's close wait, both new timers; the
`ConnGroup`'s timer for a read under a read deadline, which only
`Transport.Close` sets; and the read deadlines a `Transport` sets on its
packet conn as it closes.

Nothing else changes: each counted call makes the timer calls it made before,
a Reset with the same duration and a Stop at the same point, so every timer
fires when it did.

### Tests

`urnetwork_timer_census_test.go` and `http3/urnetwork_timer_census_test.go`,
run with `go test -run '^TestUrnetwork' . ./http3/` at the repository root.
Each installs a census with a sample period of 1 and counts only the changes
the goroutines of its synctest bubble make, since the census is process-wide:

- under virtual time, a Read, a Peek and a Write that wait under a deadline
  record one Reset for each wake that leaves them waiting, with the time then
  left to the deadline, and one stop of their pending timer as they return;
  one that its deadline ends records no stop;
- `resetTimer` records a Reset when it moves the active timer with every
  timer in use, or re-arms a parked one whose time passed, and nothing for a
  kept timer, a re-armed one that fired, or a new one;
- over a simulated network, a request on an http3 connection records a stop
  at its start and a Reset with the idle timeout at its end; a request beside
  a held one records neither; the connection's close records a stop;
- a sample period that is not a positive power of two, or no `Record`, is
  refused; a removed census records nothing; a census with a period of 8
  records about one change in 8, each as 8.

Each fails when its count is taken out, and the stop tests fail when a stop is
counted whether or not the timer was pending. The upstream suite passes with
this change: `go test -short .` here ran 768 tests (three of them Linux-only
GSO tests, skipped on darwin), and `go test -short ./http3/` 301.

## A send flight hook

connect's send flight (`installQuicSendFlightWithLimits`) retains the STREAM
and DATAGRAM data a connection of a phone's carrier sends until it is
acknowledged or lost, and charges it to the carrier's budget. It must hear
each 1-RTT packet sent with its frames, each ACK and STOP_SENDING received,
and each packet that was lost or that a probe timeout took the frames of, for
the connection's whole life. It heard them from the connection's qlog
events, and quic-go builds each event of a traced connection before a
recorder sees it: about 3.2 KiB a stream message round trip on the iOS window
carrier, for as long as the connection lived (2026-12-17).

`SendFlightHook`, in the added `urnetwork_send_flight_hook.go`, hears the same
as plain values. `Config.SendFlightHook` makes one for each connection, called
as `Config.Tracer` is, with the same arguments, and `Conn.SendFlightHook`
returns it. The hook is called where qlog records the events it mirrors, right
after the qlog call when the connection has a recorder too, in the same
order, whether or not it has one. `MovedPacket` mirrors none:

| Call | qlog event | Where |
|---|---|---|
| `SentPacket` | `packet_sent` of a 1-RTT packet, every frame by kind: STREAM (stream, offset, length, fin), DATAGRAM (length), RESET_STREAM (stream, reliable size), ACK, CONNECTION_CLOSE, PING, STOP_SENDING, other | `connection_logging.go`, before loss recovery registers the packet |
| `ReceivedPacket` | `packet_received` of a 1-RTT packet, its ACK (ranges) and STOP_SENDING (stream) frames in order | `connection.go`, `handleFrames`, once the frames are handled |
| `LostPacket` | `packet_lost` of a 1-RTT packet | `sent_packet_handler.go`, `detectLostPackets` |
| `MovedPacket` | none: a probe timeout or a path migration took an outstanding 1-RTT packet's frames | `sent_packet_handler.go`, `QueueProbePacket` and `MigratedPath` |
| `MTUUpdated` | `mtu_updated` | `mtu_discoverer.go` |
| `Closed` | `connection_closed`, unless the connection is recreated | `connection.go`, `handleCloseError` |

So a flight fed by the hook and one fed by qlog hear the same at the same
points, and release the same retained data, once both are told of the packets
moved (connect `TestQuicSendFlightHookReleasesWhatTheQlogPathReleases`).

A probe timeout takes the oldest outstanding packet's frames
(`QueueProbePacket`): STREAM and control frames go to retransmission, DATAGRAM
frames are dropped. qlog doesn't record it, so until 2026-12-22 the hook
mirrored `loss_timer_updated`, `pto_count_updated` and `metrics_updated`, and
the send flight worked out what had moved from the packets in flight after
each probe. It could not when the probe held nothing but an ACK, which changes
no metric: the oldest packet held only a DATAGRAM, and an ACK was due. The
flight then failed and closed the connection. `MovedPacket` says which packet
moved, so the hook makes the three calls no more.

The change:

- `urnetwork_send_flight_hook.go`: the hook, its packet and frame types,
  `Conn.SendFlightHook`, and the connection's side: the factory call
  (`initSendFlightHook`, from both constructors once the sent packet handler is
  built), the sent packet's frames, and the received packet's ACK and
  STOP_SENDING frames, which `handleFrames` collects as it parses them (an
  ACK's ranges copied, as the frame parser reuses its ACK frame). The packet
  and frames of a call are the connection's, reused, so a call allocates
  nothing once they have grown to a packet's frames. Sending and receiving
  keep their own.
- `internal/ackhandler/urnetwork_send_flight_hook.go`: the loss recovery
  calls, an interface the public hook's method set includes, and
  `SetSendFlightHook`. `sent_packet_handler.go` makes each call as a block of
  its own: `LostPacket` right after the qlog record, `MovedPacket` before the
  packet's frames are queued for retransmission.
- `connection.go`: the hook state embedded in `Conn`, the factory calls, the
  MTU discoverer's hook, the received packet's number and size, the
  collection in `handleFrames`, which keeps parsing a packet whose handling
  failed when the hook hears it, as it does for qlog, and `Closed`;
  `connection_logging.go`: `SentPacket`; `mtu_discoverer.go`: `MTUUpdated`.
- `Config.SendFlightHook` (`interface.go`), copied by `populateConfig`.

The hook doesn't stop with a handshake-only trace (`HandshakeOnlyTrace`),
which drops only the connection's recorders. Nothing changes for a
connection without a hook. DATAGRAM frames carry no id: a hook matches a sent
DATAGRAM frame to what it queued by order and length, as quic-go's DATAGRAM
queue is first in, first out.

### Tests

`urnetwork_send_flight_hook_test.go`, run with `go test -run '^TestUrnetwork' .`,
and `internal/ackhandler/urnetwork_send_flight_hook_test.go`:

- over a simulated network in a synctest bubble whose router drops two data
  packets and then blackholes the client for two seconds, each connection's
  hook, the client's and the server's, hears each event of the kinds it
  mirrors that the connection's qlog trace records, the same, right after it:
  STREAM, DATAGRAM, RESET_STREAM and STOP_SENDING frames, ACK ranges, losses
  and the close; and it hears the packets the probe timeouts moved;
- a DATAGRAM is all a client has outstanding when its probe timeout expires,
  with a received packet to acknowledge: the hook hears that packet moved, and
  then a probe that holds only the ACK;
- a handshake-only trace stops with the handshake and the hook hears the
  established connection and its close;
- the factory is called once a connection with the arguments its tracer
  gets, the connection returns its hook, and a connection without one works;
- telling the hook of a sent packet, and collecting and telling it of a
  received one, allocates nothing;
- a sent packet handler tells the hook of each packet lost right after its
  qlog record, through reordering and time threshold losses and the loss
  timer, and of each packet that two probe timeouts and a path migration
  moved, and makes the same calls with no recorder; with a hook and no
  recorder it allocates what it does with neither.

The upstream suite passes with this change: `go test -short ./internal/ackhandler/ . ./http3/`.

## A message's scratch

connect's scratch memory bounds (`memory_bound_scratch_transport_test.go`)
require a message round trip on a live h3 carrier, a stream message or a
DATAGRAM each way, to allocate nothing: it is charged to no ledger, and on a
phone what an operation allocates and drops counts toward the footprint until
the collector runs. On 2026-12-18 a stream message round trip allocated
2.4-2.6 KiB on the iOS window carrier and a DATAGRAM round trip 2.9-3.2 KiB,
most of it in quic-go. These changes take quic-go's share out, each as it
stood: the run loop's timers (see the run loop timer above), then:

- The deadline timer of a stream (`send_stream.go`, `receive_stream.go`). A
  Write, Read or Peek that waits under a deadline made a timer for the call,
  and deferred its stop in a closure inside its loop, which the runtime
  allocates. The stream now keeps the timer it makes at its first wait
  (`SendStream.deadlineTimer`, `ReceiveStream.deadlineTimer`, Read and Peek
  never being concurrent) and Resets it at a later call's first wait; a call
  stops it as it returns when it armed it, in one deferred closure at the
  top of the call. Each wait fires at the deadline it did. A later call's first
  wait Resets a timer that its last call stopped, which may still be in its
  P's heap until its time, where upstream inserted a new one; the deadlines
  connect sets are seconds out, and the census counts each such Reset.
- A received STREAM frame's callback (`receive_stream.go`,
  `internal/wire/stream_frame.go`). The frame sorter takes a callback that
  puts the frame back once its data is read, and the stream passed the
  frame's `PutBack` method value, a closure allocated for each frame.
  `StreamFrame.PutBackFunc` returns `PutBack` as a func value made once for a
  pooled frame, which the pool reuses, and none for a frame not from the
  pool, whose `PutBack` does nothing.
- Free lists that collections don't empty (`internal/utils/urnetwork_free_list.go`).
  Packet buffers, STREAM frames and sent packets came from `sync.Pool`s, and
  a collection empties every pool: it drops what a pool held two collections
  ago, and the first `Get` or `Put` on each pool after it allocates the pool's
  per-P array and its first chain links again, so a connection allocated for
  its first messages after each collection, and what the pools held was
  bounded by nothing but the collections. `utils.FreeList` keeps up to a fixed
  count of free items in four shards, each behind its own lock (a first pass
  skips a shard another goroutine holds), in front of a `sync.Pool` that
  takes what doesn't fit, as it took all of it. A `Get` that finds the list
  empty and makes a new item also makes as many as the list ever made, or at
  least a list's least growth (`GrowAtLeast`), into the list, up to its
  count, so a growing working set makes its items in a few steps and keeps as
  many again as its largest. The counts, the same on every platform: 64
  packet buffers of 1,452 bytes (about 93 KiB), 16 made ahead at the first
  miss, a send queue's and a read batch's worth, and 16 of 20 KiB for GSO
  batches, 10 made ahead, what a send queue, its write and the batch being
  packed hold (`buffer_pool.go`), 64 STREAM frames with their 1,452-byte
  buffers (`internal/wire/pool.go`), 256 sent packets
  (`internal/ackhandler/packet.go`). What a process holds free is bounded by
  them while it uses no more; a burst beyond them goes to the pools, as
  before.
- Free list counts sized from the memory budget (`urnetwork_free_list_scale.go`,
  `internal/utils/urnetwork_free_list.go`). The owner's rule is that every
  scratch allocation is bounded and counted, sized from the memory budget, the
  same rule on every platform. Each list registers its name and the heap an
  item retains (`Register`); `SetFreeListScale(scale)` sets every registered
  list's count to its own times the scale, rounded, and no fewer than its
  floor: four items, its least growth or what it prefilled, whichever is
  most, so a connection's steady working set still fits. A scale outside
  (0, 1] is 1, the counts above, which a process that never calls it keeps.
  A list's count is atomic: one lowered holds what it held until Gets take
  it, a `Put` beyond it goes to the list's `sync.Pool`, and nothing waits; a
  `Put` takes a place within the count before a shard's room, so a list never
  holds more than its count. `FreeListHeld` returns the items the lists hold
  and the heap they retain, allocating nothing, and `FreeListStats` each
  list's: each item counts at the allocator's size classes
  (`AllocatedByteCount`, 1,536 bytes for a 1,452-byte buffer) and as large as
  it is when it enters the list, so a sent packet counts with the frame slices
  it grew, and a STREAM frame with its callback once it was received. What a
  list's `sync.Pool` holds beyond its count is the collector's, and not in
  it. The lists' item sizes are package variables, set as the process
  starts from a copy of the runtime's size classes
  (`internal/utils/urnetwork_size_classes.go`), allocating nothing: init
  memory is spent before the ios network extension does anything, and
  learning each size by allocating one took 25,344 bytes of quic-go's inits,
  20 KiB of it for a large packet buffer. connect
  calls `SetFreeListScale` from `SetMemoryBudget` with its memory target's
  scale (the target over 64 MiB, at most 1): a 32-MiB iPhone tunnel holds 32
  packet buffers, 10 large ones (their floor), 32 STREAM frames, 128 sent
  packets, 32 DATAGRAM buffers and frames and 32 of each window update frame
  at most.
- A sent packet's frame slices (`packet_packer.go`,
  `internal/ackhandler/packet.go`, `sent_packet_handler.go`). The packer
  composed each 0-RTT and 1-RTT packet's control frames, DATAGRAM and STREAM
  frames in new slices, which the sent packet then held until it was
  acknowledged or lost. It now composes them in two slices of its own
  (`appDataFrames`, `appDataStreamFrames`), reused for each packet, which
  composing the next one first empties (`dropAppDataFrames`), so they keep no
  acknowledged packet's streams reachable, and
  `SentPacket` copies them into the sent packet's own slices, which a free
  packet keeps, emptied, for its next use; slices are made with room for four
  frames (`PacketFramesCap`), a new packet's included. The connection
  registers a packet, so its frames are copied out, before it composes the
  next; a coalesced packet holds one 0-RTT or 1-RTT packet at most.
- The sent packet history's array (`sent_packet_history.go`). As its first
  packets leave, the history moves the start of its slice forward in its
  array, so the slice's capacity shrinks until an append grows a new array.
  `appendPacket` moves the packets back to the array's start instead when they
  fill at most half of it (`packetsArray`), and a history that empties starts
  again at the array's start, so a history reuses one array while it holds no
  more than half as many packets as the array.
- DATAGRAM payloads in free buffers (`datagram_queue.go`, `connection.go`,
  `packet_packer.go`, `internal/wire`). A DATAGRAM was copied three times into
  new slices: `SendDatagram` copied the payload into a new frame to queue it,
  the frame parser copied a received payload out of the packet, and the
  receive queue copied it again for `ReceiveDatagram`. Now:
  - `SendDatagram` copies the payload into a free frame's free buffer
    (`getDatagramFrame`; buffers hold 1,452 bytes, the largest packet's
    payload, as a DATAGRAM frame fits in one packet; a larger payload gets a
    buffer of its own, never kept). The packer gives the frame a handler
    (`datagramFrameHandler`) that gives it back with its buffer once the
    packet that carried it is acknowledged or lost, which is as long as the
    sent packet held the frame before; a frame the packer discards unsent
    goes back at once (`datagramQueue.Discard`), and one the queue refuses as
    it closes too. DATAGRAM frames are still never retransmitted.
  - `FrameParser.ParseDatagramFrame` returns the parser's own frame, reused,
    whose `Data` is the packet's, as it reuses its ACK frame; the connection
    handles the frame before it releases the packet.
  - The receive queue copies the payload, only when it has room for it, into
    a free buffer once the application has given one back with the added
    `Conn.ReleaseDatagram`, and into a slice of its length, as before, until
    then, and keeps its payloads in a ring (`ringbuffer.RingBuffer`) rather
    than a slice that moved forward and grew again. `ReceiveDatagram`
    returns that buffer, the application's as every payload was;
    `ReleaseDatagram` gives it back once the application is done with it,
    which connect does once it has copied the fragment into its message. A
    payload never given back is left to the collector, and an application
    that never gives one back receives slices of its payloads' lengths, as
    it did; one that does receives payloads with the buffer's capacity,
    1,452 bytes.
  - 64 free buffers and 64 free frames are kept (`utils.FreeList`), the same
    on every platform.
- Window updates and MTU probes. A connection and its streams made a new
  MAX_DATA or MAX_STREAM_DATA frame for each window update they sent as data
  was read, the frame parser a new one for each it received, and the packer a
  new slice for each MTU probe. Now an update to send comes free
  (`wire.GetMaxDataFrame`, `wire.GetMaxStreamDataFrame`, 64 of each kept, 8
  made as the process starts, `FreeList.Prefill`, as a connection sends its
  first only once a window's worth is read) and goes back once the packet
  that carried it is acknowledged (the app data ack handler of
  `retransmission_queue.go`, `wire.PutWindowUpdateFrame`); a lost one is
  queued again, the same frame, as before. A received one is parsed into the
  parser's own frame, reused, as the connection keeps none of a window update
  it handles. A qlog event holds a copy of either (`toQlogFrame`), as it does
  of an ACK frame: a recorder may encode it later, in its own goroutine
  (`qlogwriter.FileSeq`). An MTU probe is packed in the packer's slice
  (`appDataFrames`), as the connection registers the probe at once.
- A socket read and written with no address allocated (`sys_conn_oob.go`,
  `urnetwork_batch_reader*.go`). An oobConn read its socket with x/net's
  `ReadBatch`, which parses every packet's sender into a new `net.UDPAddr`,
  and wrote with `WriteMsgUDP`, which makes a new `syscall.Sockaddr` for
  every packet: three allocations a packet. A packet conn that isn't itself
  a batch conn is now read with a reader of its own: on Linux, any such conn,
  the same `recvmmsg` through its raw conn into the same buffers as x/net,
  with headers made once, waiting on the socket the same way (`RawConn.Read`)
  and returning the same errors (`os.NewSyscallError("recvmmsg", …)`); on
  darwin and freebsd, where x/net reads one message with `recvmsg`, a
  `*net.UDPConn`, or a wrapper's that it returns as the added
  `NetUDPConner` (`NetUDPConn() *net.UDPConn`), one message with
  `ReadMsgUDPAddrPort`; any other conn as before. The sender's address is made as x/net makes it, a
  4-byte IP for an IPv4 socket address and a 16-byte one otherwise, with the
  zone named by its interface, and the last sender's is handed on again
  while packets come from it (a `net.Addr` is never written to). A
  `*net.UDPConn`, or a `NetUDPConner`'s socket, is written with
  `WriteMsgUDPAddrPort`, to the address unmapped, which writes to the same
  socket address `WriteMsgUDP` did on an IPv4 or an IPv6 socket; an address
  with no IP still goes through `WriteMsgUDP`, and so does any other conn,
  through its own `WriteMsgUDP`, so a wrapper that names no socket sees its
  writes as before. A wrapper that only caps its socket's buffer sizes, as
  connect's carriers' do, names its socket so its packets are read and
  written directly. A conn that brings its own `ReadBatch` is read as
  before. One difference on darwin and freebsd: an `EINTR`, which x/net
  returned as an error that closes the transport, is retried by the net
  package.

### Tests

`urnetwork_scratch_alloc_test.go`, run with `go test -run
'^TestUrnetworkScratchAlloc' .` at the repository root: an established client
and server on a simulated network in a synctest bubble exchange 64 stream
messages of 4 KiB, each written and read whole under a deadline, and 64
DATAGRAMs of 500 bytes, each way, after 32 to warm up, with every allocation
sampled (`runtime.MemProfileRate` 1); each test reads the bytes allocated under
or by the functions it names, both endpoints counted:

- `TestUrnetworkScratchAllocConnTimer`: nothing under `resetTimer` (1,038
  bytes a stream message with a new timer for each deadline);
- `TestUrnetworkScratchAllocStreamDeadlineTimer`: nothing allocated by a
  stream's Write, Read or Peek themselves (1,130 bytes a stream message with a
  timer for each call);
- `TestUrnetworkScratchAllocReceivedStreamFrame`: nothing allocated by
  `handleStreamFrameImpl` (128 bytes a stream message, a closure for each
  frame);
- `TestUrnetworkScratchAllocFreeLists`: nothing allocated under a
  `sync.Pool` after the collection before the counted messages (206-337
  bytes a stream message with the pools alone).

- `TestUrnetworkScratchAllocSentPacketFrames`: nothing allocated by the
  framer's `Append`, the packer's composition, `SentPacket` or the history
  (258-321 bytes a stream message with new slices);
- `TestUrnetworkScratchAllocDatagramPayloads`: nothing allocated by
  `SendDatagram`, the DATAGRAM frame's parse or the receive queue, each
  payload given back with `ReleaseDatagram` (3,248 bytes a DATAGRAM round
  trip with three copies, both endpoints).

- `TestUrnetworkScratchAllocWindowUpdates`: nothing allocated for window
  updates sent and received or for MTU probes (192-224 bytes over the 64
  messages with new frames).

`urnetwork_packer_frames_test.go`: eight streams whose frames left in one
packet are unreachable once they are closed and acknowledged, the connection
open, and composing an ACK-only packet, nothing, or an MTU probe drops the
frames of the packet before.

`urnetwork_qlog_window_updates_test.go`: two window updates of a kind in one
received packet are logged each with its own values, a sent one's event keeps
its values once the packet is acknowledged, and a `FileSeq` encoding in its
own goroutine writes each packet's values while later packets are parsed, with
no race under `-race`.

`urnetwork_batch_reader_test.go` (darwin, linux, freebsd): batches of
packets written and read between two loopback sockets through oobConns, on
IPv4 and IPv6 and through a wrapper that names its socket, carry their
payloads and senders' addresses and allocate nothing once the free buffers
hold them (24 allocations a batch of eight with x/net's reads and
`WriteMsgUDP`); a wrapper that names no socket is written through its own
`WriteMsgUDP`. The oobConn tests of ECN, packet info,
dual-stack senders and batched reads in `sys_conn_oob_test.go` run through
the new reader on Linux.

`urnetwork_datagram_buffers_test.go`: until the application gives a payload
back, payloads are received into slices of their length; after, a received
payload the application keeps never shares a buffer with one received after
it, before or after others are given back, and one given back is free again,
a foreign slice left alone; a sent frame goes back with its buffer once
acknowledged, lost or
discarded, and a payload larger than a buffer gets its own, never kept.
`internal/wire/urnetwork_datagram_frame_test.go`: the parser returns its own
frame, reused, over the packet's bytes, allocating nothing.

`internal/ackhandler/urnetwork_sent_packet_history_test.go`: packets sent three
at a time and acknowledged but for two are tracked as before, and the history
allocates nothing for them once its array holds them (one allocation a step
without `appendPacket`).

`urnetwork_free_list_scale_test.go`: at a scale of half every list's count
is half its own or its floor, 100 packet buffers given back leave the list
holding 32, `FreeListHeld` sums what `FreeListStats` reports, and at 1, or a
scale out of range, the lists' own counts are back.

`urnetwork_free_list_held_test.go`: in a fresh process, each list filled to
its count reports the live heap it retains, sent packets with slices as they are
made and grown.

`internal/utils/urnetwork_free_list_test.go`: the items put back are got again
after two collections with none made; the list holds at most its count; a
miss makes as many again into the list, or its least growth, up to its
count; eight goroutines getting and putting at once leave a consistent
count; a registered list's count follows the scale down to its floor and
back, keeping what it held past a lowered count until Gets take it; a
registered list counts the bytes of items of different sizes as they enter and
leave it.

`internal/utils/urnetwork_size_classes_test.go`: `AllocatedByteCount`
allocates nothing (one allocation of the size for each call when it learned
a size class by allocating it), and gives what the runtime allocates for
every size through 64 KiB, which takes every size class, and at page
boundaries through 4 MiB, so a toolchain whose size classes differ from the
copy fails.

`urnetwork_init_allocation_test.go`: the inits of the quic-go packages the
ios network extension links, built as the sdk builds the extension's for its
init budget (`TestIosExtensionInitAllocationBudget`) and run with
`GODEBUG=inittrace=1`, stay within their budgets, the root package's 3,984
bytes among them (27,600 when the lists learned their sizes by allocating).

## The loss detection timer

Two upstream corrections that came after v0.61.0:

- 46be075b (#6410): the PTO timer isn't armed while a loss time is set
  (RFC 9002, Appendix A.8);
- 9e5983c6 (#6518): the loss timer isn't canceled while a loss time is set.

An update to an upstream version that has them takes upstream's file.

### Tests

Upstream's, in `internal/ackhandler/sent_packet_handler_test.go`, and
`internal/ackhandler/urnetwork_loss_timer_test.go`: after each timeout the
timer is ahead with a path probe outstanding, and over random sequences of
packets, probes, losses and migrations no timer fires twice at one time and
the timer is set while a packet has a loss time.

## A session state for each client connection

crypto/tls hands every connection that resumes a session the one state its cache
holds. A connection that does without 0-RTT says so by setting that state's
`EarlyData` to false, and crypto/tls then reads it to decide whether to offer
0-RTT. So connections that resumed the same session at the same time raced on
it, and one dialed with `Dial` took 0-RTT from one dialed with `DialEarly`,
whichever came first.

The change: `NewCryptoSetupClient` puts the config's session cache in a wrapper
that hands out a copy of the state. The cached one is never written, and the
caller's config keeps its own cache. The ticket, `Extra` and all other values are
the cached ones.

### Tests

`internal/handshake/urnetwork_session_state_test.go`: of two connections held at
the event that hands them the same session, the one that asks for 0-RTT gets it,
whichever continues first; two that continue at once hold two states; and the
copy's encoding and ticket are the cached ones.

## The qlog code version

A qlog trace header names quic-go's version (`code_version`), and upstream
read it from the build info in `qlogwriter`'s init. The read parses the whole
module list: 13,848 bytes of the ios network extension's init memory, which is
spent before the extension does anything, and nothing there writes a trace
header (connect records quic-go's events in a `Trace` of its own). The
version is now read once, for the first header (`codeVersion`); a version set
with `-ldflags -X` is kept as before, and a header names the same version.

### Tests

`urnetwork_init_allocation_test.go` holds `qlogwriter`'s init to nothing: it
has no line in the init trace, and had one of 1,864 bytes in the test's
program, whose build info lists fewer modules than the extension's. The
upstream `TestTraceMetadata` reads the headers.
