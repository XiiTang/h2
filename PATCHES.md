# Boundless HTTP/2 patches

Based on upstream v0.4.21. The release supplies the nonzero GOAWAY stream
ID refusal, shutdown stream cleanup and missing :status refusal. The overflow
fixture retains its explicit Store teardown. Upstream's idle GOAWAY arbitration
selects the received frame with its original last stream id, reason and debug
data. Live streams retain the release's I/O outcome selection.

## Upstream fixes carried until the next release

Both are merged on upstream master after v0.4.21 and retire when a release
carries them.

- Upstream commit 025dae27c ("preserve header size and validation size
  across CONTINUATION frames"): `HeaderBlock::load` keeps one `DecodeState`
  across a block's fragments. Its decoded size counts every field, including
  fields discarded once the block is over the limit, so the four-times abuse
  bound ends the connection with ENHANCE_YOUR_CALM even when no fragment alone
  crosses it. Pseudo-header order and malformed fields are judged across the
  whole block. The cherry-pick keeps this fork's header-list rule below: the
  block is marked over the header list size only when the decoded size
  exceeds the limit (upstream marks it at the limit), and the separate
  `is_over_header_list_size` flag still tells a list over the limit from a
  full field map. Regressions: upstream's `decoded_size_includes_all_fragments`
  unit test, and `abusive_headers_across_continuation_send_goaway`
  (tests/h2-tests/tests/server.rs), where a block over a 64-byte limit after
  its pseudo-headers reaches 314 decoded bytes over two CONTINUATION frames of
  95 bytes each. At `2b923f1` that block was refused as a stream error and
  the connection stayed open.
- Upstream commit 8d9fbb8d4 ("ignore small data frames from the budget when
  reset"): small non-empty DATA discarded on a locally reset or released
  stream is no longer charged to the connection's small-frame budget. Empty
  frames and large frames are still counted, final frames stay exempt, and the
  discarded bytes still return connection flow-control capacity. The
  cherry-pick applies without change on this fork; the deferred stream reset
  after a receive error is untouched. Regression: upstream's test in
  tests/h2-tests/tests/stream_states.rs.

Boundless relies on both through hyper's HTTP/2 client. The HTTP Tool client
sets its header list limit (src/host/http.rs:274) and answers a block over it
`limit_exceeded{response_metadata_bytes}` (src/host/http.rs:1308-1316); the
gRPC driver sets the same limit from its metadata maximum
(src/protocols/grpc/endpoints.rs:764-781). With the CONTINUATION fix a
response block whose discarded fields cross four times that limit ends the
connection instead of reaching those paths as one stream's refusal. With the
small-DATA fix a peer's small DATA on a request Boundless cancelled no longer
spends the budget whose exhaustion ends the connection its sibling requests
share. Boundless regressions (src/host/http_retry_tests.rs):
`h2_header_abuse_across_continuation_ends_the_connection` (line 784) and
`h2_small_data_on_a_cancelled_stream_leaves_the_sibling` (line 849).

## Oversized header blocks: trailers fail the stream, the error names the limit (Boundless #359)

`HeaderBlock::load` stops keeping fields once a block reaches the local
SETTINGS_MAX_HEADER_LIST_SIZE and marks the frame oversize
(src/frame/headers.rs:882-906 at 7b547e0; since the CONTINUATION fix above,
the mark lives in `DecodeState`). `Recv::recv_headers` refuses an
oversized initial block (src/proto/streams/recv.rs:213-240): a server answers
431 when it still can, and otherwise the stream is reset with a library
PROTOCOL_ERROR, which the application sees as that stream's error.
`Recv::recv_trailers` (src/proto/streams/recv.rs:419-441) never read the mark,
so a trailer block over the limit reached the application truncated, as if it
were complete; upstream master 3c5f61c is the same (recv.rs:409). A gRPC
`grpc-status` after a large field was lost with it. Three more facts:

- The application could not tell a header list refusal from any other library
  PROTOCOL_ERROR reset (malformed headers, a content-length never met): both
  are `Kind::Reset(_, PROTOCOL_ERROR, Library)` (src/error.rs:25-43), so an
  HTTP or gRPC client could not report which configured limit the peer's
  block exceeded.
- The block was marked oversize when its size reached the limit
  (`headers_size >= max_header_list_size`, src/frame/headers.rs:882). RFC 9113
  §6.5.2 defines the setting as the maximum field section size the endpoint
  is prepared to accept, so a block of exactly that size was refused against
  the RFC; Envoy, for one, refuses only a larger block
  (source/common/http/http2/codec_impl.cc:1748).
- The same mark is set when the field map's capacity is exceeded
  (src/frame/headers.rs:949-956), which is not the header list size.

`recv_trailers`, the one place received trailers are delivered (its single
caller is `Inner::recv_headers`, src/proto/streams/streams.rs:581), now fails an
oversized block as `recv_headers` fails an oversized initial block that can no
longer be a 431. Both go through one private `recv::over_size`, which names a
block over the header list size `proto::Error::HeaderListTooLarge(id)` and
leaves one over size only because its field map is full a plain library reset.
`reset_on_recv_stream_err`, the path every received-headers stream error takes,
resets the stream as for a library PROTOCOL_ERROR (RST_STREAM sent while the
stream is still open locally, none when the block's END_STREAM closed it,
counted against the local error resets) and keeps the cause as the stream's
end. The new `Error::is_header_list_too_large()` is true for that end, on the
response future, `poll_trailers`/`poll_data` and the server's request body.
The error stays a library reset: `is_reset()`, `is_library()`,
`reason() == Some(PROTOCOL_ERROR)` and `Display` are unchanged, and
`poll_reset` still returns `Ok(PROTOCOL_ERROR)`, so hyper (`Error::new_h2`,
hyper e158e802 src/body/incoming.rs:292-305) and tonic (PROTOCOL_ERROR maps to
`Internal`, tonic 0.14.6 src/status.rs:393-404) behave as before. A block is
oversize when its size exceeds the limit. Blocks over four times the limit
still end the connection with ENHANCE_YOUR_CALM, a connection error that is
not the stream's, and an oversized PUSH_PROMISE still drops the promise the
application never sees; neither is named by the predicate.

Regression (tests/h2-tests/tests/trailers.rs):
`recv_too_big_trailers_fails_the_stream` sets a 64-byte client limit and
receives trailers `grpc-status: 0` and a 100-byte `x-big` on a stream whose
request ended (no reset sent) and on one whose request is open
(RST_STREAM(3, PROTOCOL_ERROR) sent); both `poll_trailers` calls fail with the
library PROTOCOL_ERROR reset and `is_header_list_too_large()`.
`server_recv_too_big_trailers_fails_the_stream` is the server's case with a
200-byte limit: the request's trailers fail the same way and the server sends
RST_STREAM(1, PROTOCOL_ERROR). At 7b547e0 both fail: `poll_trailers` returns
`Some({"grpc-status": "0"})` and `Some({"x-small": "0"})`.
`header_list_size_admits_a_block_at_the_limit_and_names_one_over_it`, under a
200-byte limit, receives response headers and trailers of exactly 200 bytes
(delivered whole), headers of 201 bytes (the response fails with the
predicate, RST_STREAM(3) sent), trailers of 201 bytes (they fail with the
predicate), and an ordinary PROTOCOL_ERROR reset from a content-length the
trailers never meet (the predicate is false). With `>=` restored the
200-byte headers are refused; with `over_size` returning a plain reset every
predicate assertion fails; before the patch the predicate does not exist.

## Received GOAWAY facts (Boundless W5d / #287)

Based on e9334a7, carry 00c0b0b533919d17fa8b4e1fefc67f1d86d342e9,
3b507022851e3d78ace13d0d43944d22340f78e2 and
05b454ced5b195dfc4ce772ec1e30e308c1b531c, adapted without the separate
W17c send-cap line (new commits d4effef, 68c2e62, 8436db7).
A received GOAWAY lost its last-stream-id at the error boundary, and
ensure_reason reduced it to a bare reason for poll_reset. Keep last_stream_id,
reason and debug bytes in the internal/public error and return that stored
GOAWAY whole to response/connection/new-request/readiness/poll_reset callers.
Do not infer processing, retry, or decode debug bytes as text; graceful
connection completion stays Ok. Preserve HeaderListTooLarge and Reset reason
handling and current header/trailer/exact-limit repairs. No aggregate
send-queue cap is included.

The accepted receive entry additionally fills a write-once GoAwayCapture before
stream-error fanout. Public ReceivedGoAway read-only accessors expose the exact
last_stream_id, reason and debug_data; Builder::received_go_away installs the
shared capture once before handshake. The snapshot survives a successful drain
without changing connection results or retry behavior. No external mutator is
exposed; only the native accepted-frame entry writes the capture.

Regression evidence on macOS arm64, code tip
1adb46958b777c5abc7d4a7bea84258ffc84aa4c:
`cargo test --workspace` exited 0; `cargo fmt --all --check` exited 0.
The workspace run includes:

- received_go_away_facts_reach_stream_and_connection_errors
- received_go_away_facts_reach_new_requests_and_poll_ready
- received_graceful_go_away_facts_reach_new_requests
- ensure_reason_returns_a_received_go_away_whole
- received_go_away_facts_reach_poll_reset
- recv_too_big_trailers_fails_the_stream
- server_recv_too_big_trailers_fails_the_stream
- header_list_size_admits_a_block_at_the_limit_and_names_one_over_it
- ensure_reason_keeps_header_limit_and_reset_reasons
- graceful_goaway_capture_survives_successful_drain
- eof_does_not_fill_goaway_capture
- first_accepted_frame_cannot_be_replaced

The existing 14 ignored tests remain ignored:
hpack::encoder::test::test_evicted_overflow; request_with_h1_version;
read_frame_too_big; read_headers_empty_payload; read_headers_with_pseudo;
read_headers_without_pseudo; expand_window_calls_are_coalesced;
expand_window_sends_window_update; recv_window_update_causes_overflow;
stream_close_by_recv_reset_frame_releases_capacity;
recv_push_promise_with_wrong_authority_is_stream_error;
accept_with_pending_connections_after_socket_close; recv_trailers_without_eos;
and the frame::unpack_octets_4 doctest.

Baseline compiler evidence (macOS arm64, pinned Rust toolchain, work tip
db341210890d8e95381c13b49b8356c43da552a4):
`build-slot cargo clippy -p h2 -p h2-tests --lib --tests --locked -- -D warnings` exited 101.
Eight diagnostics concern unchanged baseline code in src/hpack/table.rs
(309, 324, 356), src/proto/streams/prioritize.rs (717),
src/proto/streams/recv.rs (167), src/proto/streams/store.rs (90),
src/proto/streams/stream.rs (345), and src/frame/headers.rs (970).
Comparison with base e9334a79 confirms the diagnosed production expressions
were not introduced by W5d. The landing owner excludes these baseline results
from this change's gates; no unrelated repair or lint waiver is included.
The workspace regression and formatting results above remain unchanged.


## Clone complete errors for hyper readiness retention (W5d T9)

The hyper CloseReason latch must retain the actual h2 readiness error before
its dispatcher closes and return that same fact set through public readiness.
On ba6b4e6e89849c480c7b1c5312aff539d0f1b658, h2::Error was not Clone. The
landing owner's approved recipe adds Clone only in src/error.rs: each private
Kind variant is copied field by field, including every UserError variant.
The original recipe kept only Io kind/message; W5-D8 below replaces that
lossy backing with the original shared I/O source, including custom sources
and OS error numbers. Public Clone still copies every protocol fact.
Protocol reason, received debug bytes, stream ids and initiator are retained.
The private exhaustive Kind match is the one clone checkpoint; public callers
cannot construct or replace a different private representation.

Regression evidence on macOS arm64, Rust1.98.1, code based on full ba6b4e6e
above with this patch (committed together with this evidence), all Cargo calls
through build-slot with CARGO_INCREMENTAL=0:

- `build-slot cargo test -p h2 --lib --locked error::tests::`: exit0, two passed,
  including clone_retains_protocol_facts_and_io_kind_and_message. It covers
  GoAway/Reset for all three initiators, Reason, all thirteen User variants,
  HeaderListTooLarge and Io kind/message.
- `build-slot cargo test -p h2-tests --test client_request --locked -- received_go_away received_graceful_go_away graceful_goaway_capture eof_does_not_fill_goaway_capture header_list_size_admits_a_block_at_the_limit_and_names_one_over_it`:
  exit0, six GOAWAY/capture tests passed. The header-limit name belongs to the
  trailers target and did not match here; its actual run follows.
- `build-slot cargo test -p h2 --lib --locked ensure_reason_`: exit0, two passed.
- `build-slot cargo test -p h2-tests --test trailers --locked -- recv_too_big_trailers_fails_the_stream header_list_size_admits_a_block_at_the_limit_and_names_one_over_it`:
  exit0, three passed, including server trailers and exact-limit coverage.
- `build-slot cargo build -p h2 --locked`: exit0.
- `build-slot cargo fmt --all` and `build-slot cargo fmt --all --check`: exit0.
- `build-slot cargo clippy -p h2 -p h2-tests --lib --tests --locked -- -D warnings`:
  exit101, the same eight baseline diagnostics in src/hpack/table.rs,
  src/proto/streams/prioritize.rs, src/proto/streams/recv.rs,
  src/proto/streams/store.rs, src/proto/streams/stream.rs and src/frame/headers.rs
  inventoried above. No new clone-code diagnostic, unrelated repair or waiver.
  These unchanged-code findings remain owner-excluded baseline results.

Hyper and Boundless must select the resulting full h2 commit SHA; hyper uses
that same SHA for both patch.crates-io.h2.rev and --precise. Their actual SHA,
metadata/lock checks and regression results are recorded in hyper PATCHES.md
and the implementation report. No h2 evidence-only commit may follow those
hyper checks without repeating them against the resulting new tip.


## W5-D8: returned error and received reply fidelity

Upstream 3c5f61c9 reduces I/O sources to kind/text in the protocol error.
The pinned W5d public Clone also reconstructs from kind/text. This loses
typed transport attribution through stream fan-out and Hyper readiness.
Share the original owned I/O error through those existing conversions.
Public signatures, wire/reset/GOAWAY behavior, fan-out and disposal stay the same.
Shared extraction preserves custom sources and reconstructs bare OS errors by
their actual number. The former Clone source-loss limitation is superseded.

Regression evidence on macOS arm64, Rust 1.98.1, through build-slot:

- `cargo test -p h2 --lib --locked error::tests::`: exit 0, two passed, including `clone_retains_protocol_facts_and_io_source`. It checks the existing protocol facts, original typed custom source, shared extraction and actual OS error number.
- `cargo test -p h2-tests --locked --test client_request --test trailers -- stream_fanout_retains_the_original_typed_io_source recv_too_big_headers recv_too_big_trailers header_list_size_admits_a_block_at_the_limit`: exit 0, five passed. The real h2 exchange verifies stream/driver source identity after fan-out; native header/trailer limits retain their existing behavior.
- Strict `cargo clippy -p h2 -p h2-tests --lib --tests --locked -- -D warnings`: exit 101, the same eight baseline diagnostics in hpack/table, streams/prioritize/recv/store/stream and frame/headers recorded above. Those files are unchanged by D8; no unrelated repair or waiver.

Boundless selects this source backing with its unchanged hyper dispatch/readiness pin; its targeted real body/readiness and proxy TLS effects use those Git pins. The native patch introduces no timer, close, retry, cancellation or transport-custody action. Pre-landing lanes remain the landing owner's gate.

## Typed receive EOF for unfinished input

Upstream passes the default length decoder EOF error through and makes BrokenPipe for unfinished streams after both socket EOF and local Drop. The patch identifies residual frame/CONTINUATION EOF at the codec, and uses UnexpectedEof only on the actual reader EOF branch. Local Drop retains BrokenPipe. Frame limits, HPACK validation, completed streams, remote resets and GOAWAY retain their existing paths.

The rule is that a reliable stream ending before required input completes reports a receive cut. The check point is src/codec/framed_read.rs and proto/streams::recv_eof. Boundless converts its typed native evidence through network::failure and keeps existing answer and end selection. The regression is protocols::grpc::tests::goaway::unfinished_h2_stream_and_frame_keep_the_receive_cut. These tests are run with the Boundless integration change for #836.

Upstream submission is deferred under the owner's no-GitHub-writes instruction for this batch.

### Public API and upstream comparison

The public h2 Error/get_io surface cannot distinguish the synthetic BrokenPipe
from actual receive EOF from the BrokenPipe produced by connection Drop. It also
has no frame/CONTINUATION completion state; the default length decoder's residual
EOF is generic Other. Relabelling either public kind would also relabel local
abandonment or unrelated I/O. A transport wrapper that turns every zero read into
an error would change normal idle EOF, rather than let the engine finish buffered
frames and completed streams. The framing engine therefore supplies only the
missing typed receive fact; Boundless still chooses its registry code and scope.

Current upstream src/proto/streams/state.rs still constructs BrokenPipe in
recv_eof, and codec/framed_read.rs still owns the private partial-header state.
This patch changes actual read EOF and residual framing EOF, keeps the local Drop
branch's BrokenPipe, and leaves frame/HPACK errors, limits, GOAWAY, RST_STREAM and
completed END_STREAM results alone.

Regression evidence: at 20353f03b9ad060f9fa362cbba2176edd7a67855 on macOS arm64,
client_request::connection_close_notifies_response_future and
client_request::connection_close_notifies_client_poll_ready passed, as did
Boundless protocols::grpc::tests::goaway::unfinished_h2_stream_and_frame_keep_the_receive_cut.
6075fc93f629f760d19a9fac88b0acaf4775ffed only restored import ordering.

## Direct client receive and submission limits

A final-head-only client can accumulate arbitrarily many informational
responses while it waits to take the final head. A consumer can also
submit more requests than it can track once the peer permits more streams.
The optional client builder setting drops validated informational responses
at `Recv::recv_headers` after HPACK, stream and header-list checks.
Upstream keeps those responses for `poll_informational`. That remains the
default, and final headers and trailers follow their existing queues.

An informational head with END_STREAM closes the receive side before the
queue decision. Upstream h2 0.4.19 and 0.4.21 notify the receiver when they
enqueue that head. A parked `poll_response` skips the event and reports
a stream-scoped `PROTOCOL_ERROR` for the missing final head. The opt-in
discard branch preserves that wake without retaining the event. Boundless
gRPC enables the option in `grpc::endpoints::establish`. The
`discarding_terminal_informational_headers_wakes_the_response_waiter`
regression parks the waiter before the peer sends the terminal head, observes
the stream error, and completes a sibling on the same connection.

The regression failed on `e6f0670` at the missing wake. The Linux pool
run `rt-ba0a66ae5cc944fc953efe30577a5b66` passed all 672 selected h2
tests at `e705057`. Linux run `rt-105c9bc96bb4419388819333c42b444f`
confirmed the old-pin failure and passed all 545 selected tests at
`b41e378`, using the h2 fixture's existing wake-gated poll helper.

`client::SubmissionSlot` carries the owner's Tokio semaphore permit from a
request extension into the native stream. Refused sends dispose of the
extension or the Stream entry. `Counts::transition_after` releases the slot
after the send queue drains or is discarded and the last stream reference
drops. The same transition runs on reset and connection EOF. Upstream can
retain the remaining reset tombstone until expiry. It continues to govern
peer SETTINGS and stream scheduling. `GoAwayCapture::wait` wakes admission
waiters at the first accepted frame, while the counted streams can drain.

The fork tests exercise opt-in discard before the caller takes the final
head, final headers and trailers after sibling progress, default interim
delivery, and slot release after refusal, completion and reset. Pool run
`rt-63a65333ac9e480aa9d6d81b8b95f96d` on Windows at `cc40a6e` passed
671 focused and existing h2 tests. Strict Clippy reported the same seven
diagnostics on the candidate and `3b61b91`.
