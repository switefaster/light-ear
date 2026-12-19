# light-ear agent notes

## Project goal

`light-ear` is a P2P chat and shared listening app. Peers chat, co-manage a music
queue, and try to keep playback state close enough that everyone hears the same
track at roughly the same time.

The networking layer uses libp2p. Peers can meet through a public
relay/rendezvous node, then promote relay-backed routes to direct peer-to-peer
connections when direct addresses become usable so relay traffic stays bounded.

## Main entrypoints

- `src/backend.rs`: main libp2p runtime, protocol message handling, history sync,
  queue sync, voting, playback state sync, relay-to-direct promotion.
- `src/directory.rs`, `src/topology.rs`, `src/overlay.rs`, `src/observed_gossip.rs`: signed discovery, bridge detection, room forwarding trees and connection-level delivery observations.
- `src/delivery.rs` controls local adaptive delivery, useful throughput, buffer targets, speculative work and quality recovery. `src/relay_balance.rs` assesses individual direct and circuit paths and ranks relay candidates. `src/media_assist.rs` owns availability hints and short-lived off-tree assistance.
- `src/relay_capacity.rs` defines authenticated advisory reports. `src/bin/light-ear-relay/bandwidth.rs` counts forwarded egress once and maintains the rolling five-second peak over ten minutes. Keep `--max-bandwidth-mbps` advisory and separate from the device upload limit.
- `src/traffic.rs` measures local libp2p streams. Relay socket rates already include circuit traffic. Keep live rates UI-only and leave legacy byte totals zero in locally signed presence.
- `src/media_exchange.rs` scopes the existing media protocol to each connection. Pair each request ID with its connection ID, including errors and upload completions.
- `src/core.rs`: shared protocol and UI-facing data types plus small utilities.
- `src/netease.rs`: NetEase Music song metadata and public MP3 resolution. Share the canonical song ID and public endpoint. Resolve expiring CDN URLs locally for playback and lookahead.
- `src/queue_assist.rs` handles public metadata fallback for blocked online adds. Keep queue edits on the original requester and target only signed room members over the existing gossip trees.
- `src/bin/light-ear-relay.rs`: public relay/rendezvous node plus topology
  dashboard.
- `src/bin/light-ear-relay/identity_file.rs` and `identity_windows.rs` manage
  the relay's persistent Ed25519 key. Each relay needs its own protected
  `--identity-file`. Never replace a damaged key or restore the one-byte seed.
- `src-tauri/src/main.rs`: Tauri command bridge into the Rust backend.
- `desktop/src/main.jsx`: React/Vite desktop UI.
- `desktop/src/Voice.jsx` and `src/voice.rs` own local room voice controls,
  capture and listening. `src/voice/input.rs` selects CPAL inputs and
  `src/voice/dsp.rs` mixes speech and music at the output.
- `src/voice_routes.rs`, `src/voice_keys.rs` and `src/voice_stream.rs` handle
  signed gossip announcements, member key grants and bounded voice streams.
- `app-icon.png`: original desktop artwork. Generate icons with
  `cargo tauri icon app-icon.png --output .tmp/app-icons`. Copy the desktop
  formats into `src-tauri/icons/` and the 128 px PNG to `desktop/public/light-ear.png`.
- `ARCHITECTURE.md`: current architecture boundaries, state-machine rules,
  timing assumptions, and change guidance.
- `.github/workflows/build.yml`: push-triggered matrix CI build for Windows,
  Linux, and macOS. It runs frontend/Rust checks and builds the relay binary
  plus Tauri desktop bundle, but does not upload artifacts.
- `.github/workflows/release.yml`: a version tag such as `v0.1.0` prepares a
  GitHub draft using `docs/releases/<tag>.md`. Windows, Linux and macOS build
  and upload their installers, relay binaries and updater signatures in parallel.
  After all three succeed, one job generates `latest.json` from the draft assets.
  The maintainer publishes the completed draft.

## Useful checks

Run the narrowest relevant check first, then broaden if the change crosses
boundaries:

- `cargo test --lib`
- `cargo test --lib --locked voice -- --nocapture` uses synthetic input and
  real loopback routes, including relay handoff and upload pressure.
- `cargo check`
- `cargo check --bin light-ear-relay`
- `cargo test --locked --bin light-ear-relay` for identity creation, permissions,
  concurrent starts and restart behavior. Both CI workflows run these tests.
- `cargo check --manifest-path src-tauri\Cargo.toml`
- `npm.cmd run build`
- `node --test desktop/src/*.test.js` for queue entry, room notices, playback cache transitions, local traffic display and accounting.
- `cargo test --lib --locked queue_input` for URL parsing, redirects, multipart selection, blocked-provider loopback, helper isolation and cancellation on room changes.
- `cargo test --locked --manifest-path src-tauri/Cargo.toml` for native desktop checks including vote notification deduplication.
- `cargo test --lib --locked two_one_mbps_circuits_sustain_full_quality_together` and `cargo test --lib --locked slow_listener_uses_signed_opus_without_restarting_the_room` exercise shaped routes and the signed fallback. Both desktop builds need CMake, a native compiler and the bundled Opus notices.
- `cargo test --lib --locked three_relays_move_verified_pieces_off_a_congested_circuit` for automatic relay balancing with shaped loopback traffic.
- Updater manifest generation: `node --test .github/scripts/updater-manifest.test.cjs`
- AAC enhancement/release parity check: `cargo check --features fdk-aac-decoder`
- Optional live Bilibili playback check: `cargo test --lib live_bilibili_prepares_playable_audio_window -- --ignored --nocapture`. Set `LIGHT_EAR_TEST_BVID` to test another public video.
- Optional live NetEase playback check: `cargo test --lib live_netease_prepares_playable_audio_window -- --ignored --nocapture`. Set `LIGHT_EAR_TEST_NETEASE_ID` to choose another public song.
- To compare cold and prefetched preparation time and verify the decoded opening matches sample for sample, run `cargo test --lib --features fdk-aac-decoder live_bilibili_prefetched_opening_matches_cold_audio -- --ignored --nocapture`.

For relay promotion policy or rendezvous behavior, include
`cargo check --bin light-ear-relay`. For desktop bridge work, include the Tauri
manifest check and the frontend build.

For backend network convergence changes, run the loopback smoke test as a quick
guardrail:

- `cargo test --lib local_loopback_smoke_syncs_chat_history_between_two_backends`

For adaptive topology changes, run the full library suite with loopback TCP access. The four-peer crossing test measures payload distribution, the foreign-room bridge test checks isolation, and the relay fixtures cover handoff and bridge loss for room members and browsers.

The loopback networking fixtures run peers without opening a system audio device.
Keep their real libp2p transports and run the full suite with both decoder configurations.

## Current collaboration rules

- Desktop setup requires a nonblank display name. Restore the last accepted
  display name and relay addresses on the device, including an empty relay list.
  Keep routine status messages in Settings while a room is open.

- Packaged desktop clients check for an update before starting the swarm.
  The AppStream endpoint in `src-tauri/tauri.conf.json` serves the GitHub
  release manifest with delegated download URLs. Tauri verifies each download
  with the existing public key. A confirmed update survives a failed install
  and offline restarts of that version. Keep offline
  LAN startup available when the updater is unreachable and no update is known.
- Local audio uses `src/local_audio.rs` for signed manifests, import, proofs, and temporary storage. `src/media_transfer.rs` serves verified 64 KiB pieces over reciprocal room-tree links. Keep native file paths local. Share the helper transit allowance with gossipsub and charge actual payload on the connection that carried it.
- Foreign helpers receive queue removal and playback commit separately. Keep active transfers intact across that gap and defer cache pruning for one media request timeout. Keep lease checks immediate. Run `cargo test --lib --locked foreign_bridge` to check the handoff and exact byte counts.
- Bilibili backups are local to one resolved rendition. Keep retries bounded and verify byte ranges and total length across CDN changes.
- For Bilibili and NetEase Music, a failed lookup, opening download or initial decode can switch once to signed slices of already-decoded room audio before readiness. Retire both opening workers and discard partial PCM on a decoder switch. Preserve the operation ID and deadline. `src/buffered_audio.rs` binds each provider's format to its canonical track ID and `src/player/room_audio.rs` reads and serves the playback window. Serving a request must never seek the donor or trigger an upstream download. Keep room membership, track identity and signatures checked before admitting peer audio.
- Keep the media v1 wire compatible. Only v2 negotiates inventory, temporary leases and Opus. Bind grants to an authenticated connection, a current signed room membership and a referenced track. Off-tree peers can only supply existing content. Exclude additional media-only links from forwarding edges and retain useful parallel circuits during direct promotion.
- A struggling listener may switch from PCM to separately signed stereo Opus on Bilibili or NetEase only. Keep the same session, operation and deadline. Never supply decoded Opus as original PCM or transcode it again. Package `docs/licenses/OPUS-NOTICE.txt` with the desktop app.
- Preserve the 12-second readiness window, majority timing and 90-second preparation bound. Clock snapshots and periodic sync share a catch-up path, including while resolving provider URLs. Retain a progressing decoder and cancel obsolete demand on real seeks. Keep the adaptive room-audio pipeline between 4 and 16 requests. Bound the contribution of queued completion time to concurrency so new paths can share the work.
- Probe local file contents before choosing the descriptor format and seek index.
  The filename supplies the display title only. Bind each supported codec to its container.
- For MP3 preparation, start at the signed audio-frame cue and overlap at most four required pieces in the decoded readiness window. A delayed pre-seek playback snapshot must preserve the follower's active decoder and its operation ID.
- Run `cargo test --lib --locked` with loopback TCP, then repeat with `--features fdk-aac-decoder`. The local audio fixtures cover codec output, distant seek, shared-bridge reuse, congestion, and source loss.
- The v3 directory is network-wide. Keep memberships and vote electorates independent of transport neighbors and transient forwarding subscriptions. Directory request-response carries discovery records only. Room data and probes use the two gossipsub trees. Keep browse, join and leave on the same swarm identity.
- Keep relay reservations independent of measured room payload. Require delivery evidence and the handoff grace before releasing a live fallback circuit.
- Apply newly reachable healthy all-direct paths promptly even when the tree size stays constant. Keep shortcut introductions across a healthy bridge direct-only. Run `cargo test --lib --locked circuit_handoff_and_recovery_across_a_peer_bridge` to check staggered bridge formation, relay retirement and recovery after bridge loss.
- Maintain configured relay control sockets and reservations independently, using a fresh TCP source port for each control dial. Prefer one public address per relay in signed presence. Keep ranked circuit attempts sequential and try distinct relays before duplicate endpoints of the same priority. Only verified received pieces contribute to throughput. Run `relay_reservations_survive_another_relays_failed_endpoint` and `two_relay_seeds_restore_audio_after_selected_relay_stops` for relay failover changes.
- A peer using an outbound circuit should also reserve an inbound route on that relay. Retry closed reservation listeners. After bridge loss, try the remaining signed room members through their advertised circuits or a locally known relay. Keep circuit-repair retries independent of direct-introduction backoff and local relay addresses out of the public directory.

- Enqueue always appends to the queue and does not require a vote. Keep the
  Tauri command's `position` field compatible, but do not give it behavior
  unless the product rule changes.
- Preserve requester append history across removals and consumption. Merge
  unseen adds by item ID, use the queue digest to repair equal-version forks,
  and request a missing queue head when a prepare arrives before its add.
  Run `cargo test --lib --locked queue_input_delegated_netease` to exercise
  assisted lookup, blocked playback, peer audio, quorum and seek together.
- Carry the playback revision across leadership changes. Order same-revision
  samples by leader issue time. Network delay must never rewind that timeline.
  Only the coordinator commits EOF. Keep unavailable room metadata separate
  from the local player and clear it on idle, room change or a new session.
- Probe distinct suppliers before reusing parallel sockets. Link missing
  pieces to live fetches across retries and discard canceled demand after
  seeks. Keep 20 seconds of online donor history. Use later donor windows
  only to speed up bounded catch-up at the current room position.
- Queue move always requires a vote. Queue remove is direct only for the peer
  that requested that queue item. Other peers need a majority including an
  independent ballot. Bind desktop removal to the displayed item ID.
- Queue remove/move votes based on a newer queue version should stay visible
  while the peer catches up; request queue sync from the proposer instead of
  immediately discarding the vote as stale.
- If such a queue vote reaches majority before local queue sync catches up,
  keep the active vote pending and apply it after the matching queue snapshot
  arrives. Queue snapshot application should immediately retry resolving an
  already-ready vote instead of waiting for a later periodic tick.
- Seek is direct only for the current track requester. Pause, resume, and skip
  always require a vote. Empty queue or no active playback should be rejected
  before creating a vote.
- The desktop transport exposes play/pause as a single state-driven control.
  It should still map to the existing `pause` and `resume` backend commands.
- The source link follows the displayed track during preparation and playback.
  Keep `open_track_source` restricted to canonical IDs. Use `core::track_source_url`
  for the public Bilibili part or NetEase song page and disable the link for
  local audio. Never launch a peer-supplied URL or path. Use Tauri Opener's
  Rust functions for track URLs and the app's log folder on every desktop
  platform. Keep these actions behind the two dedicated commands.
- Volume is a local playback setting. It should not enter room votes or shared
  playback wire state, and changing it should not rebuild the audio sink.
- Enter every room with the microphone off. Keep listening independent of
  music. Invalidate capture and queued sends on mute, input loss, room change
  and shutdown. Push-to-talk requires focus and a fresh press. Keep private
  mic tests out of transmission, logs, files, and speech-triggered ducking.
  Echo cancellation precedes speech detection and sender-controlled reverb.
  Apply listening volume and ducking downstream of shared music samples.
- Send voice control only on signed room gossip trees. Restrict payloads to
  reciprocal leased routes. Rotate grants with signed membership and never
  give foreign helpers a decryption key. Charge each outgoing branch against
  the upload and applicable helper limits. Bundle `docs/licenses/VOICE-NOTICE.txt`
  alongside the Opus notice.
- Bilibili/audio streaming prepare runs off the main swarm event loop. Range
  download and Symphonia decode events must be checked by session id, operation
  id, and track id before they affect playback or buffer quorum.
- Try the legacy DASH lookup before using a progressive video. Validate the
  actual HTTP partial response and bound body reads. Preserve ranges demanded
  by the decoder even outside the estimated playback window.
- Bilibili resolve should select plausible media URLs only. Do not add a
  resolve-time decoder probe that can reject otherwise usable tracks because of
  partial Range metadata, missing `moov`, or decoder-specific AAC limitations;
  decode failures belong to streaming prepare and must converge there.
- Bilibili WBI playurl requests must include the browser client-hint headers and
  `dm_*` fingerprint fields, with `fnval=4048`, `try_look=1`, and
  `web_location=1550101`. Filter `!'()*` from values before sorting and
  form-encoding the entire query for signing; transmit those exact signed
  bytes. Keep fingerprint screen dimensions stable within a process. Accept
  API code `-101` only for anonymous nav responses with WBI data; other nonzero
  API codes must fail even if the response includes data.
- When Bilibili DASH audio includes `SegmentBase`, preserve the initialization
  and index byte ranges on `PlaybackTrack`. The streaming cache should request
  those metadata ranges before probing or seeking so fragmented MP4 audio can be
  demuxed without waiting for unrelated sequential download progress.
- AAC decoding defaults to Symphonia's native decoder on the normal build. The
  optional `fdk-aac-decoder` feature registers the FDK AAC Symphonia adapter
  instead and must stay opt-in because it brings native/library licensing
  constraints. Do not register native AAC and FDK AAC in the same codec
  registry.
- Long-video playback uses short-lived buffer coordination around the existing
  authoritative `PlaybackState`. `PlaybackBufferPrepare`,
  `PlaybackBufferStatus`, and `PlaybackBufferCancel` are temporary quorum and
  diagnostic messages; do not treat them as room playback truth.
- Use the same reachable signed members for queue leadership, preparation and playback health. Honor the route repair grace and keep votes independent. Transfer pending and active playback for all sources when a coordinator leaves. Run `two_listeners_` and `two_remaining_listeners_` for these transitions.
- Start, seek, and resume should wait for a strict majority of real room peers
  to report buffered readiness before the leader publishes the playable
  `PlaybackState`. The requester coordinates the start while present. Otherwise
  the first signed room member in peer-ID order coordinates it. Reserve the
  exact item during prepare and show it in the player. Consume the reservation
  on commit or terminal failure. Bound leader preparation to 90 seconds.
- Local audio output availability must not block the room. If output cannot be
  opened, try to restore it first; if that fails, report ready for prepare/quorum
  so other peers can continue, send a local status, and keep retrying output
  recovery while playback or buffer preparation is active.
- Buffer quorum counts real room peers only, including the local peer and
  excluding relay/rendezvous infrastructure. Leader-side media failure must
  cancel or converge the operation; follower failure should stay local except
  for its buffer status report.
- Current buffer operations should shrink their expected peer set when a peer
  disconnects or libp2p reports it as a gossipsub slow peer. Temporary
  `PlaybackBufferPrepare` / `PlaybackBufferStatus` publish failures should be
  reported as status, but must not abort local prepare, local ready, or quorum
  resolution.
- Gossipsub `AllQueuesFull` means room message delivery is congested, not that
  the backend should exit. Treat it as a recoverable publish outcome, keep local
  state machines moving, and rely on existing state/summary republish paths for
  convergence.
- Event-triggered sync announcements must be coalesced. mDNS, connection, and
  subscription events can arrive several times for the same peer/address set;
  do not publish immediate history/queue/name summaries or music snapshots for
  every duplicate event.
- Long-video playback uses HTTP Range cache plus background decode. The player
  may start once the requested position has a ready playback window. Seek beyond
  the decoded window should restart streaming prepare at the target position and
  prioritize the requested byte range instead of waiting for earlier sequential
  download progress to catch up. Preserve the existing byte cache while
  replacing only the stale decoder/PCM window when possible.
- Active playback buffer health is temporary coordination, not room truth.
  `PlaybackBufferHealth` lets the leader pause when a strict majority of real
  room peers falls below the low watermark for the grace window, then resume
  through the normal buffer quorum path. Health/cache progress updates must be
  rate-limited before gossipsub publish; UI-local cache updates may be more
  frequent, but room health messages should not be emitted per decoded packet.
  Flush the latest coalesced ready position on the playback tick after one
  second even if decoding went idle. Ignore reports for superseded sessions.
  Refill the 30–45 second decoded window after three seconds of consumption.
  Cap both the low watermark and the extra margin for stale reports at track
  end. Publish final ready coverage once even if the last progress update was
  recent. Keep the UI cache range sample-accurate.
- Trim PCM in whole seconds to avoid cumulative frame rounding. Once a playing
  stream has drained, let the room clock finish a missing tail of at most
  1,500 ms without seeking past EOF. Keep readiness and health independent of
  this grace. Preserve the pre-restart window in `media.decoder_rebased` and
  correlate playback events by short session, operation and track references.
  Use controlled failure stages and cause labels. Keep raw decoder errors local.
- Order health reports by sender and session across both trees. Sequence zero
  is the legacy format. Only the current leader can request fresh coverage
  during the grace period. Keep retries and replies rate-limited and preserve
  the original pause deadline.
- Cache progress is local UI state. `PlaybackCache` is sent to the desktop to
  render local cached/decoded progress and must not be mirrored into
  `PlaybackState`. Match the session and track in `desktop/src/playback.js`
  during preparation and playback. Preserve the range across quorum commit
  and report the full decoded window before the decoder sleeps.
- Queue lookahead is local to each listener. Keep one speculative request sequence
  active across the next two items and at most one 2 MiB opening per item. Give
  active playback and seeks priority. Only normal session-scoped decoding can
  report buffer readiness. Discard obsolete openings on queue edits and room changes.
  Allow incremental DASH demux at position zero when the cached opening contains
  the MP4 movie header and segment index before the first fragment or payload.
- Music download, decode, or playback-sync failures must converge explicitly
  instead of leaving a peer in fake playback. A leader failure should
  publish cancel/idle for the affected session and then try the next queued
  item; a follower failure should stop local playback, clear the local playback
  view, and suppress re-applying the failed session until a new session or idle
  state arrives, but it must not erase the room playback state from
  `MusicState` or make `start_next_if_idle` think the peer is idle.
- If a local buffer operation is superseded by remote authoritative playback or
  a remote buffer prepare, abandon/cancel the local operation without consuming
  its queue item. A later local `stream canceled` event from the abandoned
  operation is not a media failure and must not skip the queued track.
- Audio player `Prepared`, `Cache`, `Buffering`, `Failed`, and `Ended` events
  must match the current buffer operation or the current playback
  `session_id + track_id` before they update buffer health, UI cache state,
  status, or playback failure handling. Stale events from canceled decoder or
  downloader tasks should be ignored silently.
- While a start/seek/resume buffer operation is active for the same
  `session_id + track_id`, local cache, buffering, and failure events must carry
  that operation id to be accepted. This prevents old decoder windows from
  keeping seek UI and quorum state pinned to the pre-seek position.
- Settings groups output selection, media transfer, and logs. Keep output preferences local.
  Keep **Test sound** available before connection and during playback. Use a
  separate local player on the selected output without changing room state.
  A missing explicit selection must never send the test to a fallback device.
  On hotplug, reopen the selected output if present, otherwise the system default,
  and reattach the current sink when possible. The player polls the effective device id
  while active (about 1s) and idle (about 5s) to notice default-device changes
  without platform-specific listeners. This is local recovery and must not
  publish room playback changes or mark the media session failed by itself.
- If an output error or default-device change arrives while no track/session is
  loaded, drop the old output handle and reopen lazily on the next playback
  prepare instead of repeatedly rebuilding an idle stream.
- If the app starts before Linux/Wayland audio output is available, keep the
  backend running and retry opening the default output while playback or buffer
  preparation is active. Include host/default-device diagnostics in output-open
  errors so user logs identify missing default devices versus sink-open
  failures.
- Open local audio output through the rodio default-sink fallback path. On Linux,
  `DeviceSinkBuilder::from_default_device()` can fail while querying
  `alsa:default` config even though another output device would work; keep the
  fallback that enumerates alternative non-null output devices.
- Each peer may cast only one ballot per vote. Votes should resolve early when
  they reach majority or when remaining pending peers can no longer make the
  vote pass. UI vote views should expose approvals, rejections, pending count,
  and the local peer's ballot without changing the P2P wire schema.
- Playback votes should apply deterministically on every peer from the proposal
  timestamp and proposer identity. Only the peer whose id matches the resulting
  playback state's `leader_peer_id` should publish that playback state, because
  inbound wire source validation requires playback leaders to match the message
  source peer.
- Vote thresholds and playback ready expected peers count real room peers only:
  include the local peer, exclude relay/rendezvous infrastructure peers.
- Room protocol messages for chat, history sync, queue sync, playback, buffer
  coordination, and votes are gossipsub-only. Do not add direct-message fallback
  or request-response delivery for room messages.
- Treat `NoPeersSubscribedToTopic` and gossipsub unsupported/unsubscribed peers
  as visible readiness problems. Report actionable status, keep peer overview
  `chat_subscribed` strict, and let history/queue sync retry when subscription
  readiness returns.
- Direct promotion should not close relay links immediately on the same tick as
  a new direct connection. Keep relay during the short handoff grace period; if
  direct drops during that window, relay remains the reliability path.
- The client and relay node should keep `Swarm` idle connection timeout explicit
  and much longer than libp2p's 10s default. Relay-only room peers may be idle
  while gossipsub is warming up or direct promotion is failing; the default idle
  timeout can otherwise close the relay route without any local handoff effect.
- The relay server should keep relay circuit limits suitable for long-lived
  chat/playback sessions. In libp2p-relay 0.21, `max_circuit_bytes = 0`
  disables the byte cap, but `max_circuit_duration = 0` would time out
  immediately; use a long positive duration instead.
- The client's topology dialog combines reciprocal directory reports with local
  socket diagnostics. Keep the snapshot UI-facing. Route type, direct/relay
  link counts, known direct address count, chat subscription readiness, and
  direct promotion counters belong to the local peer inspector. Only live sockets
  create local edges. Without a socket, ordinary peers disappear when signed
  presence expires. Keep offline relays visible and discovery hints out of the graph.
- Targeted history/queue sync requests still use existing `target` fields, but
  they are broadcast over gossipsub and ignored by non-target peers. Do not set
  request cooldowns when publish fails because no peers are subscribed.
- Rendezvous registration TTL should follow the libp2p default floor of about
  two hours to avoid noisy refresh traffic. Clients should unregister from
  rendezvous on graceful shutdown; crashed clients may remain discoverable until
  TTL expiry. Do not cache rendezvous direct addresses for peers that are not
  currently connected; use those addresses for the immediate disconnected dial
  only, and let successful connections/identify repopulate local peer state.
- When connected room peers drop to zero after previously being connected,
  enter zero-peer recovery: keep relay/rendezvous infrastructure connected,
  periodically run full rendezvous discovery without the previous cookie, and
  schedule history/queue sync bursts when peers return. Offline local chat
  records must still merge by message id and normalized timestamp after
  reconnection.
- History summary handling should consider both message count and newest
  timestamp; equal counts do not prove histories have converged.
- Desktop chat history must remain scrollable for old messages. New messages
  may auto-follow only while the user is already near the latest message. The
  chat composer should handle IME composition correctly on Linux/WebKit as well
  as Windows.
- Native taskbar and Dock progress follows the playback view. Only a newly
  inserted live chat from another peer can mark the minimized window unread.
  Clear the hint on focus, room change, and backend shutdown.
- The online queue field accepts both providers through `enqueue_online`. Keep
  resolution in the ordered background work in `src/queue_lookup.rs`. Preserve
  explicit one-based Bilibili parts, including P1, and ask for a selection only
  when a multipart video has no explicit part. Check every short-link hop
  before following it. Keep queue edits locked until the request settles.
  Use the same local link compaction for autofill and paste. Retain explicit
  part parameters for native validation and leave redirect resolution to Add.
- Keep assisted lookups in the same ordered queue slot and 45-second deadline.
  Helpers can return public metadata for validated IDs and supported short
  codes. Never send pasted text, tracking parameters or CDN URLs in these
  messages. Match the signed author, pending nonce, provider, ID and explicit
  part. Keep the helper work bounded, prevent recursive requests and drop all
  outstanding lookups and helper work on a room change.
- Queue autofill uses the Tauri clipboard-manager command. An empty string
  is a successful read. On macOS, never call WebKit's `readText()` for
  autofill, since it can display a native Paste menu. Keep manual paste
  available. Other platforms can fall back to the WebView on native failure.
  On Linux, clipboard reads must stay off the main thread.
- Peer display names are UI aliases learned from name claims and chat/history
  records. Queue requester and playback leader labels should use those aliases
  when available, but peer id remains the unique identity.
- Keep activity notices in `desktop/src/activity.js` local to the current room, outside shared history and unread chat counts. Use signed membership for departures and suppress automatic consumption of a reserved queue item. Native vote notifications in `src-tauri/src/vote_notifications.rs` are for eligible listeners with a pending ballot. Keep identifiers, display names and titles off the lock screen.
- Keep vote proposals and results out of chat. Only an applied skip adds a
  yellow text notice. Capture the title before playback changes to idle.
- Keep song notices left aligned and membership changes centered. Show each
  on one line with an ellipsis and the full text available on hover.
- Use `Event::track_message` for live notices with song titles. Journal
  messages and `track` fields use `track_label` to preserve title punctuation.
  Keep `safe_label` for room names and other labels. Never pass the live
  feedback copy to `DesktopLog`.
- Desktop events originate in Rust as `diagnostics::Event`. Log controlled messages,
  safe room and track labels, numeric diagnostics and short correlation references.
  Keep raw errors, paths, addresses, credentials, chat and room protocol payloads out
  of logs. The native desktop journal owns sequencing, repetition summaries, rotation
  and export. Settings reads this launch and opens the platform log directory.

## Manual smoke test

Use `docs/test-report-audit.md` to map report items to current code/test
evidence, then use `docs/manual-smoke-test.md` for repeatable multi-peer
testing. For adaptive audio also run the seven-person scenario. For a quick smoke test use a three-person room with one relay-only peer, one direct-capable
peer, and one slower or unstable peer. The run should verify chat/history sync,
queue management rules, playback readiness, vote stability, relay fallback
after direct promotion failure, peer overview, status log filtering, IME input,
and duplicate display names.

## Repository constraints

- Keep Cargo on the default upstream registry/source behavior. Do not add mirror
  overrides unless the user explicitly asks for that.
- Do not commit generated or dependency outputs. The expected ignored paths are
  `target/`, `src-tauri/target/`, `src-tauri/gen/`, `desktop/dist/`, and
  `node_modules/`.
- Prefer tests around pure protocol/state logic before larger refactors. Good
  first targets are history insertion, queue version ordering, vote thresholds,
  playback position math, address normalization, and Bilibili signing helpers.
- When adding or changing behavior, add or update focused tests where it is
  practical, especially for protocol rules, state-machine transitions, and
  network edge cases.
- Avoid broad rewrites of `src/backend.rs` until there are enough tests to lock
  current behavior.
- Update this file when project structure, verification commands, workflow
  expectations, or important implementation constraints change, so future work
  starts from current guidance.
