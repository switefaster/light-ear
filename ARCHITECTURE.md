# light-ear architecture

`light-ear` is a P2P chat and shared listening app. It synchronizes chat, queue edits, votes, and playback. Listeners resolve Bilibili and NetEase Music audio locally and exchange verified pieces of user-selected audio files.

This document describes the current implementation boundaries. Runtime commands and examples live in `README.md`; repeatable real-world checks live in `docs/manual-smoke-test.md`.

## System Shape

```mermaid
flowchart LR
    UI["React/Vite desktop UI"] -->|Tauri commands| Tauri["src-tauri bridge"]
    Tauri -->|NetworkCommand| Backend["Rust backend event loop"]
    Backend -->|FrontendEvent| Tauri
    Tauri -->|backend-event| UI

    Backend -->|gossipsub topic| Room["Room peers"]
    Backend -->|rendezvous register/discover| Relay["Relay/rendezvous node"]
    Room -->|relay circuit when needed| Relay
    Backend -->|HTTP resolve/range fetch| Bili["Bilibili"]
    Backend -->|Song lookup and MP3 ranges| Netease["NetEase Music"]
    Backend -->|streaming local audio| Player["AudioPlayer"]
```

The desktop path is the primary product path. The legacy terminal UI has been removed; the root crate now builds the backend library plus the relay/rendezvous binary.

## Runtime Processes

- Client backend: `src/backend.rs`
  - Owns the libp2p `Swarm`, command receiver, UI event sender, history cache, music state, connection state, streaming audio events, and periodic timers.
- Desktop bridge: `src-tauri/src/main.rs`
  - Translates Tauri commands into `NetworkCommand`.
  - Emits backend `FrontendEvent` values to the webview as `backend-event`.
- Desktop UI: `desktop/src/main.jsx`
  - Renders setup, chat, player, queue drawer, vote modal, network topology, and status log.
  - The Tauri bridge emits live queue results and failures before the native journal groups repetitions. The UI merges up to 60 local playback notices into the current room's timeline without reordering chat, changing message counts or publishing notices to peers.
  - The room browser and in-room peer indicator open the same topology graph. Its desktop event contains public room membership and reciprocal peer links. The client adds locally observed sockets, including infrastructure connections, and exposes their diagnostics when a node is selected.
  - Does not own protocol truth; it reflects backend events and invokes backend commands.
- Relay/rendezvous server: `src/bin/light-ear-relay.rs`
  - Provides circuit relay and rendezvous server behaviours.
  - Hosts a local topology dashboard for relay-observed state.

## Module Map

- `src/core.rs`
  - Public/shared data model: `WireMessage`, `FrontendEvent`, `NetworkCommand`, queue/playback/vote views, chat records, and small pure helpers.
  - Changes here are often wire/API changes. Keep them deliberate and backward-aware.
- `src/backend.rs`
  - Integration layer. It translates commands, wire messages, and swarm events into state-machine calls, then performs side effects.
  - Side effects include `swarm.dial`, `swarm.close_connection`, publish helpers, UI sends, Bilibili HTTP work scheduling, and audio player calls.
- `src/music_state.rs`
  - Internal pure-ish music state machine for queue, playback phase, pending prepare, playback version, and active vote.
  - This is where most queue/playback/vote rules should be tested.
- `src/buffer_state.rs`
  - Internal buffer quorum coordinator for start, seek, and resume operations.
  - It tracks short-lived operation ids, expected real room peers, local/remote buffer status, quorum readiness, timeout, and impossible quorum.
- `src/media_cache.rs`
  - Range-cache support for long media: byte-range mapping, merge/gap tracking, HTTP Range probing, deterministic cache paths, and cache eviction helpers.
  - Streaming playback uses this module for local Bilibili media cache; unsupported Range is a recoverable media failure.
- `src/connection_state.rs`
  - Internal connection strategy layer for routes, direct addresses, gossipsub warmup, chat subscription readiness, direct promotion backoff, and relay handoff.
  - This module returns effects; `backend.rs` performs the libp2p calls.
- `src/netease.rs`
  - Resolves public song metadata at enqueue. Queue entries carry a stable `netease:<song ID>` identity and public media endpoint. Foreground playback and queue lookahead obtain the expiring CDN URL locally and use the existing HTTP Range downloader and MP3 decoder.
- `src/bilibili.rs`
  - Bilibili resolve and signing helpers.
  - Prefer deterministic helper tests for URL/signature/media selection changes.
  - Resolve selects plausible media URLs and does not run decoder probes; decode
    failures converge through streaming prepare.
- `src/player.rs`
  - Local audio output, volume/position control, HTTP Range streaming prepare, background decode, and local cache progress events.
  - Volume is local-only and must not enter shared playback wire state.
  - The default build uses Symphonia native AAC. The opt-in
    `fdk-aac-decoder` feature swaps in the FDK AAC Symphonia adapter for
    broader AAC support.
- `src/playback_health.rs`
  - Internal active-playback buffer-health quorum state for majority-loss pause decisions.

## Backend Event Loop

`run_network` is the external backend entrypoint. It builds the libp2p swarm, sets timers, listens/dials configured addresses, and then handles these inputs in one async loop:

- `NetworkCommand` from the Tauri bridge.
- libp2p `SwarmEvent`.
- periodic history/queue summary sync.
- periodic playback state publication by the playback leader.
- direct promotion retry tick.
- gossipsub warmup / relay handoff tick.
- rendezvous register/discover ticks.
- streaming audio prepare/cache/health events.

The event loop should stay responsive. Bilibili Range fetch and Symphonia decode work run outside the main swarm loop, and stale stream events are ignored by playback session id, buffer operation id, and track id.

## Wire Messages And Source Validation

Room protocol messages are JSON `WireMessage` values inside a room-scoped packet. Both v3 forwarding trees carry the same public room topic over separate gossipsub protocol IDs. The signed publisher and packet ID identify a publication across retries.

`HistoryRequest`, `HistoryResponse`, `QueueRequest`, and `QueueResponse` keep their `target` fields, but they are still broadcast over gossipsub and ignored by non-target peers. If gossipsub reports `NoPeersSubscribedToTopic`, the backend reports a status error and does not attempt direct request-response fallback.

`AllQueuesFull` is a recoverable congestion outcome. It should be reported as a
low-noise status where the caller has UI context, but it must not unwind
`run_network` or abort playback/queue/vote state machines. Authoritative state
can converge through the normal periodic state and summary republish paths
after gossipsub queues recover.

Forwarding-tree changes schedule a history and queue sync burst. History summaries include a digest of retained IDs. The response sends missing records in pages targeting 48 KiB of records per gossipsub publication.

Event-triggered sync is coalesced. Connection, subscription, and mDNS discovery
events can arrive in bursts for the same peer through multiple addresses, so
immediate name/history/queue summaries and music snapshots have short minimum
intervals, and follow-up summary bursts are merged instead of stacked. The
periodic summary and playback-state timers remain the steady convergence path.

Inbound gossipsub messages use source validation against the authenticated source peer:

- chat/name/history summary/request actors must match the source;
- queue state `updated_by` must match the source;
- playback state/prepare leader must match the source;
- playback ready peer must match the source;
- playback buffer prepare/cancel leader must match the source;
- playback buffer status peer must match the source;
- playback buffer health peer must match the source;
- vote proposer/ballot peer must match the source.

This validation is why deterministic vote application is local-only on most peers: for playback votes, every peer applies the same state locally from the proposal timestamp and proposer identity, but only the peer whose id matches the resulting `leader_peer_id` publishes the playback state.

## Networking Topology

Peers can meet in three ways:

- explicit peer multiaddrs from config;
- mDNS on LAN, unless disabled;
- relay/rendezvous discovery.

Clients bootstrap through the shared `light-ear.network.v3` rendezvous namespace. A desktop can browse before joining. Changing rooms keeps the identity and swarm and resets local chat, queue, audio and voting state. Clients require a coordinated upgrade. The relay can continue providing standard libp2p circuit and rendezvous services.

- `src/directory.rs` signs per-origin membership and reachability records. Directory peers compare sequence summaries over an authenticated request-response protocol. Pages contain up to eight records. The directory supports 512 participants. Records refresh at 30 seconds and expire 90 seconds after issuance, with five seconds of future clock tolerance. Only public IP candidates are shared globally.
- `src/topology.rs` builds the graph from reciprocal link reports. A depth-first search identifies single-peer cuts. The primary forwarding tree uses path costs. The alternate penalizes reusing central edges of the primary. Both normally prefer an all-direct path. Each room needs only the branches joining its members. Ordinary peers may take up to eight foreign-room subscriptions. Renewed directory records maintain those subscriptions.
- `src/overlay.rs` drives repair dials, directory exchange, tree subscriptions and delivery probes. Each protocol instance peers explicitly with its assigned neighbors. Mesh expansion and flood publishing are disabled. Foreign-room forwarding admits publications against a shared 256 KiB/s payload budget divided among helper rooms and charged for potential outgoing copies. Only a room member dispatches room messages into application state.
- Per-tree probes measure round-trip delivery on the sender’s clock. After both trees confirm coverage, each successfully published byte receives a scheduling charge of 100 to 150 units. A worst-receiver p95 difference up to 50 ms gives both trees equal weight. Larger differences can shift sustained traffic toward the faster tree up to a 60:40 preference while both remain confirmed. A single confirmed tree takes priority immediately. The peer overview counts current-room payload received from each neighbor on each tree and resets those counts on a room change. Circuit payload and directory bytes are counted across the lifetime of the swarm. The p95 value on each tree is the worst confirmed receiver in the current room. The counters exclude transport framing and music fetched from the media provider.
- A proposal freezes its eligible room member IDs. Buffer preparation snapshots live room members. A temporary loss of a neighboring socket can leave the same member reachable over another branch.


Important current timings:

- Swarm idle connection timeout: 1 hour on clients and relay server.
- Rendezvous registration TTL: 2 hours.
- Rendezvous refresh interval: 1 hour.
- Rendezvous discovery interval: 30 seconds.
- Gossipsub warmup before direct promotion timeout: 5 seconds.
- Direct promotion retry tiers: 30 seconds, then 2 minutes, then 10 minutes, then suspended after the configured max failures.
- Relay handoff grace after direct connection readiness: 10 seconds.

Rendezvous discovery results for disconnected peers are used for the immediate dial only. When libp2p reports the last connection closed, the client clears all routes, cached direct addresses, subscriptions and backoff state for that peer. Late discovery hints cannot create a topology node. Only live sockets create local edges, even if a previous directory snapshot still reports a link. A peer without a local socket remains visible through its signed directory record until that record expires. Relay infrastructure stays visible while offline.

On graceful shutdown, clients attempt to unregister from connected rendezvous nodes before the backend exits. Crashed clients may remain registered on the rendezvous server until its separate registration TTL expires.

## Direct Promotion Policy

`ConnectionState` tracks route state and returns effects:

- `DialDirect`
- `CloseRelayConnections`
- `CloseEarlyDirectConnection`
- `ResetBackoff`
- low-noise status strings

Current rules:

- First rendezvous dial uses `PeerCondition::Disconnected`.
- Direct promotion uses `PeerCondition::Always`, because an existing relay connection would make `Disconnected` skip the upgrade dial.
- Relay-only peers wait for chat subscription readiness or gossipsub warmup timeout before direct promotion.
- Direct dial failure and DCUtR failure update the same backoff.
- Direct failure must not close relay routes.
- Clients reserve inbound capacity at configured relays and up to two relays learned from circuit seeds or established outbound circuits. Each relay has an independent control dial, a fresh outbound TCP source port and bounded retry backoff. A failed dial or closed reservation rotates that relay's endpoints. Signed presence prioritizes one public endpoint per relay and a direct route within the address limit. Circuit attempts try distinct servers before repeating an interface group at the same priority.
- `src/relay_balance.rs` ranks advertised, recently discovered and locally available circuit routes together. It projects an additional audio stream onto measured local traffic and pending dials. It factors in queue pressure, RTT and failures. A hash of the ordered peer pair and relay ID breaks close ties. TCP, QUIC and relayed paths each have their own ConnectionId, completion history, smoothed RTT and pending work. The scheduler prefers direct connections for similar delivery estimates.
- The client learns a lower bound on useful capacity from verified incoming audio over busy intervals and aggregate verified bytes across simultaneous circuits. This estimate decays toward one PCM stream over 90 seconds. Outbound load, queued requests and slow response completion inform congestion detection. Fresh aggregate headroom reports influence ranking within bounds. Local verified performance and queue pressure take precedence.
- Concentrated transfers, stalled work, queue buildup, sustained slow delivery and failures can trigger one trial per client. High RTT alone increases the request window. Real requests alternate across eligible circuits. Keep the original for at least ten seconds and require fresh delivery, a successful ping and evidence of improvement or a failing original. Receivers require verified audio on the new path. Uploaders require completed responses and continued inbound requests. Close an inconclusive candidate after 25 seconds. Failed candidates have a 30-second peer-specific backoff. A successful switch starts a two-minute cooldown for that peer. Reservations and direct promotion operate independently.
- `src/traffic.rs` counts successful reads and writes on established TCP, QUIC and relayed libp2p substreams. The desktop receives `LocalTraffic` about once per second with a three-sample rolling average. Relay socket totals already include tunnel traffic. Peer rates break traffic down by direct link or relay. Audio rates count completed piece payloads separately. Link framing, retransmissions and external provider downloads are outside the measured streams. The UI displays local endpoints and short journal references. A separate three-second window counts only first verified foreground pieces. Controlled, rate-limited journal summaries include numeric delivery and buffer data. The transport and audio byte counters span the lifetime of the swarm. Count only outer stream bytes for transport and completed pieces for audio. The verified counter resets per foreground operation or representation. Compare deltas within matching intervals. Live samples stay out of room protocols and signed presence.
- After a bridge disappears, clients try direct introductions and independently schedule bounded circuit repairs for unreachable room members and previously reachable discovery peers. This also reconnects browsers before they join a room. A repair can use the destination's advertised reservation or try its peer ID at a locally known relay. The two endpoints stagger their attempts so the opposite direction can recover a one-sided reservation. Private relay addresses stay local.
- When a reciprocal, healthy all-direct path first reaches another peer, the overlay updates the forwarding trees immediately. This includes a bridge learned one link at a time. Equivalent changes in path cost still have a 60-second stabilization period. Shortcut discovery keeps looking for direct links across a healthy bridge without dialing its retired circuit again. Missed delivery probes, bridge loss and media shortfalls can still trigger separate relay dials.
- Circuit retirement requires a verified alternative. The overlay observes the underlying connection for inbound gossipsub deliveries and probes for a replacement path. A multi-hop handoff requires both peers to stop using the circuit for forwarding, fresh delivery evidence and a ten-second grace period.
- If direct drops during handoff grace, the relay route remains the reliability path.
- Early direct connections before warmup readiness may be closed directly, but this should close only that direct connection, not the relay route.

## Music State

`MusicState` owns:

- queue and queue version;
- playback phase: idle, preparing, or active;
- pending playback readiness;
- playback version;
- active vote.

`backend.rs` owns the effects around that state:

- publishing queue/playback/vote messages;
- sending UI views;
- scheduling Bilibili downloads;
- controlling `AudioPlayer`.

### Queue Rules

- Enqueue always appends and does not require a vote.
- The Tauri/backend command still accepts `position` for compatibility, but position has no behaviour.
- Move always requires a vote.
- Remove is direct only for the peer that requested the queue item. Other peers must vote.
- Remove/move execution is based on `item_id`, not display index.
- Queue snapshots carry a bounded map of the most recent append seen from each requester. The original requester serializes adds and allocates increasing timestamps even when a helper resolves the metadata. A replica can omit an item as a removal or consumption only after observing its append. Keep unseen concurrent adds. Resolve order by queue version, then update time, then item IDs. Announce a merged snapshot when neither input describes the result.
- Queue summaries and requests include a digest of the ordered item IDs. A mismatch triggers synchronization even at equal revision or when a peer with a lower revision has an unseen add. Older snapshots without append history still use whole-queue replacement. A start that overtakes its queue update requests the coordinator's queue through the existing rate-limited gossip path.

### Playback Rules

- Coordinators inherit the highest observed playback revision. The `ordered` flag distinguishes these commits from earlier clients that could reset their counter during handoff. Compare the revision before comparing leader issue times. Within a revision, accept only newer samples from the same timeline. Retain the previous local anchor if variable delivery delay would rewind the running clock. A seek or pause establishes a new revision.

- The queue head’s requester leads its start while present. Otherwise the first available member in peer-ID order takes over. For all sources a replacement coordinator continues active playback at the current position, or reissues a pending preparation with the same session, reserved item and remaining deadline.
- Preparation, coordinator election and playback health exclude signed departures immediately and discount unreachable members after five seconds of route repair. Members reached through bridges remain eligible. Signed directory membership and vote thresholds are unchanged. A two-listener room requires both listeners.
- The expected ready set includes real room peers only: local peer included, relay/rendezvous infrastructure excluded.
- New start, seek, and resume paths use `PlaybackBufferPrepare`,
  `PlaybackBufferStatus`, and `PlaybackBufferCancel` as temporary coordination
  messages before publishing a playable `PlaybackState`.
- During active playback, peers publish `PlaybackBufferHealth` with local buffer
  health. If the leader sees healthy peers below strict majority for 3 seconds,
  it publishes a paused state and starts a resume buffer operation.
- Local cache progress can update the desktop frequently, but
  `PlaybackBufferHealth` publishes are rate-limited so fast decode/download
  progress cannot fill gossipsub peer queues. Status changes publish
  immediately. Ordinary progress requires a wall-clock interval and actual
  buffer advancement. After one second the playback tick sends the latest
  coalesced ready position even when the decoder is idle. Ignore reports for
  other sessions. Ready coverage reaching track end is sent immediately
  once. The leader caps both fresh and stale buffer requirements at the track
  duration. At decoder EOF, a subsecond difference from the whole-second
  Bilibili duration counts as complete for health. The desktop still receives
  the measured cache range.
- Trim consumed PCM in whole seconds so repeated conversion between frames and
  milliseconds preserves the decoded end at 44.1 kHz. After output drains a
  completed, nonempty stream, a forward clock correction into the final
  1,500 ms of missing audio waits for the room clock to reach track duration.
  This grace applies only when the entire missing tail fits within 1,500 ms.
  Earlier seeks and larger gaps still use the usual recovery path. Readiness
  and health keep their own thresholds.
- The first accepted readiness vote can fill a missing health report. Each
  sender sequences its health reports so a slower tree cannot overwrite newer
  coverage or a real underrun. Older peers omit the sequence and refresh flag.
  After the scheduled start, a leader below quorum asks for a fresh report
  during the existing grace period. Ready listeners reply on the ordinary
  one-second schedule, even if the window is complete. A failed initial ready
  publication also gets one coalesced retry. The pause journal distinguishes
  missing, unready, stale and short reports.
- `PlaybackState` remains the only authoritative room playback state. Buffer
  operations and health messages are short-lived and should be cleared or
  superseded by ready, cancel, timeout, impossible quorum, or session changes.
- Buffer quorum is a strict majority of real room peers. Prepare reserves the exact queue item and moves its title into the desktop player. A successful start or terminal failure consumes the reservation. Supersession releases it. The leader allows up to 90 seconds for each preparation. The readiness display shows ready members, total eligible members and the required majority.
- During a current buffer operation, peer disconnects and libp2p gossipsub
  `SlowPeer` reports remove that peer from the expected set and recompute quorum.
  Temporary prepare/status publish failures are visible status events, not
  reasons to abort local prepare, local ready, or leader-side quorum resolution.
- Local output availability must not block the room. If the default output
  cannot be opened, the peer reports prepare/quorum readiness so other peers can
  continue, shows a local status, and keeps retrying output recovery while
  playback or buffer preparation is active.
- If remote authoritative playback or a remote buffer prepare supersedes a local
  buffer operation, the local operation is abandoned and canceled without
  removing its queue item. The resulting local `stream canceled` event is stale
  cleanup, not a media failure.
- Local audio player events are accepted only when their operation/session/track
  still matches the current buffer operation or room playback state. This keeps
  canceled downloader/decoder tasks from publishing stale health, stale cache
  views, or late failures for a session that has already been superseded.
- Follower-side local media failure stops local audio and clears the local
  playback view, but it keeps the room playback state in `MusicState` so queue
  sync or peer churn cannot accidentally trigger the next queued item.
  The desktop displays the room title separately with an unavailable indicator
  until another session or an idle commit arrives. There is no local progress.
- Output-open failures include the cpal host, default-device description, and
  stable device id when available. This is especially useful for Linux/Wayland
  reports where PipeWire/ALSA default device configuration may be missing even
  though the rest of the room state is healthy.
- Audio output opening intentionally follows rodio's default-sink fallback
  strategy: try the default device first, then enumerate alternative non-null
  output devices. Calling `DeviceSinkBuilder::from_default_device()` alone is
  too strict on some Linux systems because querying `alsa:default` config can
  fail even when another usable output sink exists.
- Direct seek by the current track requester still avoids a vote, but it pauses
  first and waits for buffer quorum before publishing the target anchor.
- `PlaybackReady` counts only when the local peer is leader, session matches, and the ready peer is expected.
- Duplicate or unknown ready messages do not change ready count.
- Peer disconnect removes that peer from pending expected/ready sets; if all remaining expected peers are ready, playback may start.
- Idle playback state does not block starting the next queued item.
- Only the coordinator ends a track. A follower reaching EOF keeps the room session and awaits the next transition or coordinator takeover. The coordinator repeats its original idle commit at summary time to recover a missed stop without making that commit newer.

### Vote Rules

- Pause, resume, and skip always require a vote.
- Seek is direct only for the current track requester. Other peers must vote.
- Empty queue or no active playback should be rejected before creating a vote.
- Vote thresholds count real room peers only.
- Each peer may cast one ballot.
- Votes resolve early when they reach majority or when remaining pending peers can no longer make the vote pass.
- Ballots for non-current vote ids are ignored.
- Stale queue/playback proposals are rejected on receipt.
- Future queue-version remove/move proposals can wait for queue sync; if the vote passes before sync arrives, execution waits until the matching queue snapshot is applied.
- Same-session playback state refreshes should not cancel playback votes. Session or track changes should cancel relevant playback votes.

## Streaming And Local Audio

Bilibili uses HTTP Range. Local audio uses the same sparse player byte cache and decoded readiness window. A native picker starts a cancelable background import. The signed room descriptor binds the sharer, title, format, length, duration, sparse seek points and SHA-256 root. The uploader keeps the file and its disk-backed Merkle index. A listener verifies each 64 KiB piece against its index and exact length, including the short final piece.

The Bilibili downloader keeps up to two alternative CDN URLs from the same rendition locally. It uses the existing three-attempt budget, preserves HTTP 429 backoff, and checks the total length against the initial probe or prefetched opening. The backup list is excluded from serialization.

For both Bilibili and NetEase Music, the requester and other listeners can switch to peer audio once before the first ready window. A failed NetEase CDN redirect, Bilibili HTTP 412 or exhausted opening range request can switch input before the decoder sees any bytes. If the opening fails after decoding starts, the player discards partial PCM and the original workers' event channel before restarting the decoder under the same operation and deadline. Terminal failures report only controlled error categories.

The listener signs a request binding the room, provider, canonical track ID and duration. Bilibili keeps its original BV/part/CID identity and hash domain. NetEase uses `netease-pcm-v1` with the canonical `netease:<song ID>` and a separate hash domain. Expiring NetEase URLs stay local. A supplier copies only the requested time window from its decoded buffer. It encodes up to 250 ms as 48 kHz stereo PCM16 and signs the stream identity, timestamp and bytes. The data plane checks the supplier's signed room membership. Verified slices use the existing media routes, upload accounting, and disk cache. The first slice after a seek ends at the next shared time boundary so subsequent listeners can reuse the same pieces. A missing slice follows the existing 90-second source wait. Older clients can continue their own HTTP playback. Supplying and forwarding NetEase slices requires an updated client.

The binary `/light-ear/media/2` protocol adds inventory probes and temporary assistance. A probe response uses a small proof-free JSON inventory correlated to the exact connection and outbound request. It reports a contiguous cached range near the requested index, the decoded window, Opus capability and overload. It never counts as verified delivery. `src/media_assist.rs` renews ten-second grants only for current signed members of the same room and locally referenced tracks. Recheck identity, authorization, grant and root before uploading. Off-tree misses cannot trigger forwarding. Temporary peer links stay out of locally advertised forwarding edges and are released on expiry, inactivity or room changes.

`src/delivery.rs` monitors contiguous coverage, its slope, verified bytes, request completion p95, RTT and outstanding bytes per playback operation. It targets twice the representation bitrate during preparation and recovery. Room audio uses 4–16 requests with bounded out-of-order completions. For concurrency, p95 can add at most one piece of playback time above RTT. This keeps a slow path's own queued transfers from filling every slot. The decoded buffer target uses the full delay estimate.

Inventory probes sample distinct suppliers before retrying another socket to the same peer. Grants and payload checks remain connection-specific. Missing pieces retain a weak reference to the fetch across retries, so canceling a fetch releases its priority even between retries. A signed member can supply audio after route repair even if the route was down when metadata resolved. Online decoders keep 20 seconds of consumed audio for late listeners. When fresh inventory shows the opening has expired and covers the current room position, a stalled listener can use one of its two rebases after two seconds. A donor still decoding toward a future request does not trigger that shortcut.

A stalled earliest piece may have one concurrent duplicate. Only the first valid result contributes to useful throughput. After three seconds of shortfall, falling coverage or two seconds without progress, the client can add one path per supplier and up to two extra paths in total. Dials use distinct direct addresses and ranked circuits. Active parallel delivery protects the relay during direct promotion. Retire surplus paths after 30 seconds of spare capacity and a proven alternative, keeping the ten-second handoff grace.

After eight seconds of recovery or imminent buffer depletion, a listener with a capable donor can change from PCM to signed Opus for the current Bilibili or NetEase song. Independent one-second segments use 48 kHz stereo, 20 ms frames, 128 kbps CBR, one flush frame and a signed sample delay. The first segment ends on a shared boundary. Trim decoded output exactly to the requested interval. Representation-specific hashes separate providers and PCM from Opus. A bounded disk worker encodes cached PCM only. Opus-derived windows cannot be supplied as PCM or transcoded again. Reuse verified encoded segments under the ordinary disk limit. Imported files keep their original proofs.

The binary `/light-ear/media/1` protocol carries requests, availability and pieces between established reciprocal tree neighbors. `src/media_exchange.rs` keeps an exchange per connection and scopes request IDs to that connection. Gateways combine outstanding requests for identical pieces. Both trees can carry distinct pieces concurrently. Confirmed delivery time, pending bytes and advertised upload utilization influence supplier selection. Device upload limits include foreign-room traffic, which also spends the existing room transit budget. Signed directory observations retain utilization and receiver p95. Newly signed records zero the legacy per-link byte fields. Older signatures remain verifiable.

An MP3 decoder starts at the indexed frame before its target, including reservoir preroll. Up to four adjacent pieces can be in flight through the last indexed frame needed for the 12-second readiness window. A new seek drops the previous decoder's outstanding demand. Buffer prepares carry the planned commit version so a late pre-seek pause cannot redirect the follower's decoder.

Temporary pieces and inclusion proofs share a 512 MiB disk budget. Decoder requests and the active window take priority over queue lookahead. A replacement coordinator continues the current local-audio session after signed membership or confirmed route loss establishes the previous leader's departure. Missing pieces are retried within the existing preparation deadline.

At start, the coordinator publishes the queue removal before the playback commit. A foreign helper can briefly see the track in neither snapshot. Helpers use these observations only for cache cleanup. After one media request timeout without a newer snapshot, the helper prunes against the combined queue, playback, active requests and pending uploads. Route and lease checks still apply on every request and upload. Loss of the forwarding lease and the 90-second idle expiry bypass the snapshot grace period.

When the active window reaches the 15-second high watermark plus its adaptive margin with spare delivery capacity or is buffered through its end, each listener can prefetch the first 2 MiB of the next two queue entries, one at a time. A verified shorter final range covers an entire small file. The player retains the bytes with the local media source and its verified length for up to ten minutes. Queue changes evict displaced entries and foreground buffering cancels pending work. At the next start the normal decoder consumes the cached opening and the downloader continues with missing ranges. Readiness and the room start anchor still come from the usual buffer quorum.

For DASH audio with a complete MP4 movie header and segment index in the cached opening, the decoder can read the first fragment immediately at position zero. Seeks and other MP4 layouts use the seekable format probe.

Bilibili API requests use matching Chrome user-agent and client-hint headers.
WBI playurl uses `fnval=4048`, `try_look=1`, `web_location=1550101`, and fresh
`dm_*` fingerprint fields with screen dimensions retained for the process.
Signing removes `!'()*` from values, sorts keys, and form-encodes the query
before hashing; the same encoded query is sent without a second encoding pass.
Nav and WBI playurl use the homepage Referer, while video metadata and media
Range requests retain the video Referer. Anonymous nav code `-101` is accepted
when WBI data is present; other nonzero API codes are errors even with data.

A progressive-only WBI result, missing supported media or HTTP 412 triggers a second DASH lookup on the legacy endpoint. If both endpoints offer only combined media, the player uses a single-file progressive stream with a 32 MiB startup budget. The stream worker resolves local media and performs range reads asynchronously. Enqueue lookups complete in submission order and are canceled when switching rooms.

Bilibili DASH audio may include `SegmentBase` byte ranges for fragmented MP4
initialization and index metadata. These ranges are carried as optional media
hints on `PlaybackTrack`; old messages without them still deserialize, and the
fields are not room playback truth. The streaming cache requests those
metadata ranges before playback-window or seek ranges so Symphonia can probe the
container with the required init/index data instead of failing on an isolated
`.m4s` fragment.

AAC decoding is feature-gated. Default local builds use Symphonia's native AAC decoder and only prefer AAC-LC media (`mp4a.40.2`). `cargo check --features fdk-aac-decoder` enables `symphonia-adapter-fdk-aac`, registers its AAC decoder instead of native AAC, and allows HE-AAC candidates (`mp4a.40.5` / `mp4a.40.29`). CI checks both decoder modes, and release workflows build with `fdk-aac-decoder` enabled.

Range fetch and decode run outside the main swarm event loop. Skip/cancel/vote messages can arrive while media work is in flight. Player events must be checked against the current session id, operation id, and track id before changing quorum or playback state.

Long media uses a rolling in-memory byte cache and PCM window. Decoder-requested offsets and initialization metadata survive eviction outside the estimated playback window. The downloader caps speculative lookahead at 8 MiB and validates the status, byte span and body size for every partial response. Room readiness stays at 12 seconds and the low and high health watermarks stay at 5 and 15 seconds. The HTTP prefetch window and local decoder target 30 seconds ahead and resume at 27 seconds. Measured delay and instability can raise both decoded thresholds by up to 15 seconds. Periodic clock updates and authoritative snapshots share one synchronization path. A follower keeps its progressing decoder across quorum commit and joins the moving room clock once ready. Allow at most two rebases for a decoder stranded behind the clock, retaining the operation, byte cache and original 90-second bound.

Audio output device errors are recoverable on the affected listener. When the
rodio/cpal stream reports an error, the backend reopens the selected output or
falls back to the system default if the device is absent. It reattaches the
current sink at the local playback position when possible.
The player also polls the effective output device id every second while playing
and every five seconds while idle, which provides a cross-platform default
device change watcher without platform-specific callbacks. This recovery must
not publish a room playback change or mark the media session failed by itself.
If an output error or device-change event arrives while no track/session is
loaded, the backend drops the stale output handle and reopens lazily on the next
playback prepare instead of repeatedly rebuilding an idle stream.

The **Test sound** button plays two quiet notes on a separate local player.
A worker reuses the active mixer when it matches the selected output or opens
a temporary stream, including before connection. Testing a disconnected
explicit selection fails without redirecting the sound to another device.

When seek targets a position outside the decoded window, the player restarts the
streaming prepare at that target and prioritizes the byte ranges requested by
the demuxer/decoder. It must not wait for earlier sequential download progress
to naturally reach the new position. Existing downloaded byte ranges are kept;
only the stale decoder token and PCM window are replaced when the track/session
matches. If the demuxer cannot seek to the requested target, the current buffer
operation should fail explicitly instead of silently decoding from an older base
position. During the active seek operation, local cache and buffering events are
accepted only when they carry that operation id.

Provider resolution, HTTP decode and peer delivery share the same catch-up
rules. Ordinary clock advancement preserves the opening decoder. The player
reports the first decoded samples, then local progress at 150 ms intervals.
Readiness, a full window before sleep, joining playback and EOF also report
their actual coverage. These local updates are independent of gossip timing.

## Room voice

`src/voice.rs` owns a local endpoint shared by the desktop and swarm. A room
change always clears transmission, queued packets, peer settings and keys.
The UI stores only preferences. Native focus loss cancels push-to-talk even
if the WebView misses key-up. Every activation has a generation. A stale
permission result, encoder completion or queued write cannot restart a mic.

`src/voice/input.rs` matches CPAL input ids against the input list and checks
that the opened device is still selected. Only a live mic or an explicit
test opens capture. A test replaces live capture, closes input before local
playback, and never enters the encoder. The clip exists only in memory.
Use the selected output for tests, including when a saved device goes missing.
The listener runs independently of the capture worker and permission prompts.

`src/voice/dsp.rs` mixes song and voice at the device. Speech controls a
single smoothed music gain downstream of the music volume and shared PCM.
The final render supplies mono reference audio to optional Sonora AEC3.
Capture runs echo cancellation in 10 ms blocks, detects speech before
optional reverb and encodes 20 ms mono Opus at 48 kHz. Each incoming speaker
has a decoder and a four-frame playout queue with one frame of initial slack.
Muted speakers and private tests do not trigger ducking. Replacing the device
replaces the mixer and the echo reference. Recent incoming audio qualifies
for output recovery even with an empty queue.

`src/voice_routes.rs` subscribes to `light-ear.voice.v1/<room>` alongside
each gossip tree. Strictly signed announcements identify compatible paths,
current keys, music pressure and recently heard sequences. The directory
continues to carry discovery only. `src/voice_keys.rs` wraps a fresh sender key
for each current signed member using HPKE with X25519, HKDF-SHA256 and
ChaCha20-Poly1305. Reissue grants on observed membership or identity changes.
Each encrypted frame authenticates room, sender, ephemeral public key, epoch,
sequence and timestamp. The sender signs the header and ciphertext so a
forwarder can check origin without a decryption key. Routes and timing are
visible to helpers. Public rooms admit new listeners.

`src/voice_stream.rs` negotiates `/light-ear/voice/1` on existing connections.
Branches follow the reverse path of signed announcements over reciprocal
room edges. Forwarders check member and lease freshness, reject stale or
replayed packets and spend the shared transit allowance. A branch sends
one copy. Bounded writers skip old or canceled work. Delivery feedback
allows a sender to try the alternate tree and protects active circuits
during handoff. An older helper may only support chat and music.

The local upload budget accounts for outgoing frame copies. Reserve credit
ahead of speculative pieces and limit sustained voice when foreground pieces
are waiting. A draining music buffer, receiver pressure or local congestion
reduces the encoder rate from 32 to 14 kbit/s. Recover gradually after
pressure clears. Voice never supplies verified music throughput, buffer
readiness, shared playback samples or votes.

## Frontend Contract

The frontend talks to Rust through stable Tauri commands:

- `start_backend`
- `send_chat`
- `enqueue_bilibili`
- `enqueue_netease`
- `show_queue`
- `pause`
- `resume`
- `seek`
- `set_volume`
- `list_output_devices`
- `set_output_device`
- `test_output_device`
- `skip`
- `remove_queue_item`
- `move_queue_item`
- `vote`

The backend sends `FrontendEvent` values. The event shape is intentionally UI-facing and not the same as the P2P wire schema. Peer overview, local cache progress, and status logs are diagnostic UI state; do not add P2P wire fields solely to support presentation.

Desktop logging starts in Tauri setup. Rust components emit local, categorized events
from `src/diagnostics.rs`. The background writer in `src/desktop_log.rs` assigns launch
and sequence IDs, combines repeated incidents, and broadcasts the same records to
Settings. A cross-process file lock protects daily UTC JSONL segments up to 5 MiB.
Retention is 14 days and 50 MiB per device. Export reads the current launch from
the native journal, including diagnostics, and uses the native save dialog.

Correlate playback transitions by the short session and track references.
`playback.waiting` records the preparation operation and the queue item when
available. A resumed stream may reuse an older decoder operation. When a
remote update ends or replaces an active session, `playback.remote_transition`
links the previous session and leader to their successors.
`playback.ended_local` records the output reaching EOF, while
`playback.waiting_for_leader` records a follower waiting for the next track.
`media.decoder_rebased` captures the previous decoded window, local position,
drift and new target before replacing the decoder. `playback.stream_failed`
adds the worker stage and a controlled cause. Compare these with
`playback.leader_failed`, `playback.listener_failed` and the vote reference
on `playback.skipped` to distinguish room advancement from a local failure.

Queue confirmations, completed skips and playback failures use the track's display title.
Journal messages, structured track fields and exports preserve punctuation in
song titles. `track_label` limits titles to 1,024 characters, replaces control
characters with spaces and stops at recognized private data such as a file path
or credential. The live notice can still use the full display title. Serialization
omits that override and the journal discards it before queuing the event.

The desktop merges up to 60 local activity notices into the current room's chat
timeline. Song notices align left and membership changes stay centered. Long
notices fit on one line with an ellipsis and show their full text on hover.
Queue edits use consecutive snapshots and item IDs, excluding tracks
consumed by playback. Membership changes come from signed directory snapshots.
Vote proposals, ballots and results stay out of chat. When a skip takes effect,
the backend captures the title before clearing playback and emits
`playback.skipped`. The desktop shows one yellow text notice per skip.
The native desktop sends one system notification to each eligible listener
who still needs to vote. Its text uses the action description only.
These notices never enter shared history, unread counts or room messages.

The queue drawer submits one input through the asynchronous `enqueue_online`
command. The backend recognizes NetEase song links and numeric IDs, Bilibili
video links and BV IDs. It manually follows up to eight HTTPS redirects on
recognized Bilibili hosts, retaining an explicit one-based part. Without one,
multipart videos return a list of titles, part numbers and durations before
any media lookup. The requester chooses a part and resubmits `BV…?p=N`.
One recent video metadata response is reusable within the room for two minutes.

`src/queue_lookup.rs` uses the ordered import stream, including the shared
Bilibili cooldown. Each request has a 45-second lookup deadline and a room-bound
reply. Room changes discard pending lookups. The form unlocks on a part list,
an error or a confirmed queue addition.

When other listeners are available, the local attempt has up to 20 seconds.
If the provider fails, `src/queue_assist.rs` can ask up to four signed members
in sequence, preferring the last successful helper. Each attempt allows six
seconds including up to five seconds of helper work. The original requester
retains the ordered queue slot and creates the item exactly once. The helper
only fetches public metadata. A failed helper never forwards the request.
Explicit NetEase fee restrictions still stop the lookup.

`QueueLookupRequest` and `QueueLookupResponse` use the existing signed room
gossip trees. Targeting determines who acts on a message. Room participants
and forwarding peers can see its contents. Send a canonical provider ID and
optional part, or a validated short-link host and code if local expansion
failed. Discard share prose and tracking parameters. Validate the target,
signed author, current membership, pending nonce, provider, known identity
and explicit part before accepting a size-limited reply. The public metadata
can include a part picker, but no playback URL, file path or queue mutation.
The requester reconstructs the track and normal playback resolves local media
or uses signed room audio. Limit helpers to two concurrent jobs and eight
requests per sender, 24 total, per 30 seconds. Switching rooms drops both
pending requests and helper jobs.

Queue autofill uses the Tauri clipboard-manager command off the main thread
so Linux clipboard providers cannot freeze the app while serving data.
A successful empty read leaves the field empty. On macOS a failed read
also leaves the field empty because WebKit's `navigator.clipboard.readText()`
can trigger a native Paste menu independently of the DOM context menu.
Other platforms retain the WebView fallback on native failure.
Autofill and explicit paste shorten recognized
video links to the BV ID with any explicit part parameters, and NetEase song
links to the decimal ID. Short links keep the path and query until resolution.
Bare numbers are accepted on manual entry only.

The desktop UI should keep these behaviours:

- queue add form only appends;
- queue reorder creates move-vote commands;
- chat composer handles IME composition before Enter submit;
- chat history remains scrollable and only auto-follows when already near the latest message;
- peer display names are aliases, not identities;
- `desktop/src/playback.js` matches the local decoded range to the preparing or playing session and track. It retains that range across idle ticks during preparation and across the separate preparation and commit events.
- The preparation and playback views derive a public source link from the canonical track ID. The desktop command `open_track_source` accepts only the ID and reconstructs the Bilibili part or NetEase song page. Local imports have no link. On all desktop platforms, the Rust commands call Tauri Opener's `open_url` for that page and `open_path` for the app's own log directory. The OS selects the default handler. The WebView receives no general permission to open URLs or files.
- volume is local-only.

## Relay/Rendezvous Server

`src/bin/light-ear-relay/identity_file.rs` creates a random Ed25519 keypair once and reuses it across restarts. The `--identity-file` path defaults to `relay.key` under the working directory. The file stores libp2p's 64-byte Ed25519 keypair encoding. The relay checks permissions on the open file, verifies the public half against the secret and refuses legacy seed-derived keys. A first start writes and syncs a private temporary file in the target directory and installs it without replacing an existing file. Concurrent starters load the winning identity.

Every deployed relay needs its own key. Rotating it changes the Peer ID used in client addresses, reservations and circuit scoring. Operators distribute updated addresses separately from the desktop updater. Relay selection runs in the client and uses the existing relay and rendezvous protocols.

The relay answers `/light-ear/relay-capacity/1` on authenticated control connections. Reports carry bytes per second, configuration source and peak age. Clients poll every ten seconds and discard reports after 30 seconds. `--max-bandwidth-mbps` is a positive decimal aggregate hint. When unset, the maximum five-second average over ten minutes supplies the hint, with no capacity assumed before a nonzero window. `bandwidth.rs` counts accepted HOP and STOP writes after multistream negotiation and the initial control frame on each substream. Each forwarded byte is measured on egress only. Reservation, rendezvous, ping and report messages contribute zero.

`light-ear-relay` combines:

- libp2p relay server;
- rendezvous server;
- identify and ping behaviours;
- an HTTP dashboard showing relay-observed peers and rendezvous registrations.

The dashboard cannot see direct P2P edges unless clients later report them explicitly. It should be treated as relay/control-plane diagnostics, not a full room graph.

## Testing Strategy

Prefer focused unit tests around state-machine and protocol rules before large refactors.

Useful checks:

- `cargo test --lib`
- `cargo check`
- `cargo check --bin light-ear-relay`
- `cargo check --manifest-path src-tauri\Cargo.toml`
- `npm.cmd run build`

Important coverage areas:

- history insertion and summary convergence;
- queue version ordering and vote execution by `item_id`;
- playback position math and stale download handling;
- vote thresholds, stale proposal rejection, and deterministic local vote execution;
- address normalization and relay/unspecified/wrong-peer filtering;
- direct promotion backoff, relay handoff, and failure paths that must not close relay;
- Bilibili signing and media selection fallbacks.

For real network behaviour, use `docs/manual-smoke-test.md`. A good smoke room has one relay-only peer, one direct-capable peer, and one slower or unstable peer.

## Change Guidance

- Do not change `WireMessage`, `FrontendEvent`, or Tauri command shapes casually.
- Keep network side effects in `backend.rs`; keep policy decisions in state modules where they can be unit tested.
- Add or update tests when changing protocol rules, state transitions, connection promotion, playback/vote behaviour, or Bilibili resolution.
- Update this document and `AGENTS.md` when architecture boundaries, timing assumptions, or workflow expectations change.
