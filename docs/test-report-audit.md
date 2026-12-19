# Test Report Audit

This file maps the real-world test report items to current implementation
evidence. It is not a substitute for `docs/manual-smoke-test.md`; it explains
what is already covered by code/tests and what still needs a real multi-peer
run.

## Implemented With Automated Evidence

| Report item | Current evidence |
| --- | --- |
| Mic activation and privacy | `push_to_talk_requires_a_fresh_press_after_blur_and_mute` covers generations, device changes and rooms. `private_preview_plays_three_seconds_locally_and_stays_muted` checks the meter, local playback with reverb and an empty outgoing queue. `desktop/src/voice.test.js` checks stored preferences, text entry and duplicate labels. |
| Voice mixed with music | `overlapping_speakers_duck_once_and_mute_is_per_peer`, `ducking_is_local_and_voice_survives_empty_music` and `playout_is_bounded_drops_stale_frames_and_stops_on_mute` run the native mixer without a device. DSP tests exercise echo processing, resampling, dry detection and a reverb tail. |
| Protected speech and routing | `voice_grants_are_room_and_recipient_bound` covers key access, modified packets and rotation. `voice_rejects_replay_old_frames_and_wrong_rooms` checks receiver admission. `voice_direct_loopback` exercises rejoining and reports simulated capture-to-playout median and p95. `voice_relay_only`, `voice_across_foreign_bridge` and `voice_circuit_handoff_and_bridge_loss` use real libp2p transports. |
| Simultaneous music and speech under upload pressure | `voice_shares_upload_with_verified_music_and_recovers` runs two senders, checks pressure feedback, fetches verified pieces under an upload limit and checks recovery. |
| Room audio repeatedly starts on a high-latency listener | `high_latency_pcm_increases_concurrency_and_keeps_decoder` delays a real TCP stream. `repeated_clock_updates_preserve_incomplete_decoder_and_operation` advances the clock and checks playback joins at the current position. |
| Neither path can carry a full PCM stream | `two_one_mbps_circuits_sustain_full_quality_together` requires simultaneous verified delivery of at least 192,000 bytes/s across two shaped circuits, readiness and a successful seek. |
| Listener cannot sustain full-quality room audio | `slow_listener_uses_signed_opus_without_restarting_the_room` constrains the supplier to 104 KiB/s for one listener. `signed_opus_segments_align_on_seek_and_never_feed_pcm_donations` checks both providers, sample alignment, signature binding and separation from PCM. |
| Missing opening piece and limited same-room uploads | `off_tree_members_recover_missing_piece_and_share_the_device_limit` disables both ordinary media routes while keeping room discovery and control running. Two listeners recover the opening piece and share the configured upload budget. |
| Foreign bridge sometimes downloads a fifth piece for four requested pieces | `foreign_bridge_keeps_verified_pieces_across_queue_to_playback_handoff` checks the cache during the gap between queue removal and playback commit, then verifies idle cleanup. `four_listeners_fetch_one_copy_over_a_foreign_bridge` requires exactly 262,144 bytes in each direction. |
| Transport and verified delivery disagree | `stream_rates_separate_tunnels_and_sockets_and_decay_on_idle` checks accounting across direct and tunneled traffic. `two_paths_contribute_once_and_idle_does_not_show_deficit` excludes duplicate pieces and clears the deficit on idle. |
| Relay capacity is unclear | `reservation_and_report_are_free_and_circuit_payload_counts_once` exercises a real relay. The bandwidth and balancing tests check configured and observed estimates, expiration and ranking. |
| Progress jumps backward on delayed routes | `delayed_samples_and_jitter_do_not_rewind_but_a_seek_can` covers duplicate, delayed and newer samples, plus a real backward seek. `delayed_previous_song_tick_cannot_displace_the_next_reservation` covers a reordered transition. |
| Queued tracks vanish or return after sync | `simultaneous_queue_appends_converge_even_with_equal_summary_clocks` and `queue_consumption_preserves_unseen_add_and_rejects_old_snapshot` exercise concurrent requests and delayed removals. |
| Delegated requests stall or leave a listener idle | `queue_input_delegated_netease_requester_commits_and_seeks_using_peer_audio` uses two loopback clients and a provider that denies the requester both metadata and audio. `local_audio_failure_keeps_room_playback_state_for_convergence` and `desktop/src/playback.test.js` cover the unavailable indicator. |
| Live circuits repeatedly report no source | `five_missed_circuit_probes_do_not_take_the_two_supplier_slots` checks grant accounting. `only_a_fresh_supplier_window_can_signal_a_missed_opening` and `canceled_seek_releases_pending_peer_requests` check range selection and obsolete demand. |
| iBus/fcitx IME submits partial Chinese text | Desktop composer uses a single-line textarea, tracks composition, and blocks Enter while composing in `desktop/src/main.jsx`. |
| Same-session playback refresh closes vote modal | `MusicState` keeps playback votes during same-session updates; covered by `same_session_playback_update_keeps_playback_vote`. |
| Vote counts include relay/rendezvous peers | Room peer set excludes rendezvous and includes local peer; covered by `room_peer_set_excludes_rendezvous_nodes_and_includes_local`. |
| Empty playback can start votes | Backend rejects pause/resume/skip/seek when no active playback; stale playback vote tests cover inactive track cases. |
| Queue operation authority is unclear | Enqueue appends directly; move always votes; own remove is direct; other remove votes; seek direct only for requester; pause/resume/skip vote. Rules are documented in `README.md` and `AGENTS.md`. |
| Queue votes disappear while peer is catching up | Future queue-version votes stay active while queue sync is requested; covered by `future_queue_vote_proposal_is_accepted_while_waiting_for_sync` and `passed_future_queue_vote_waits_until_queue_catches_up`. |
| Vote result only applies for proposer | Vote execution uses `item_id` / `session_id` on every receiving peer; covered by `passed_vote_is_executable_by_all_room_peers`. |
| Playback ready includes relay/rendezvous | Expected playback peers come from real room peers only; covered by room peer tests and pending-ready tests. |
| Peer disconnect prevents ready completion | Pending expected/ready sets remove disconnected peers; covered by `pending_playback_starts_after_expected_peer_disconnects`. |
| Track finishes but followers stay paused at the end | Finished playback roles distinguish leader/follower; covered by `finished_playback_role_distinguishes_leader_and_follower`. |
| Direct promotion failure breaks relay delivery | Connection policy keeps relay route after direct failure; covered by `direct_promotion_failure_keeps_relay_route_available`. |
| Direct route drops immediately after relay close | Direct promotion now keeps relay through a handoff grace period and cancels relay close if direct drops; covered by `chat_subscription_schedules_relay_handoff_when_direct_route_exists` and `direct_handoff_keeps_relay_if_direct_drops_before_grace`. |
| Gossipsub readiness falls back to wait after connection churn | Connected-peer unsubscribe events now clear readiness immediately so the peer overview shows `wait`; covered by `unsubscribe_while_connected_clears_chat_readiness`. |
| Direct fallback is too broad or spoofable | Direct message fallback has been removed. Room messages are gossipsub-only; targeted sync uses existing `target` fields and non-target peers ignore the message. |
| Slow peers fail history sync and cannot retry | History summary considers count or newest timestamp, and gossipsub no-subscriber publish failures do not consume request cooldowns. |
| Basic multi-backend chat/history convergence | `local_loopback_smoke_syncs_chat_history_between_two_backends` starts two real backend event loops on loopback, dials one into the other, sends chat, and verifies both history views converge. |
| Dragging queue order does not work | Desktop queue cards support pointer drag plus keyboard move controls that open move vote confirmation. |
| Insert-at-position should be removed | Desktop enqueue form has no position field; backend ignores `position` and always appends; README marks `/insert` as compatibility only. |
| Duplicate display names should be allowed | Name claims are aliases keyed by peer id; covered by `peer_names_allow_duplicate_display_aliases`. |
| Volume control | Desktop local volume command maps to `AudioPlayer::set_volume`; source gain updates without rebuilding the sink. Covered by `volume_percent_to_gain_maps_ui_range` and `pcm_source_reads_updated_volume_without_restart`. |
| One peer can change a vote after voting | `ActiveVote` accepts only one ballot per peer; covered by `active_vote_accepts_only_one_ballot_per_peer` and `duplicate_ballot_for_current_vote_is_ignored`. |
| Votes should finish early on pass or impossible pass | `ActiveVote::terminal_outcome` and `MusicState::resolve_vote` close passed or impossible votes; covered by `active_vote_terminal_outcome_detects_pass_and_impossible_pass` and `vote_resolution_rejects_when_majority_is_impossible`. |
| Vote UI should show rejection/pending state | `VoteView` includes eligible peer count, pending count, and local ballot; covered by `vote_view_reports_pending_and_local_vote`. Desktop vote modal renders yes/no/pending with red rejection count. |
| Other peers' names show as peer ids in queue/leader UI | Backend emits UI-only `PeerNames` from name claims and history; desktop display lookup uses it for queue requester, peer overview, and playback leader labels. |
| Skip cannot be requested while audio is preparing | Playback prepare uses background Range streaming and decode events, leaving the swarm command/event loop free to process skip votes and cancels. Stale stream events are checked by session id, operation id, and track id before affecting quorum or playback. |
| Some Bilibili resolves fail when WBI has no DASH audio | Resolver falls back to single-file `durl` media and tries legacy playurl when the primary playurl has no usable media; covered by `best_media_url_falls_back_when_primary_has_no_media`. |
| Long video title overlaps player controls | Desktop player title truncates and scrolls long titles without expanding the transport layout. |
| Empty chat has an extra framed empty panel | Desktop empty chat state uses a lightweight text-only style inside the message viewport. |
| Peer connection overview | `FrontendEvent::Peers` carries UI-only route/direct-promotion snapshots; covered by `peer_views_report_routes_and_direct_promotion_counters`. |
| Chat history cannot scroll | Message list has a scroll viewport with near-bottom auto-follow and latest jump behavior. |
| Play and pause should be one button | Desktop transport has one state-driven play/pause button that maps to existing pause/resume commands. |
| Logs are hard to read | Desktop status log is structured on the frontend with time, level, category, search, and filters. |

## Verification Commands

Last checked after this audit:

```powershell
cargo fmt
cargo test --lib
cargo check
cargo check --bin light-ear-relay
cargo check --manifest-path src-tauri\Cargo.toml
npm.cmd run build
git diff --check
```

Observed result: all commands passed. `cargo test --lib` currently runs 73
tests.

## Still Requires Real Multi-Peer Evidence

Run [Room voice](manual-smoke-test.md#room-voice) on packaged clients for
permission prompts, device hotplug, acoustic echo quality, private playback,
end-to-end delay, legacy helpers and seven concurrent listeners. The
automated timing probe includes simulated capture and playout callbacks.
It excludes real device buffering and acoustic propagation.

These cannot be fully proven inside a single local compile/test run:

- Seven-person room with asymmetric links, one legacy client, two suppliers and a slow listener, following [the adaptive listening scenario](manual-smoke-test.md#seven-person-adaptive-listening).
- Three-person room with one relay-only peer, one direct-capable peer, and one
  slower peer.
- Actual relay/rendezvous reachability across mixed NATs.
- Real gossipsub-only delivery under subscriber churn.
- Audio download and synchronized playback behavior across different machines.
- UI behavior under the users' actual IME/browser/WebView environment.

Use `docs/manual-smoke-test.md` to collect that evidence. Do not mark the
stabilization effort complete until a real run confirms chat, history sync,
queue/vote convergence, playback readiness, direct-promotion failure fallback,
peer overview, gossipsub readiness errors, status log filtering, duplicate
names, and IME input.

## Adaptive routing evidence

The library suite includes real TCP loopback tests for browsing and switching through a foreign-room helper, automatic repair after learning a second dial candidate, byte distribution across two gateways, congestion recovery, and circuit retirement and reacquisition. The four-peer test prints the received payload bytes per crossing and the observed p95 acknowledgement time. A 256-peer graph test checks cut detection and forwarding coverage. The manual smoke test covers multicast discovery and NAT behavior on separate hosts.
