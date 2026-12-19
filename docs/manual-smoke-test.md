# Manual Smoke Test

This guide is for the real-world cases that have historically broken most
often: relay fallback, direct promotion, queue/vote convergence, playback
readiness, and slow peer synchronization.

## Setup

Use one unique topic per run, for example `light-ear.smoke.2026-06-11.1`.
Record the commit, OS, network type, and app build for every participant.

Recommended topology:

- Relay host: public or otherwise reachable TCP/UDP endpoint.
- Peer A: relay-only or behind a restrictive NAT.
- Peer B: direct-capable, preferably on a network that can accept direct routes.
- Peer C: slower or unstable network.

Start the relay/rendezvous node:

```powershell
cargo run --bin light-ear-relay -- --port 4001 --identity-file ./relay.key
```

Record the printed Peer ID. Restart with the same file and check that the ID
is unchanged. Additional relays need their own key files and distinct IDs.
Keep the files private. Open the relay dashboard on the relay host.

```text
http://127.0.0.1:8080/
```

Each desktop peer should join the same topic and relay address:

```text
/ip4/<relay-ip>/tcp/4001/p2p/<relay-peer-id>
```

If a check fails, open **Settings → Status log** on each peer and copy its last
20 entries. Open the topology diagram and inspect the affected peer to record
whether its connection shows `direct`, `relay`, or `direct+relay`.

## Preflight

- All peers show the same topic.
- All peers eventually show the correct room peer count, excluding the relay.
- The relay dashboard shows rendezvous registrations for the topic.
- Peer overview marks the relay/rendezvous node as infrastructure, not a room
  peer.
- Peer overview shows every connected room peer as chat `ready` before testing
  queue, playback, or vote propagation.
- Chat messages from every peer are visible on every other peer.
- If a peer sees a gossipsub unsupported, unsubscribed, or no-subscribers
  status, treat that peer as not ready; room messages no longer use direct
  fallback.

## Room voice

Use packaged Windows, macOS and Linux clients. Use separate rooms or
headphones for the first two listeners, then repeat with speakers. Use
consenting testers and a disposable test phrase. Record observations and
timings only.

1. Before connecting, choose both devices in **Settings → Audio & voice**.
   **Test mic** should show a moving meter for three seconds and play one
   private clip on the selected output. Cancel during recording and playback.
   Close Settings during a permission prompt, then grant permission. Check
   the microphone indicator stays off. Deny access and disconnect each
   selected device in turn. Expect a local warning and no fallback test.
2. Join with an empty queue. Check that both mics are off, then toggle one
   live. Verify clear audio at the listener without opening the listener's
   mic. Switch headphones and change the system default during speech.
   Unplug the live input. Reconnecting it must require fresh activation.
3. Choose push-to-talk. Hold the toolbar button, drag away and release.
   Try **V**, key repeat, switching apps while held, typing in chat, paste
   shortcuts and IME composition. Verify that switching back requires a
   new press. Leave while speaking and rejoin. Expect **Mic off** or **Hold V**.
4. During a call, use **Mute & test**. The other listener should hear neither
   the test phrase nor playback. Change Settings sections halfway through
   and repeat to completion. Stay muted in both cases. Verify the journal
   and export contain no clip, device identifiers, test phrase or key material.
5. With three people, give two speakers the same name. Verify that their
   short IDs distinguish them, mute one and adjust the other. Change master
   voice volume. Check that other listeners and music volume are unaffected.
   Toggle reverb at the sender and listen for the same effect at both peers.
6. Play music, pause, seek, buffer, skip and drain the queue during a call.
   Enable ducking at one device. Test local speech, two overlapping speakers,
   a muted speaker, reverb tails and silence. Check for a single smooth dip
   and a return to the latest volume after changing it during speech.
7. Compare echo cancellation off and on with a loudspeaker. Check for
   returned music, remote voice, false ducking and intelligible simultaneous
   speech at the other end. Repeat after switching outputs.
8. Force a relay circuit, promote to direct links through a peer in another
   room, then disconnect the bridge. Check speech in each direction and
   confirm the helper hears nothing. Repeat with a legacy helper. Expect a
   compatible alternate path or a waiting status in the mixer. Check that
   chat, queue edits, music and votes still work.
9. Repeat the seven-person scenario below with two simultaneous speakers.
   Constrain one upload, then restore it. Record any gaps, delayed bursts,
   duplicate speech, music stalls and recovery time. Report real device
   latency separately from generated loopback audio.

## Chat And History

1. Peer A sends three chat messages quickly.
2. Peer C disconnects for at least 20 seconds.
3. Peer B sends two messages while C is gone.
4. Peer C reconnects through the same relay.

Pass signals:

- Peer C receives the missing messages without requiring a restart.
- Logs show history summary/request/response activity over gossipsub.
- Duplicate messages do not appear.
- The chat history panel can scroll back to older messages.

Capture on failure:

- Local peer id for every peer.
- Last history-related log entries.
- Whether peer overview showed the expected target peer as chat `ready`.

### Minimized window

During playback, minimize peer B's window. From A, send a new chat, pause the
song, then seek and resume. B's taskbar or Dock should show the track position
and a separate message hint. Windows shows a dot. macOS and supported Linux
launchers show a count. Bringing B back into focus clears the hint. Progress
should follow the seek, hold while paused, and clear when playback stops.
Switch rooms and check that both indicators clear. Joining a room with
existing chat history should leave the badge clear.

## Room activity and vote notifications

1. With A and B in a room, have C join, switch from relay to direct, then leave.
   A and B should see one bold black join and one leave with C's name. Switching
   paths should produce no notices.
2. Add two songs and manually remove one. Check the green notices on both clients.
   Let the remaining song start. Its automatic removal should be silent.
3. On installed builds with system notifications enabled, minimize B and ask A
   to open a pause vote. Check for one native alert on B and none on A. Additional
   ballots should produce no further alerts. Confirm proposals and vote results
   stay out of chat and voting still works with notifications disabled.
4. Reject a skip and confirm chat stays quiet. Then approve a skip. Both peers
   should see one yellow text notice with the skipped song's title and no
   colored background, even if the next track starts immediately. Check that
   the system notification omits the title.
5. Narrow the chat and try a long song title and display name. Check that song
   notices align left, join and leave notices stay centered and all notices fit
   on one line. Hover over truncated text to read the complete notice.
6. Switch rooms and return. Confirm previous notices are gone, synchronized history
   and queue items appear silently, and no unread chat badge was set by notices.

## Online song entry

1. Paste a multipart Bilibili link with `?p=2` and extra share parameters.
   Check that both autofill and paste show only the BV ID with `?p=2` and
   the second part is added without a picker. Repeat with `?p=1`.
2. Submit the bare BV ID. Cancel the picker and verify the queue is unchanged.
   Reopen it, find a part by name or number and select it. Check its duration
   and confirm the queue and player show `Video title - Part title`.
   Try a single-part video with and without `?p=1`. Both should skip the
   picker and show only the video title.
   Try a long video title and over 100 parts in a short window. The whole
   title should wrap above the search field as the part list scrolls.
3. In the same field try a numeric NetEase song ID, a NetEase song URL and a
   Bilibili share containing a `bili2233.cn` or `b23.tv` link. Confirm the
   NetEase URL becomes just the song ID. While resolving,
   verify the animated indicator, disabled edits and no duplicate addition on
   repeated Enter. Playback and chat should remain responsive.
4. Submit an invalid part or broken link. Check that the input is retained,
   an error is visible and retry works. Leave the room during an outstanding
   request and confirm nothing appears in the next room.
5. Block provider access on A and keep B connected with access. From A add
   a NetEase ID and a multipart BV ID. Look for **Asking the room…**, choose
   the second part and verify both queues list A as requester exactly once
   per item. Only A should be able to remove those items without a vote.
   Repeat with a short link. Check playback through signed room audio and
   that the source icon opens the selected part. Disconnect B or block both
   providers, then confirm the input unlocks on failure and preserves the text.

## Queue Rules

1. Peer A enqueues a Bilibili track.
2. Peer B enqueues another track.
3. Peer C enqueues a third track.

Pass signals:

- New tracks always append to the end of the queue.
- No vote appears for enqueue.
- All peers converge on the same queue order and queue version.

Then test queue management:

1. Peer B moves Peer C's item to position 1.
2. All peers approve the move vote.
3. Peer A tries to remove Peer B's item.
4. All peers approve the remove vote.
5. Peer C removes its own remaining item.

Pass signals:

- Move always creates a vote.
- Removing another peer's item creates a vote.
- Removing your own requested item is direct and does not create a vote.
- After every accepted operation, all peers show the same queue by `item_id`.

Capture on failure:

- Vote id, action label, approvals/rejections, threshold.
- Queue snapshot from every peer.
- Whether the failed operation referenced an item id that no longer exists.

## Playback Readiness And Finish

1. Enqueue at least two tracks.
2. Let playback start naturally.
3. Watch the prepare phase on all peers.
4. Disconnect Peer C before it reports ready.
5. Keep Peer A and Peer B connected.
6. Start another track and request skip while at least one peer is still
   streaming/preparing audio.
7. With two peers on a fast connection, play a track longer than a minute.
   Watch both cache bars for 40 seconds. After the initial fill, each should
   advance in roughly three-second batches without a room buffering pause.
8. Start a short song that fits entirely in the decoded window. Delay a peer's
   readiness so preparation stays visible. Check that the bar appears with
   the first decoded samples, stays filled at commit and clears on replay.
   Seek on a longer song and check that the bar moves to the new window.
9. Join a playing room with slow provider resolution. Check that the listener
   catches up without repeated decoder restarts. Delay one gossip route near
   the end of a fully buffered song and verify playback continues. Then starve
   enough listeners to lose quorum and confirm a genuine shortage still pauses
   the room after three seconds. Inspect the report counts in the pause log.
10. Open the link beside a long Bilibili title during preparation and check
    that the default browser shows the selected part. Repeat with a paused
    NetEase song using the keyboard. Confirm the icon is grey and disabled
    for local files and disappears when the player is idle.

Pass signals:

- Expected ready peers include only real room peers, not relay/rendezvous.
- When Peer C disconnects, the remaining expected set can still start.
- No peer remains forever at `starting playback ... ready wait timed out`.
- When a track finishes, followers move to idle locally and the leader starts
  the next queued item.
- Skip can be voted on while stream prepare is still in flight; stale stream
  events do not restart the skipped session.

Capture on failure:

- Expected peer list and ready count.
- Playback session id.
- Whether the stuck peer is leader or follower.

## NetEase Music Peer Fallback

1. Connect two updated clients. On one client, make the NetEase MP3 host
   unavailable while keeping song metadata and room connections accessible.
2. Queue a public song on the other client. Check for `media.netease_blocked`
   followed by `media.netease_peer_audio` on the affected client.
3. Verify both clients start the same song. Seek beyond the opening window
   from the requester and check that both continue at the new position.
4. Repeat with the affected client requesting a different song. Confirm the
   room waits for both listeners to buffer and plays that song without skipping.

## Playback Votes

With an active track:

1. Peer B starts a pause vote.
2. Let one normal playback state refresh happen during the vote.
3. Approve the pause vote from a majority.
4. Repeat for resume and skip.
5. In a separate vote, have the same peer try to vote yes and then no.
6. In a three-peer room, have two peers reject a vote.

Pass signals:

- The vote modal remains visible during same-session playback refreshes.
- Pause, resume, and skip always require a vote.
- Vote result applies deterministically on every peer that receives it.
- Each peer gets one ballot per vote; repeat ballots do not change the count.
- The vote modal shows yes, no, and pending counts, with rejection count visible
  in red.
- A vote closes early when majority is reached or when enough rejections make
  majority impossible.

Seek rules:

1. The current track requester seeks directly.
2. A different peer seeks.
3. Approve the seek vote.

Pass signals:

- Requester seek is direct.
- Other peer seek creates a vote.
- Vote result applies by playback session id; stale sessions are rejected.

## Direct Promotion And Relay Fallback

1. Wait for peers to discover direct candidate addresses.
2. Confirm direct promotion attempts in peer overview.
3. Force or observe a direct dial/DCUtR failure if possible.
4. Continue sending chat and queue/vote actions.

Pass signals:

- Direct dial/DCUtR failure increments promotion counters/backoff.
- Existing relay routes remain available after direct promotion failure.
- Messages, history sync, queue sync, playback state, and votes still deliver
  via relay or direct-message fallback.
- If a direct route later succeeds and chat subscription is ready, relay links
  first remain during the handoff grace period, then may close for that peer.
- If direct drops during the handoff grace period, the peer returns to relay
  delivery instead of getting stuck at chat subscription `wait`.

Capture on failure:

- Peer overview route and promotion counters before/after failure.
- Last direct promotion status lines.
- Whether the failed peer still appears in the relay dashboard.

## Three relays and local traffic

1. Configure three distinct relays with similar RTT and different bandwidth limits, for example 3, 12 and 200 Mbps. Use relay-only clients. Open **Topology** on a sender and a listener. Check that relays appear left of **You** and peers appear to the right. Expand **Relay details**, initially collapsed, to match the endpoints to their short log references.
2. Share a long local audio file with several listeners. Compare the rates on local links with the table and its audio columns. Select a relay to see its peer breakdown. Select a peer to see its routes. Remote-only edges should have no traffic readouts. Switch trees to verify that hidden links have no labels.
3. Constrain the busiest relay and maintain demand. Look for `network.relay_trial` in diagnostics. Verify that real pieces cross the candidate before `network.relay_switched`. The original circuit stays available for at least ten seconds. If the candidate fails, check that playback continues on the original.
4. Zoom and pan while rates refresh. Stop transfers and check that audio rates reach zero after three samples. Small control traffic can continue. Disconnect a relay and verify its circuits disappear and its reservation retries.
5. Compare trends with the VPS panel. Relay totals already include the circuits through that relay. Each desktop measures only its own streams and the VPS sees all clients plus transport overhead.

Run `cargo test --lib --locked three_relays_move_verified_pieces_off_a_congested_circuit` to reproduce a constrained first circuit using loopback TCP.

## UI Regression Checks

- In a packaged build with an update available, check that the green bar
  sweeps smoothly while checking and follows download progress once the
  total size is known. Verify **Gloriously Powered by DHW AppStream** stays
  in the bottom-right corner throughout. With reduced motion enabled, the
  sweep should stay still and download progress should update immediately.
- Chinese IME composition does not submit partial text when pressing Enter.
- Linux WebKit/iBus/fcitx input can enter Chinese text in the composer.
- Queue drawer has no insert-position field.
- On macOS, right-click and Control-click the **Queue** label, icon and count.
  Each should leave the drawer closed with no context menu. With an empty
  clipboard or a copied image, open **Queue** by click, Enter and Space.
  Check that no Paste menu appears. Copy a supported link and use Command-V
  in the field. Reopen the drawer in a fresh room with a copied link and
  check that native autofill also works.
- Pointer drag or keyboard move controls open a move vote.
- The combined play/pause button maps to pause while playing and resume while
  paused; it is disabled while idle.
- Volume changes are local only and do not create votes or playback state
  messages. Set the slider to 35%, restart the app and join a playing room.
  Check the slider and the first audible playback. Repeat at 0% and verify
  that playback stays muted from the start.
- Peer overview opens from `N peers` and shows direct/relay diagnostics.
- In Settings, search the status log and combine the severity and category filters. Toggle **Show diagnostics**. Scroll up and confirm incoming events preserve your place. Open the queue and adjust volume without adding entries.
- Use **Open log folder** before exporting. Check that this launch already has JSONL records. Restart and verify the launch ID changes. **Export this launch** should include diagnostic records hidden by the current filter and only the selected launch.
- Queue a track with punctuation such as `A & B / Live: Encore? #2`. Verify the title is searchable in Settings and preserved in the exported messages and track fields. Local import paths and provider URLs should stay private.
- Play a 44.1 kHz track through its final sample, then vote to skip the next track. Compare the leader and follower journals by session and track reference. Check the room and local positions, decoded end and declared duration on the first track. A small gap after the final sample should finish without a decoder restart. Only the second track should have a `playback.skipped` entry with a vote reference.
- With two speaker outputs connected, compare their labels in **Settings → Audio & voice** with the system sound settings. Check that the two outputs are distinguishable and the system-default option names the correct one.
- Before connecting, select each output and choose **Test sound**. Listen for two rising notes on that device only. Repeat while a room track is paused and while it is playing. Check that the music keeps its volume and playback state, other listeners hear no test sound, and refreshing after unplugging the saved device disables the test.
- Switch the playback device during a track. Verify local position and volume are preserved, other listeners continue, and the choice survives restarting the client. Disconnect the chosen device and verify the system default takes over.
- Scroll over a node in the topology diagram. The node under the pointer should stay in place as the diagram scales. Fit network should restore the overview.
- Use Settings → Leave room to return to the directory and join another room on the same connection.
- Duplicate display names can send chat; peer id remains the unique identity.
- Queue requester and playback leader labels show display aliases when known,
  while still allowing short peer id disambiguation.
- Long playback titles scroll or truncate without overlapping transport
  controls.
- The empty chat view does not show an extra framed empty panel.

## Run Exit Criteria

The run passes only if all peers agree on chat history, queue order, active vote
state, and playback state after every operation. A direct promotion failure is
allowed, but it must not break relay-backed message delivery.

If any peer diverges, save:

- The topic name.
- Relay peer id and dashboard snapshot.
- Desktop peer overview for each participant.
- Last 20 status log entries from each participant.
- The exact user action that triggered divergence.

## Adaptive topology and room discovery

Start two groups with separate LAN discovery and a single connection between them. Open the public room browser in each group. Check that a remote room appears within two directory refreshes, join it, then switch rooms and verify the local peer ID stays the same. In the peer overview, record per-neighbor payload byte deltas and worst-receiver p95 before and after adding a second crossing. Use sustained chat traffic for the comparison. Disconnect the first gateway and verify history convergence and voting. Repeat with only the circuit available, restore the peer path, then check that the circuit payload counter stops growing.

## Local audio

1. In a room with two listeners and a leased helper, add a ten-minute WAV and a variable-bitrate MP3. Cancel a second import and verify only the completed items appear. Confirm the requester can remove their song directly and another listener sees a vote.
2. Start the track and seek near the end. Compare the decoded window, song position and source status on both devices. Add a late listener and check that their progress begins near the room position.
3. During playback, inspect media bytes in the topology and in Settings → Media transfer. Lower one supplier’s upload limit. Check that chat and votes still arrive and that a healthy alternative carries more bytes.
4. Leave on the uploader. Check that the same session continues from cached pieces, then seek to an uncached section. Verify the source wait is visible and the queue advances once after the recovery deadline.

## Seven-person adaptive listening

Use two relay processes with separate identity files. Give one `--max-bandwidth-mbps 20.5` and leave the other unconfigured. Use a controlled network shaper for the link rates. The relay option only advertises capacity.

1. Join seven clients. Use A as requester and same-room supplier on a 20 Mbps uplink, B as a second supplier, C as a high-latency direct listener, D with two independent 1 Mbps paths, E with 850 kbps total downlink, F with only a relay, and G with an older PCM-capable client. Keep local providers available to A and B. Make the provider opening fail on C through G for a Bilibili track, then repeat for NetEase.
2. Compare three-second samples from Settings → Media transfer and topology at both ends. Record per-path transport and audio rates, useful delivery, required rate, shortfall, suppliers and decoded seconds ahead. With several hungry listeners A should serve more than one stream within its device limit. Reduce A’s upload limit and confirm the upload warning and traffic redistribution.
3. Add 600 ms RTT on C while leaving bandwidth ample. Check that C reaches 12 seconds without repeated decoder starts. D should use both paths and retain PCM beyond the ten-second handoff. E should switch locally to Opus while other listeners retain their quality. G should continue receiving PCM. Check that four ready members can start the room and a late listener joins the current position.
4. Seek to a nonintegral second while requests are pending. Check the same session, correct decoded position and no stale audio. Exhaust one supplier’s decoded window. Check that a signed member with the requested range can assist. Verify unchanged vote counts, at most two supplementary links, and cleanup after 30 seconds of stable headroom or on room exit. An observer in a different room must receive no assistance.
5. Play a local MP3 and a WAV, withholding piece zero from the first supplier. Restore an alternate source and verify recovery with original file proofs. Remove every source and confirm preparation resolves within the original 90 seconds. Check that local files never switch to Opus.
6. Compare the dashboard and desktop relay inspector. Check that the configured number stays constant, the unconfigured relay reports a peak after five seconds of forwarding, and unused control connections add no forwarding load. Stop capacity responses for over 30 seconds and check that the hint expires. Let the observed relay idle for over ten minutes and check that the peak expires.
7. Restore the links and play a new song. Confirm full quality is tried again. Compare exported journal summaries from A, D and E for the same interval, checking that only controlled fields and short references appear.

## Delayed playback and concurrent adds

1. Block both metadata and playback on C. Have C add a NetEase song and a Bilibili part through a helper. Confirm C remains requester, each song reaches quorum, and the room advances through the queue without intervention.
2. Introduce variable delay on one forwarding tree. Check that progress keeps moving forward across repeated snapshots. Seek backward as the requester and check that all listeners follow once. Let a follower reach EOF first and drop one idle announcement. Verify the next requester starts exactly once.
3. During playback, have A and B add different songs simultaneously. Remove one and add another while a client reconnects. Confirm every peer converges on the same remaining item IDs and order. Check that a delayed snapshot cannot restore the removed song.
4. Give C multiple circuits to A and a path to B. Seek while pieces are missing, then let A's window pass C's old position. Verify the journal shows current requests and that C can obtain the missing range from B or catch up at the room clock. If every supplier disappears until local failure, C should show the room title and **audio unavailable here** until the next session or idle.
