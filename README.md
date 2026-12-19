<h1 align="center">
  <img src="desktop/public/light-ear.png" alt="" width="128" height="128"><br>
  light-ear
</h1>

<p align="center">
  <a href="https://github.com/switefaster/light-ear/actions/workflows/build.yml"><img src="https://github.com/switefaster/light-ear/actions/workflows/build.yml/badge.svg?branch=main" alt="Build status on main"></a>
  <a href="https://github.com/switefaster/light-ear/releases/latest"><img src="https://img.shields.io/github/v/release/switefaster/light-ear" alt="Latest release"></a>
</p>

`light-ear` (𦕤, by Yaossg) is a Rust/libp2p peer-to-peer chat and shared listening app. Peers can chat, co-manage a music queue, and keep playback state roughly synchronized through the Tauri desktop shell.

## Run

The primary client is the Tauri desktop app. Install frontend dependencies and build the web assets from the repository root:

```powershell
npm install
npm run build
```

Run the desktop app in development with the Tauri CLI:

```powershell
npx --yes @tauri-apps/cli@^2 dev
```

Enter a display name to connect. Relay and direct peer addresses are optional, and you can turn mDNS off. The app remembers the display name and relay addresses you last connected with on this device. Clear the relay field and connect to save an empty list.

With multiple relays, the client spreads connections across them and favors paths with better audio delivery, lower load and shorter ping times. If a relay struggles, the client can test another circuit while keeping the existing one open. Direct connections remain preferred.

The public room browser lists rooms in your connected network. Select a room or enter a name to create one. **Settings → Leave room** returns to the browser on the same connection. Settings also contains the local playback device, media transfer controls, and searchable status log.

**Settings → Status log** shows this launch. Turn on **Show diagnostics** for peer references, buffer thresholds and retry details. Logs save automatically. **Open log folder** opens the daily JSONL files and **Export this launch** saves a copy for troubleshooting. Files rotate at 5 MiB, with up to 50 MiB kept for 14 days.

Build the desktop bundle:

```powershell
npx --yes @tauri-apps/cli@^2 build
```

Packaged desktop clients check for updates on startup. When a newer release is available, select **Install and restart** before connecting. If installation fails, the same screen allows a retry. Clients remember a required update across offline restarts. LAN use remains available during an update-service outage when this installation has no known pending update.

Release builds are signed for the Tauri updater. The public updater key is in
`src-tauri/tauri.conf.json`; keep `.tauri/light-ear-updater.key` private and set
its contents as the GitHub secret `TAURI_SIGNING_PRIVATE_KEY`. If the key is
password-protected, set `TAURI_SIGNING_PRIVATE_KEY_PASSWORD` as well.

Clients register with rendezvous under the shared light-ear.network.v3 namespace. Signed room advertisements also travel between ordinary peers. A LAN group can discover a remote group through one connected member. Clients then try to establish other direct paths. Upgrade all room clients together.

Run a minimal public relay plus rendezvous node on a reachable host:

```powershell
cargo run --bin light-ear-relay -- --port 4001 --identity-file ./relay.key
```

To advertise an aggregate forwarding capacity, add `--max-bandwidth-mbps 20.5` (decimal Mbps). This hint helps peers choose routes and leaves the relay unthrottled. Without the option the relay reports its highest five-second forwarding rate in the last ten minutes, or unknown until traffic has been measured. The dashboard and desktop topology show the current load and the source of the estimate.

The relay creates a random Ed25519 key on first use. On restart it reads the same file and keeps its Peer ID. The default path is `relay.key` in the working directory. For a service, use an absolute path in an existing private, persistent directory owned by the service account. Give each relay its own file. A missing file creates a new identity, so back up the key securely and restore it before starting a replacement server.

The file contains private key material. Never share it with clients or put it in source control. The relay creates files with mode `0600` on Linux and macOS and an owner-only access list on Windows. It refuses to overwrite corrupt or overly permissive files. Restore a known-good backup if a file is damaged.

**Migrating from v0.3.x** — The `--secret-key-seed` option has been removed. Replace it with `--identity-file` and choose a new file. The one-byte seed had only 256 possibilities. Treat all identities made with it as insecure. Rotate one relay at a time. Share the new public address through a trusted channel and replace the old `/p2p/<peer-id>` in saved relay and circuit addresses. Check that peers can reconnect and exchange audio before moving to the next relay.

The relay also serves a small topology dashboard on `127.0.0.1:8080` by default:

```text
http://127.0.0.1:8080/
```

Use `--web-addr` to bind it somewhere else, for example on all interfaces:

```powershell
cargo run --bin light-ear-relay -- --port 4001 --identity-file ./relay.key --web-addr 0.0.0.0:8080
```

Pass `--no-web` to disable the page. The dashboard shows the relay-observed control-plane topology: active relay connections, rendezvous registrations by namespace, advertised peer addresses, and recent relay/rendezvous events. Direct peer-to-peer edges are not visible to the relay unless clients explicitly report them later.

Open TCP and UDP on the chosen port. The relay prints its peer id at startup; clients use a full relay multiaddr:

```text
/ip4/203.0.113.20/tcp/4001/p2p/12D3KooW...
```

If the relay host needs to advertise a specific public address, pass it explicitly:

```powershell
cargo run --bin light-ear-relay -- --identity-file ./relay.key --external-addr /ip4/203.0.113.20/tcp/4001
```

Client setup fields:

```text
Name                       Display name in chat
Public rooms               Browse, join, create or switch after connecting
Listen                     Add listen multiaddrs
Peers                      Dial explicit peer multiaddrs
Relay                      Dial and reserve through relay multiaddrs
Disable mDNS               Disable LAN discovery
```

## Desktop frontend

Building the Rust client requires CMake and a native C/C++ toolchain. The project builds a static copy of libopus through `opus2`. Bundles include the [Opus notices](docs/licenses/OPUS-NOTICE.txt) and [voice dependency notices](docs/licenses/VOICE-NOTICE.txt).

The Tauri desktop UI is a React/Vite app under `desktop/`. Run the frontend preview from the repository root when iterating on UI only:

```powershell
npm.cmd install
npm.cmd run dev
```

Build the assets Tauri serves from `desktop/dist`:

```powershell
npm.cmd run build
```

Music commands:

```text
Add a link or ID                Append a Bilibili or NetEase Music track
Move queue item                 Opens a move vote
Remove queue item               Direct for own item, otherwise opens a vote
Play/Pause/Skip/Seek            Uses the current room voting rules
Vote Yes/No                     Respond to the active vote
```

In **Queue**, paste a link or ID into the shared field and choose **Add**. New tracks go to the end of the queue. Reordering requires a vote.

- **Bilibili** accepts video links, BV IDs and short links from `bili2233.cn` or `b23.tv`. An explicit part such as `?p=2` selects that part directly. Otherwise, a multipart video opens a searchable list of parts.
- **NetEase Music** accepts song links and numeric IDs such as `420664`. The queue shows the title and artists. Each listener first tries to stream the public MP3 from NetEase. Availability depends on the listener’s region and the song’s licensing.

## Room voice

You can hear other people as soon as you join a room, even with an empty queue. **Your microphone starts off every time.** Everyone in the public room can hear you when it is live.

- In **Settings → Audio & voice**, choose the playback device and microphone. **Test mic** shows your level, records three seconds in memory, plays the clip privately, then discards it. You can test before connecting. **Mute & test** stops a live mic and leaves it off.
- Click **Mic off** in the room toolbar to talk. Click **Mic live** to mute. For push-to-talk, change **Room microphone** in Settings and hold the mic button or **V**. The shortcut works while light-ear has focus and you are outside text fields and dialogs. Press again after switching away.
- Open the **Voice mixer** next to the mic for overall voice volume, individual levels and mutes. **Lower music when anyone speaks** reduces only your music, including while you speak. The initial reduction is 25%.
- **Echo cancellation** can help when using speakers. **Reverb on my voice** changes your outgoing sound for everyone. Both effects and music ducking start off.

Use the native desktop app for audio. Direct links and relay circuits work with voice-capable clients. A peer acting as a bridge also needs voice support. If the mixer keeps waiting for a compatible route, check client versions and the room topology. A disconnected mic stays off until you activate it again.

## Names

Clients announce their `peer_id`, display name, and join timestamp to the chat topic. Display names are only aliases: multiple peers may use the same visible name, and the peer id remains the unique identity. UIs may show a short peer id when a name needs disambiguation.

## History sync

Clients publish a lightweight history summary when a peer connects, when a peer subscribes to the chat topic, and then periodically afterwards. Connection/subscription events also schedule a short burst of follow-up summaries so peers do not have to wait for the periodic sync window. If retained message IDs differ, a client sends its known IDs. The peer replies with missing records in bounded pages, and every client merges the response by message ID, keeping the newest `300` messages locally.

Message timestamps use microsecond precision for ordering. Duplicate history records are expected during sync and are silently ignored.

## Relay fallback

Relay-backed routes are kept during a short direct-connection handoff window. If
the direct route drops during that window, the relay route stays available for
chat, sync, playback, and vote messages. Once direct is settled and chat
a delivery probe confirms the replacement path, relay links may close for that peer.

## Music sync

Choose **Add local audio** in the queue to share MP3, FLAC, PCM WAV, or AAC in M4A. The importer detects the format from the file contents, including files with a missing or incorrect extension. Import signs a piece index before enqueueing. Listeners can start with 12 seconds of decoded audio and serve verified pieces to other listeners. **Settings → Media transfer** shows peer traffic and lets you change the default 1 MiB/s upload limit. Local audio requires the coordinated v3 room upgrade.

Hover over a clipped title in the player or queue to read it in full. A popup confirms when a song enters the queue or explains why it could not be added. Playback failures appear as red dividers in your chat view for the current room.

If a Bilibili or NetEase Music track fails to open, the listener can request audio from room members who have already buffered it. This also works when the person who queued the track cannot download it. Both sides need a client that supports peer audio for that service. Bilibili can also retry another server for the same stream.

Full-quality room audio uses about 188 KiB/s (1.536 Mbps) per distinct stream. The listener adjusts buffering and combines direct and relayed paths as needed. When those paths still fall short, updated clients can switch just that listener to signed stereo Opus at about 128 kbps. Each new song starts at full quality. Local imports always use the original signed file. The device upload limit in Settings applies across listeners.

**Settings → Media transfer** compares useful audio received over the last three seconds with the required rate. For example, 103 / 188 KiB/s means a shortfall of 85 KiB/s. Topology also includes other transport traffic, including redundant responses. If nobody holds the requested passage, the listener waits for a source. The room still starts when a strict majority has buffered 12 seconds. Slower listeners join at the current position.

The resolver first prefers DASH audio and falls back to single-file `durl` media when needed. If WBI playurl returns HTTP 412, or a successful playurl response has no usable media URL, the backend tries the legacy playurl endpoint before reporting failure.

Queue enqueue is immediate and always appends. Moving tracks always opens a vote. Removing your own queued item is direct; removing another peer's queued item opens a vote. The current track requester can seek directly, while other seek requests open a vote. Pause, resume, and skip always open a vote. Majority thresholds count real room peers and exclude relay/rendezvous infrastructure peers. Each peer may cast one ballot per vote; votes close early once they pass or once pending peers can no longer make them pass.

## Manual smoke test

Use `docs/test-report-audit.md` to see how the real-world test report maps to current implementation and automated coverage. Use `docs/manual-smoke-test.md` for repeatable multi-peer testing. The [seven-person scenario](docs/manual-smoke-test.md#seven-person-adaptive-listening) exercises adaptive delivery, mixed client versions and relay capacity. The quick smoke test covers a three-person room with one relay-only peer, one direct-capable peer, and one slower peer, including chat/history sync, queue votes, playback readiness, direct promotion failure, relay fallback, duplicate display names, IME input, peer overview, and status log checks.

## Credits

The light-ear app icon was created by ChatGPT. The update functions is powered by DHW AppStream.
