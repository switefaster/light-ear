import React, { useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  ArrowDown,
  ArrowLeft,
  ArrowUp,
  CircleAlert,
  ChevronDown,
  Check,
  ExternalLink,
  GripVertical,
  FileAudio,
  Hash,
  ListMusic,
  ListPlus,
  ListMinus,
  UserPlus,
  UserMinus,
  Plus,
  Pause,
  Play,
  Radio,
  Settings,
  Send,
  Shuffle,
  Signal,
  SkipForward,
  Trash2,
  Vote,
  Volume2,
  WifiOff,
  X,
} from "lucide-react";
import "./styles.css";
import { roomActivity, showFeedback, updateMembership, updateNames, updateQueue } from "./activity.js";
import { deliveryLabel } from "./topology.js";
import { updatePlayback, visibleCache, cacheRangeForPlayback } from "./playback.js";
import { clipboardSong, filterParts, partInput, readQueueClipboard } from "./queueInput.js";
import TopologyDialog from "./TopologyDialog.jsx";
import StatusLog from "./StatusLog.jsx";
import SettingsDialog from "./SettingsDialog.jsx";
import { VoiceProvider, RoomVoice } from "./Voice.jsx";

const tauri = window.__TAURI__;
const isPreview = !tauri?.core?.invoke;
const checkUpdatesAtStartup = !isPreview && !import.meta.env.DEV;
const invoke = tauri?.core?.invoke ?? previewInvoke;
const listen = tauri?.event?.listen ?? previewListen;
const previewListeners = new Map();

const connectionProfileKey = "connectionProfile";
const volumeKey = "volumePercent";

function loadVolume() {
  try {
    const saved = localStorage.getItem(volumeKey);
    const percent = Number(saved);
    if (saved?.trim() && Number.isInteger(percent) && percent >= 0 && percent <= 100) {
      return percent;
    }
  } catch {
    // Playback still works when local storage is unavailable.
  }
  return 100;
}

function loadConnectionConfig() {
  const defaults = { name: "", peers: "", relays: "", noMdns: false };
  try {
    const saved = JSON.parse(localStorage.getItem(connectionProfileKey));
    return {
      ...defaults,
      name: typeof saved?.name === "string" ? saved.name.trim() : "",
      relays: typeof saved?.relays === "string" ? saved.relays : "",
    };
  } catch {
    return defaults;
  }
}

const initialRoom = {
  active: null,
  rooms: {},
  messages: [],
  ...roomActivity(),
  toasts: [],
  statuses: [],
  playback: null,
  unavailablePlayback: null,
  playbackCache: null,
  playbackBuffer: null,
  peerCount: 0,
  localPeerId: "",
  backendRunning: false,
  backendStarting: false,
  queue: null,
  vote: null,
  peers: [],
  topology: null,
  networkMetrics: null,
  localTraffic: null,
  audioImports: {},
  mediaMetrics: null,
  peerNames: [],
  hadPeers: false,
  peerDropAlert: false,
};

const initialUpdate = {
  status: "idle",
  info: null,
  progress: null,
  message: "",
};

function App() {
  const [config, setConfig] = useState(loadConnectionConfig);
  const [room, setRoom] = useState(initialRoom);
  const [update, setUpdate] = useState(() => ({
    ...initialUpdate, status: checkUpdatesAtStartup ? "checking" : "idle",
  }));
  const [checkAttempt, setCheckAttempt] = useState(0);
  const installInFlight = useRef(false);
  const [settingsSection, setSettingsSection] = useState(null);
  const [volume, setVolume] = useState(loadVolume);
  const [topologyOpen, setTopologyOpen] = useState(false);
  const isConnected = room.backendRunning && Boolean(room.localPeerId);
  const peerNames = useMemo(() => buildPeerNames(room.messages, room.localPeerId, config.name, room.peerNames),
    [room.messages, room.localPeerId, config.name, room.peerNames]);
  const displayName = (id, explicit) => peerDisplayName(id, peerNames, explicit);

  useEffect(() => {
    if (import.meta.env.DEV) return undefined;
    const preventContextMenu = (event) => event.preventDefault();
    document.addEventListener("contextmenu", preventContextMenu);
    return () => document.removeEventListener("contextmenu", preventContextMenu);
  }, []);

  function handleUpdaterEvent(event) {
    const name = event?.event;
    if (name === "started") {
      setUpdate((current) => ({
        ...current,
        status: "installing",
        progress: { downloaded: 0, contentLength: null },
        message: "",
      }));
      return;
    }

    if (name === "progress") {
      const downloaded = Number(event.downloaded) || 0;
      const contentLength = Number(event.contentLength) || null;
      setUpdate((current) => ({
        ...current,
        status: "installing",
        progress: { downloaded, contentLength },
        message: "",
      }));

      return;
    }

    if (name === "finished") {
      setUpdate((current) => ({
        ...current,
        status: "installing",
        progress: current.progress,
        message: "download finished",
      }));
      return;
    }

    if (name === "installed") {
      setUpdate((current) => ({
        ...current,
        status: "restarting",
        message: "restarting",
      }));
      return;
    }

    if (name === "failed") {
      const message = event?.message || "update failed";
      setUpdate((current) => ({
        ...current,
        status: "failed",
        message,
      }));
    }
  }

  useEffect(() => {
    let mounted = true;
    let cleanupEvent = () => {};
    let cleanupError = () => {};
    let cleanupUpdater = () => {};
    let cleanupLog = () => {};
    listen("desktop-log", ({payload}) => {
      if (mounted && !payload.diagnostic) setRoom(current => appendStatus(current,payload.message));
    }).then(unlisten => { if (mounted) cleanupLog=unlisten; else unlisten(); });

    listen("backend-event", ({ payload }) => {
      if (!mounted) return;
      const event = ["log", "topology", "room_directory", "queue", "vote"].includes(payload.type)
        ? { ...payload, id: crypto.randomUUID(), at: Date.now() * 1000 }
        : payload;
      setRoom((current) => applyBackendEvent(current, event));
    }).then((unlisten) => {
      cleanupEvent = unlisten;
    });

    listen("backend-error", ({ payload }) => {
      if (!mounted) return;
      setRoom((current) => appendStatus(current, `backend error: ${payload}`));
    }).then((unlisten) => {
      cleanupError = unlisten;
    });

    listen("updater-event", ({ payload }) => {
      if (!mounted) return;
      handleUpdaterEvent(payload);
    }).then((unlisten) => {
      cleanupUpdater = unlisten;
    });

    return () => {
      mounted = false;
      cleanupLog();
      cleanupEvent();
      cleanupError();
      cleanupUpdater();
    };
  }, []);

  useEffect(() => {
    if (!isPreview) {
      setRoom((current) => appendStatus(current, "choose a room identity and connect"));
    }
  }, []);

  useEffect(() => {
    if (!checkUpdatesAtStartup) return undefined;
    let canceled = false;
    setUpdate((current) => ({ ...current, status: "checking", message: "" }));
    invoke("check_for_update")
      .then((info) => {
        if (canceled) return;
        if (info) {
          setUpdate({
            status: "available",
            info,
            progress: null,
            message: "",
          });
        } else {
          setUpdate(initialUpdate);
        }
      })
      .catch((error) => {
        if (canceled) return;
        const message = `update check failed: ${formatError(error)}`;
        setUpdate({ ...initialUpdate, status: "failed", message });
      });
    return () => {
      canceled = true;
    };
  }, [checkAttempt]);

  useEffect(() => {
    if (!room.backendRunning) return;
    const kib = Number(localStorage.getItem("mediaUploadKiB")) || 1024;
    invoke("set_media_upload_limit", { kib })
      .catch(error => { void invoke("report_interface_issue", {issue:"command_failed", command:"set_media_upload_limit"}); setRoom(current => appendStatus(current, formatError(error))); });
  }, [room.backendRunning]);

  useEffect(() => {
    if (room.backendRunning) void callCommand("set_volume", { percent: volume });
  }, [room.backendRunning, volume]);

  async function callCommand(command, args = {}, options = {}) {
    const requiresBackend = options.requiresBackend ?? true;
    if (requiresBackend && !room.backendRunning) {
      setRoom((current) => appendStatus(current, "connect to a room first"));
      return false;
    }

    try {
      await invoke(command, args);
      return true;
    } catch (error) {
      void invoke("report_interface_issue", {issue:"command_failed", command});
      setRoom((current) => appendStatus(current, formatError(error)));
      return false;
    }
  }

  async function startBackend(event) {
    event.preventDefault();
    const name = config.name.trim();
    if (!name || room.backendRunning || room.backendStarting) return;
    const relay = lines(config.relays);

    setRoom((current) => ({
      ...appendStatus(current, "starting backend"),
      backendStarting: true,
    }));

    const started = await callCommand("start_backend", {
      config: {
        name,
        topic: "",
        listen: [],
        peer: lines(config.peers),
        relay,
        noMdns: config.noMdns,
        outputDevice: localStorage.getItem("audioOutputDevice") || null,
      },
    }, { requiresBackend: false });

    if (started) {
      const profile = { name, relays: relay.join("\n") };
      setConfig((current) => ({ ...current, ...profile }));
      try {
        localStorage.setItem(connectionProfileKey, JSON.stringify(profile));
      } catch {
        void invoke("report_interface_issue", {issue:"profile_unsaved"});
        setRoom((current) => appendStatus(current, "could not save connection settings on this device"));
      }
      setRoom((current) => ({
        ...appendStatus(current, "backend command channel ready"),
        backendRunning: true,
        backendStarting: false,
        hadPeers: false,
        peerDropAlert: false,
      }));
    } else {
      setRoom((current) => ({
        ...current,
        backendStarting: false,
      }));
    }
  }

  async function installAvailableUpdate() {
    if (!update.info || installInFlight.current || update.status === "restarting") {
      return;
    }

    installInFlight.current = true;
    setUpdate((current) => ({
      ...current,
      status: "installing",
      progress: { downloaded: 0, contentLength: null },
      message: "",
    }));
    try {
      await invoke("install_update");
      setUpdate((current) => ({
        ...current,
        status: "restarting",
        message: "restarting",
      }));
    } catch (error) {
      const message = `update install failed: ${formatError(error)}`;
      installInFlight.current = false;
      setUpdate((current) => ({
        ...current,
        status: "failed",
        message,
      }));
    }
  }

  if (update.status !== "idle") {
    return <RequiredUpdate update={update} onInstall={installAvailableUpdate}
      onRetryCheck={() => setCheckAttempt(attempt => attempt + 1)} />;
  }

  return (
    <VoiceProvider invoke={invoke} room={room.active} showAudio={settingsSection === "audio"}>
      {!isConnected ? (
        <SetupPage
          config={config}
          room={room}
          setConfig={setConfig}
          onSubmit={startBackend}
          onOpenSettings={() => setSettingsSection("audio")}
          onOpenLog={() => setSettingsSection("logs")}
        />
      ) : !room.active ? (
        <RoomBrowser room={room} onOpenSettings={() => setSettingsSection("audio")} onOpenPeers={() => setTopologyOpen(true)} onJoin={(topic) => callCommand("join_room", {topic})} />
      ) : (
        <RoomConsole key={room.active}
          displayName={displayName}
          room={room}
          setRoom={setRoom}
          callCommand={callCommand}
          onOpenSettings={() => setSettingsSection("audio")}
          volume={volume}
          setVolume={setVolume}
          onOpenPeers={() => setTopologyOpen(true)}
        />
      )}

      {isConnected && topologyOpen && <TopologyDialog room={room}
        displayName={displayName}
        onClose={() => setTopologyOpen(false)} />}
      {settingsSection && (
        <SettingsDialog section={settingsSection} onSelect={setSettingsSection}
          onClose={() => setSettingsSection(null)} room={room} invoke={invoke} displayName={displayName}
          onLeave={async () => { if (await callCommand("leave_room")) setSettingsSection(null); }}>
          <StatusLog invoke={invoke} listen={listen} />
        </SettingsDialog>
      )}
      <div className="toast-stack">
        {room.toasts.map(toast => (
          <Toast key={toast.id} toast={toast} setRoom={setRoom} />
        ))}
      </div>
    </VoiceProvider>
  );
}

function RoomBrowser({ room, onJoin, onOpenPeers, onOpenSettings }) {
  const [name, setName] = useState("");
  return <main className="setup-page"><section className="setup-card directory-card">
    <div className="panel-head split"><h1>Public rooms</h1>
      <div className="directory-tools"><button type="button" className="btn subtle" onClick={onOpenPeers}><Signal size={16} />Topology</button>
        <IconButton label="Settings" onClick={onOpenSettings}><Settings size={17} /></IconButton></div>
    </div>
    <ul>{Object.entries(room.rooms).map(([topic, count]) => <li key={topic}>
      <button type="button" onClick={() => onJoin(topic)}><strong>{topic}</strong><span>{count} online</span></button>
    </li>)}</ul>
    {!Object.keys(room.rooms).length && <p>No active rooms discovered yet.</p>}
    <form onSubmit={(event) => {event.preventDefault(); if(name.trim()) onJoin(name.trim());}}>
      <Field label="Room name"><input value={name} maxLength={128} onChange={(e) => setName(e.target.value)} /></Field>
      <button className="btn primary" disabled={!name.trim()}>Join or create</button>
    </form>
  </section></main>;
}

function SetupPage({ config, room, setConfig, onSubmit, onOpenLog, onOpenSettings }) {
  const statusText = room.backendStarting ? "starting" : "offline";
  const [showPeerSettings, setShowPeerSettings] = useState(false);

  return (
    <main className="setup-page" data-backend={statusText}>
      <section className="setup-card" aria-label="Connection setup">
        <div className="setup-titlebar">
          <div className="setup-identity">
            <img className="app-mark" src="./light-ear.png" alt="" />
            <div>
              <p className="overline">light-ear</p>
              <h1>Connection</h1>
            </div>
          </div>
          <div className="directory-tools"><span className="backend-state">
            <span className="status-light" aria-hidden="true"></span>
            {statusText}
          </span><IconButton label="Settings" onClick={onOpenSettings}><Settings size={17} /></IconButton></div>
        </div>

        <form className="setup-form" onSubmit={onSubmit}>
          <div className="setup-grid setup-grid-compact">
            <Field label="Display name">
              <input
                value={config.name}
                autoComplete="off"
                required
                disabled={room.backendStarting}
                onChange={(event) => setConfigValue(setConfig, "name", event.target.value)}
              />
            </Field>


          </div>

          <Field label="Relay / Rendezvous">
            <textarea
              rows="4"
              value={config.relays}
              disabled={room.backendStarting}
              placeholder="/ip4/.../tcp/.../p2p/..."
              onChange={(event) => setConfigValue(setConfig, "relays", event.target.value)}
            />
          </Field>

          <div className={`optional-peers${showPeerSettings ? " open" : ""}`}>
            <button
              className="btn subtle optional-toggle"
              type="button"
              onClick={() => setShowPeerSettings((current) => !current)}
            >
              <ChevronDown size={17} aria-hidden="true" />
              Direct peers
            </button>

            {showPeerSettings && (
              <Field label="Peers">
                <textarea
                  rows="4"
                  value={config.peers}
                  placeholder="/ip6/.../tcp/.../p2p/..."
                  onChange={(event) => setConfigValue(setConfig, "peers", event.target.value)}
                />
              </Field>
            )}
          </div>

          <div className="setup-actions">
            <label className="toggle">
              <input
                type="checkbox"
                checked={config.noMdns}
                onChange={(event) => setConfigValue(setConfig, "noMdns", event.target.checked)}
              />
              <span className="toggle-box" aria-hidden="true"></span>
              <span>mDNS off</span>
            </label>
            <button className="btn primary" type="submit" disabled={room.backendStarting || !config.name.trim()}>
              <Radio size={18} aria-hidden="true" />
              {room.backendStarting ? "Starting" : "Connect"}
            </button>
          </div>
        </form>

        {room.statuses.length > 0 && (
          <StatusFeed statuses={room.statuses} compact maxLines={2} onOpenLog={onOpenLog} />
        )}
      </section>
    </main>
  );
}

function RoomConsole({ room, setRoom, callCommand, onOpenSettings, onOpenPeers, displayName, volume, setVolume }) {
  const [chatText, setChatText] = useState("");
  const [chatComposing, setChatComposing] = useState(false);
  const [queueOpen, setQueueOpen] = useState(false);
  const [pendingMove, setPendingMove] = useState(null);
  const [pendingSeek, setPendingSeek] = useState(null);

  const playback = room.playback;
  const reservedId = room.playbackBuffer?.queue_item_id;
  const queuedItems = (room.queue?.items ?? []).map((item, i) => ({ ...item, queueIndex: i + 1 })).filter(item => item.item_id !== reservedId);
  const queueCount = queuedItems.length;
  const progress = playback
    ? Math.min(100, Math.max(0, (playback.position_ms / Math.max(playback.duration_ms || 0, 1)) * 100))
    : 0;
  const cache = visibleCache(room);
  const cacheRange = cacheRangeForPlayback(cache);

  async function sendChat(event) {
    event.preventDefault();
    if (chatComposing || event.nativeEvent?.isComposing) return;
    const text = chatText.trim();
    if (!text) return;
    if (await callCommand("send_chat", { text })) {
      setChatText("");
    }
  }

  function previewBackToSetup() {
    if (!isPreview) return;
    setRoom(initialRoom);
  }

  async function openQueue() {
    setQueueOpen(true);
    await callCommand("show_queue");
  }

  async function confirmMove() {
    if (!pendingMove) return;
    if (room.queue?.items[pendingMove.from - 1]?.item_id !== pendingMove.itemId || room.queue?.items[pendingMove.to - 1]?.item_id !== pendingMove.targetId) {
      setPendingMove(null);
      return;
    }
    const moved = await callCommand("move_queue_item", {
      from: pendingMove.from,
      to: pendingMove.to,
    });
    if (moved) {
      setPendingMove(null);
    }
  }

  async function confirmSeek() {
    if (!pendingSeek) return;
    const seeked = await callCommand("seek", {
      seconds: Math.round(pendingSeek.positionMs / 1000),
    });
    if (seeked) {
      setPendingSeek(null);
    }
  }

  function changeVolume(nextVolume) {
    const percent = Math.min(100, Math.max(0, Number(nextVolume) || 0));
    setVolume(percent);
    try {
      localStorage.setItem(volumeKey, String(percent));
    } catch {
      setRoom((current) => {
        const id = "volume-unsaved";
        if (current.toasts.some((toast) => toast.id === id)) return current;
        const toast = { id, text: "Could not save the volume for the next launch." };
        return { ...current, toasts: [...current.toasts, toast].slice(-3) };
      });
    }
  }

  const peersDisconnected = room.peerDropAlert && room.peerCount === 0;

  return (
    <main className="console-page" data-backend="running">
      <RoomNavBar
        room={room}
        queueCount={queueCount}
        onBack={previewBackToSetup}
        onQueue={openQueue}
        onOpenPeers={onOpenPeers}
        onOpenSettings={onOpenSettings}
        displayName={displayName}
      />

      <section
        className={`chat-stage${peersDisconnected ? " has-connection-alert" : ""}`}
        aria-label="light-ear room chat"
      >
        {peersDisconnected && (
          <ConnectionAlert onOpenPeers={onOpenPeers} />
        )}
        <section className="panel chat-panel room-chat-panel">
          <div className="chat-head">
            <div>
              <p className="overline chat-room-name" title={room.active}><Hash size={12} />{room.active}</p>
              <h2>Chat</h2>
            </div>
            <span className="count-chip">{room.messages.length}</span>
          </div>

          <MessageList messages={room.messages} notices={room.notices} displayName={displayName} localPeerId={room.localPeerId} />

          <form className="composer" onSubmit={sendChat}>
            <textarea
              value={chatText}
              autoComplete="off"
              placeholder="Message the room"
              rows="1"
              onChange={(event) => setChatText(event.target.value)}
              onCompositionStart={() => setChatComposing(true)}
              onCompositionEnd={() => setChatComposing(false)}
              onKeyDown={(event) => {
                if (event.key !== "Enter") return;
                if (event.shiftKey) return;
                if (chatComposing || event.nativeEvent?.isComposing) {
                  event.preventDefault();
                  return;
                }
                event.preventDefault();
                event.currentTarget.form?.requestSubmit();
              }}
            />
            <button className="btn primary" type="submit">
              <Send size={17} aria-hidden="true" />
              Send
            </button>
          </form>
        </section>
      </section>

      <PlayerDock
        playback={playback}
        unavailable={room.unavailablePlayback}
        media={room.mediaMetrics}
        cache={cache}
        buffer={room.playbackBuffer}
        progress={progress}
        cacheRange={cacheRange}
        volume={volume}
        onCommand={callCommand}
        onSeekRequest={setPendingSeek}
        onVolumeChange={changeVolume}
        displayName={displayName}
      />

      <QueueDrawer
        open={queueOpen}
        items={queuedItems}
        room={room}
        localPeerId={room.localPeerId}
        callCommand={callCommand}
        onClose={() => setQueueOpen(false)}
        onRequestMove={setPendingMove}
        displayName={displayName}
      />

      {pendingMove && (
        <ConfirmMoveModal
          move={pendingMove}
          onCancel={() => setPendingMove(null)}
          onConfirm={confirmMove}
        />
      )}

      {pendingSeek && (
        <ConfirmSeekModal
          seek={pendingSeek}
          onCancel={() => setPendingSeek(null)}
          onConfirm={confirmSeek}
        />
      )}

      {room.vote && (
        <VoteModal
          vote={room.vote}
          onVote={(approve) => callCommand("vote", { approve })}
          onDismiss={() => setRoom((current) => ({ ...current, vote: null }))}
          displayName={displayName}
        />
      )}
    </main>
  );
}

function RequiredUpdate({ update, onInstall, onRetryCheck }) {
  const { info, status, progress, message } = update;
  const checking = status === "checking";
  const installing = status === "installing";
  const restarting = status === "restarting";
  const busy = checking || installing || restarting;
  const percent = installing && progress?.contentLength > 0
    ? Math.min(100, Math.max(0, 100 * progress.downloaded / progress.contentLength))
    : undefined;
  let heading = info ? "Update required" : "Update check failed";
  if (checking) heading = "Checking for updates";
  if (installing) heading = message === "download finished" ? "Installing update" : "Downloading update";
  if (restarting) heading = "Restarting light-ear";

  return (
    <main className="setup-page update-page">
      <section className="setup-card required-update" aria-labelledby="update-heading">
        <div aria-live="polite">
          <h1 id="update-heading">{heading}</h1>
          {info && <p>Install light-ear {info.version} to connect.</p>}
          {status === "failed" && <p role="alert">{message}</p>}
        </div>
        {busy ? (
          <div className="update-progress" role="progressbar" aria-labelledby="update-heading"
            aria-valuenow={percent === undefined ? undefined : Math.floor(percent)}>
            {percent === undefined
              ? <span key="sweep" className="update-sweep" />
              : <span key="fill" className="update-fill" style={{ transform: `translateX(${percent - 100}%)` }} />}
          </div>
        ) : (
          <button type="button" className="btn primary" onClick={info ? onInstall : onRetryCheck}>
            {info ? (status === "failed" ? "Retry installation" : "Install and restart") : "Retry update check"}
          </button>
        )}
      </section>
      <small className="update-credit">Gloriously Powered by <strong>DHW AppStream</strong></small>
    </main>
  );
}

function ConnectionAlert({ onOpenPeers }) {
  return (
    <button
      className="connection-alert"
      type="button"
      onClick={onOpenPeers}
      aria-live="polite"
    >
      <WifiOff size={17} aria-hidden="true" />
      <span>
        <strong>Room peers disconnected</strong>
        <small>chat, votes, and sync are waiting for a peer to reconnect</small>
      </span>
    </button>
  );
}

function RoomNavBar({
  room,
  queueCount,
  onBack,
  onQueue,
  onOpenPeers,
  onOpenSettings,
  displayName,
}) {
  const localName = displayName(room.localPeerId);
  const hasRoomPeers = room.peerCount > 0;
  const peerDropAlert = room.peerDropAlert && !hasRoomPeers;
  const peerStateClass = peerDropAlert ? "peer-alert" : hasRoomPeers ? "peer-online" : "peer-solo";
  const peerCountLabel = `${room.peerCount} peer${room.peerCount === 1 ? "" : "s"}`;
  const peerLabel = peerDropAlert ? "disconnected" : hasRoomPeers ? peerCountLabel : "solo";
  const peerAriaLabel = peerDropAlert
    ? "Open network topology: room peers disconnected"
    : `Open network topology: ${peerCountLabel}`;
  const PeerIcon = peerDropAlert ? WifiOff : Signal;

  return (
    <nav className="room-navbar" aria-label="Room session">
      <div className="nav-brand">
        {isPreview && (
          <button className="back-link" type="button" onClick={onBack}>
            <ArrowLeft size={17} aria-hidden="true" />
            setup
          </button>
        )}
        <img className="app-mark" src="./light-ear.png" alt="" />
        <strong>light-ear</strong>
      </div>

      <div className="nav-meta">
        <span className="nav-chip" title={room.localPeerId}>
          <span className="status-light" role="img" aria-label="Network running" />
          {localName}
        </span>
        <button
          className={`nav-chip peer-nav-button ${peerStateClass}`}
          type="button"
          onClick={onOpenPeers}
          aria-label={peerAriaLabel}
          title="Network topology"
        >
          <PeerIcon size={14} aria-hidden="true" />
          {peerLabel}
        </button>
      </div>

      <div className="nav-actions">
        <RoomVoice displayName={displayName} openSettings={onOpenSettings} />
        <IconButton label="Settings" onClick={onOpenSettings}><Settings size={18} /></IconButton>
        <button
          className="btn ghost queue-nav-button"
          type="button"
          onContextMenuCapture={(event) => event.preventDefault()}
          onMouseDown={(event) => {
            if (event.button === 2 || event.ctrlKey) event.preventDefault();
          }}
          onClick={(event) => {
            if (event.button === 0 && !event.ctrlKey) onQueue();
          }}
        >
          <ListMusic size={17} aria-hidden="true" />
          Queue
          <span className="button-count">{queueCount}</span>
        </button>
      </div>
    </nav>
  );
}

function RollingTitle({ as: Tag, children }) {
  const viewport = useRef(null);
  useEffect(() => {
    const node = viewport.current;
    const text = node.firstElementChild;
    function measure() {
      const overflow = Math.max(0, text.scrollWidth - node.clientWidth);
      node.classList.toggle("overflows", overflow > 0);
      node.style.setProperty("--travel", `-${overflow}px`);
      node.style.setProperty("--roll-time", `${Math.max(2, overflow / 40)}s`);
      node.tabIndex = overflow ? 0 : -1;
    }
    const observer = new ResizeObserver(measure);
    observer.observe(node);
    observer.observe(text);
    measure();
    return () => observer.disconnect();
  }, [children]);

  return <Tag ref={viewport} className="rolling-title" title={children}><span>{children}</span></Tag>;
}

function TrackSourceLink({ track, onCommand }) {
  if (!track) return null;
  const icon = <ExternalLink size={16} strokeWidth={2} aria-hidden="true" />;
  if (!track.source_url) {
    const label = track.track_id?.startsWith("local-") ? "Local audio has no online source" : "Source unavailable";
    return <button className="track-source" type="button" disabled title={label} aria-label={label}>{icon}</button>;
  }

  const label = track.track_id.startsWith("netease:") ? "Open song on NetEase Music" : "Open video on Bilibili";
  function openSource(event) {
    if (isPreview) return;
    event.preventDefault();
    onCommand("open_track_source", { trackId: track.track_id });
  }
  return (
    <a className="track-source" href={track.source_url} target="_blank" rel="noopener noreferrer"
      title={label} aria-label={label} onClick={openSource}
      onAuxClick={(event) => { if (event.button === 1) openSource(event); }}>
      {icon}
    </a>
  );
}

function PlayerDock({
  media,
  playback,
  unavailable,
  cache,
  buffer,
  progress,
  cacheRange,
  volume,
  onCommand,
  onSeekRequest,
  onVolumeChange,
  displayName,
}) {
  const leaderName = playback ? displayName(playback.leader_peer_id, playback.leader_name) : "";
  const playPauseCommand = playback?.playing ? "pause" : "resume";
  const playPauseLabel = playback ? (playback.playing ? "Pause" : "Resume") : "Play/Pause";
  const preparing = buffer?.kind === "start";
  const track = preparing ? buffer : playback ?? unavailable;
  const bufferLabel = buffer
    ? `${formatBufferKind(buffer.kind)} ${buffer.ready}/${buffer.eligible_peers} ready (${buffer.threshold} needed)`
    : null;
  const cacheLabel = cache && cache.status !== "ready"
    ? `${formatCacheStatus(cache.status)} ${formatMs(cache.buffered_until_ms)}`
    : null;

  return (
    <section className="player-dock" aria-label="Playback controls">
      <div className="player-track">
        <p className="overline">{preparing ? "Preparing" : unavailable ? "Room track" : "Now Playing"}</p>
        <div className="player-title">
          <RollingTitle as="h2">{track?.title || "Idle"}</RollingTitle>
          <TrackSourceLink track={track} onCommand={onCommand} />
        </div>
        <div className="playback-details">
          <span className={`pill ${playback?.playing ? "playing" : playback ? "paused" : "neutral"}`}>
            {preparing ? "buffering" : unavailable ? "audio unavailable here" : playback ? (playback.playing ? "playing" : "paused") : "standing by"}
          </span>
          {media?.representation?.includes("-opus-") && <span className="pill" title="Lower bitrate for this listener only">Opus · 128 kbps</span>}
          {media?.waiting && <span role="status" className="pill buffering">Waiting for an audio source</span>}
          {media?.shortfall_kib_s > 0 && <span className="pill buffering">{deliveryLabel(media)}</span>}
          {bufferLabel && <span className="pill buffering">{bufferLabel}</span>}
          {!bufferLabel && cacheLabel && <span className="pill buffering">{cacheLabel}</span>}
          {!preparing && !unavailable && <span>{playback ? `leader ${leaderName}` : "no track selected"}</span>}
        </div>
      </div>

      <div className="player-scrub-area">
        <SeekBar
          playback={playback}
          progress={progress}
          cacheRange={cacheRange}
          onSeekRequest={onSeekRequest}
        />
        <div className="time-row">
          <span>{formatMs(playback?.position_ms)}</span>
          <span>{formatMs(cache?.duration_ms ?? playback?.duration_ms)}</span>
        </div>
      </div>

      <div className="transport-buttons">
        <IconButton
          label={playPauseLabel}
          disabled={!playback}
          onClick={() => onCommand(playPauseCommand)}
        >
          {playback?.playing ? (
            <Pause size={20} aria-hidden="true" />
          ) : (
            <Play size={20} aria-hidden="true" />
          )}
        </IconButton>
        <IconButton label="Skip" danger disabled={!playback} onClick={() => onCommand("skip")}>
          <SkipForward size={20} aria-hidden="true" />
        </IconButton>
        <label className="volume-control" title="Local volume">
          <Volume2 size={17} aria-hidden="true" />
          <input
            type="range"
            min="0"
            max="100"
            step="1"
            value={volume}
            aria-label="Local volume"
            onChange={(event) => onVolumeChange(event.target.value)}
          />
          <span>{volume}%</span>
        </label>
      </div>
    </section>
  );
}

function SeekBar({ playback, progress, cacheRange, onSeekRequest }) {
  const [draftPercent, setDraftPercent] = useState(null);
  const canSeek = Boolean(playback?.duration_ms);
  const displayedProgress = draftPercent ?? progress;

  function seekFromEvent(event) {
    const rect = event.currentTarget.getBoundingClientRect();
    const ratio = Math.min(1, Math.max(0, (event.clientX - rect.left) / Math.max(rect.width, 1)));
    const positionMs = Math.round((playback?.duration_ms ?? 0) * ratio);
    return { ratio, positionMs };
  }

  function updateDraft(event) {
    if (!canSeek) return;
    const { ratio } = seekFromEvent(event);
    setDraftPercent(ratio * 100);
  }

  function requestSeek(event) {
    if (!canSeek) return;
    const { positionMs } = seekFromEvent(event);
    setDraftPercent(null);
    onSeekRequest({
      title: playback.title,
      fromMs: playback.position_ms,
      positionMs,
    });
  }

  function requestKeyboardSeek(event) {
    if (!canSeek || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const step = 10_000;
    const current = playback.position_ms ?? 0;
    const duration = playback.duration_ms ?? 0;
    const positionMs = event.key === "Home"
      ? 0
      : event.key === "End"
        ? duration
        : Math.min(duration, Math.max(0, current + (event.key === "ArrowRight" ? step : -step)));
    onSeekRequest({
      title: playback.title,
      fromMs: current,
      positionMs,
    });
  }

  return (
    <div
      className={`scrubber${canSeek ? "" : " disabled"}`}
      role="slider"
      tabIndex={canSeek ? 0 : -1}
      aria-label="Seek playback"
      aria-valuemin="0"
      aria-valuemax={Math.round((playback?.duration_ms ?? 0) / 1000)}
      aria-valuenow={Math.round((playback?.position_ms ?? 0) / 1000)}
      onKeyDown={requestKeyboardSeek}
      onPointerDown={(event) => {
        if (!canSeek) return;
        event.currentTarget.setPointerCapture(event.pointerId);
        updateDraft(event);
      }}
      onPointerMove={(event) => {
        if (event.currentTarget.hasPointerCapture(event.pointerId)) {
          updateDraft(event);
        }
      }}
      onPointerUp={(event) => {
        if (event.currentTarget.hasPointerCapture(event.pointerId)) {
          event.currentTarget.releasePointerCapture(event.pointerId);
          requestSeek(event);
        }
      }}
      onPointerCancel={() => setDraftPercent(null)}
    >
      {cacheRange && (
        <span
          className="scrubber-cache"
          style={{ left: `${cacheRange.start}%`, width: `${cacheRange.width}%` }}
        ></span>
      )}
      <span className="scrubber-fill" style={{ width: `${displayedProgress}%` }}></span>
      <span className="scrubber-thumb" style={{ left: `${displayedProgress}%` }}></span>
    </div>
  );
}

function QueueDrawer({ open, room, items, localPeerId, callCommand, onClose, onRequestMove, displayName }) {
  const [input, setInput] = useState("");
  const [busy, setBusy] = useState(false);
  const [picker, setPicker] = useState(null);
  const [error, setError] = useState("");
  const pending = useRef(false);
  const edited = useRef(false);
  const drawerRef = useRef(null);
  const inputRef = useRef(null);

  useEffect(() => {
    if (!open) return;
    const opener = document.activeElement;
    drawerRef.current.querySelector(".drawer-head button")?.focus();
    let cancelled = false;
    if (!edited.current && !pending.current) {
      readQueueClipboard(invoke).then(text => {
        if (cancelled || edited.current || pending.current) return;
        const song = clipboardSong(text);
        if (song) setInput(song);
      });
    }
    return () => {
      cancelled = true;
      if (opener?.isConnected) opener.focus();
    };
  }, [open]);

  async function enqueue(value) {
    const song = value.trim();
    if (!song || pending.current) return;
    pending.current = true;
    edited.current = true;
    setPicker(null);
    setInput(song);
    setError("");
    setBusy(true);
    try {
      const result = await invoke("enqueue_online", { input: song, room: room.active });
      if (result.kind === "choose_part") {
        setPicker(result);
        return;
      }
      if (result.kind !== "queued") throw new Error("Could not add the song.");
      setInput("");
      edited.current = false;
    } catch (reason) {
      setError(formatError(reason));
    } finally {
      pending.current = false;
      setBusy(false);
      requestAnimationFrame(() => inputRef.current?.focus());
    }
  }

  return (
    <>
      {open && <button className="drawer-scrim" type="button" aria-label="Close queue" onClick={onClose}></button>}
      <aside
        ref={drawerRef}
        className={`queue-drawer${open ? " open" : ""}`}
        aria-hidden={!open}
        inert={!open}
        aria-label="Music queue"
        onKeyDown={event => {
          if (event.key === "Escape") { event.preventDefault(); onClose(); }
          if (event.key !== "Tab") return;
          const controls = [...event.currentTarget.querySelectorAll("button:not(:disabled), input:not(:disabled), [tabindex='0']")]
            .filter(control => !control.closest("[inert]"));
          const first = controls[0], last = controls[controls.length - 1];
          if (event.shiftKey && event.target === first) { event.preventDefault(); last.focus(); }
          if (!event.shiftKey && event.target === last) { event.preventDefault(); first.focus(); }
        }}
      >
        <div className="drawer-head">
          <div className="drawer-title"><ListMusic size={23} aria-hidden="true" /><h2>Queue</h2></div>
          <IconButton label="Close queue" onClick={onClose}>
            <X size={19} aria-hidden="true" />
          </IconButton>
        </div>

        <form className="queue-add-form" onSubmit={event => { event.preventDefault(); enqueue(input); }}>
          <div className="queue-source-row">
            <label htmlFor="queue-song">Bilibili or NetEase Music</label>
            <button className="local-audio-button" type="button" disabled={busy}
              onClick={() => callCommand("enqueue_local_audio", { room: room.active, id: crypto.randomUUID() })}>
              <FileAudio size={15} aria-hidden="true" /> Add local audio
            </button>
          </div>
          <div className="queue-add-row" aria-busy={busy}>
            <div className="queue-input">
              <input id="queue-song" ref={inputRef} type="text" autoComplete="off" spellCheck={false}
                value={input} disabled={busy} placeholder="Paste a link, BV ID or song ID"
                aria-invalid={!!error} aria-describedby={error ? "queue-error" : undefined}
                onPaste={event => {
                  const song = clipboardSong(event.clipboardData.getData("text/plain"));
                  if (!song) return;
                  event.preventDefault();
                  edited.current = true;
                  setInput(song);
                  setError("");
                }}
                onChange={event => {
                  edited.current = true;
                  setInput(event.target.value);
                  setError("");
                }} />
              {busy && <span className="queue-resolving" role="status">
                <span className="queue-waves" aria-hidden="true"><i /><i /><i /><i /><i /></span>
                {room.queueLookupAssistance ? "Asking the room…" : "Resolving song…"}
              </span>}
            </div>
            <button className="btn primary" type="submit" disabled={busy || !input.trim()}>
              <Plus size={15} aria-hidden="true" /> Add
            </button>
          </div>
          {error && <p className="queue-error" id="queue-error" role="alert">{error}</p>}
          {Object.keys(room.audioImports).length > 0 && <div className="audio-imports" inert={busy}>
            {Object.values(room.audioImports).map(item => <div className="audio-import" key={item.id}>
              <span title={item.title}>{item.title}</span>
              <span>{item.percent}%</span>
              <IconButton label={`Cancel import of ${item.title}`} onClick={() => callCommand("cancel_audio_import", { id: item.id })}><X size={14} /></IconButton>
              <progress aria-label={`Importing ${item.title}`} max="100" value={item.percent} />
            </div>)}
          </div>}
        </form>

        <div className="queue-section-head"><h3>Up next</h3><span>{items.length} {items.length === 1 ? "track" : "tracks"}</span></div>
        <QueueList
          disabled={busy}
          items={items}
          localPeerId={localPeerId}
          onRemove={(item) => callCommand("remove_queue_item", { index: item.queueIndex, itemId: item.item_id })}
          onRequestMove={onRequestMove}
          displayName={displayName}
        />
      </aside>
      {open && picker && <PartPicker video={picker}
        onPick={number => enqueue(partInput(picker.bvid, number))}
        onCancel={() => { setPicker(null); inputRef.current?.focus(); }} />}
    </>
  );
}

function PartPicker({ video, onPick, onCancel }) {
  const dialog = useRef(null);
  const [query, setQuery] = useState("");
  const parts = filterParts(video.parts, query);
  useEffect(() => {
    const element = dialog.current;
    element.showModal();
    return () => element.close();
  }, []);
  return (
    <dialog ref={dialog} className="part-picker" aria-labelledby="part-title"
      onCancel={event => { event.preventDefault(); onCancel(); }}>
      <header>
        <div>
          <p className="overline">Bilibili · {video.parts.length} parts</p>
          <h2 id="part-title">Choose a part to add</h2>
        </div>
        <IconButton label="Cancel part selection" onClick={onCancel}><X size={19} /></IconButton>
      </header>
      <p className="part-video-title">{video.title}</p>
      {video.parts.length > 8 && <input type="search" placeholder="Find a part by title or number"
        aria-label="Find a part" value={query} onChange={event => setQuery(event.target.value)} />}
      <div className="part-options">
        {parts.map(part => (
          <button type="button" key={part.number} onClick={() => onPick(part.number)}>
            <span>P{part.number}</span>
            <strong>{part.title || `Part ${part.number}`}</strong>
            <time>{formatMs(part.duration_ms)}</time>
            <Plus size={16} aria-hidden="true" />
          </button>
        ))}
        {!parts.length && <p role="status">No matching parts.</p>}
      </div>
    </dialog>
  );
}

function trackSourceLabel(track) {
  if (track.local_audio) return `Local ${track.local_audio.info.format.toUpperCase()}`;
  if (track.source_kind === "netease") return `NetEase Music · ${track.track_id.slice("netease:".length)}`;
  return `${track.bvid} P${track.part || 1}`;
}

function QueueList({ items, localPeerId, onRemove, onRequestMove, displayName, disabled }) {
  const [dragIndex, setDragIndex] = useState(null);
  const [overIndex, setOverIndex] = useState(null);

  if (items.length === 0) {
    return <div className="empty-state queue-empty"><ListMusic size={22} />Queue is empty</div>;
  }

  function clearDrag() {
    setDragIndex(null);
    setOverIndex(null);
  }

  function indexFromPointer(event) {
    const element = document.elementFromPoint(event.clientX, event.clientY);
    const card = element?.closest?.("[data-queue-index]");
    const index = Number(card?.dataset.queueIndex);
    return Number.isInteger(index) ? index : null;
  }

  function requestMove(fromIndex, toIndex) {
    if (
      disabled ||
      fromIndex === null
      || toIndex === null
      || fromIndex === toIndex
      || toIndex < 0
      || toIndex >= items.length
    ) {
      return;
    }
    const item = items[fromIndex];
    if (!item) {
      return;
    }
    onRequestMove({
      from: item.queueIndex,
      to: items[toIndex].queueIndex,
      itemId: item.item_id,
      targetId: items[toIndex].item_id,
      title: item.track.title,
      meta: trackSourceLabel(item.track),
    });
  }

  return (
    <div className="queue-list" inert={disabled}>
      {items.map((item, index) => (
        <article
          className={`queue-card${dragIndex === index ? " dragging" : ""}${overIndex === index && dragIndex !== index ? " drag-over" : ""}`}
          key={item.item_id}
          data-queue-index={index}
        >
          <button
            className="queue-drag-handle"
            type="button"
            title={`Drag ${item.track.title}`}
            aria-label={`Move ${item.track.title}`}
            onPointerDown={(event) => {
              event.preventDefault();
              event.currentTarget.setPointerCapture(event.pointerId);
              setDragIndex(index);
              setOverIndex(index);
            }}
            onPointerMove={(event) => {
              if (dragIndex === null) return;
              const nextIndex = indexFromPointer(event);
              if (nextIndex !== null) {
                setOverIndex(nextIndex);
              }
            }}
            onPointerUp={(event) => {
              if (event.currentTarget.hasPointerCapture(event.pointerId)) {
                event.currentTarget.releasePointerCapture(event.pointerId);
              }
              requestMove(dragIndex ?? index, overIndex ?? index);
              clearDrag();
            }}
            onPointerCancel={clearDrag}
            onKeyDown={(event) => {
              if (!["ArrowUp", "ArrowDown"].includes(event.key)) return;
              event.preventDefault();
              requestMove(index, index + (event.key === "ArrowDown" ? 1 : -1));
            }}
          >
            <GripVertical size={17} aria-hidden="true" />
          </button>
          <div className="queue-index">{index + 1}</div>
          <div className="queue-track">
            <RollingTitle as="strong">{item.track.title}</RollingTitle>
            <span>
              {trackSourceLabel(item.track)} · {formatMs(item.track.duration_ms)}
            </span>
            <small>by {displayName(item.requested_by, item.requested_by_name)}</small>
          </div>
          <div className="queue-move-actions">
            <IconButton
              label={`Move ${item.track.title} up`}
              disabled={index === 0}
              onClick={() => requestMove(index, index - 1)}
            >
              <ArrowUp size={16} aria-hidden="true" />
            </IconButton>
            <IconButton
              label={`Move ${item.track.title} down`}
              disabled={index === items.length - 1}
              onClick={() => requestMove(index, index + 1)}
            >
              <ArrowDown size={16} aria-hidden="true" />
            </IconButton>
          </div>
          <IconButton label={`${item.requested_by === localPeerId ? "Remove" : "Vote to remove"} ${item.track.title}`} danger onClick={() => onRemove(item)}>
            {item.requested_by === localPeerId ? <Trash2 size={17} aria-hidden="true" /> : <Vote size={17} aria-hidden="true" />}
          </IconButton>
        </article>
      ))}
    </div>
  );
}

function ConfirmMoveModal({ move, onCancel, onConfirm }) {
  const [busy, setBusy] = useState(false);

  async function confirm() {
    setBusy(true);
    await onConfirm();
    setBusy(false);
  }

  return (
    <div className="modal-scrim" role="dialog" aria-modal="true" aria-label="Confirm queue move">
      <section className="modal-card">
        <div className="panel-head">
          <p className="overline">Confirm</p>
          <h2>Request Move Vote</h2>
        </div>
        <p>
          Move <strong>{move.title}</strong> from #{move.from} to #{move.to}.
          This asks the backend to start a room vote.
        </p>
        <p className="modal-meta">{move.meta}</p>
        <div className="modal-actions">
          <button className="btn subtle" type="button" onClick={onCancel} disabled={busy}>Cancel</button>
          <button className="btn primary" type="button" onClick={confirm} disabled={busy}>
            <Shuffle size={17} aria-hidden="true" />
            Confirm
          </button>
        </div>
      </section>
    </div>
  );
}

function ConfirmSeekModal({ seek, onCancel, onConfirm }) {
  const [busy, setBusy] = useState(false);

  async function confirm() {
    setBusy(true);
    await onConfirm();
    setBusy(false);
  }

  return (
    <div className="modal-scrim" role="dialog" aria-modal="true" aria-label="Confirm seek">
      <section className="modal-card">
        <div className="panel-head">
          <p className="overline">Confirm</p>
          <h2>Seek Playback</h2>
        </div>
        <p>
          Seek <strong>{seek.title}</strong> from {formatMs(seek.fromMs)}
          to {formatMs(seek.positionMs)}.
        </p>
        <p className="modal-meta">The backend may request a room vote if this peer cannot control the track.</p>
        <div className="modal-actions">
          <button className="btn subtle" type="button" onClick={onCancel} disabled={busy}>Cancel</button>
          <button className="btn primary" type="button" onClick={confirm} disabled={busy}>
            <Shuffle size={17} aria-hidden="true" />
            Confirm
          </button>
        </div>
      </section>
    </div>
  );
}

function VoteModal({ vote, onVote, onDismiss, displayName }) {
  const [busy, setBusy] = useState(false);
  const eligible = Math.max(vote.eligible_peers ?? vote.threshold ?? 1, 1);
  const approvalWidth = Math.min(100, (vote.approvals / eligible) * 100);
  const rejectionWidth = Math.min(100, (vote.rejections / eligible) * 100);
  const localVote = vote.local_vote;
  const hasVoted = localVote === true || localVote === false;

  async function cast(approve) {
    if (hasVoted) return;
    setBusy(true);
    await onVote(approve);
    setBusy(false);
  }

  return (
    <div className="modal-scrim vote-scrim" role="dialog" aria-modal="true" aria-label="Room vote">
      <section className="modal-card vote-modal">
        <div className="panel-head">
          <p className="overline">Room vote</p>
          <h2>{vote.action_label}</h2>
        </div>
        <div className="vote-summary">
          <span>requested by {displayName(vote.proposer, vote.proposer_name)}</span>
          <strong>{vote.approvals}/{vote.threshold}</strong>
        </div>
        <div className="vote-meter" aria-hidden="true">
          <span className="vote-meter-yes" style={{ width: `${approvalWidth}%` }}></span>
          <span className="vote-meter-no" style={{ width: `${rejectionWidth}%` }}></span>
        </div>
        <div className="vote-counts">
          <span className="vote-count yes">{vote.approvals} yes</span>
          <span className="vote-count no">{vote.rejections} no</span>
          <span className="vote-count pending">{vote.pending ?? 0} pending</span>
        </div>
        {hasVoted && (
          <p className="modal-meta">you voted {localVote ? "yes" : "no"}</p>
        )}
        <div className="modal-actions">
          {hasVoted && (
            <button className="btn subtle" type="button" onClick={onDismiss} disabled={busy}>
              Dismiss
            </button>
          )}
          <button className="btn approve" type="button" onClick={() => cast(true)} disabled={busy || hasVoted}>
            <Check size={17} aria-hidden="true" />
            Yes
          </button>
          <button className="btn reject" type="button" onClick={() => cast(false)} disabled={busy || hasVoted}>
            <Vote size={17} aria-hidden="true" />
            No
          </button>
        </div>
      </section>
    </div>
  );
}

function Field({ label, children }) {
  return (
    <label className="field">
      <span>{label}</span>
      {children}
    </label>
  );
}

function IconButton({ label, danger = false, disabled = false, children, onClick }) {
  return (
    <button
      className={`icon-button${danger ? " danger" : ""}`}
      type="button"
      title={label}
      aria-label={label}
      onClick={onClick}
      disabled={disabled}
    >
      {children}
    </button>
  );
}

function Toast({ toast, setRoom }) {
  function dismiss() {
    setRoom(current => ({ ...current, toasts: current.toasts.filter(item => item.id !== toast.id) }));
  }
  useEffect(() => {
    const timer = setTimeout(dismiss, toast.success ? 3200 : 7500);
    return () => clearTimeout(timer);
  }, [toast]);
  const Icon = toast.success ? Check : CircleAlert;
  return (
    <div className={`toast ${toast.success ? "success" : "error"}`} role={toast.success ? "status" : "alert"}>
      <Icon size={18} aria-hidden="true" />
      <span>{toast.text}</span>
      <button type="button" aria-label="Dismiss notification" onClick={dismiss}><X size={15} /></button>
    </div>
  );
}

// The backend orders chat causally. Only the local dividers use wall-clock time.
function withNotices(messages, notices) {
  if (!notices.length) return messages;
  const timeline = [];
  let next = 0;
  for (const message of messages) {
    while (next < notices.length && notices[next].sent_at < normalizeMicros(message.sent_at)) {
      timeline.push(notices[next++]);
    }
    timeline.push(message);
  }
  return timeline.concat(notices.slice(next));
}

const noticeIcons = { playback: SkipForward, add: ListPlus, remove: ListMinus, skip: SkipForward, join: UserPlus, leave: UserMinus };

function ActivityNotice({ record, displayName, localPeerId }) {
  const Icon = noticeIcons[record.kind];
  const actor = record.actor && (record.actor === localPeerId ? "You" : displayName(record.actor, record.name));
  return (
    <div className={`activity-notice notice-${record.kind}`} role={record.kind === "playback" ? "alert" : "status"}>
      <div>
        <time>{record.time}</time>
        <Icon size={15} aria-hidden="true" />
        <span title={actor ? `${actor} ${record.text}` : record.text}>
          {actor && <><bdi>{actor}</bdi>{" "}</>}{record.text}
        </span>
      </div>
    </div>
  );
}

function MessageList({ messages, notices, displayName, localPeerId }) {
  const viewportRef = useRef(null);
  const stickToBottomRef = useRef(true);
  const [showJump, setShowJump] = useState(false);
  const rendered = useMemo(() => withNotices(messages, notices).map((record) => ({
    ...record,
    time: new Date(normalizeMicros(record.sent_at) / 1000).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
    }),
  })), [messages, notices]);

  function scrollToLatest() {
    const node = viewportRef.current;
    if (!node) return;
    node.scrollTop = node.scrollHeight;
    stickToBottomRef.current = true;
    setShowJump(false);
  }

  function updateScrollIntent() {
    const node = viewportRef.current;
    if (!node) return;
    const distanceToBottom = node.scrollHeight - node.scrollTop - node.clientHeight;
    const nearBottom = distanceToBottom < 36;
    stickToBottomRef.current = nearBottom;
    setShowJump(!nearBottom && rendered.length > 0);
  }

  useEffect(() => {
    if (!stickToBottomRef.current) return;
    const frame = requestAnimationFrame(scrollToLatest);
    return () => cancelAnimationFrame(frame);
  }, [rendered.at(-1)?.id]);

  return (
    <div
      className={`messages${rendered.length === 0 ? " messages-empty" : ""}`}
      ref={viewportRef}
      onScroll={updateScrollIntent}
    >
      <div className="messages-stack">
        {rendered.length === 0 ? (
          <div className="empty-state">no messages</div>
        ) : (
          rendered.map((record) => record.system ? (
            <ActivityNotice key={record.id} record={record} displayName={displayName} localPeerId={localPeerId} />
          ) : (
            <article className="message" key={record.id}>
              <header>
                <strong>{record.author}</strong>
                <time>{record.time}</time>
              </header>
              <p>{record.text}</p>
            </article>
          ))
        )}
      </div>
      {showJump && (
        <button className="scroll-latest" type="button" onClick={scrollToLatest}>
          Latest
        </button>
      )}
    </div>
  );
}

function StatusFeed({ statuses, compact = false, maxLines = 1, onOpenLog }) {
  const className = `status${compact ? " compact-status" : ""}${onOpenLog ? " status-trigger" : ""}`;

  if (statuses.length === 0) {
    if (onOpenLog) {
      return (
        <button className={className} type="button" onClick={onOpenLog} aria-label="Open status log">
          <span className="empty-state">quiet</span>
        </button>
      );
    }

    return <div className={className}><div className="empty-state">quiet</div></div>;
  }

  const children = statuses.slice(-maxLines).map((line, index) => (
    <span className="status-line" key={`${line}-${index}`}>{line}</span>
  ));

  if (onOpenLog) {
    const latestStatus = statuses.at(-1);

    return (
      <button
        className={className}
        type="button"
        title={latestStatus}
        aria-label={`Open status log: ${latestStatus}`}
        onClick={onOpenLog}
      >
        {children}
      </button>
    );
  }

  return <div className={className}>{children}</div>;
}

function applyBackendEvent(current, event) {
  switch (event.type) {
    case "log": return showFeedback(current, event);
    case "topology": return updateMembership(current, event);
    case "audio_import": {
      const audioImports={...current.audioImports};
      if(event.payload.finished) delete audioImports[event.payload.id];
      else if (event.payload.percent === 0 || audioImports[event.payload.id]) audioImports[event.payload.id] = event.payload;
      return {...current,audioImports};
    }
    case "media_metrics":return {...current,mediaMetrics:event.payload};
    case "network_metrics": return {...current, networkMetrics:event.payload};
    case "local_traffic": return {...current, localTraffic:event.payload};
    case "room_directory": {
      const {active, rooms} = event.payload;
      if (active === current.active) return {...current, rooms};
      return {...current, active, rooms, networkMetrics: null, audioImports:{}, mediaMetrics:null, messages: [], ...roomActivity(event.at), toasts: [], peerNames: [], playback: null, unavailablePlayback: null, playbackCache: null, playbackBuffer: null, queue: null, queueLookupAssistance: false, vote: null, peerCount: 0, hadPeers: false, peerDropAlert: false};
    }
    case "peer_count": {
      const peerCount = Math.max(0, Number(event.payload) || 0);
      const previousPeerCount = Math.max(0, Number(current.peerCount) || 0);
      const lostSomePeers = current.hadPeers && peerCount < previousPeerCount;
      const lostAllPeers = lostSomePeers && peerCount === 0;
      const next = {
        ...current,
        peerCount,
        hadPeers: current.hadPeers || peerCount > 0,
        peerDropAlert: lostAllPeers ? true : peerCount > 0 ? false : current.peerDropAlert,
      };
      return next;
    }
    case "local_peer_id":
      return {
        ...current,
        localPeerId: event.payload,
        backendRunning: true,
        backendStarting: false,
      };
    case "history":
      return { ...current, messages: event.payload };
    case "playback":
    case "playback_unavailable":
    case "playback_cache":
    case "playback_buffer":
      return updatePlayback(current, event);
    case "queue_lookup_assistance":
      return { ...current, queueLookupAssistance: event.payload };
    case "queue":
      return updateQueue(current, event);
    case "vote":
      return { ...current, vote: event.payload };
    case "peers":
      return { ...current, peers: event.payload ?? [] };
    case "peer_names":
      return updateNames(current, event.payload ?? []);
    default:
      return current;
  }
}

function appendStatus(room, status) {
  return { ...room, statuses: room.statuses.concat(String(status)).slice(-2) };
}

function setConfigValue(setConfig, key, value) {
  setConfig((current) => ({ ...current, [key]: value }));
}

function lines(value) {
  return value
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);
}

function formatMs(value) {
  const seconds = Math.floor((value || 0) / 1000);
  return `${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

function formatBufferKind(value) {
  if (value === "seek") return "seek";
  if (value === "resume") return "resume";
  return "start";
}

function formatCacheStatus(value) {
  if (value === "failed") return "cache failed";
  if (value === "buffering") return "buffering";
  return "preparing";
}

function normalizeMicros(value) {
  const abs = Math.abs(value || 0);
  if (abs < 10_000_000_000) return value * 1_000_000;
  if (abs < 10_000_000_000_000) return value * 1_000;
  return value;
}

function buildPeerNames(messages, localPeerId, localName, claims = []) {
  const names = new Map();
  if (localPeerId && localName) {
    names.set(localPeerId, localName);
  }
  for (const record of messages) {
    if (record.peer_id && record.author) {
      names.set(record.peer_id, record.author);
    }
  }
  for (const claim of claims || []) {
    if (claim.peer_id && claim.name) {
      names.set(claim.peer_id, claim.name);
    }
  }
  return names;
}

function peerDisplayName(peerId, peerNames, explicitName) {
  if (explicitName) return explicitName;
  const text = String(peerId || "");
  if (!text) return "unknown";
  return peerNames.get(text) ?? shortPeer(text);
}

function shortPeer(value) {
  const text = String(value || "");
  if (!text) return "no leader";
  return text.length > 16 ? `${text.slice(0, 9)}...${text.slice(-4)}` : text;
}

function formatError(error) {
  if (typeof error === "string") return error;
  if (error && typeof error.message === "string") return error.message;
  return JSON.stringify(error);
}

function previewListen(event, handler) {
  const handlers = previewListeners.get(event) ?? [];
  handlers.push(handler);
  previewListeners.set(event, handlers);
  return Promise.resolve(() => {
    previewListeners.set(event, handlers.filter((item) => item !== handler));
  });
}

const previewRecords = [];
let previewQueueState;

function previewQueueEdit(items) {
  previewQueueState = { ...previewQueueState, items,
    version: previewQueueState.version + 1, updated_at_micros: Date.now() * 1000 };
  emitPreview("backend-event", { type: "queue", payload: previewQueueState });
}

function previewLog(code, message, diagnostic = false) {
  const record = { sequence: previewRecords.length + 1, launch_id: "preview", at: new Date().toISOString(),
    category: code.split(".")[0], level: "info", code, message, diagnostic };
  previewRecords.push(record);
  if (code === "queue.added" || code === "playback.skipped") emitPreview("backend-event", { type: "log", payload: record });
  emitPreview("desktop-log", record);
}

let previewVoice = { room: null, mode: "off", level: 0, speakers: [] };
async function previewInvoke(command, args = {}) {
  await new Promise((resolve) => window.setTimeout(resolve, 140));

  switch (command) {
    case "launch_logs":
      if (!previewRecords.length) previewLog("system.started","Light-ear started.");
      return [...previewRecords];
    case "start_backend":
      previewLog("network.started","Peer discovery started.");
      previewLog("network.listening","A network listener is ready.", true);
      emitPreview("backend-event", { type: "local_peer_id", payload: "12D3KooW-local-preview" });
      emitPreview("backend-event", { type: "topology", payload: previewTopology(null) });
      emitPreview("backend-event", { type: "peers", payload: previewPeers() });
      emitPreview("backend-event", { type: "local_traffic", payload: previewTraffic() });
      emitPreview("backend-event", { type: "room_directory", payload: {active: null, rooms: {"light-ear.chat.v1": 3}} });
      return;
    case "leave_room":
      previewVoice = { ...previewVoice, room: null, speakers: [] };
      emitPreview("backend-event", { type: "topology", payload: previewTopology(null) });
      emitPreview("backend-event", {type:"room_directory",payload:{active:null,rooms:{"light-ear.chat.v1":3}}});
      return;
    case "join_room":
      previewVoice = { ...previewVoice, room: args.topic, speakers: previewPeerNames().map(({ peer_id }) => ({
        peer: peer_id, volume: 100, muted: false, talking: false, ready: true,
      })) };
      emitPreview("backend-event", { type: "topology", payload: previewTopology(args.topic) });
      emitPreview("backend-event", {type:"room_directory",payload:{active:args.topic,rooms:{[args.topic]:4}}});
      emitPreview("backend-event", { type: "peer_count", payload: 3 });
      previewLog("network.room_joined", `Joined room “${args.topic}”.`);
      emitPreview("backend-event", { type: "history", payload: previewMessages() });
      emitPreview("backend-event", { type: "playback", payload: previewPlayback() });
      previewQueueState = previewQueue();
      emitPreview("backend-event", { type: "queue", payload: previewQueueState });
      emitPreview("backend-event", { type: "peers", payload: previewPeers() });
      emitPreview("backend-event", { type: "peer_names", payload: previewPeerNames() });
      return;
    case "send_chat":
      emitPreview("backend-event", {
        type: "history",
        payload: previewMessages().concat({
          id: `preview-${Date.now()}`,
          author: "you",
          text: args.text,
          sent_at: Date.now() * 1000,
        }),
      });
      return;
    case "enqueue_online": {
      const roomQueue = previewQueueState;
      await new Promise(resolve => window.setTimeout(resolve, 650));
      if (roomQueue !== previewQueueState) throw new Error("The queue changed. Try again.");
      const input = clipboardSong(args.input) || args.input.trim();
      const bvid = input.match(/\bBV[0-9a-z]{10}\b/i)?.[0];
      if (/^(?:https?:\/\/)?(?:b23\.tv|bili2233\.cn|163cn\.tv)\//i.test(input)) {
        throw new Error("Open the desktop app to follow a short link.");
      }
      const song = /^\d+$/.test(input) || /music\.163\.com\/.*song/.test(input) ? input : null;
      if (!bvid && !song) throw new Error("Enter a Bilibili or NetEase song link or ID.");
      const part = input.match(/[?&]p=([^&#]*)/i)?.[1];
      if (bvid && part === undefined) {
        return { kind: "choose_part", bvid, title: "Bilibili preview",
          parts: ["Opening", "Live session", "Encore"].map((title, index) =>
            ({ number: index + 1, title, duration_ms: 188000 })) };
      }
      if (bvid && !/^[1-9]\d*$/.test(part)) throw new Error("Invalid part number.");
      const item = previewSong({ bvid, part: Number(part), song }, crypto.randomUUID());
      previewQueueEdit([...previewQueueState.items, item]);
      previewLog("queue.added", "Added the selected song to the queue.");
      return { kind: "queued" };
    }
    case "show_queue":
      emitPreview("backend-event", { type: "queue", payload: previewQueueState });
      return;
    case "move_queue_item":
      emitPreview("backend-event", {
        type: "vote",
        payload: {
          vote_id: `preview-vote-${Date.now()}`,
          proposer: "12D3KooW-local-preview",
          action_label: `move queue item #${args.from} to #${args.to}`,
          approvals: 1,
          rejections: 0,
          threshold: 2,
          eligible_peers: 3,
          pending: 2,
          local_vote: true,
        },
      });
      previewLog("playback.control", "move vote requested");
      return;
    case "vote":
      emitPreview("backend-event", { type: "vote", payload: null });
      previewLog("playback.control", `${args.approve ? "yes" : "no"} vote sent`);
      return;
    case "seek":
      emitPreview("backend-event", {
        type: "playback",
        payload: {
          ...previewPlayback(),
          position_ms: Math.max(0, Math.round(args.seconds || 0) * 1000),
        },
      });
      previewLog("playback.control", `seek accepted ${args.seconds || 0}s`);
      return;
    case "pause":
      emitPreview("backend-event", {
        type: "playback",
        payload: {
          ...previewPlayback(),
          playing: false,
        },
      });
      previewLog("playback.control", "pause accepted");
      return;
    case "resume":
      emitPreview("backend-event", {
        type: "playback",
        payload: {
          ...previewPlayback(),
          playing: true,
        },
      });
      previewLog("playback.control", "resume accepted");
      return;
    case "remove_queue_item":
      previewQueueEdit(previewQueueState.items.filter(item => item.item_id !== args.itemId));
      return;
    case "skip":
      previewLog("playback.skipped", `The room skipped “${previewPlayback().title}”.`);
      return;
    case "set_volume":
      return;
    case "list_output_devices":
      return [{ id: "preview-speakers", name: "Speakers", is_default: true },
        { id: "preview-headphones", name: "Headphones", is_default: false }];
    case "list_input_devices":
      return [{ id: "preview-mic", name: "Microphone", is_default: true }];
    case "voice_control":
      if (["test", "activate"].includes(args.action?.type)) throw new Error("Open the desktop app to use your microphone.");
      if (args.action?.type === "speaker") {
        const { peer, muted, volume } = args.action;
        previewVoice = { ...previewVoice, speakers: previewVoice.speakers.map(p =>
          p.peer === peer ? { ...p, muted, volume } : p) };
      }
      return previewVoice;
    case "voice_status":
      return previewVoice;
    case "test_output_device":
      throw new Error("Open the desktop app to test a playback device.");
    case "export_status_logs":
      return `preview-downloads/${args.filename || "light-ear-log.jsonl"}`;
    case "check_for_update":
      return null;
    case "install_update":
      return;
    default:
      return;
  }
}

function emitPreview(event, payload) {
  for (const handler of previewListeners.get(event) ?? []) {
    handler({ payload });
  }
}

function previewMessages() {
  const now = Date.now() * 1000;
  return [
    {
      id: "preview-1",
      peer_id: "12D3KooW-alice",
      author: "alice",
      text: "Found a clean live version. Queue it after this one?",
      sent_at: now - 240_000_000,
    },
    {
      id: "preview-2",
      peer_id: "12D3KooW-bob",
      author: "bob",
      text: "Yes. The drift correction feels steady now.",
      sent_at: now - 90_000_000,
    },
  ];
}

function previewPeerNames() {
  return [
    { peer_id: "12D3KooW-alice", name: "alice" },
    { peer_id: "12D3KooW-bob", name: "bob" },
    { peer_id: "12D3KooW-east", name: "east" },
  ];
}

function previewPlayback() {
  return {
    session_id: "preview",
    track_id: "bilibili:BV196Ex61ES1:1:123",
    source_url: "https://www.bilibili.com/video/BV196Ex61ES1/?p=1",
    title: "Bilibili session warmup",
    playing: true,
    position_ms: 83_000,
    duration_ms: 244_000,
    leader_peer_id: "12D3KooW-leader-preview",
    leader_name: "alice",
  };
}

function previewTopology(room) {
  const local = "12D3KooW-local-preview", alice = "12D3KooW-alice", bob = "12D3KooW-bob", east = "12D3KooW-east";
  const topic = room ?? "light-ear.chat.v1";
  return {
    rooms_by_peer: { [local]: room, [alice]: topic, [bob]: topic, [east]: topic },
    links: [
      { source: local, target: alice, direct: true, lanes: 1, rtt_ms: 12 },
      { source: local, target: bob, direct: false, lanes: 2, rtt_ms: 78 },
      { source: alice, target: east, direct: true, lanes: 1, rtt_ms: 21 },
      { source: bob, target: east, direct: true, lanes: 2, rtt_ms: 14 },
    ],
  };
}

function previewTraffic() {
  const relay = "12D3KooW-rendezvous";
  return {
    relays: [
      {peer: relay, reference: "0123456789ab", endpoint: "/dns/relay.example/tcp/4001",
        circuits: 1, status: "Active", rtt_ms: 42, rates: {rx: 209000, tx: 8800, audio_rx: 192000, audio_tx: 0}},
      {peer: relay + "-2", reference: "456789abcdef", endpoint: "/dns/relay2.example/tcp/4001",
        circuits: 0, status: "Standby", rtt_ms: 39, rates: {rx: 480, tx: 260, audio_rx: 0, audio_tx: 0}},
      {peer: relay + "-3", reference: "89abcdef0123", endpoint: "/dns/relay3.example/tcp/4001",
        circuits: 0, status: "Standby", rtt_ms: 51, rates: {rx: 150, tx: 95, audio_rx: 0, audio_tx: 0}},
    ],
    peers: [
      {peer: "12D3KooW-bob", relay, rates: {rx: 199000, tx: 4800, audio_rx: 192000, audio_tx: 0}},
      {peer: "12D3KooW-alice", relay: null, rates: {rx: 970, tx: 201230, audio_rx: 0, audio_tx: 192000}},
    ],
  };
}

function previewPeers() {
  return [
    {
      peer_id: "12D3KooW-alice",
      kind: "room",
      route: "direct",
      direct_connections: 1,
      relayed_connections: 0,
      direct_address_count: 2,
      chat_subscribed: true,
      direct_promotion_attempts: 1,
      direct_promotion_failures: 0,
      direct_promotion_in_flight: false,
      direct_promotion_suspended: false,
    },
    {
      peer_id: "12D3KooW-bob",
      kind: "room",
      route: "relay",
      direct_connections: 0,
      relayed_connections: 1,
      direct_address_count: 1,
      chat_subscribed: true,
      direct_promotion_attempts: 4,
      direct_promotion_failures: 3,
      direct_promotion_in_flight: false,
      direct_promotion_suspended: false,
    },
    ...previewTraffic().relays.map(({ peer }) => ({
      peer_id: peer,
      kind: "rendezvous",
      route: "direct",
      direct_connections: 1,
      relayed_connections: 0,
      direct_address_count: 0,
      chat_subscribed: false,
      direct_promotion_attempts: 0,
      direct_promotion_failures: 0,
      direct_promotion_in_flight: false,
      direct_promotion_suspended: false,
    })),
  ];
}

function previewSong(extra, itemId) {
  const now = Date.now() * 1000;
  const extraBvid = extra.bvid || "BV1preview";
  const added = previewQueueItem(itemId, extra.bvid ? `Queued ${extraBvid}` : "Late train ambient", extraBvid, extra.part || 1, 188_000, "12D3KooW-local-preview", now);
  if (extra.song) {
    const songId = extra.song.match(/(?:^|[?&]id=|\/song\/)(\d+)/)?.[1] || "420664";
    Object.assign(added.track, { title: `Queued NetEase song ${songId}`, source_kind: "netease", track_id: `netease:${songId}`, bvid: "", part: 0 });
  }
  return added;
}

function previewQueue() {
  const now = Date.now() * 1000;
  return {
    version: 4,
    updated_at_micros: now,
    updated_by: "12D3KooW-local-preview",
    items: [
      previewQueueItem("preview-q-1", "Night market sync test", "BV1A4411N7", 1, 214_000, "12D3KooW-alice", now - 420_000_000),
      previewQueueItem("preview-q-2", "Live house encore", "BV1xK4y1C7", 2, 268_000, "12D3KooW-bob", now - 260_000_000),
      previewSong({}, "preview-q-3"),
    ],
  };
}

function previewQueueItem(itemId, title, bvid, part, durationMs, requestedBy, addedAt) {
  return {
    item_id: itemId,
    requested_by: requestedBy,
    added_at_micros: addedAt,
    track: {
      track_id: `${bvid}:${part}`,
      title,
      source_kind: "bilibili",
      bvid,
      part,
      duration_ms: durationMs,
      audio_url: "",
      referer: "",
    },
  };
}

createRoot(document.getElementById("root")).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
