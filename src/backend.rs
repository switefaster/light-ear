#[path = "observed_gossip.rs"]
mod observed_gossip;
use observed_gossip::Observed;
#[path = "overlay.rs"]
mod overlay;
#[path = "queue_assist.rs"]
mod queue_assist;
#[path = "queue_lookup.rs"]
mod queue_lookup;
use crate::core::format_duration_ms as display_position;
use crate::diagnostics::{Event, Level, safe_label, track_label};
use crate::directory;
use overlay::Network;
use queue_lookup::{OnlineLookup, PendingTrack};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    io,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use chrono::Local;
use futures::{FutureExt, StreamExt};
use libp2p::{
    Multiaddr, PeerId, dcutr, gossipsub, identify, mdns, noise, ping, relay, rendezvous,
    swarm::{
        NetworkBehaviour, SwarmEvent,
        behaviour::toggle::Toggle,
        dial_opts::{DialOpts, PeerCondition},
    },
    tcp, yamux,
};
use tokio::{
    sync::mpsc,
    time::{self, Instant, MissedTickBehavior},
};

use crate::{
    bilibili,
    buffer_state::{
        BufferCoordinator, BufferOperation, BufferPeerStatus, BufferQuorum, BufferStatusOutcome,
    },
    connection_state::{
        ConnectionEffect, ConnectionState, DIRECT_PROMOTION_RETRY_INTERVAL,
        GOSSIP_WARMUP_CHECK_INTERVAL, RelayCloseReason, circuit_relay_endpoint, is_relay_address,
        normalize_peer_address, peer_id_from_multiaddr, prioritize_multiaddrs,
    },
    core::{
        ChatRecord, FrontendEvent as UiEvent, MAX_MESSAGES, NetworkCommand, PeerNameClaim,
        PeerNameView, PlaybackBufferOperationKind, PlaybackBufferStatusKind, PlaybackCacheStatus,
        PlaybackCacheView, PlaybackState, PlaybackTrack, PlaybackView, QueueItem, QueueState,
        VoteAction, VoteProposal, WireMessage, normalize_timestamp_micros,
    },
    media_cache,
    music_state::{
        MusicState, PlaybackReadyOutcome, VoteCastOutcome, VoteResolution, can_control_playback,
        can_play_at_position, describe_vote_action, duration_micros, is_queue_state_newer,
        majority_threshold, normalize_remote_playback_state, playback_position_ms,
        playback_should_be_audible, queue_item_at, should_apply_playback_state,
    },
    netease,
    playback_health::{PlaybackHealth, PlaybackHealthDecision},
    player,
};

const HISTORY_SYNC_INTERVAL: Duration = Duration::from_secs(10);
const HISTORY_SYNC_BURST_TICK: Duration = Duration::from_millis(200);
const SYNC_IMMEDIATE_MIN_INTERVAL: Duration = Duration::from_secs(1);
const MUSIC_SNAPSHOT_MIN_INTERVAL: Duration = Duration::from_secs(1);
const HISTORY_REQUEST_COOLDOWN: Duration = Duration::from_secs(5);
const QUEUE_REQUEST_COOLDOWN: Duration = Duration::from_secs(5);
const MUSIC_LOCAL_INTERVAL: Duration = Duration::from_millis(100);
const MUSIC_STATE_INTERVAL: Duration = Duration::from_secs(1);
const MUSIC_DRIFT_SEEK_THRESHOLD_MS: u64 = 700;
const MUSIC_START_DELAY: Duration = Duration::from_millis(1500);
const BUFFER_OPERATION_TIMEOUT: Duration = Duration::from_secs(90);
const BUFFER_COMMIT_GRACE: Duration = Duration::from_secs(10);
const BUFFER_PREPARE_REPUBLISH_INTERVAL: Duration = Duration::from_secs(2);
const BUFFER_READY_WINDOW_MS: u64 = media_cache::READY_WINDOW_MS;
const AUDIO_OUTPUT_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const VOTE_TIMEOUT: Duration = Duration::from_secs(20);
const RENDEZVOUS_DISCOVER_INTERVAL: Duration = Duration::from_secs(30);
const RENDEZVOUS_REGISTER_INTERVAL: Duration = Duration::from_secs(60 * 60);
const RENDEZVOUS_TTL_SECONDS: u64 = 60 * 60 * 2;
const RENDEZVOUS_UNREGISTER_GRACE: Duration = Duration::from_millis(500);
const ZERO_PEER_RECOVERY_TICK: Duration = Duration::from_secs(1);
const ZERO_PEER_RECOVERY_DISCOVER_DELAYS: [Duration; 5] = [
    Duration::from_secs(0),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(20),
    Duration::from_secs(30),
];
const SWARM_IDLE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(60 * 60);
static NONCE_SEQ: AtomicU64 = AtomicU64::new(0);

pub struct BackendConfig {
    pub name: String,
    pub topic: String,
    pub listen: Vec<Multiaddr>,
    pub peer: Vec<Multiaddr>,
    pub relay: Vec<Multiaddr>,
    pub no_mdns: bool,
}

#[derive(NetworkBehaviour)]
struct Behaviour {
    voice: overlay::voice_stream::Streams,
    capacity: crate::relay_capacity::Exchange,
    media: overlay::transfer::Exchange,
    directory: overlay::Exchange,
    alternate: Observed,
    gossipsub: Observed,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    relay: relay::client::Behaviour,
    dcutr: dcutr::Behaviour,
    rendezvous: rendezvous::client::Behaviour,
    mdns: Toggle<mdns::tokio::Behaviour>,
}

struct ImportGuard(std::sync::Arc<std::sync::atomic::AtomicBool>);
impl Drop for ImportGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed)
    }
}
struct PublishTargets<'a> {
    rendezvous_nodes: &'a HashSet<PeerId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoomPublishOutcome {
    Published,
    NoSubscribers,
    Congested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoomPublishPlan {
    Published,
    NoSubscribers,
    Congested,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinishedPlaybackRole {
    Leader,
    Follower,
}

#[derive(Clone)]
struct LocalMediaResolver {
    // NetEase media and Bilibili share links both inspect each Location locally.
    no_redirect_http: reqwest::Client,
    #[cfg(test)]
    test_media_url: Option<String>,
    pieces: Option<crate::local_audio::Client>,
    room_identity: Option<(String, libp2p::identity::Keypair)>,
    has_room_peers: bool,
    last_block: std::sync::Arc<tokio::sync::Mutex<Option<Instant>>>,
    queue_video: queue_lookup::VideoCache,
    bilibili_tracks: std::sync::Arc<std::sync::Mutex<HashMap<String, (Instant, PlaybackTrack)>>>,
}

impl LocalMediaResolver {
    fn new() -> Result<Self> {
        Ok(Self {
            no_redirect_http: netease::client()?,
            #[cfg(test)]
            test_media_url: None,
            pieces: None,
            room_identity: None,
            has_room_peers: false,
            last_block: Default::default(),
            queue_video: Default::default(),
            bilibili_tracks: Default::default(),
        })
    }

    fn remember(&self, track: &PlaybackTrack) {
        if let Some(key) = local_media_key(track) {
            self.bilibili_tracks
                .lock()
                .expect("media cache poisoned")
                .insert(key, (Instant::now(), track.clone()));
        }
    }

    fn invalidate(&mut self, track: &PlaybackTrack) {
        if let Some(key) = local_media_key(track) {
            self.bilibili_tracks
                .lock()
                .expect("media cache poisoned")
                .remove(&key);
        }
    }

    fn prepare_stream(
        &self,
        player: &mut player::AudioPlayer,
        client: &reqwest::Client,
        operation_id: Option<String>,
        session_id: String,
        track: &PlaybackTrack,
        position_ms: u64,
    ) -> Result<()> {
        let cache = self.clone();
        let http = client.clone();
        let shared = track.clone();
        player.pieces = self.pieces.clone();
        let fallback = self
            .room_identity
            .as_ref()
            .filter(|_| self.has_room_peers)
            .and_then(|(room, key)| crate::buffered_audio::request(room, track, key));
        player.prepare_resolved_stream(
            client,
            operation_id,
            session_id,
            track.clone(),
            position_ms,
            fallback,
            async move { cache.playable_track(&http, &shared).await },
        )
    }

    async fn playable_track(
        &self,
        client: &reqwest::Client,
        track: &PlaybackTrack,
    ) -> Result<PlaybackTrack> {
        if track.source_kind == "netease" {
            #[cfg(test)]
            if let Some(url) = &self.test_media_url {
                // Stand in for the per-listener CDN redirect, never the shared URL.
                let mut playable = track.clone();
                playable.audio_url = url.clone();
                return Ok(playable);
            }
            return netease::playable_track(&self.no_redirect_http, track).await;
        }
        let Some(key) = local_media_key(track) else {
            return Ok(track.clone());
        };

        let resolved = self
            .resolve(client, &track.bvid, track.part, Some(&key))
            .await?;
        Ok(merge_local_media(track, &resolved))
    }

    async fn resolve(
        &self,
        client: &reqwest::Client,
        bvid: &str,
        part: usize,
        expected_id: Option<&str>,
    ) -> Result<PlaybackTrack> {
        // Serialize upstream lookups so enqueue, lookahead and playback share their
        // result and a device-wide 412 cooldown. Cached URLs remain usable throughout.
        let mut last_block = self.last_block.lock().await;
        {
            let mut tracks = self.bilibili_tracks.lock().expect("media cache poisoned");
            tracks.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(600));
            if let Some((_, media)) = tracks
                .values()
                .filter(|(_, t)| {
                    t.bvid == bvid
                        && t.part == part
                        && expected_id.is_none_or(|id| t.track_id == id)
                })
                .max_by_key(|(at, _)| at)
            {
                return Ok(media.clone());
            }
        }
        if last_block.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            return Err(bilibili::ResolutionCooldown.into());
        }
        let lookup = async {
            if expected_id.is_none()
                && let Some(video) = self.queue_video.get(bvid)
            {
                return bilibili::resolve_video_part(client, bvid, part.saturating_sub(1), &video)
                    .await;
            }
            #[cfg(test)]
            if let Some(url) = &self.test_media_url {
                return bilibili::resolve_track_from_view(
                    client,
                    bvid,
                    part.saturating_sub(1),
                    url,
                )
                .await;
            }
            bilibili::resolve_track(client, bvid, part.saturating_sub(1)).await
        };
        let result = lookup
            .await
            .with_context(|| format!("failed to resolve local bilibili media {bvid} part {part}"));
        if result
            .as_ref()
            .is_err_and(bilibili::is_http_precondition_failed)
        {
            *last_block = Some(Instant::now());
        }
        let media = result?;
        anyhow::ensure!(
            expected_id.is_none_or(|id| id == media.track_id),
            "Bilibili returned a different track for this part"
        );
        self.remember(&media);
        Ok(media)
    }
}

fn local_media_key(track: &PlaybackTrack) -> Option<String> {
    (track.source_kind == "bilibili" && !track.bvid.is_empty() && track.part > 0)
        .then(|| track.track_id.clone())
}

fn merge_local_media(shared: &PlaybackTrack, local: &PlaybackTrack) -> PlaybackTrack {
    let mut playable = shared.clone();
    playable.audio_url = local.audio_url.clone();
    playable.audio_backups.clone_from(&local.audio_backups);
    playable.referer = local.referer.clone();
    playable.media_init_range = local.media_init_range;
    playable.media_index_range = local.media_index_range;
    playable.media_is_progressive = local.media_is_progressive;
    playable
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RendezvousDiscoverMode {
    Incremental,
    Full,
}

#[derive(Debug, Default)]
struct ZeroPeerRecovery {
    active: bool,
    discover_deadlines: VecDeque<Instant>,
}

#[derive(Debug, Default)]
struct SyncAnnouncementState {
    pending: VecDeque<Instant>,
    last_immediate: Option<Instant>,
    last_music_snapshot: Option<Instant>,
}

impl ZeroPeerRecovery {
    fn start(&mut self, now: Instant) -> bool {
        if self.active {
            return false;
        }

        self.active = true;
        self.discover_deadlines.clear();
        for delay in ZERO_PEER_RECOVERY_DISCOVER_DELAYS {
            self.discover_deadlines.push_back(now + delay);
        }
        true
    }

    fn finish(&mut self) -> bool {
        if !self.active {
            return false;
        }

        self.active = false;
        self.discover_deadlines.clear();
        true
    }

    fn pop_due_discovery(&mut self, now: Instant) -> bool {
        if !self.active {
            return false;
        }

        let mut due = false;
        while self
            .discover_deadlines
            .front()
            .is_some_and(|deadline| *deadline <= now)
        {
            self.discover_deadlines.pop_front();
            due = true;
        }

        if due && self.active && self.discover_deadlines.is_empty() {
            self.discover_deadlines
                .push_back(now + RENDEZVOUS_DISCOVER_INTERVAL);
        }

        due
    }
}

pub async fn run_network(
    config: BackendConfig,
    commands: mpsc::Receiver<NetworkCommand>,
    ui: mpsc::Sender<UiEvent>,
) -> Result<()> {
    run_network_with_device(config, commands, ui, None).await
}

pub async fn run_network_with_device(
    config: BackendConfig,
    commands: mpsc::Receiver<NetworkCommand>,
    ui: mpsc::Sender<UiEvent>,
    device: Option<String>,
) -> Result<()> {
    run_network_with_output(
        config,
        commands,
        ui,
        Some(player::OutputSettings {
            device,
            ..Default::default()
        }),
    )
    .await
}

async fn run_network_with_output(
    config: BackendConfig,
    mut commands: mpsc::Receiver<NetworkCommand>,
    ui: mpsc::Sender<UiEvent>,
    mut output: Option<player::OutputSettings>,
) -> Result<()> {
    let initial_room = (!config.topic.is_empty()).then(|| config.topic.clone());
    if initial_room
        .as_deref()
        .is_some_and(|r| !directory::valid_room(r))
    {
        return Err(anyhow!("invalid room name"));
    }
    let mut topic = directory::room_topic(&config.topic);
    let mut seen_messages = HashSet::new();
    let mut history = Vec::new();
    let mut message_seq = 0_u64;
    let mut peer_names = HashMap::new();
    let mut history_request_times = HashMap::new();
    let mut queue_request_times = HashMap::new();
    let mut sync_announcements = SyncAnnouncementState::default();
    let mut rendezvous_nodes = HashSet::new();
    let mut rendezvous_cookies = HashMap::new();
    let relay_addrs = prioritize_multiaddrs(config.relay.clone());
    let mut zero_peer_recovery = ZeroPeerRecovery::default();
    let rendezvous_namespace = rendezvous::Namespace::new(directory::NAMESPACE.into())
        .map_err(|err| anyhow!("invalid rendezvous namespace '{}': {err}", config.topic))?;
    let mut music = MusicState::new();
    let http_client = bilibili::client()?;
    let mut local_media = LocalMediaResolver::new()?;
    let mut pending_tracks =
        futures::stream::FuturesOrdered::<futures::future::BoxFuture<'static, PendingTrack>>::new();
    let mut queue_assistance = queue_assist::Assistance::default();
    let mut failed_audio_sessions = HashSet::new();
    let mut buffer_coordinator = BufferCoordinator::new();
    let mut playback_health = PlaybackHealth::new();
    let mut audio_player = match output
        .as_ref()
        .map(|s| player::AudioPlayer::with_output(s, true))
        .transpose()
    {
        Ok(player) => player,
        Err(err) => {
            send_status(
                &ui,
                Event::warn(
                    "output.unavailable",
                    "Local audio output is unavailable. Playback on this device will retry.",
                )
                .cause(&err),
            )
            .await;
            None
        }
    };
    let mut next_audio_output_retry = Instant::now() + AUDIO_OUTPUT_RETRY_INTERVAL;
    let mut history_sync = time::interval(HISTORY_SYNC_INTERVAL);
    history_sync.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut history_sync_burst = time::interval(HISTORY_SYNC_BURST_TICK);
    history_sync_burst.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut music_local = time::interval(MUSIC_LOCAL_INTERVAL);
    music_local.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut music_sync = time::interval(MUSIC_STATE_INTERVAL);
    music_sync.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut direct_promotion = time::interval(DIRECT_PROMOTION_RETRY_INTERVAL);
    direct_promotion.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut gossip_warmup = time::interval(GOSSIP_WARMUP_CHECK_INTERVAL);
    gossip_warmup.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut rendezvous_discover = time::interval(RENDEZVOUS_DISCOVER_INTERVAL);
    rendezvous_discover.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut rendezvous_register = time::interval(RENDEZVOUS_REGISTER_INTERVAL);
    rendezvous_register.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut zero_peer_recovery_tick = time::interval(ZERO_PEER_RECOVERY_TICK);
    zero_peer_recovery_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let key = libp2p::identity::Keypair::generate_ed25519();
    let traffic = overlay::traffic::Meter::new();
    let (transport, relay) = traffic.transport(&key)?;
    let peer_id = key.public().to_peer_id();
    let gossipsub = build_gossipsub(&key, "/light-ear/tree-a/3")?;
    let identify = identify::Behaviour::new(identify::Config::new(
        "/light-ear/0.1.0".to_string(),
        key.public(),
    ));
    let mdns = if config.no_mdns {
        Toggle::from(None)
    } else {
        Toggle::from(Some(mdns::tokio::Behaviour::new(
            mdns::Config::default(),
            peer_id,
        )?))
    };

    let behaviour = Behaviour {
        voice: Default::default(),
        capacity: crate::relay_capacity::exchange(
            libp2p::request_response::ProtocolSupport::Outbound,
        ),
        media: Default::default(),
        directory: overlay::Exchange::new(
            [(
                libp2p::StreamProtocol::new("/light-ear/directory/3"),
                libp2p::request_response::ProtocolSupport::Full,
            )],
            Default::default(),
        ),
        alternate: Observed::new(build_gossipsub(&key, "/light-ear/tree-b/3")?),
        gossipsub: Observed::new(gossipsub),
        identify,
        ping: ping::Behaviour::default(),
        relay,
        dcutr: dcutr::Behaviour::new(peer_id),
        rendezvous: rendezvous::client::Behaviour::new(key.clone()),
        mdns,
    };
    let swarm = libp2p::Swarm::new(
        transport,
        behaviour,
        peer_id,
        libp2p::swarm::Config::with_tokio_executor()
            .with_idle_connection_timeout(SWARM_IDLE_CONNECTION_TIMEOUT),
    );

    send_status(
        &ui,
        Event::info("network.started", "Peer discovery started."),
    )
    .await;
    if let Some(room) = initial_room.as_deref() {
        send_status(
            &ui,
            Event::info(
                "network.room_joined",
                format!("Joined room “{}”.", safe_label(room)),
            )
            .label("room", room),
        )
        .await;
    }
    let mut swarm = Network::new(swarm, traffic, key, initial_room);
    local_media.pieces = Some(swarm.media.client.clone());
    local_media.room_identity = swarm.room.clone().map(|room| (room, swarm.signer()));
    let mut imports: HashMap<String, ImportGuard> = HashMap::new();
    let mut transfer_tick = tokio::time::interval(Duration::from_millis(8));
    let mut voice_tick = time::interval(Duration::from_millis(10));
    voice_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    transfer_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    for endpoint in &relay_addrs {
        if let Some(id) = swarm.remember_relay(endpoint.clone(), true) {
            rendezvous_nodes.insert(id);
        } else {
            send_status(
                &ui,
                Event::warn(
                    "network.invalid_relay",
                    "A configured relay address is missing its server peer ID.",
                ),
            )
            .await;
        }
    }
    for addr in &config.peer {
        swarm.remember_seed(addr.clone());
        if let Some(id) =
            circuit_relay_endpoint(addr).and_then(|relay| swarm.remember_relay(relay, false))
        {
            rendezvous_nodes.insert(id);
        }
    }
    let mut overlay_tick = time::interval(Duration::from_millis(500));
    let local_peer_id = *swarm.local_peer_id();
    let mut connections = ConnectionState::new(local_peer_id);
    let mut local_joined_at = current_timestamp_micros();
    let _ = ui
        .send(UiEvent::LocalPeerId(local_peer_id.to_string()))
        .await;
    send_queue_view(&ui, local_peer_id, &music).await;
    swarm.tick(&ui).await;

    let listen_addrs = if config.listen.is_empty() {
        vec![
            "/ip6/::/tcp/0".parse()?,
            "/ip6/::/udp/0/quic-v1".parse()?,
            "/ip4/0.0.0.0/tcp/0".parse()?,
            "/ip4/0.0.0.0/udp/0/quic-v1".parse()?,
        ]
    } else {
        prioritize_multiaddrs(config.listen)
    };

    for addr in listen_addrs {
        match swarm.listen_on(addr.clone()) {
            Ok(_) => {
                send_status(
                    &ui,
                    Event::detail("network.listen_requested", "Requested a network listener."),
                )
                .await
            }
            Err(err) => {
                send_status(
                    &ui,
                    Event::warn(
                        "network.listen_failed",
                        "A network listener could not start.",
                    )
                    .cause(&err),
                )
                .await
            }
        }
    }

    for peer in prioritize_multiaddrs(config.peer) {
        // The relay transport can cancel a circuit dial if it races the first
        // reservation dial to the same server. Start these seeds on connection.
        if circuit_relay_endpoint(&peer)
            .and_then(|base| peer_id_from_multiaddr(&base))
            .is_some_and(|server| rendezvous_nodes.contains(&server))
        {
            continue;
        }
        match swarm.dial(peer.clone()) {
            Ok(_) => {
                send_status(
                    &ui,
                    Event::detail("network.seed_dial", "Connecting to a configured peer."),
                )
                .await
            }
            Err(err) => {
                send_status(
                    &ui,
                    Event::warn(
                        "network.seed_failed",
                        "Could not connect to a configured peer.",
                    )
                    .cause(&err),
                )
                .await
            }
        }
    }

    loop {
        let media_wake = swarm.media.client.wake.clone();
        tokio::select! {
            _ = voice_tick.tick(), if swarm.voice_enabled() => swarm.voice_tick(audio_player.as_ref()),
            _ = transfer_tick.tick(), if swarm.media.busy() => swarm.media_tick(&ui).await,
            _ = media_wake.notified() => {
                reconcile_media_references(&mut swarm, &music, &buffer_coordinator);
                while let Ok(need) = swarm.media.needs.try_recv() {
                    swarm.media_need(need);
                }
            }
            _ = overlay_tick.tick() => {
                swarm.tick(&ui).await;
                local_media.has_room_peers = swarm.members().len() > 1;
                if let Some(old) = buffer_coordinator.active().filter(|op| {
                    should_take_over_preparation(&swarm, op)
                }).cloned() && let Some(mut item) = queue_item_from_playback_state(&old.state)
                {
                    send_status(
                        &ui,
                        Event::info(
                            "playback.leader_changed",
                            "The previous coordinator left. This peer is taking over the pending preparation.")
                            .reference("operation",&old.operation_id),
                    ).await;
                    if let Some(id) = old.queue_item_id {
                        item.item_id = id;
                    }
                    begin_buffer_operation(
                        &mut buffer_coordinator,
                        &mut music,
                        item,
                        old.kind,
                        old.state.position_ms,
                        &mut audio_player,
                        &http_client,
                        &mut local_media,
                        &mut failed_audio_sessions,
                        &mut swarm,
                        &topic,
                        &PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        },
                        local_peer_id,
                        &ui,
                    )
                    .await?;
                }
                if let Some(mut state) = music.playback_state().cloned().filter(|s| {
                    s.track.is_some() && swarm.elected_after_loss(&s.leader_peer_id)
                }) && !buffer_coordinator.is_active()
                {
                    if failed_audio_sessions.contains(&state.session_id) {
                        handle_local_leader_audio_failure(
                            &mut music, &mut audio_player, &mut failed_audio_sessions,
                            &mut swarm, &topic, &PublishTargets { rendezvous_nodes: &rendezvous_nodes },
                            local_peer_id, &state, "audio failed before coordinator change", &ui,
                        ).await?;
                        continue;
                    }
                    send_status(
                        &ui,
                        Event::info(
                            "playback.leader_changed",
                            "The previous coordinator left. This peer is continuing the track at the current position.")
                            .reference("session",&state.session_id),
                    ).await;
                    state.leader_peer_id = local_peer_id.to_string();
                    state.state_version = state
                        .state_version
                        .max(music.playback_version)
                        .saturating_add(1);
                    music.playback_version = state.state_version;
                    state.issued_at_micros = current_timestamp_micros();
                    state.position_ms = playback_position_ms(&state, state.issued_at_micros);
                    state.anchor_time_micros = state.issued_at_micros;
                    music.set_playback_state(state.clone());
                    publish_playback_state(
                        &mut swarm,
                        &topic,
                        &PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        },
                        &state,
                    )?;
                    send_playback_view(&ui, &state).await;
                }
                if std::mem::take(&mut swarm.room_routes_changed) && swarm.room.is_some() { schedule_sync_burst(&mut sync_announcements); }
                if let Some(operation) = buffer_coordinator.active() {
                    let departed = operation.expected_peers.iter()
                        .filter(|peer| swarm.lost_member(peer)).cloned().collect::<Vec<_>>();
                    for peer in departed {
                        let message=if swarm.members().contains(&peer) {"A room member is unreachable after route repair. Updating the readiness count."}
                            else {"A listener left the room membership during preparation. Updating the readiness count."};
                        send_status(
                            &ui,
                            Event::info(
                                "playback.member_unavailable",
                                message)
                                .reference("peer",&peer),
                        ).await;
                        music.remove_pending_peer(&peer);
                        buffer_coordinator.remove_expected_peer(&peer, Instant::now());
                    }
                }
            },
            Some(ask) = queue_assistance.requests.recv() => {
                if queue_assistance.ask(&mut swarm, &topic, ask) {
                    let _ = ui.send(UiEvent::QueueLookupAssistance(true)).await;
                    send_status(&ui, Event::detail("queue.lookup_requested",
                        "Asked a room member to look up public song details.")).await;
                }
            }
            Some(answer) = queue_assistance.jobs.next(), if !queue_assistance.jobs.is_empty() => {
                queue_assist::Assistance::respond(&mut swarm, &topic, answer);
            }
            Some(pending) = pending_tracks.next(), if !pending_tracks.is_empty() => {
                if !matches!(pending, PendingTrack::Import(Some(_), _)) {
                    let _ = ui.send(UiEvent::QueueLookupAssistance(false)).await;
                }
                let (import_id, resolved, reply) = match pending {
                    PendingTrack::Import(id, track) => (id, track, None),
                    PendingTrack::Online(reply, result) => {
                        if reply.is_closed() { continue; }
                        match result {
                            Ok(OnlineLookup::Parts(parts)) => {
                                let _ = reply.send(Ok(parts));
                                continue;
                            }
                            Ok(OnlineLookup::Track(track)) => (None, Ok((track, None)), Some(reply)),
                            Err(error) => (None, Err(error), Some(reply)),
                        }
                    }
                };
                if let Some(id) = import_id {
                    let flag = imports.remove(&id);
                    let _ = ui
                        .send(UiEvent::AudioImport {
                            id,
                            title: String::new(),
                            percent: 100,
                            finished: true,
                        })
                        .await;
                    if flag.is_none_or(|f| f.0.load(Ordering::Relaxed)) {
                        continue;
                    }
                }
                match resolved {
                    Ok((track, imported)) => {
                        if let Some(source)=imported {
                            let d=track.local_audio.as_ref().expect("import descriptor");
                            send_status(
                                &ui,
                                Event::detail(
                                    "media.import_finished",
                                    "Local audio was verified and indexed for sharing.")
                                    .label("track",&d.info.title)
                                    .label("format",&d.info.format)
                                    .field("bytes",d.info.length),
                            ).await;
                            swarm.media.register_source(d.clone(),source);
                        }

                        let added_at_micros = music.next_append_time(&local_peer_id.to_string(), current_timestamp_micros());
                        let item = QueueItem {
                            item_id: new_queue_item_id(local_peer_id, &track.track_id, added_at_micros),
                            track,
                            requested_by: local_peer_id.to_string(),
                            added_at_micros,
                        };
                        let added = Event::queued(&item.track.title, &item.item_id, music.queue.len() + 1);
                        music.append_queue_item(item);
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        publish_queue_state(
                            &mut swarm,
                            &topic,
                            &targets,
                            &mut music,
                            local_peer_id,
                        )?;
                        send_queue_view(&ui, local_peer_id, &music).await;
                        send_status(&ui, added).await;
                        if let Some(reply) = reply {
                            let _ = reply.send(Ok(crate::core::QueueReply::Queued));
                        }
                        start_next_if_idle(
                            &mut music,
                            &mut audio_player,
                            &http_client,
                            &mut local_media,
                            &mut failed_audio_sessions,
                            &mut buffer_coordinator,
                            &mut swarm,
                            &topic,
                            &targets,
                            local_peer_id,
                            &ui,
                        )
                        .await?;
                    }
                    Err(err) => {
                        if let Some(reply) = reply {
                            let _ = reply.send(Err(queue_lookup::user_error(&err)));
                            send_status(&ui, Event::detail("queue.add_failed",
                                "Could not add the audio to the queue.").cause(&err)).await;
                            continue;
                        }
                        send_status(
                            &ui,
                            Event::error(
                                "queue.add_failed",
                                "Could not add the audio to the queue.")
                                .cause(format!("{err:#}")),
                        ).await;
                    }
                }
            },
            command = commands.recv() => match command {
                #[cfg(test)]
                Some(NetworkCommand::TestPlayback(reply)) => {let _=reply.send(music.playback_state().cloned());}
                #[cfg(test)]
                Some(NetworkCommand::TestWithoutMediaTrees)=>{swarm.media.no_tree=true;}
                #[cfg(test)]
                Some(NetworkCommand::TestMediaClient(tx))=>{let _=tx.send(swarm.media.client.clone());}
                #[cfg(test)]
                Some(NetworkCommand::TestEnableMixer(media_url)) => {
                    local_media.test_media_url = media_url;
                    audio_player = Some(player::AudioPlayer::test_mixer());
                }
                #[cfg(test)]
                Some(NetworkCommand::DialTestPeer(addr))=>{let _=swarm.dial(addr);}
                #[cfg(test)]
                Some(NetworkCommand::EnqueueTestTrack(track)) => {
                    local_media.remember(&track);
                    pending_tracks.push_back(futures::future::ready(PendingTrack::Import(None,Ok((track,None)))).boxed());
                }
                #[cfg(test)]
                Some(NetworkCommand::LearnTestCandidate(addr)) => swarm.remember_seed(addr),
                #[cfg(test)]
                Some(NetworkCommand::LimitTestTransit(bytes)) => swarm.transit_rate=bytes,
                Some(NetworkCommand::AttachVoice(voice)) => swarm.attach_voice(voice),
                Some(command @ (NetworkCommand::JoinRoom(_) | NetworkCommand::LeaveRoom)) => {
                    let next = match command {
                        NetworkCommand::JoinRoom(room) if directory::valid_room(&room) => Some(room),
                        NetworkCommand::JoinRoom(_) => {
                            send_status(
                                &ui,
                                Event::warn(
                                    "network.invalid_room",
                                    "Enter a valid room name before joining."),
                            ).await;
                            continue;
                        }
                        _ => None,
                    };
                    if swarm.room == next { continue; }
                    if let Some(player) = audio_player.as_mut() {
                        player.clear_queue_prefetch();
                        player.stop();
                        player.drain_events();
                    }
                    music = MusicState::new();
                    buffer_coordinator = BufferCoordinator::new();
                    playback_health = PlaybackHealth::new();
                    imports.clear();
                    if let Some(old)=swarm.room.clone(){swarm.media.retain_room(&old,&Default::default());}
                    let limit=swarm.media.limit;
                    swarm.release_assistance();
                    swarm.media=Default::default();swarm.media.limit=limit;
                    local_media = LocalMediaResolver {
                        pieces: Some(swarm.media.client.clone()),
                        room_identity: next.clone().map(|room| (room, swarm.signer())),
                        has_room_peers: false,
                        bilibili_tracks: Default::default(),
                        queue_video: Default::default(),
                        #[cfg(test)]
                        test_media_url: None,
                        ..local_media
                    };
                    pending_tracks.clear();
                    queue_assistance = queue_assist::Assistance::default();
                    failed_audio_sessions.clear();
                    history.clear();
                    seen_messages.clear();
                    peer_names.clear();
                    history_request_times.clear();
                    queue_request_times.clear();
                    sync_announcements = SyncAnnouncementState::default();
                    local_joined_at = current_timestamp_micros();
                    topic = directory::room_topic(next.as_deref().unwrap_or(""));
                    if let Some(old) = swarm.room.as_deref() {
                        send_status(
                            &ui,
                            Event::info(
                                "network.room_left",
                                format!("Left room “{}”.",safe_label(old)))
                                .label("room",old),
                        ).await;
                    }
                    if let Some(room) = next.as_deref() {
                        send_status(
                            &ui,
                            Event::info(
                                "network.room_joined",
                                format!("Joined room “{}”.",safe_label(room)))
                                .label("room",room),
                        ).await;
                    }
                    swarm.change_room(next);
                    swarm.tick(&ui).await;
                    connections.reset_room_subscriptions();
                    let subscribers = swarm.behaviour().gossipsub.all_peers()
                        .filter(|(_, topics)| topics.contains(&&topic.hash()))
                        .map(|(peer, _)| *peer).collect::<Vec<_>>();
                    for peer in subscribers {
                        let effects = connections.chat_subscribed(peer, Instant::now());
                        apply_connection_effects(&mut swarm, &mut connections, &ui, &rendezvous_nodes, effects).await;
                    }
                    send_queue_view(&ui, local_peer_id, &music).await;
                    schedule_sync_burst(&mut sync_announcements);
                }
                Some(NetworkCommand::MediaUploadLimit(kib)) => {
                    swarm.media.limit = kib.clamp(1, 102400) * 1024;
                }
                Some(NetworkCommand::OutputMixerForTest(reply)) => {
                    let _ = reply.send(audio_player.as_ref().map(player::AudioPlayer::output_mixer));
                }
                Some(NetworkCommand::SetOutputDevice(device, reply)) => {
                    let result = match output.as_mut() {
                        Some(settings) => {
                            let next = player::OutputSettings { device, volume: settings.volume };
                            let selected = if let Some(player) = audio_player.as_mut() {
                                player.switch_output(next.device.clone(), false, current_timestamp_micros()).map(|_| ())
                            } else {
                                // The regular recovery path also prepares any active playback.
                                next_audio_output_retry = Instant::now();
                                player::AudioPlayer::with_output(&next, false).map(drop)
                            };
                            selected.map(|()| *settings = next)
                        }
                        None => Err(anyhow!("audio output is disabled")),
                    };
                    match &result {
                        Ok(()) => send_status(&ui,Event::info("output.selected","The selected audio output is ready.").recovers("output.selection_failed")).await,
                        Err(err) => send_status(&ui,Event::warn("output.selection_failed","Could not open the selected audio output. Select another device in Settings.").cause(err)).await,
                    }
                    let _ = reply.send(result.map_err(|e| format!("{e:#}")));
                }
                Some(NetworkCommand::CancelImport(id)) => {
                    if let Some(flag) = imports.get(&id) {
                        flag.0.store(true, Ordering::Relaxed);
                        send_status(
                            &ui,
                            Event::info(
                                "media.import_canceled",
                                "Canceled the local audio import.")
                                .reference("operation",&id),
                        ).await;
                    }
                }
                Some(ref cmd) if swarm.room.is_none() && !matches!(cmd, NetworkCommand::Shutdown | NetworkCommand::SetVolume(_)) => {
                    send_status(
                        &ui,
                        Event::warn(
                            "network.room_required",
                            "Join a room to use this control."),
                    ).await;
                }
                Some(NetworkCommand::Chat(text)) => {
                    let sent_at = current_timestamp_micros();
                    let causal_frontier = history_frontier(&history);
                    message_seq += 1;
                    let id = new_message_id(local_peer_id, sent_at, message_seq, &text);
                    let record = ChatRecord {
                        id: id.clone(),
                        peer_id: local_peer_id.to_string(),
                        joined_at: Some(local_joined_at),
                        seq: message_seq,
                        causal_frontier: causal_frontier.clone(),
                        author: config.name.clone(),
                        text,
                        sent_at,
                    };
                    insert_record(&mut history, &mut seen_messages, record.clone());
                    send_history_snapshot(&ui, &history).await;

                    let msg = WireMessage::Chat {
                        id: Some(id),
                        peer_id: local_peer_id.to_string(),
                        joined_at: Some(local_joined_at),
                        seq: message_seq,
                        causal_frontier,
                        name: record.author,
                        text: record.text,
                        sent_at,
                    };
                    let targets = PublishTargets {
                        rendezvous_nodes: &rendezvous_nodes,
                    };
                    match publish_chat_wire(&mut swarm, &topic, &targets, &msg) {
                        Ok(RoomPublishOutcome::Published) => {}
                        Ok(RoomPublishOutcome::NoSubscribers) => {
                            send_status(
                                &ui,
                                Event::warn(
                                    "network.chat_no_route",
                                    "The message is saved locally. No peer is subscribed to receive it yet."),
                            ).await;
                        }
                        Ok(RoomPublishOutcome::Congested) => {
                            send_status(
                                &ui,
                                Event::warn(
                                    "network.chat_congested",
                                    "The message is saved locally. Peer queues are full and history will sync later."),
                            ).await;
                        }
                        Err(err) => {
                            send_status(
                                &ui,
                                Event::error(
                                    "network.chat_failed",
                                    "The message is saved locally. Publishing it to the room failed.")
                                    .cause(&err),
                            ).await;
                        }
                    }
                }
                Some(NetworkCommand::EnqueueLocal { path, room, id }) => {
                    if swarm.room.as_ref() != Some(&room) || imports.contains_key(&id) {
                        continue;
                    }
                    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                    imports.insert(id.clone(), ImportGuard(flag.clone()));
                    let signer = swarm.signer();
                    let out = ui.clone();
                    let title = path
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    let _ = ui
                        .send(UiEvent::AudioImport {
                            id: id.clone(),
                            title: title.clone(),
                            percent: 0,
                            finished: false,
                        })
                        .await;
                    send_status(
                        &ui,
                        Event::detail(
                            "media.import_started",
                            "Indexing a local audio file.")
                            .reference("operation",&id)
                            .label("track",&title),
                    ).await;
                    let import_id = id.clone();
                    let task = tokio::task::spawn_blocking(move || {
                        let result =
                            crate::local_audio::Source::import(&path, room, &signer, flag.clone(), |percent| {
                                let _ = out.try_send(UiEvent::AudioImport {
                                    id: id.clone(),
                                    title: title.clone(),
                                    percent,
                                    finished: false,
                                });
                            });
                        result.map(|(d, s)| (d.track(), Some(s)))
                    });
                    pending_tracks.push_back(
                        async move {
                            PendingTrack::Import(
                                Some(import_id),
                                task.await.map_err(anyhow::Error::from).and_then(|r| r),
                            )
                        }
                        .boxed(),
                    );
                }
                Some(NetworkCommand::EnqueueOnline { room, input, reply }) => {
                    if swarm.room.as_ref() != Some(&room) {
                        let _ = reply.send(Err("The room changed. Try again in the current room.".into()));
                        continue;
                    }
                    let client = http_client.clone();
                    let resolver = local_media.clone();
                    let hint = bilibili::extract_bvid(&input);
                    let helpers = queue_assistance.helpers(&swarm);
                    let known = music.queue.iter().map(|item| &item.track)
                        .chain(music.playback_state().and_then(|s| s.track.as_ref()))
                        .chain(buffer_coordinator.active().and_then(|op| op.state.track.as_ref()))
                        .filter(|t| t.source_kind == "bilibili" && hint.as_ref() == Some(&t.bvid))
                        .cloned().collect();
                    pending_tracks.push_back(async move {
                        let lookup = resolver.lookup_song(&client, &input, known, helpers);
                        let result = time::timeout(Duration::from_secs(45), lookup).await
                            .unwrap_or_else(|_| Err(anyhow!("song lookup timed out")));
                        PendingTrack::Online(reply, result)
                    }.boxed());
                }
                Some(NetworkCommand::EnqueueBilibili {
                    bvid,
                    part,
                    position: _,
                }) => {
                    let client = http_client.clone();
                    let resolver = local_media.clone();
                    let helpers = queue_assistance.helpers(&swarm);
                    let known = music.queue.iter().map(|item| &item.track)
                        .chain(music.playback_state().and_then(|s| s.track.as_ref()))
                        .chain(buffer_coordinator.active().and_then(|op| op.state.track.as_ref()))
                        .find(|t| t.source_kind == "bilibili" && t.bvid == bvid && t.part == part).cloned();
                    if known.is_none() {
                        send_status(&ui, Event::detail("media.resolving", "Looking up audio on Bilibili.")
                            .field("part", part)).await;
                    }
                    pending_tracks.push_back(async move {
                        let track = match known {
                            Some(track) => Ok(track),
                            None => resolver.lookup_song(&client, &format!("{bvid}?p={}", part.max(1)), vec![], helpers)
                                .await.and_then(|lookup| lookup.into_track("bilibili")),
                        };
                        PendingTrack::Import(None, track.map(|t| (t, None)))
                    }.boxed());
                }
                Some(NetworkCommand::EnqueueNetease { song }) => {
                    let client = http_client.clone();
                    let resolver = local_media.clone();
                    let helpers = queue_assistance.helpers(&swarm);
                    send_status(&ui, Event::detail("media.resolving", "Looking up audio on NetEase Music.")).await;
                    pending_tracks.push_back(async move {
                        let track = resolver.lookup_song(&client, &song, vec![], helpers)
                            .await.and_then(|lookup| lookup.into_track("netease"));
                        PendingTrack::Import(None, track.map(|t| (t, None)))
                    }.boxed());
                }
                Some(NetworkCommand::ShowQueue) => {
                    send_queue_view(&ui, local_peer_id, &music).await;

                }
                Some(NetworkCommand::Pause) => {
                    if !music.has_track() {
                        send_status(
                            &ui,
                            Event::warn(
                                "playback.idle",
                                "This control needs an active track."),
                        ).await;
                    } else {
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        let room_peer_total =
                            swarm.member_count();
                        propose_or_execute_vote(
                            VoteAction::Pause,
                            &mut music,
                            &mut audio_player,
                            &http_client,
                            &mut local_media,
                            &mut failed_audio_sessions,
                            &mut buffer_coordinator,
                            &mut swarm,
                            &topic,
                            &targets,
                            local_peer_id,
                            room_peer_total,
                            &mut queue_request_times,
                            &ui,
                        )
                        .await?;
                    }
                }
                Some(NetworkCommand::Resume) => {
                    if !music.has_track() {
                        send_status(
                            &ui,
                            Event::warn(
                                "playback.idle",
                                "This control needs an active track."),
                        ).await;
                    } else {
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        let room_peer_total =
                            swarm.member_count();
                        propose_or_execute_vote(
                            VoteAction::Resume,
                            &mut music,
                            &mut audio_player,
                            &http_client,
                            &mut local_media,
                            &mut failed_audio_sessions,
                            &mut buffer_coordinator,
                            &mut swarm,
                            &topic,
                            &targets,
                            local_peer_id,
                            room_peer_total,
                            &mut queue_request_times,
                            &ui,
                        )
                        .await?;
                    }
                }
                Some(NetworkCommand::Seek(position_ms)) => {
                    if !music.has_track() {
                        send_status(
                            &ui,
                            Event::warn(
                                "playback.idle",
                                "This control needs an active track."),
                        ).await;
                    } else {
                        let now = current_timestamp_micros();
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        let room_peer_total =
                            swarm.member_count();
                        if music
                            .playback_state()
                            .is_some_and(|state| can_control_playback(state, local_peer_id))
                        {
                            let Some(current) = music.playback_state().cloned() else {
                                continue;
                            };
                            let Some(item) = queue_item_from_playback_state(&current) else {
                                continue;
                            };
                            let position_ms = position_ms.min(item.track.duration_ms);
                            if let Some(state) = music.pause_playback_for_vote(local_peer_id, now) {
                                if let Some(player) = &mut audio_player {
                                    player.set_playing(false, now)?;
                                }
                                send_playback_view(&ui, &state).await;
                                publish_playback_state(&mut swarm, &topic, &targets, &state)?;
                            }
                            begin_buffer_operation(
                                &mut buffer_coordinator,
                                &mut music,
                                item,
                                PlaybackBufferOperationKind::Seek,
                                position_ms,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                &ui,
                            )
                            .await?;
                        } else {
                            propose_or_execute_vote(
                                VoteAction::Seek { position_ms },
                                &mut music,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut buffer_coordinator,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                room_peer_total,
                                &mut queue_request_times,
                                &ui,
                            )
                            .await?;
                        }
                    }
                }
                Some(NetworkCommand::SetVolume(percent)) => {
                    if let Some(settings) = output.as_mut() {
                        settings.volume = percent.min(100);
                    }
                    if let Some(player) = audio_player.as_mut() {
                        player.set_volume(percent, current_timestamp_micros())?;
                    }

                }
                Some(NetworkCommand::Skip) => {
                    if !music.has_track() {
                        send_status(
                            &ui,
                            Event::warn(
                                "playback.idle",
                                "This control needs an active track."),
                        ).await;
                    } else {
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        let room_peer_total =
                            swarm.member_count();
                        propose_or_execute_vote(
                            VoteAction::Skip,
                            &mut music,
                            &mut audio_player,
                            &http_client,
                            &mut local_media,
                            &mut failed_audio_sessions,
                            &mut buffer_coordinator,
                            &mut swarm,
                            &topic,
                            &targets,
                            local_peer_id,
                            room_peer_total,
                            &mut queue_request_times,
                            &ui,
                        )
                        .await?;
                    }
                }
                Some(NetworkCommand::RemoveQueueItem { index, item_id }) => {
                    match queue_item_at(&music.queue, index) {
                        Some(item) if item_id.as_ref().is_some_and(|id| id != &item.item_id) => {
                            send_status(
                                &ui,
                                Event::warn(
                                    "queue.changed",
                                    "The queue changed before removal. Select the song again."),
                            ).await;
                        }
                        Some(item) if buffer_coordinator.active().and_then(|op| op.queue_item_id.as_ref()) == Some(&item.item_id) => {
                            send_status(
                                &ui,
                                Event::warn(
                                    "queue.reserved",
                                    "This song is already preparing for playback."),
                            ).await;
                        }
                        Some(item) if item.requested_by == local_peer_id.to_string() =>
                        {
                            let title = item.track.title.clone();
                            music.remove_queue_index(index);
                            let targets = PublishTargets {
                                rendezvous_nodes: &rendezvous_nodes,
                            };
                            publish_queue_state(
                                &mut swarm,
                                &topic,
                                &targets,
                                &mut music,
                                local_peer_id,
                            )?;
                            send_queue_view(&ui, local_peer_id, &music).await;
                            send_status(
                                &ui,
                                Event::info(
                                    "queue.removed",
                                    format!("Removed “{}” from the queue.",track_label(&title)))
                                    .field("position",index),
                            ).await;
                        }
                        Some(item) => {
                            let targets = PublishTargets {
                                rendezvous_nodes: &rendezvous_nodes,
                            };
                            let room_peer_total =
                                swarm.member_count();
                            propose_or_execute_vote(
                                VoteAction::Remove {
                                    item_id: item.item_id.clone(),
                                },
                                &mut music,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut buffer_coordinator,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                room_peer_total,
                                &mut queue_request_times,
                                &ui,
                            )
                            .await?;
                        }
                        None => send_status(&ui, Event::warn("queue.missing","The selected song is no longer in the queue.")).await,
                    }
                }
                Some(NetworkCommand::MoveQueueItem { from, to }) => {
                    match queue_item_at(&music.queue, from) {
                        Some(item) => {
                            let targets = PublishTargets {
                                rendezvous_nodes: &rendezvous_nodes,
                            };
                            let room_peer_total =
                                swarm.member_count();
                            propose_or_execute_vote(
                                VoteAction::Move {
                                    item_id: item.item_id.clone(),
                                    to_index: to.saturating_sub(1),
                                },
                                &mut music,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut buffer_coordinator,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                room_peer_total,
                                &mut queue_request_times,
                                &ui,
                            )
                            .await?;
                        }
                        None => send_status(&ui, Event::warn("queue.missing","The selected song is no longer in the queue.")).await,
                    }
                }
                Some(NetworkCommand::Vote(approve)) => {
                    let targets = PublishTargets {
                        rendezvous_nodes: &rendezvous_nodes,
                    };
                    let room_peer_total = swarm.member_count();
                    cast_vote(
                        approve,
                        &mut music,
                        &mut audio_player,
                        &http_client,
                        &mut local_media,
                        &mut failed_audio_sessions,
                        &mut buffer_coordinator,
                        &mut swarm,
                        &topic,
                        &targets,
                        local_peer_id,
                        room_peer_total,
                        &mut queue_request_times,
                        &ui,
                    )
                    .await?;
                }
                Some(NetworkCommand::Shutdown) => {
                    unregister_from_rendezvous_nodes(
                        &mut swarm,
                        &rendezvous_nodes,
                        &rendezvous_namespace,
                        &ui,
                    )
                    .await;
                    break;
                }
                None => {
                    unregister_from_rendezvous_nodes(
                        &mut swarm,
                        &rendezvous_nodes,
                        &rendezvous_namespace,
                        &ui,
                    )
                    .await;
                    break;
                }
            },
            _ = music_local.tick() => {
                reconcile_media_references(&mut swarm, &music, &buffer_coordinator);
                while let Ok(need) = swarm.media.needs.try_recv() {
                    swarm.media_need(need);
                }
                swarm.update_delivery(audio_player.as_ref());
                swarm.media_tick(&ui).await;
                if let Some(player) = audio_player.as_mut() {
                    let playing_session = music.playback_state()
                        .filter(|s| s.playing && !buffer_coordinator.is_active() && swarm.room.is_some())
                        .map(|s| s.session_id.as_str());
                    player.prefetch_queue(&music.queue, playing_session, &http_client, |track| {
                        let cache = local_media.clone();
                        let client = http_client.clone();
                        let track = track.clone();
                        async move { cache.playable_track(&client, &track).await }
                    });
                }
                if audio_player.is_none()
                    && (music.has_track() || buffer_coordinator.is_active() || swarm.voice_playing())
                    && Instant::now() >= next_audio_output_retry
                {
                    next_audio_output_retry = Instant::now() + AUDIO_OUTPUT_RETRY_INTERVAL;
                    if ensure_audio_output(&mut audio_player, output.as_ref(), &ui, "scheduled retry").await {
                        if let Some(state) = music.playback_state().cloned().filter(|state| state.track.is_some() && !playback_state_uses_failed_audio_session(&failed_audio_sessions, state) && !buffer_coordinator.is_active()) {
                            if let Err(err) = apply_remote_playback_state(
                                &http_client,
                                &mut local_media,
                                &mut audio_player,
                                &mut music,
                                &state,
                                &ui,
                            ).await {
                                if handle_local_audio_output_error(
                                    &mut audio_player,
                                    &ui,
                                    "playback sync after audio output recovery",
                                    &err,
                                )
                                .await
                                {
                                    continue;
                                }
                                send_status(
                                    &ui,
                                    Event::error(
                                        "playback.sync_failed",
                                        "Could not synchronize local playback with the room.")
                                        .reference("session", &state.session_id)
                                        .cause(&err),
                                ).await;
                            }
                        }
                    }
                }

                let targets = PublishTargets {
                    rendezvous_nodes: &rendezvous_nodes,
                };
                let room_peer_total = swarm.member_count();
                let player_events = audio_player
                    .as_mut()
                    .map_or_else(Vec::new, player::AudioPlayer::drain_events);
                if let Err(err) = handle_audio_player_events(
                    player_events,
                    &mut music,
                    &mut audio_player,
                    &http_client,
                    &mut local_media,
                    &mut failed_audio_sessions,
                    &mut buffer_coordinator,
                    &mut playback_health,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "playback.event_failed",
                            "Could not apply an audio player event.")
                            .cause(&err),
                    ).await;
                }

                if let Some(vote) = music.take_timed_out_vote(Instant::now()) {
                    send_status(
                        &ui,
                        Event::info(
                            "vote.expired",
                            "The vote expired before reaching a majority.")
                            .reference("vote",&vote.proposal.vote_id),
                    ).await;
                    send_vote_view(
                        &ui,
                        &music,
                        majority_threshold(room_peer_total),
                        room_peer_total,
                        local_peer_id,
                    )
                    .await;
                }

                if let Err(err) = resolve_active_vote(
                    &mut music,
                    &mut audio_player,
                    &http_client,
                    &mut local_media,
                    &mut failed_audio_sessions,
                    &mut buffer_coordinator,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    room_peer_total,
                    &mut queue_request_times,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "vote.apply_failed",
                            "Could not apply the room’s vote result.")
                            .cause(&err),
                    ).await;
                }

                if let Err(err) = maybe_start_pending_playback(
                    &mut music,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "playback.prepare_failed",
                            "Could not prepare audio for playback.")
                            .cause(&err),
                    ).await;
                }

                if let Err(err) = resolve_buffer_operation(
                    &mut buffer_coordinator,
                    &mut music,
                    &mut audio_player,
                    &http_client,
                    &mut local_media,
                    &mut failed_audio_sessions,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "playback.coordinate_failed",
                            "Could not coordinate buffered playback.")
                            .cause(&err),
                    ).await;
                }

                if let Err(err) = start_next_if_idle(
                    &mut music,
                    &mut audio_player,
                    &http_client,
                    &mut local_media,
                    &mut failed_audio_sessions,
                    &mut buffer_coordinator,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "playback.prepare_failed",
                            "Could not prepare audio for playback.")
                            .cause(&err),
                    ).await;
                }

                if let Err(err) = maybe_pause_for_buffer_health_loss(
                    &mut music,
                    &mut audio_player,
                    &http_client,
                    &mut local_media,
                    &mut failed_audio_sessions,
                    &mut buffer_coordinator,
                    &mut playback_health,
                    &mut swarm,
                    &topic,
                    &targets,
                    &rendezvous_nodes,
                    local_peer_id,
                    &ui,
                )
                .await
                {
                    send_status(
                        &ui,
                        Event::error(
                            "playback.resume_failed",
                            "Could not resume playback after buffering.")
                            .cause(&err),
                    ).await;
                }

                let mut finished_current = None;
                if let Some(state) = music.playback_state().cloned() {
                    let now = current_timestamp_micros();
                    if music.waiting_for_leader
                        || playback_state_uses_failed_audio_session(&failed_audio_sessions, &state)
                        || !should_sync_player_to_playback_state(&buffer_coordinator, &state)
                    {
                        continue;
                    }
                    if let Err(err) = sync_loaded_player_to_state(&mut audio_player, &state, now) {
                        if handle_local_audio_output_error(
                            &mut audio_player,
                            &ui,
                            "playback sync",
                            &err,
                        )
                        .await
                        {
                            continue;
                        }
                        if state.leader_peer_id == local_peer_id.to_string() {
                            handle_local_leader_audio_failure(
                                &mut music,
                                &mut audio_player,
                                &mut failed_audio_sessions,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                &state,
                                &err.to_string(),
                                &ui,
                            )
                            .await?;
                            start_next_if_idle(
                                &mut music,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut buffer_coordinator,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                &ui,
                            )
                            .await?;
                            continue;
                        }

                        mark_local_audio_session_failed(
                            &mut audio_player,
                            &mut music,
                            &mut failed_audio_sessions,
                            &state,
                            format!("playback sync failed: {err:#}"),
                            &ui,
                        )
                        .await;
                        continue;
                    }

                    let local_audio_finished = audio_player
                        .as_ref()
                        .is_some_and(|player| player.is_finished(now));
                    finished_current =
                        finished_playback_role(&state, local_peer_id, now, local_audio_finished);

                    if finished_current.is_none() {
                        send_playback_view(&ui, &state).await;
                    }
                }

                if let Some(finished_current) = finished_current {
                    match finished_current {
                        FinishedPlaybackRole::Leader => {
                            stop_current_playback(
                                &mut music,
                                &mut audio_player,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                "track finished",
                                &ui,
                            )
                            .await?;
                            start_next_if_idle(
                                &mut music,
                                &mut audio_player,
                                &http_client,
                                &mut local_media,
                                &mut failed_audio_sessions,
                                &mut buffer_coordinator,
                                &mut swarm,
                                &topic,
                                &targets,
                                local_peer_id,
                                &ui,
                            )
                            .await?;
                        }
                        FinishedPlaybackRole::Follower => {
                            let ended = Event::detail(
                                "playback.waiting_for_leader",
                                "This device reached the end of the track and is waiting for the leader.",
                            );
                            let ended = describe_playback(ended, music.playback_state(), &audio_player);
                            // A follower's EOF is not an idle commit. Keep the
                            // room session (and its donor window) until the
                            // leader advances or we take over after route loss.
                            music.waiting_for_leader = true;
                            if let Some(state) = music.playback_state() {
                                send_playback_view(&ui, state).await;
                            }
                            send_status(&ui, ended).await;
                        }
                    }
                }
            },
            _ = history_sync.tick(), if swarm.room.is_some() => {
                let targets = PublishTargets {
                    rendezvous_nodes: &rendezvous_nodes,
                };
                // The one-shot stop may have been lost on either tree. Replay
                // the original revision without making a stale idle newer.
                if let Some(idle) = music.playback_state().filter(|s| s.track.is_none()) {
                    publish_playback_state_if_local_source(&mut swarm, &topic, &targets, idle, local_peer_id)?;
                }
                if let Err(err) = publish_sync_summary(
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &config.name,
                    local_joined_at,
                    &history,
                    music.queue_version,
                    music.queue_updated_at,
                    &music.queue,
                ) {
                    send_status(
                        &ui,
                        Event::warn(
                            "sync.summary_failed",
                            "Could not announce the local sync state.")
                            .cause(&err),
                    ).await;
                }
            },
            _ = history_sync_burst.tick(), if swarm.room.is_some() => {
                let targets = PublishTargets {
                    rendezvous_nodes: &rendezvous_nodes,
                };
                if let Err(err) = publish_pending_sync_summaries(
                    &mut sync_announcements,
                    &mut swarm,
                    &topic,
                    &targets,
                    local_peer_id,
                    &config.name,
                    local_joined_at,
                    &history,
                    music.queue_version,
                    music.queue_updated_at,
                    &music.queue,
                ) {
                    send_status(
                        &ui,
                        Event::warn(
                            "sync.summary_failed",
                            "Could not announce the local sync state.")
                            .cause(&err),
                    ).await;
                }
            },
            _ = music_sync.tick() => {
                if !music.has_pending_playback() && !buffer_coordinator.is_active() {
                    let mut state_to_publish = None;
                    if let Some(state) = music.playback_state_mut() {
                        if state.leader_peer_id == local_peer_id.to_string() && state.track.is_some() {
                            let now = current_timestamp_micros();
                            if !state.playing || now >= state.anchor_time_micros {
                                state.position_ms = playback_position_ms(state, now);
                                state.anchor_time_micros = now;
                            }
                            state.issued_at_micros = now.max(state.issued_at_micros.saturating_add(1));
                            state_to_publish = Some(state.clone());
                        }
                    }
                    if let Some(state) = state_to_publish {
                        let targets = PublishTargets {
                            rendezvous_nodes: &rendezvous_nodes,
                        };
                        publish_playback_state(&mut swarm, &topic, &targets, &state)?;
                        send_playback_view(&ui, &state).await;
                    }
                }
            },
            _ = direct_promotion.tick() => {
                retry_direct_promotions(
                    &mut swarm,
                    &mut connections,
                    &ui,
                    &rendezvous_nodes,
                )
                .await;
            },
            _ = gossip_warmup.tick() => {
                retry_gossip_warmup_promotions(
                    &mut swarm,
                    &mut connections,
                    &ui,
                    &rendezvous_nodes,
                )
                .await;
            },
            _ = rendezvous_register.tick() => {
                register_with_rendezvous_nodes(
                    &mut swarm,
                    &rendezvous_nodes,
                    &rendezvous_namespace,
                    &ui,
                )
                .await;
            },
            _ = rendezvous_discover.tick() => {
                discover_rendezvous_peers(
                    &mut swarm,
                    &rendezvous_nodes,
                    &rendezvous_namespace,
                    &rendezvous_cookies,
                    RendezvousDiscoverMode::Incremental,
                    &ui,
                )
                .await;
            },
            _ = zero_peer_recovery_tick.tick() => {
                if zero_peer_recovery.pop_due_discovery(Instant::now()) {
                    run_zero_peer_recovery(
                        &mut swarm,
                        &rendezvous_nodes,
                        &rendezvous_namespace,
                        &rendezvous_cookies,
                        &mut sync_announcements,
                        &ui,
                    )
                    .await;
                }
            },
            event = swarm.select_next_some() => {
                let ctx = HistoryContext {
                    open_output: output.as_ref(),
                    topic: &topic,
                    local_peer_id,
                    history: &mut history,
                    seen_messages: &mut seen_messages,
                    local_name: &config.name,
                    local_joined_at,
                    peer_names: &mut peer_names,
                    history_request_times: &mut history_request_times,
                    queue_request_times: &mut queue_request_times,
                    queue_assistance: &mut queue_assistance,
                    sync_announcements: &mut sync_announcements,
                    http_client: &http_client,
                    local_media: &mut local_media,
                    failed_audio_sessions: &mut failed_audio_sessions,
                    buffer_coordinator: &mut buffer_coordinator,
                    playback_health: &mut playback_health,
                    audio_player: &mut audio_player,
                    music: &mut music,
                };
                handle_swarm_event(
                    event,
                    &mut swarm,
                    &ui,
                    &mut connections,
                    &mut rendezvous_nodes,
                    &rendezvous_namespace,
                    &mut rendezvous_cookies,
                    &mut zero_peer_recovery,
                    ctx,
                )
                .await;
            }
        }
    }

    Ok(())
}

fn reconcile_media_references(
    swarm: &mut Network,
    music: &MusicState,
    buffer_coordinator: &BufferCoordinator,
) {
    if let Some(room) = swarm.room.clone() {
        let refs = music
            .queue
            .iter()
            .map(|q| &q.track)
            .chain(music.playback_state().and_then(|s| s.track.as_ref()))
            .chain(
                buffer_coordinator
                    .active()
                    .and_then(|o| o.state.track.as_ref()),
            )
            .flat_map(|t| crate::buffered_audio::references(&room, t))
            .collect::<HashSet<_>>();
        if refs != swarm.media.refs {
            swarm.media.retain_room(&room, &refs);
            swarm.media.refs = refs;
        }
    }
}

fn build_gossipsub(
    key: &libp2p::identity::Keypair,
    prefix: &'static str,
) -> Result<gossipsub::Behaviour> {
    let message_id_fn = |message: &gossipsub::Message| {
        let mut hasher = DefaultHasher::new();
        message.topic.hash(&mut hasher);
        message.source.hash(&mut hasher);
        message.data.hash(&mut hasher);
        gossipsub::MessageId::from(hasher.finish().to_string())
    };

    let config = gossipsub::ConfigBuilder::default()
        .protocol_id_prefix(prefix)
        .mesh_n(0)
        .mesh_n_low(0)
        .mesh_n_high(0)
        .mesh_outbound_min(0)
        .retain_scores(0)
        .gossip_lazy(0)
        .gossip_factor(0.0)
        .gossip_retransimission(0)
        .flood_publish(false)
        .validate_messages()
        .heartbeat_interval(Duration::from_secs(1))
        .validation_mode(gossipsub::ValidationMode::Strict)
        .message_id_fn(message_id_fn)
        .build()
        .map_err(|err| io::Error::other(err.to_string()))?;

    Ok(
        gossipsub::Behaviour::new(gossipsub::MessageAuthenticity::Signed(key.clone()), config)
            .map_err(io::Error::other)?,
    )
}

struct HistoryContext<'a> {
    open_output: Option<&'a player::OutputSettings>,
    topic: &'a gossipsub::IdentTopic,
    local_peer_id: PeerId,
    history: &'a mut Vec<ChatRecord>,
    seen_messages: &'a mut HashSet<String>,
    local_name: &'a str,
    local_joined_at: i64,
    peer_names: &'a mut HashMap<String, PeerNameClaim>,
    history_request_times: &'a mut HashMap<String, Instant>,
    queue_request_times: &'a mut HashMap<String, Instant>,
    queue_assistance: &'a mut queue_assist::Assistance,
    sync_announcements: &'a mut SyncAnnouncementState,
    http_client: &'a reqwest::Client,
    local_media: &'a mut LocalMediaResolver,
    failed_audio_sessions: &'a mut HashSet<String>,
    buffer_coordinator: &'a mut BufferCoordinator,
    playback_health: &'a mut PlaybackHealth,
    audio_player: &'a mut Option<player::AudioPlayer>,
    music: &'a mut MusicState,
}

async fn apply_connection_effects(
    swarm: &mut Network,
    connections: &mut ConnectionState,
    ui: &mpsc::Sender<UiEvent>,
    rendezvous_nodes: &HashSet<PeerId>,
    effects: Vec<ConnectionEffect>,
) {
    let should_send_peer_views = !effects.is_empty();
    let mut pending = VecDeque::from(effects);
    while let Some(effect) = pending.pop_front() {
        match effect {
            ConnectionEffect::Status(status) => send_status(ui, status).await,
            ConnectionEffect::ResetBackoff(_) => {}
            ConnectionEffect::DialDirect { peer_id, addresses } => {
                let dial_opts = DialOpts::peer_id(peer_id)
                    .addresses(addresses)
                    .condition(PeerCondition::Always)
                    .build();
                if let Err(err) = swarm.dial(dial_opts) {
                    pending.extend(connections.record_direct_promotion_failure(
                        peer_id,
                        format!("dial request failed: {err}"),
                        Instant::now(),
                    ));
                }
            }
            ConnectionEffect::CloseRelayConnections {
                peer_id,
                connection_ids,
                reason,
            } => {
                swarm.request_handoff(peer_id);
                let closed_relays = connection_ids
                    .into_iter()
                    .filter(|connection_id| {
                        swarm.handoff_ready(peer_id) && swarm.close_connection(*connection_id)
                    })
                    .count();
                if closed_relays > 0 {
                    let status = match reason {
                        RelayCloseReason::HandoffSettled => Event::info(
                            "network.handoff_verified",
                            "Peer delivery was verified. Releasing the fallback relay circuit.",
                        )
                        .reference("peer", peer_id)
                        .field("closed_circuits", closed_relays),
                    };
                    send_status(ui, status).await;
                }
            }
            ConnectionEffect::CloseEarlyDirectConnection {
                peer_id,
                connection_id,
            } => {
                if swarm.close_connection(connection_id) {
                    send_status(
                        ui,
                        Event::detail(
                            "network.direct_deferred",
                            "Direct handoff is waiting for the peer’s room subscription.",
                        )
                        .reference("peer", peer_id),
                    )
                    .await;
                } else {
                    send_status(
                        ui,
                        Event::detail(
                            "network.direct_deferred",
                            "Direct handoff is waiting for the peer’s room subscription.",
                        )
                        .reference("peer", peer_id),
                    )
                    .await;
                }
            }
        }
    }
    if should_send_peer_views {
        send_peer_views(ui, connections, rendezvous_nodes).await;
    }
}

async fn handle_swarm_event(
    event: SwarmEvent<BehaviourEvent>,
    swarm: &mut Network,
    ui: &mpsc::Sender<UiEvent>,
    connections: &mut ConnectionState,
    rendezvous_nodes: &mut HashSet<PeerId>,
    rendezvous_namespace: &rendezvous::Namespace,
    rendezvous_cookies: &mut HashMap<PeerId, rendezvous::Cookie>,
    zero_peer_recovery: &mut ZeroPeerRecovery,
    mut ctx: HistoryContext<'_>,
) {
    match event {
        SwarmEvent::NewListenAddr {
            listener_id,
            address,
        } => {
            swarm.reservation_listening(listener_id);
            swarm.listen_address_changed(&address);
            #[cfg(test)]
            let _ = ui
                .send(UiEvent::TestListenAddress(address.to_string()))
                .await;
            send_status(
                ui,
                Event::detail("network.listening", "A network listener is ready.")
                    .field("circuit", is_relay_address(&address)),
            )
            .await;
        }
        SwarmEvent::ExpiredListenAddr { address, .. } => swarm.listen_address_changed(&address),
        SwarmEvent::ListenerClosed {
            listener_id,
            reason,
            ..
        } => {
            if let Some(mut event) = swarm.reservation_closed(listener_id) {
                if let Err(err) = reason {
                    event = event.cause(err);
                }
                send_status(ui, event).await;
            }
        }
        SwarmEvent::ExternalAddrConfirmed { address } => {
            swarm.listen_address_changed(&address);
            send_status(
                ui,
                Event::detail(
                    "network.external_confirmed",
                    "An external address was confirmed.",
                ),
            )
            .await;
            if is_relay_address(&address) {
                register_with_rendezvous_nodes(swarm, rendezvous_nodes, rendezvous_namespace, ui)
                    .await;
            }
        }
        SwarmEvent::ExternalAddrExpired { address } => {
            swarm.listen_address_changed(&address);
            send_status(
                ui,
                Event::detail(
                    "network.external_expired",
                    "An advertised external address expired.",
                ),
            )
            .await;
        }
        SwarmEvent::ConnectionEstablished {
            peer_id,
            connection_id,
            endpoint,
            ..
        } => {
            let is_relayed =
                endpoint.is_relayed() || is_relay_address(endpoint.get_remote_address());
            let relay = swarm.observe_endpoint(connection_id, peer_id, &endpoint);
            if let Some(id) = circuit_relay_endpoint(endpoint.get_remote_address())
                .and_then(|relay| swarm.remember_relay(relay, false))
            {
                rendezvous_nodes.insert(id);
            }
            if !rendezvous_nodes.contains(&peer_id) {
                swarm.path_connected(connection_id, endpoint.get_remote_address());
                swarm.link(peer_id, connection_id, Some(!is_relayed));
            }
            let mut effects = connections.connection_established(
                peer_id,
                connection_id,
                is_relayed,
                rendezvous_nodes.contains(&peer_id),
                Instant::now(),
            );
            if let Some(relay) = relay {
                for effect in &mut effects {
                    if let ConnectionEffect::Status(event) = effect
                        && event.code == "network.circuit_connected"
                    {
                        *event = event.clone().reference("relay", relay);
                    }
                }
            }
            apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;

            if rendezvous_nodes.contains(&peer_id) {
                swarm.relay_connected(peer_id);
                swarm.schedule_relay_seeds();
                register_with_rendezvous_node(swarm, peer_id, rendezvous_namespace, ui).await;
                discover_rendezvous_node(
                    swarm,
                    peer_id,
                    rendezvous_namespace,
                    rendezvous_cookies.get(&peer_id),
                    ui,
                )
                .await;
            }

            let targets = PublishTargets { rendezvous_nodes };
            let count = connected_room_peer_count(swarm, rendezvous_nodes);

            if count > 0 && !rendezvous_nodes.contains(&peer_id) && zero_peer_recovery.finish() {
                schedule_sync_burst(ctx.sync_announcements);
                send_status(
                    ui,
                    Event::info(
                        "network.reconnected",
                        "Peer connectivity returned. Refreshing room history and queue state.",
                    )
                    .recovers("network.isolated"),
                )
                .await;
            }
            if let Err(err) = trigger_sync(swarm, &targets, &mut ctx) {
                send_status(
                    ui,
                    Event::warn(
                        "sync.summary_failed",
                        "Could not announce the local sync state.",
                    )
                    .cause(&err),
                )
                .await;
            }
            if let Err(err) = publish_music_snapshot_if_due(
                ctx.sync_announcements,
                swarm,
                ctx.topic,
                &targets,
                ctx.local_peer_id,
                ctx.music,
            ) {
                send_status(
                    ui,
                    Event::warn(
                        "sync.music_failed",
                        "Could not announce the current playback and queue state.",
                    )
                    .cause(&err),
                )
                .await;
            }
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            connection_id,
            endpoint,
            num_established,
            cause,
            ..
        } => {
            let was_relayed =
                endpoint.is_relayed() || is_relay_address(endpoint.get_remote_address());
            if was_relayed && cause.is_some() {
                swarm.circuit_failed(connection_id);
            }
            swarm.path_closed(connection_id);
            if num_established == 0 {
                swarm.forget_media_peer(peer_id);
            }
            swarm.link(peer_id, connection_id, None);
            let mut effects =
                connections.connection_closed(peer_id, connection_id, was_relayed, num_established);
            if let Some(cause) = cause {
                for effect in &mut effects {
                    if let ConnectionEffect::Status(entry) = effect {
                        *entry = entry.clone().cause(&cause);
                    }
                }
            }
            apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;

            if num_established == 0 {
                if forget_peer_name(peer_id, &mut *ctx.peer_names) {
                    send_peer_names(ui, &*ctx.peer_names).await;
                }
                let count = connected_room_peer_count(swarm, rendezvous_nodes);

                if count == 0
                    && !rendezvous_nodes.contains(&peer_id)
                    && zero_peer_recovery.start(Instant::now())
                {
                    send_status(
                        ui,
                        Event::warn(
                            "network.isolated",
                            "Peer connectivity was lost. Looking for a new route through discovery and relays."),
                    )
                    .await;
                }
                let peer_id = peer_id.to_string();
                if !swarm
                    .room
                    .as_ref()
                    .is_some_and(|r| swarm.directory.members(r).contains(&peer_id))
                {
                    ctx.music.remove_pending_peer(&peer_id);
                    let targets = PublishTargets { rendezvous_nodes };
                    if ctx
                        .buffer_coordinator
                        .remove_expected_peer(&peer_id, Instant::now())
                        .is_some()
                    {
                        if let Err(err) = resolve_buffer_operation(
                            ctx.buffer_coordinator,
                            ctx.music,
                            &mut *ctx.audio_player,
                            ctx.http_client,
                            ctx.local_media,
                            ctx.failed_audio_sessions,
                            swarm,
                            ctx.topic,
                            &targets,
                            ctx.local_peer_id,
                            ui,
                        )
                        .await
                        {
                            send_status(
                                ui,
                                Event::error(
                                    "playback.coordinate_failed",
                                    "Could not coordinate buffered playback.",
                                )
                                .cause(&err),
                            )
                            .await;
                        }
                        send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
                    }
                    if let Err(err) = maybe_start_pending_playback(
                        ctx.music,
                        swarm,
                        ctx.topic,
                        &targets,
                        ctx.local_peer_id,
                        ui,
                    )
                    .await
                    {
                        send_status(
                            ui,
                            Event::error(
                                "playback.start_failed",
                                "Could not start synchronized playback.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                }
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Mdns(mdns::Event::Discovered(list))) => {
            let mut discovered = false;
            for (peer_id, address) in list {
                if rendezvous_nodes.contains(&peer_id) {
                    continue;
                }
                discovered = true;
                swarm.bootstrap_dial(peer_id, vec![address.clone()]);
                let effects =
                    connections.learn_direct_addresses(peer_id, [address], Instant::now());
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
                send_status(
                    ui,
                    Event::detail("network.lan_found", "LAN discovery found a peer.")
                        .reference("peer", peer_id),
                )
                .await;
            }
            if discovered {
                let targets = PublishTargets { rendezvous_nodes };
                if let Err(err) = trigger_sync(swarm, &targets, &mut ctx) {
                    send_status(
                        ui,
                        Event::warn(
                            "sync.summary_failed",
                            "Could not announce the local sync state.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
                if let Err(err) = publish_music_snapshot_if_due(
                    ctx.sync_announcements,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    ctx.music,
                ) {
                    send_status(
                        ui,
                        Event::warn(
                            "sync.music_failed",
                            "Could not announce the current playback and queue state.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Mdns(mdns::Event::Expired(list))) => {
            for (peer_id, address) in list {
                if connections.forget_direct_address(peer_id, address) {
                    send_peer_views(ui, connections, rendezvous_nodes).await;
                }
                if forget_peer_name(peer_id, &mut *ctx.peer_names) {
                    send_peer_names(ui, &*ctx.peer_names).await;
                }

                send_status(
                    ui,
                    Event::detail("network.lan_expired", "A peer’s LAN advertisement expired.")
                        .reference("peer", peer_id),
                )
                .await;
            }
        }
        // Discovery can re-emit addresses long after the last socket closed.
        // Bootstrap dials use the original mDNS or rendezvous event.
        SwarmEvent::NewExternalAddrOfPeer { peer_id, address } if swarm.is_connected(&peer_id) => {
            let effects = connections.learn_direct_addresses(peer_id, [address], Instant::now());
            apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received {
            peer_id,
            info,
            ..
        })) if swarm.is_connected(&peer_id) => {
            swarm.media_identified(peer_id, &info);
            let effects =
                connections.learn_direct_addresses(peer_id, info.listen_addrs, Instant::now());
            apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Error {
            peer_id,
            error,
            ..
        })) => {
            send_status(
                ui,
                Event::detail(
                    "network.identify_failed",
                    "Could not exchange peer capabilities.",
                )
                .reference("peer", peer_id)
                .cause(error),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Rendezvous(
            rendezvous::client::Event::Registered {
                rendezvous_node,
                ttl,
                ..
            },
        )) => {
            send_status(
                ui,
                Event::detail(
                    "network.registered",
                    "Registered with the discovery server.",
                )
                .reference("peer", rendezvous_node)
                .field("ttl_seconds", ttl)
                .recovers("network.register_failed"),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Rendezvous(
            rendezvous::client::Event::RegisterFailed {
                rendezvous_node,
                error,
                ..
            },
        )) => {
            send_status(
                ui,
                Event::warn(
                    "network.register_failed",
                    "The discovery server declined registration.",
                )
                .reference("peer", rendezvous_node)
                .label("response", &format!("{error:?}")),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Rendezvous(
            rendezvous::client::Event::Discovered {
                rendezvous_node,
                registrations,
                cookie,
            },
        )) => {
            rendezvous_cookies.insert(rendezvous_node, cookie);
            let count = dial_rendezvous_registrations(
                swarm,
                connections,
                ctx.local_peer_id,
                registrations,
                ui,
                rendezvous_nodes,
            )
            .await;
            send_status(
                ui,
                Event::detail(
                    "network.discovered",
                    "Received peer candidates from the discovery server.",
                )
                .reference("peer", rendezvous_node)
                .field("candidates", count),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Rendezvous(
            rendezvous::client::Event::DiscoverFailed {
                rendezvous_node,
                error,
                ..
            },
        )) => {
            send_status(
                ui,
                Event::warn(
                    "network.discovery_failed",
                    "Could not fetch peer candidates from the discovery server.",
                )
                .reference("peer", rendezvous_node)
                .label("response", &format!("{error:?}")),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Rendezvous(rendezvous::client::Event::Expired {
            peer,
        })) => {
            send_status(
                ui,
                Event::detail(
                    "network.registration_expired",
                    "A discovery registration expired.",
                )
                .reference("peer", peer),
            )
            .await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Gossipsub(gossipsub::Event::Subscribed {
            peer_id,
            topic,
        })) => {
            if topic == ctx.topic.hash() {
                let effects = connections.chat_subscribed(peer_id, Instant::now());
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
                let targets = PublishTargets { rendezvous_nodes };
                if let Err(err) = trigger_sync(swarm, &targets, &mut ctx) {
                    send_status(
                        ui,
                        Event::warn(
                            "sync.summary_failed",
                            "Could not announce the local sync state.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Gossipsub(gossipsub::Event::Unsubscribed {
            peer_id,
            topic,
        })) => {
            if topic == ctx.topic.hash() {
                let effects = connections.chat_unsubscribed(peer_id);
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Gossipsub(
            gossipsub::Event::GossipsubNotSupported { peer_id },
        )) if !rendezvous_nodes.contains(&peer_id) => {
            send_status(
                ui,
                Event::warn(
                    "network.incompatible",
                    "This peer does not support the room messaging protocol.",
                )
                .reference("peer", peer_id),
            )
            .await;
        }
        SwarmEvent::Behaviour(
            BehaviourEvent::Gossipsub(gossipsub::Event::SlowPeer { peer_id, .. })
            | BehaviourEvent::Alternate(gossipsub::Event::SlowPeer { peer_id, .. }),
        ) => {
            send_status(
                ui,
                Event::warn(
                    "network.congested",
                    "A peer is falling behind on room messages. Checking alternate routes.",
                )
                .reference("peer", peer_id),
            )
            .await;
            swarm.congestion(peer_id);
            let targets = PublishTargets { rendezvous_nodes };
            if ctx
                .buffer_coordinator
                .remove_expected_peer(&peer_id.to_string(), Instant::now())
                .is_some()
            {
                send_status(
                    ui,
                    Event::info(
                        "playback.slow_peer",
                        "A slow peer was removed from this preparation’s readiness count.",
                    )
                    .reference("peer", peer_id),
                )
                .await;
                if let Err(err) = resolve_buffer_operation(
                    ctx.buffer_coordinator,
                    ctx.music,
                    &mut *ctx.audio_player,
                    ctx.http_client,
                    ctx.local_media,
                    ctx.failed_audio_sessions,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    ui,
                )
                .await
                {
                    send_status(
                        ui,
                        Event::error(
                            "playback.coordinate_failed",
                            "Could not coordinate buffered playback.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
                send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Voice(e)) => swarm.receive_voice(e),
        SwarmEvent::Behaviour(BehaviourEvent::Media(e)) => {
            swarm.media_event(e, ctx.audio_player.as_ref())
        }
        SwarmEvent::Behaviour(BehaviourEvent::Capacity(e)) => swarm.capacity_event(e),
        SwarmEvent::Behaviour(BehaviourEvent::Directory(e)) => swarm.exchange(e),
        SwarmEvent::Behaviour(BehaviourEvent::Ping(e)) => swarm.ping(e),
        SwarmEvent::Behaviour(
            event @ (BehaviourEvent::Alternate(gossipsub::Event::Message { .. })
            | BehaviourEvent::Gossipsub(gossipsub::Event::Message { .. })),
        ) => {
            let (i, event) = match event {
                BehaviourEvent::Gossipsub(e) => (0, e),
                BehaviourEvent::Alternate(e) => (1, e),
                _ => unreachable!(),
            };
            if let gossipsub::Event::Message {
                propagation_source,
                message_id,
                message,
            } = event
            {
                if let Some((peer, wire)) =
                    swarm.receive(i, propagation_source, message_id, message)
                {
                    apply_wire_message(peer, wire, swarm, rendezvous_nodes, ui, &mut ctx).await;
                }
            }
        }
        SwarmEvent::Behaviour(BehaviourEvent::Relay(event)) => {
            let record = match event {
                relay::client::Event::ReservationReqAccepted {
                    relay_peer_id,
                    renewal,
                    ..
                } => Event::detail(
                    "network.relay_reserved",
                    "An inbound relay route is reserved.",
                )
                .reference("peer", relay_peer_id)
                .field("renewal", renewal),
                relay::client::Event::OutboundCircuitEstablished { relay_peer_id, .. } => {
                    Event::detail(
                        "network.outbound_circuit",
                        "An outbound relay circuit opened.",
                    )
                    .reference("peer", relay_peer_id)
                }
                relay::client::Event::InboundCircuitEstablished { src_peer_id, .. } => {
                    Event::detail(
                        "network.inbound_circuit",
                        "An inbound relay circuit opened.",
                    )
                    .reference("peer", src_peer_id)
                }
            };
            send_status(ui, record).await;
        }
        SwarmEvent::Behaviour(BehaviourEvent::Dcutr(event)) => match event.result {
            Ok(_) => {
                let mut effects = connections.dcutr_succeeded(event.remote_peer_id);
                effects.push(ConnectionEffect::Status(
                    Event::info("network.direct_upgrade", "Direct NAT traversal succeeded.")
                        .reference("peer", event.remote_peer_id)
                        .recovers("network.promotion_failed"),
                ));
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
            }
            Err(err) => {
                let effects =
                    connections.dcutr_failed(event.remote_peer_id, err.to_string(), Instant::now());
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
            }
        },
        SwarmEvent::OutgoingConnectionError {
            peer_id,
            error,
            connection_id,
            ..
        } => {
            if let Some(event) = swarm.relay_dial_failed(connection_id) {
                send_status(ui, event.cause(error)).await;
                return;
            }
            if swarm.path_closed(connection_id) || swarm.retry_relay(connection_id) {
                return;
            }
            if let Some(peer_id) = peer_id {
                let effects = connections.outgoing_connection_error(
                    peer_id,
                    format!("outgoing direct dial failed: {error}"),
                    Instant::now(),
                );
                apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
            } else {
                send_status(
                    ui,
                    Event::detail(
                        "network.dial_failed",
                        "An outgoing connection attempt failed.",
                    )
                    .cause(error),
                )
                .await;
            }
        }
        _ => {}
    }
}

async fn retry_direct_promotions(
    swarm: &mut Network,
    connections: &mut ConnectionState,
    ui: &mpsc::Sender<UiEvent>,
    rendezvous_nodes: &HashSet<PeerId>,
) {
    let effects = connections.promotion_tick(Instant::now());
    apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
}

async fn retry_gossip_warmup_promotions(
    swarm: &mut Network,
    connections: &mut ConnectionState,
    ui: &mpsc::Sender<UiEvent>,
    rendezvous_nodes: &HashSet<PeerId>,
) {
    let effects = connections.warmup_tick(Instant::now());
    apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
}

async fn run_zero_peer_recovery(
    swarm: &mut Network,
    rendezvous_nodes: &HashSet<PeerId>,
    namespace: &rendezvous::Namespace,
    rendezvous_cookies: &HashMap<PeerId, rendezvous::Cookie>,
    sync_announcements: &mut SyncAnnouncementState,
    ui: &mpsc::Sender<UiEvent>,
) {
    // The overlay maintains each relay independently, even while isolated.
    register_with_rendezvous_nodes(swarm, rendezvous_nodes, namespace, ui).await;
    discover_rendezvous_peers(
        swarm,
        rendezvous_nodes,
        namespace,
        rendezvous_cookies,
        RendezvousDiscoverMode::Full,
        ui,
    )
    .await;
    schedule_sync_burst(sync_announcements);
}

async fn register_with_rendezvous_nodes(
    swarm: &mut Network,
    rendezvous_nodes: &HashSet<PeerId>,
    namespace: &rendezvous::Namespace,
    ui: &mpsc::Sender<UiEvent>,
) {
    for rendezvous_node in rendezvous_nodes {
        if is_peer_connected(swarm, *rendezvous_node) {
            register_with_rendezvous_node(swarm, *rendezvous_node, namespace, ui).await;
        }
    }
}

async fn register_with_rendezvous_node(
    swarm: &mut Network,
    rendezvous_node: PeerId,
    namespace: &rendezvous::Namespace,
    ui: &mpsc::Sender<UiEvent>,
) {
    if !has_external_addresses(swarm) {
        send_status(
            ui,
            Event::detail(
                "network.register_deferred",
                "Registration is waiting for a confirmed external address.",
            )
            .reference("peer", rendezvous_node),
        )
        .await;
        return;
    }

    match swarm.behaviour_mut().rendezvous.register(
        namespace.clone(),
        rendezvous_node,
        Some(RENDEZVOUS_TTL_SECONDS),
    ) {
        Ok(()) => {
            send_status(
                ui,
                Event::detail("network.registering", "Requesting discovery registration.")
                    .reference("peer", rendezvous_node),
            )
            .await;
        }
        Err(err) => {
            send_status(
                ui,
                Event::warn(
                    "network.register_failed",
                    "Could not request discovery registration.",
                )
                .reference("peer", rendezvous_node)
                .cause(format!("{err:?}")),
            )
            .await;
        }
    }
}

async fn unregister_from_rendezvous_nodes(
    swarm: &mut Network,
    rendezvous_nodes: &HashSet<PeerId>,
    namespace: &rendezvous::Namespace,
    ui: &mpsc::Sender<UiEvent>,
) {
    let connected_nodes = rendezvous_nodes
        .iter()
        .copied()
        .filter(|peer_id| is_peer_connected(swarm, *peer_id))
        .collect::<Vec<_>>();
    swarm.change_room(None);
    swarm.tick(ui).await;
    for rendezvous_node in connected_nodes {
        swarm
            .behaviour_mut()
            .rendezvous
            .unregister(namespace.clone(), rendezvous_node);
        send_status(
            ui,
            Event::detail(
                "network.unregistering",
                "Releasing the discovery registration.",
            )
            .reference("peer", rendezvous_node),
        )
        .await;
    }

    let grace = time::sleep(RENDEZVOUS_UNREGISTER_GRACE);
    tokio::pin!(grace);
    loop {
        tokio::select! {
            _ = &mut grace => break,
            event = swarm.select_next_some() => {
                match event { SwarmEvent::Behaviour(BehaviourEvent::Directory(e))=>swarm.exchange(e),_=>{} }
            }
        }
    }
}

async fn discover_rendezvous_peers(
    swarm: &mut Network,
    rendezvous_nodes: &HashSet<PeerId>,
    namespace: &rendezvous::Namespace,
    rendezvous_cookies: &HashMap<PeerId, rendezvous::Cookie>,
    mode: RendezvousDiscoverMode,
    ui: &mpsc::Sender<UiEvent>,
) {
    for rendezvous_node in rendezvous_nodes {
        if is_peer_connected(swarm, *rendezvous_node) {
            discover_rendezvous_node(
                swarm,
                *rendezvous_node,
                namespace,
                rendezvous_cookie_for_mode(mode, rendezvous_cookies, rendezvous_node),
                ui,
            )
            .await;
        }
    }
}

fn rendezvous_cookie_for_mode<'a>(
    mode: RendezvousDiscoverMode,
    cookies: &'a HashMap<PeerId, rendezvous::Cookie>,
    rendezvous_node: &PeerId,
) -> Option<&'a rendezvous::Cookie> {
    match mode {
        RendezvousDiscoverMode::Incremental => cookies.get(rendezvous_node),
        RendezvousDiscoverMode::Full => None,
    }
}

async fn discover_rendezvous_node(
    swarm: &mut Network,
    rendezvous_node: PeerId,
    namespace: &rendezvous::Namespace,
    cookie: Option<&rendezvous::Cookie>,
    ui: &mpsc::Sender<UiEvent>,
) {
    swarm.behaviour_mut().rendezvous.discover(
        Some(namespace.clone()),
        cookie.cloned(),
        None,
        rendezvous_node,
    );
    send_status(
        ui,
        Event::detail(
            "network.discovery_requested",
            "Requested peer candidates from the discovery server.",
        )
        .reference("peer", rendezvous_node),
    )
    .await;
}

async fn dial_rendezvous_registrations(
    swarm: &mut Network,
    connections: &mut ConnectionState,
    local_peer_id: PeerId,
    registrations: Vec<rendezvous::Registration>,
    ui: &mpsc::Sender<UiEvent>,
    rendezvous_nodes: &HashSet<PeerId>,
) -> usize {
    let mut discovered = 0;
    for registration in registrations {
        let peer_id = registration.record.peer_id();
        if peer_id == local_peer_id || rendezvous_nodes.contains(&peer_id) {
            continue;
        }

        let addresses = registration
            .record
            .addresses()
            .iter()
            .filter_map(|address| normalize_peer_address(peer_id, address.clone()))
            .collect::<Vec<_>>();
        if addresses.is_empty() {
            continue;
        }
        discovered += 1;
        swarm.remember_circuits(peer_id, &addresses);

        if is_peer_connected(swarm, peer_id) {
            let effects = connections.learn_direct_addresses(peer_id, addresses, Instant::now());
            apply_connection_effects(swarm, connections, ui, rendezvous_nodes, effects).await;
            continue;
        }

        if swarm.reachable_without_seed(peer_id) {
            continue;
        }
        if swarm.at_bootstrap_budget()
            && (swarm.directory.records.contains_key(&peer_id.to_string())
                || swarm
                    .network_info()
                    .connection_counters()
                    .num_pending_outgoing()
                    >= 4)
        {
            continue;
        }
        let address_count = addresses.len();
        match swarm.dial_ranked(
            peer_id,
            prioritize_multiaddrs(addresses),
            PeerCondition::DisconnectedAndNotDialing,
        ) {
            Ok(()) => {
                send_status(
                    ui,
                    Event::detail(
                        "network.discovered_dial",
                        "Connecting to a discovered peer.",
                    )
                    .reference("peer", peer_id)
                    .field("candidates", address_count),
                )
                .await;
            }
            Err(err) => {
                send_status(
                    ui,
                    Event::detail(
                        "network.discovered_failed",
                        "Could not reach a discovered peer.",
                    )
                    .reference("peer", peer_id)
                    .cause(&err),
                )
                .await;
            }
        }
    }

    discovered
}

fn is_peer_connected(swarm: &Network, peer_id: PeerId) -> bool {
    swarm
        .connected_peers()
        .any(|connected| *connected == peer_id)
}

fn connected_room_peer_count(swarm: &Network, rendezvous_nodes: &HashSet<PeerId>) -> usize {
    swarm
        .connected_peers()
        .filter(|peer_id| !rendezvous_nodes.contains(peer_id))
        .count()
}

fn has_external_addresses(swarm: &Network) -> bool {
    swarm.external_addresses().next().is_some()
}

fn publish_history_summary(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    history: &[ChatRecord],
) -> Result<()> {
    let summary = WireMessage::HistorySummary {
        peer_id: local_peer_id.to_string(),
        count: history.len(),
        digest: history_digest(history),
        newest_at: history
            .last()
            .map(|record| normalize_timestamp_micros(record.sent_at)),
        nonce: new_nonce(local_peer_id),
    };
    publish_room_wire(swarm, topic, targets, &summary)
}

fn publish_name_claim(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    local_name: &str,
    local_joined_at: i64,
) -> Result<()> {
    let claim = WireMessage::NameClaim {
        peer_id: local_peer_id.to_string(),
        name: local_name.to_string(),
        joined_at: Some(local_joined_at),
        nonce: new_nonce(local_peer_id),
    };
    publish_room_wire(swarm, topic, targets, &claim)
}

fn publish_presence_and_history(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    local_name: &str,
    local_joined_at: i64,
    history: &[ChatRecord],
) -> Result<()> {
    publish_name_claim(
        swarm,
        topic,
        targets,
        local_peer_id,
        local_name,
        local_joined_at,
    )?;
    publish_history_summary(swarm, topic, targets, local_peer_id, history)
}

fn queue_digest(queue: &VecDeque<QueueItem>) -> u64 {
    let mut hasher = DefaultHasher::new();
    for item in queue {
        item.item_id.hash(&mut hasher);
    }
    hasher.finish()
}

fn publish_queue_summary(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    queue_version: u64,
    queue_updated_at: i64,
    queue: &VecDeque<QueueItem>,
) -> Result<()> {
    if queue_version == 0 && queue.is_empty() {
        return Ok(());
    }

    let summary = WireMessage::QueueSummary {
        peer_id: local_peer_id.to_string(),
        version: queue_version,
        updated_at_micros: queue_updated_at,
        item_count: queue.len(),
        digest: Some(queue_digest(queue)),
        nonce: new_nonce(local_peer_id),
    };
    publish_room_wire(swarm, topic, targets, &summary)
}

fn publish_sync_summary(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    local_name: &str,
    local_joined_at: i64,
    history: &[ChatRecord],
    queue_version: u64,
    queue_updated_at: i64,
    queue: &VecDeque<QueueItem>,
) -> Result<()> {
    publish_presence_and_history(
        swarm,
        topic,
        targets,
        local_peer_id,
        local_name,
        local_joined_at,
        history,
    )?;
    publish_queue_summary(
        swarm,
        topic,
        targets,
        local_peer_id,
        queue_version,
        queue_updated_at,
        queue,
    )
}

fn trigger_sync(
    swarm: &mut Network,
    targets: &PublishTargets<'_>,
    ctx: &mut HistoryContext<'_>,
) -> Result<()> {
    let now = Instant::now();
    if should_publish_immediate_sync(ctx.sync_announcements, now) {
        publish_sync_summary(
            swarm,
            ctx.topic,
            targets,
            ctx.local_peer_id,
            ctx.local_name,
            ctx.local_joined_at,
            ctx.history,
            ctx.music.queue_version,
            ctx.music.queue_updated_at,
            &ctx.music.queue,
        )?;
        ctx.sync_announcements.last_immediate = Some(now);
    }
    schedule_sync_burst(ctx.sync_announcements);
    Ok(())
}

fn should_publish_immediate_sync(state: &SyncAnnouncementState, now: Instant) -> bool {
    state
        .last_immediate
        .is_none_or(|last| now.saturating_duration_since(last) >= SYNC_IMMEDIATE_MIN_INTERVAL)
}

fn schedule_sync_burst(state: &mut SyncAnnouncementState) {
    if !state.pending.is_empty() {
        return;
    }
    let now = Instant::now();
    for delay in [
        Duration::from_millis(300),
        Duration::from_millis(900),
        Duration::from_millis(1800),
    ] {
        state.pending.push_back(now + delay);
    }
}

fn publish_pending_sync_summaries(
    state: &mut SyncAnnouncementState,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    local_name: &str,
    local_joined_at: i64,
    history: &[ChatRecord],
    queue_version: u64,
    queue_updated_at: i64,
    queue: &VecDeque<QueueItem>,
) -> Result<()> {
    let now = Instant::now();
    while state
        .pending
        .front()
        .is_some_and(|deadline| *deadline <= now)
    {
        state.pending.pop_front();
        publish_sync_summary(
            swarm,
            topic,
            targets,
            local_peer_id,
            local_name,
            local_joined_at,
            history,
            queue_version,
            queue_updated_at,
            queue,
        )?;
        state.last_immediate = Some(now);
    }
    Ok(())
}

async fn apply_wire_message(
    source_peer_id: PeerId,
    message: WireMessage,
    swarm: &mut Network,
    rendezvous_nodes: &HashSet<PeerId>,
    ui: &mpsc::Sender<UiEvent>,
    ctx: &mut HistoryContext<'_>,
) -> bool {
    let room = swarm.room.as_deref().unwrap_or_default();
    let valid = match &message {
        WireMessage::QueueState { state, .. } | WireMessage::QueueResponse { state, .. } => state
            .items
            .iter()
            .all(|q| crate::local_audio::valid_track(&q.track, room, Some(&q.requested_by))),
        WireMessage::PlaybackState { state, .. } | WireMessage::PlaybackPrepare { state, .. } => {
            state.track.as_ref().is_none_or(|t| {
                crate::local_audio::valid_track(t, room, state.track_requested_by.as_deref())
            })
        }
        _ => true,
    };
    if !valid {
        return false;
    }
    if let Err(reason) = validate_wire_source(&message, source_peer_id) {
        send_status(
            ui,
            Event::warn(
                "network.invalid_message",
                "Discarded a room message whose sender could not be verified.",
            )
            .reference("peer", source_peer_id)
            .label("reason", reason),
        )
        .await;
        return false;
    }

    let targets = PublishTargets { rendezvous_nodes };

    match message {
        WireMessage::Chat {
            id,
            peer_id,
            joined_at,
            seq,
            causal_frontier,
            name,
            text,
            sent_at,
        } => {
            apply_chat_message(
                ctx,
                ui,
                id,
                peer_id,
                joined_at,
                seq,
                causal_frontier,
                name,
                text,
                sent_at,
                source_peer_id,
            )
            .await;
            true
        }
        WireMessage::NameClaim {
            peer_id,
            name,
            joined_at,
            ..
        } => {
            if let Some(peer_id) = parse_peer_id(&peer_id) {
                if remember_peer_name(
                    peer_id,
                    &name,
                    ctx.local_peer_id,
                    &mut *ctx.peer_names,
                    joined_at,
                )
                .await
                {
                    send_peer_names(ui, &*ctx.peer_names).await;
                }
                true
            } else {
                false
            }
        }
        WireMessage::HistorySummary {
            peer_id,
            count,
            newest_at,
            digest,
            ..
        } => {
            let local_peer_id = ctx.local_peer_id.to_string();
            if peer_id != local_peer_id
                && (history_summary_is_newer(ctx.history, count, newest_at)
                    || (count > 0 && digest != history_digest(ctx.history)))
                && should_request_history(ctx.history_request_times, &peer_id)
            {
                let request = WireMessage::HistoryRequest {
                    requester: local_peer_id,
                    target: peer_id.clone(),
                    known_count: ctx.history.len(),
                    known_ids: ctx.history.iter().map(|r| r.id.clone()).collect(),
                    nonce: new_nonce(ctx.local_peer_id),
                };

                match publish_room_wire_with_outcome(swarm, ctx.topic, &request) {
                    Ok(RoomPublishOutcome::Published) => {
                        ctx.history_request_times
                            .insert(peer_id.clone(), Instant::now());
                        send_status(
                            ui,
                            Event::detail(
                                "sync.history_requested",
                                "Requested missing chat history.",
                            )
                            .reference("peer", &peer_id),
                        )
                        .await;
                    }
                    Ok(RoomPublishOutcome::NoSubscribers) => {
                        send_status(
                            ui,
                            Event::detail(
                                "sync.history_no_route",
                                "History synchronization is waiting for a room subscriber.",
                            ),
                        )
                        .await;
                    }
                    Ok(RoomPublishOutcome::Congested) => {
                        send_status(
                            ui,
                            Event::warn(
                                "sync.history_congested",
                                "History synchronization is delayed because peer queues are full.",
                            ),
                        )
                        .await;
                    }
                    Err(err) => {
                        send_status(
                            ui,
                            Event::warn("sync.history_failed", "Could not exchange chat history.")
                                .cause(&err),
                        )
                        .await;
                    }
                }
            }
            true
        }
        WireMessage::HistoryRequest {
            requester,
            target,
            known_ids,
            ..
        } => {
            let local_peer_id = ctx.local_peer_id.to_string();
            if target == local_peer_id
                && requester != local_peer_id
                && known_ids.len() <= MAX_MESSAGES
            {
                for messages in history_pages(ctx.history, &known_ids) {
                    let response = WireMessage::HistoryResponse {
                        target: Some(requester.clone()),
                        messages,
                        nonce: new_nonce(ctx.local_peer_id),
                    };
                    match publish_room_wire_with_outcome(swarm, ctx.topic, &response) {
                        Ok(RoomPublishOutcome::Published) => {}
                        Ok(RoomPublishOutcome::NoSubscribers) => {
                            send_status(
                                ui,
                                Event::detail(
                                    "sync.history_no_route",
                                    "History synchronization is waiting for a room subscriber.",
                                ),
                            )
                            .await;
                            break;
                        }
                        Ok(RoomPublishOutcome::Congested) => {
                            send_status(
                                ui,
                                Event::warn(
                                    "sync.history_congested",
                                    "History synchronization is delayed because peer queues are full."),
                            )
                            .await;
                            break;
                        }
                        Err(err) => {
                            send_status(
                                ui,
                                Event::warn(
                                    "sync.history_failed",
                                    "Could not exchange chat history.",
                                )
                                .cause(&err),
                            )
                            .await;
                            break;
                        }
                    }
                }
            }
            true
        }
        WireMessage::HistoryResponse {
            target, messages, ..
        } => {
            let local_peer_id = ctx.local_peer_id.to_string();
            let is_for_me = match target.as_deref() {
                Some(target) => target == local_peer_id,
                None => true,
            };

            if is_for_me {
                let mut added = 0;
                let mut names_changed = false;
                for record in messages {
                    if let Some(peer_id) = parse_peer_id(&record.peer_id) {
                        names_changed |= remember_peer_name(
                            peer_id,
                            &record.author,
                            ctx.local_peer_id,
                            &mut *ctx.peer_names,
                            record.joined_at,
                        )
                        .await;
                    }

                    if insert_record(ctx.history, ctx.seen_messages, record) {
                        added += 1;
                    }
                }

                if names_changed {
                    send_peer_names(ui, &*ctx.peer_names).await;
                }
                if added > 0 {
                    send_history_snapshot(ui, ctx.history).await;
                    send_status(
                        ui,
                        Event::detail("sync.history_merged", "Merged missing chat history.")
                            .field("added", added)
                            .field("total", ctx.history.len()),
                    )
                    .await;
                }
            }
            true
        }
        WireMessage::QueueLookupRequest {
            target,
            nonce,
            query,
        } => {
            if target == ctx.local_peer_id.to_string()
                && source_peer_id != ctx.local_peer_id
                && swarm.members().contains(&source_peer_id.to_string())
            {
                ctx.queue_assistance.serve(
                    source_peer_id,
                    nonce,
                    query,
                    ctx.local_media,
                    ctx.http_client,
                );
            }
            true
        }
        WireMessage::QueueLookupResponse {
            target,
            nonce,
            result,
        } => {
            if target == ctx.local_peer_id.to_string()
                && swarm.members().contains(&source_peer_id.to_string())
                && ctx.queue_assistance.receive(source_peer_id, nonce, result)
            {
                send_status(
                    ui,
                    Event::detail(
                        "queue.lookup_assisted",
                        "A room member supplied the public song details.",
                    ),
                )
                .await;
            }
            true
        }
        WireMessage::QueueSummary {
            peer_id,
            version,
            updated_at_micros,
            digest,
            ..
        } => {
            let local_peer_id = ctx.local_peer_id.to_string();
            if peer_id != local_peer_id
                && (is_queue_state_newer(
                    version,
                    updated_at_micros,
                    ctx.music.queue_version,
                    ctx.music.queue_updated_at,
                ) || digest.is_some_and(|d| d != queue_digest(&ctx.music.queue)))
            {
                request_peer_queue(ui, ctx, swarm, &peer_id).await;
            }
            true
        }
        WireMessage::QueueRequest {
            requester,
            target,
            known_version,
            known_updated_at_micros,
            known_digest,
            ..
        } => {
            let local_peer_id = ctx.local_peer_id.to_string();
            if target == local_peer_id
                && requester != local_peer_id
                && (is_queue_state_newer(
                    ctx.music.queue_version,
                    ctx.music.queue_updated_at,
                    known_version,
                    known_updated_at_micros,
                ) || known_digest.is_some_and(|d| d != queue_digest(&ctx.music.queue)))
            {
                let response = WireMessage::QueueResponse {
                    target: requester.clone(),
                    state: build_queue_state(ctx.local_peer_id, ctx.music),
                    nonce: new_nonce(ctx.local_peer_id),
                };

                match publish_room_wire_with_outcome(swarm, ctx.topic, &response) {
                    Ok(RoomPublishOutcome::Published) => {
                        send_status(
                            ui,
                            Event::detail("sync.queue_sent", "Sent the current queue.")
                                .field("items", ctx.music.queue.len()),
                        )
                        .await;
                    }
                    Ok(RoomPublishOutcome::NoSubscribers) => {
                        send_status(
                            ui,
                            Event::detail(
                                "sync.queue_no_route",
                                "Queue synchronization is waiting for a room subscriber.",
                            ),
                        )
                        .await;
                    }
                    Ok(RoomPublishOutcome::Congested) => {
                        send_status(
                            ui,
                            Event::warn(
                                "sync.queue_congested",
                                "Queue synchronization is delayed because peer queues are full.",
                            ),
                        )
                        .await;
                    }
                    Err(err) => {
                        send_status(
                            ui,
                            Event::warn(
                                "sync.queue_failed",
                                "Could not exchange the current queue.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                }
            }
            true
        }
        WireMessage::QueueResponse { target, state, .. } => {
            if target == ctx.local_peer_id.to_string() {
                if apply_remote_queue_state(ui, ctx, swarm, &targets, state).await {
                    if let Err(err) =
                        resolve_active_vote_after_queue_apply(ctx, swarm, &targets, ui).await
                    {
                        send_status(
                            ui,
                            Event::error(
                                "vote.apply_failed",
                                "Could not apply the room’s vote result.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                }
            }
            true
        }
        WireMessage::PlaybackState { state, ordered, .. } => {
            let state = normalize_remote_playback_state(
                &state,
                ctx.music.playback_state(),
                current_timestamp_micros(),
            );

            if state.leader_peer_id != ctx.local_peer_id.to_string()
                && should_apply_playback_state(ctx.music.playback_state(), &state, ordered)
            {
                // The next start can overtake both the last clock sample and
                // the idle commit for the previous song on the other tree.
                if ctx.music.playback_state().is_some_and(|s| {
                    s.session_id == state.session_id
                        && s.state_version == state.state_version
                        && s.leader_peer_id == state.leader_peer_id
                }) && (ctx.music.waiting_for_leader
                    || preparing_another_session(ctx.buffer_coordinator, &state))
                {
                    return true;
                }
                if state.track.is_none() {
                    ctx.failed_audio_sessions.clear();
                }
                // Update room truth, but preserve the decoder and its operation-scoped
                // readiness report if a predecessor snapshot arrives on the slower tree.
                if ctx.buffer_coordinator.active().is_some_and(|op| {
                    op.precedes_commit(&state)
                        || (state.track.is_none()
                            && op.kind == PlaybackBufferOperationKind::Start
                            && op.state.session_id != state.session_id)
                }) {
                    if ctx.music.set_playback_state(state.clone()).is_some() {
                        let _ = ui.send(UiEvent::Vote(None)).await;
                    }
                    send_playback_view(ui, &state).await;
                    return true;
                }
                abandon_local_buffer_operation(
                    ctx.buffer_coordinator,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    "superseded by remote playback",
                    ui,
                )
                .await;
                // A missed cancellation on the other tree must not pin the
                // player to a different session after an authoritative commit.
                if ctx.buffer_coordinator.active().is_some_and(|op| {
                    op.state.session_id != state.session_id
                        || op.state.leader_peer_id != state.leader_peer_id
                }) {
                    ctx.buffer_coordinator.clear();
                    let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
                }
                cancel_local_pending_playback(
                    ctx.music,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    "superseded by remote playback",
                );
                if playback_state_uses_failed_audio_session(ctx.failed_audio_sessions, &state) {
                    let first_commit = ctx
                        .music
                        .playback_state()
                        .is_none_or(|s| s.session_id != state.session_id);
                    if ctx.music.set_playback_state(state.clone()).is_some() {
                        let _ = ui.send(UiEvent::Vote(None)).await;
                    }
                    if ctx
                        .buffer_coordinator
                        .clear_matching_playback_state(&state)
                        .is_some()
                    {
                        let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
                    }
                    if first_commit {
                        send_unavailable_playback(ui, &state).await;
                    }
                    return true;
                }
                ctx.local_media.has_room_peers = swarm.members().len() > 1;
                match apply_remote_playback_state(
                    ctx.http_client,
                    ctx.local_media,
                    &mut *ctx.audio_player,
                    ctx.music,
                    &state,
                    ui,
                )
                .await
                {
                    Ok(()) => {
                        if let Some(op) =
                            ctx.buffer_coordinator.clear_matching_playback_state(&state)
                        {
                            send_status(
                                ui,
                                Event::info(
                                    "playback.confirmed",
                                    "The leader confirmed the prepared playback state.",
                                )
                                .reference("operation", &op.operation_id)
                                .reference("session", &op.state.session_id)
                                .recovers("playback.waiting"),
                            )
                            .await;
                            let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
                        }
                    }
                    Err(err) => {
                        if handle_local_audio_output_error(
                            &mut *ctx.audio_player,
                            ui,
                            "playback sync",
                            &err,
                        )
                        .await
                        {
                            return true;
                        }
                        send_status(
                            ui,
                            Event::error(
                                "playback.sync_failed",
                                "Could not synchronize local playback with the room.",
                            )
                            .reference("session", &state.session_id)
                            .cause(&err),
                        )
                        .await;
                        mark_local_audio_session_failed(
                            &mut *ctx.audio_player,
                            ctx.music,
                            ctx.failed_audio_sessions,
                            &state,
                            format!("playback sync failed: {err:#}"),
                            ui,
                        )
                        .await;
                    }
                }
            }
            true
        }
        WireMessage::PlaybackPrepare {
            state,
            expected_peers,
            ..
        } => {
            let state = normalize_remote_playback_state(
                &state,
                ctx.music.playback_state(),
                current_timestamp_micros(),
            );
            let is_expected = expected_peers.is_empty()
                || expected_peers.contains(&ctx.local_peer_id.to_string());
            if playback_state_uses_failed_audio_session(ctx.failed_audio_sessions, &state) {
                return true;
            }

            if state.leader_peer_id != ctx.local_peer_id.to_string()
                && is_expected
                && should_apply_playback_state(ctx.music.playback_state(), &state, false)
            {
                abandon_local_buffer_operation(
                    ctx.buffer_coordinator,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    "superseded by remote playback prepare",
                    ui,
                )
                .await;
                cancel_local_pending_playback(
                    ctx.music,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    "superseded by remote playback prepare",
                );
                match apply_playback_prepare(
                    ctx.open_output,
                    ctx.http_client,
                    ctx.local_media,
                    &mut *ctx.audio_player,
                    ctx.music,
                    &state,
                    ui,
                )
                .await
                {
                    Ok(ready) => {
                        if ready {
                            if let Err(err) = publish_playback_ready(
                                swarm,
                                ctx.topic,
                                &targets,
                                &state.session_id,
                                ctx.local_peer_id,
                            ) {
                                send_status(
                                    ui,
                                    Event::warn(
                                        "playback.ready_failed",
                                        "Could not announce playback readiness.",
                                    )
                                    .cause(&err),
                                )
                                .await;
                            }
                        }
                    }
                    Err(err) => {
                        send_status(
                            ui,
                            Event::error(
                                "playback.prepare_failed",
                                "Could not prepare audio for playback.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                }
            } else if !is_expected {
                send_status(
                    ui,
                    Event::detail(
                        "playback.other_listeners",
                        "The preparation was addressed to another group of listeners.",
                    ),
                )
                .await;
            }
            true
        }
        WireMessage::PlaybackReady {
            session_id,
            peer_id,
            ..
        } => {
            match ctx
                .music
                .mark_playback_ready(&session_id, &peer_id, ctx.local_peer_id)
            {
                PlaybackReadyOutcome::Marked { ready, expected } => {
                    send_status(
                        ui,
                        Event::detail(
                            "playback.peer_ready",
                            "A listener has buffered the requested audio.",
                        )
                        .reference("peer", &peer_id)
                        .field("ready", ready)
                        .field("expected", expected),
                    )
                    .await;
                }
                PlaybackReadyOutcome::Ignored => {}
            }

            if let Err(err) = maybe_start_pending_playback(
                ctx.music,
                swarm,
                ctx.topic,
                &targets,
                ctx.local_peer_id,
                ui,
            )
            .await
            {
                send_status(
                    ui,
                    Event::error(
                        "playback.start_failed",
                        "Could not start synchronized playback.",
                    )
                    .cause(&err),
                )
                .await;
            }
            true
        }
        WireMessage::PlaybackCancel {
            session_id,
            leader_peer_id,
            reason,
            ..
        } => {
            if leader_peer_id != ctx.local_peer_id.to_string()
                && ctx
                    .music
                    .playback_state()
                    .is_some_and(|s| s.leader_peer_id == leader_peer_id)
            {
                apply_playback_cancel(&mut *ctx.audio_player, ctx.music, &session_id, &reason, ui)
                    .await;
            }
            true
        }
        WireMessage::PlaybackBufferPrepare {
            queue_item_id,
            commit_version,
            ordered,
            operation_id,
            session_id,
            track_id,
            position_ms,
            kind,
            expected_peers,
            leader_peer_id,
            ..
        } => {
            if leader_peer_id == ctx.local_peer_id.to_string()
                || ctx
                    .buffer_coordinator
                    .is_retired(&leader_peer_id, &operation_id)
            {
                return true;
            }
            if let Some(version) = commit_version {
                let same_timeline = |state: &PlaybackState| {
                    state.session_id == session_id && state.leader_peer_id == leader_peer_id
                };
                if ctx
                    .music
                    .playback_state()
                    .is_some_and(|s| (ordered || same_timeline(s)) && s.state_version >= version)
                    || ctx.buffer_coordinator.active().is_some_and(|op| {
                        (ordered || same_timeline(&op.state)) && op.state.state_version > version
                    })
                {
                    return true;
                }
            }
            let expected = expected_peers.into_iter().collect::<HashSet<_>>();
            if !expected.is_empty() && !expected.contains(&ctx.local_peer_id.to_string()) {
                return true;
            }

            if ctx.failed_audio_sessions.contains(&session_id) {
                publish_playback_buffer_status(
                    swarm,
                    ctx.topic,
                    &targets,
                    &operation_id,
                    &session_id,
                    ctx.local_peer_id,
                    PlaybackBufferStatusKind::Failed,
                    None,
                    Some("local audio already failed for this session".to_string()),
                )
                .ok();
                return true;
            }

            if matches!(kind, PlaybackBufferOperationKind::Start) {
                // A fast prepare may overtake the append on the other tree.
                // Ask for the exact queue now so the next retry can participate.
                let Some(item) = ctx.music.queue.front().filter(|item| {
                    queue_item_id.as_ref().is_none_or(|id| id == &item.item_id)
                        && item.track.track_id == track_id
                }) else {
                    request_peer_queue(ui, ctx, swarm, &leader_peer_id).await;
                    return true;
                };
                if queue_start_leader(item, &swarm.listeners_in_room()) != Some(&leader_peer_id) {
                    return true;
                }
            } else if ctx.music.playback_state().is_some_and(|s| {
                s.session_id != session_id
                    || !s.track.as_ref().is_some_and(|t| t.track_id == track_id)
            }) {
                // A delayed seek/resume for a previous playback cannot reserve
                // a queued repeat of the same song.
                return true;
            }
            if matches!(kind, PlaybackBufferOperationKind::Start)
                && playback_state_resolves_buffer_prepare(
                    ctx.music.playback_state(),
                    &session_id,
                    &track_id,
                    &leader_peer_id,
                )
            {
                return true;
            }

            if let Some(local_status) = ctx.buffer_coordinator.status_for(
                &operation_id,
                &session_id,
                &ctx.local_peer_id.to_string(),
            ) {
                publish_playback_buffer_status(
                    swarm,
                    ctx.topic,
                    &targets,
                    &operation_id,
                    &session_id,
                    ctx.local_peer_id,
                    local_status.status,
                    local_status.buffered_until_ms,
                    local_status.error,
                )
                .ok();
                return true;
            }

            let Some(track) = find_buffer_track(ctx.music, &track_id).cloned() else {
                publish_playback_buffer_status(
                    swarm,
                    ctx.topic,
                    &targets,
                    &operation_id,
                    &session_id,
                    ctx.local_peer_id,
                    PlaybackBufferStatusKind::Failed,
                    None,
                    Some("track is not available locally".to_string()),
                )
                .ok();
                return true;
            };
            abandon_local_buffer_operation(
                ctx.buffer_coordinator,
                swarm,
                ctx.topic,
                &targets,
                ctx.local_peer_id,
                "superseded by remote buffer prepare",
                ui,
            )
            .await;
            let requester = if matches!(kind, PlaybackBufferOperationKind::Start) {
                ctx.music
                    .queue
                    .front()
                    .map(|item| item.requested_by.clone())
            } else {
                ctx.music
                    .playback_state()
                    .and_then(|state| state.track_requested_by.clone())
            };
            let state = PlaybackState {
                session_id: session_id.clone(),
                leader_peer_id: leader_peer_id.clone(),
                track: Some(track.clone()),
                track_requested_by: requester,
                state_version: commit_version.unwrap_or(0),
                issued_at_micros: current_timestamp_micros(),
                playing: false,
                position_ms,
                anchor_time_micros: current_timestamp_micros(),
                rate: 1.0,
            };
            ctx.buffer_coordinator.receive_remote_operation(
                operation_id.clone(),
                queue_item_id,
                state.clone(),
                kind,
                expected,
                BUFFER_OPERATION_TIMEOUT + BUFFER_COMMIT_GRACE,
                Instant::now(),
            );
            if let Some(op) = ctx.buffer_coordinator.active() {
                send_status(ui, prepare_wait(op)).await;
            }
            publish_playback_buffer_status(
                swarm,
                ctx.topic,
                &targets,
                &operation_id,
                &session_id,
                ctx.local_peer_id,
                PlaybackBufferStatusKind::Buffering,
                Some(position_ms),
                None,
            )
            .ok();
            let _ = ctx.buffer_coordinator.mark_status(
                &operation_id,
                &session_id,
                &ctx.local_peer_id.to_string(),
                PlaybackBufferStatusKind::Buffering,
                Some(position_ms),
                None,
                Instant::now(),
            );
            send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
            let audio_available = ensure_audio_output(
                &mut *ctx.audio_player,
                ctx.open_output,
                ui,
                "buffer prepare",
            )
            .await;
            if let Some(player) = ctx.audio_player.as_mut() {
                // A prepare can precede the next periodic membership refresh.
                ctx.local_media.has_room_peers = swarm.members().len() > 1;
                let prepare_result = ctx.local_media.prepare_stream(
                    player,
                    ctx.http_client,
                    Some(operation_id.clone()),
                    session_id.clone(),
                    &track,
                    position_ms,
                );
                if let Err(err) = prepare_result {
                    let _ = ctx.buffer_coordinator.mark_status(
                        &operation_id,
                        &session_id,
                        &ctx.local_peer_id.to_string(),
                        PlaybackBufferStatusKind::Failed,
                        None,
                        Some(format!("stream prepare failed: {err:#}")),
                        Instant::now(),
                    );
                    publish_playback_buffer_status(
                        swarm,
                        ctx.topic,
                        &targets,
                        &operation_id,
                        &session_id,
                        ctx.local_peer_id,
                        PlaybackBufferStatusKind::Failed,
                        None,
                        Some(format!("stream prepare failed: {err:#}")),
                    )
                    .ok();
                    send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
                }
            } else {
                let buffered_until = Some(
                    position_ms
                        .saturating_add(BUFFER_READY_WINDOW_MS)
                        .min(track.duration_ms),
                );
                let _ = ctx.buffer_coordinator.mark_status(
                    &operation_id,
                    &session_id,
                    &ctx.local_peer_id.to_string(),
                    PlaybackBufferStatusKind::Ready,
                    buffered_until,
                    None,
                    Instant::now(),
                );
                publish_playback_buffer_status(
                    swarm,
                    ctx.topic,
                    &targets,
                    &operation_id,
                    &session_id,
                    ctx.local_peer_id,
                    PlaybackBufferStatusKind::Ready,
                    buffered_until,
                    None,
                )
                .ok();
                if !audio_available {
                    send_status(
                        ui,
                        Event::detail(
                            "output.ready_without_device",
                            "Reported ready so other listeners can continue while local output is unavailable."),
                    )
                    .await;
                }
                send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
            }
            true
        }
        WireMessage::PlaybackBufferStatus {
            operation_id,
            session_id,
            peer_id,
            status,
            buffered_until_ms,
            error,
            ..
        } => {
            let error = error
                .as_deref()
                .and_then(Event::cause_label)
                .map(str::to_owned);
            let peer_status = BufferPeerStatus {
                status: status.clone(),
                buffered_until_ms,
                error: error.clone(),
            };
            let duplicate_status = ctx.buffer_coordinator.status_matches(
                &operation_id,
                &session_id,
                &peer_id,
                &peer_status,
            );
            let changed_kind = ctx
                .buffer_coordinator
                .status_for(&operation_id, &session_id, &peer_id)
                .is_none_or(|previous| previous.status != status);
            let status_outcome = ctx.buffer_coordinator.mark_status(
                &operation_id,
                &session_id,
                &peer_id,
                status,
                buffered_until_ms,
                error,
                Instant::now(),
            );
            if matches!(status_outcome, BufferStatusOutcome::Accepted(_))
                && peer_status.status == PlaybackBufferStatusKind::Ready
                && let Some(end) = buffered_until_ms
            {
                ctx.playback_health
                    .seed_ready(&session_id, &peer_id, end, Instant::now());
            }
            let is_local_leader = ctx.buffer_coordinator.active().is_some_and(|operation| {
                operation.state.leader_peer_id == ctx.local_peer_id.to_string()
            });
            if is_local_leader
                && changed_kind
                && let BufferStatusOutcome::Accepted(BufferQuorum::Waiting {
                    ready, threshold, ..
                }) = status_outcome
                && let Some(op) = ctx.buffer_coordinator.active()
            {
                send_status(
                    ui,
                    Event::detail(
                        "playback.readiness",
                        format!(
                            "{} of {} listeners are ready for {} at {}. {threshold} required.",
                            ready,
                            op.expected_peers.len(),
                            buffer_action(&op.kind).to_lowercase(),
                            display_position(op.state.position_ms)
                        ),
                    )
                    .reference("operation", &operation_id)
                    .reference("peer", &peer_id)
                    .field("ready", ready)
                    .field("required", threshold),
                )
                .await;
            }
            if is_local_leader {
                if let Err(err) = resolve_buffer_operation(
                    ctx.buffer_coordinator,
                    ctx.music,
                    &mut *ctx.audio_player,
                    ctx.http_client,
                    ctx.local_media,
                    ctx.failed_audio_sessions,
                    swarm,
                    ctx.topic,
                    &targets,
                    ctx.local_peer_id,
                    ui,
                )
                .await
                {
                    send_status(
                        ui,
                        Event::error(
                            "playback.coordinate_failed",
                            "Could not coordinate buffered playback.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
            }
            if !duplicate_status && !matches!(status_outcome, BufferStatusOutcome::Ignored) {
                send_buffer_view(ui, ctx.buffer_coordinator, ctx.local_peer_id).await;
            }
            true
        }
        WireMessage::PlaybackBufferHealth {
            session_id,
            peer_id,
            status,
            buffered_until_ms,
            sequence,
            request_refresh,
            ..
        } => {
            // A late report from the previous song must not clear current health.
            let current = ctx
                .buffer_coordinator
                .active()
                .map(|op| &op.state)
                .or_else(|| ctx.music.playback_state());
            if let Some(state) = current.filter(|state| state.session_id == session_id) {
                ctx.playback_health.mark_remote_status(
                    &session_id,
                    &peer_id,
                    status,
                    buffered_until_ms,
                    Instant::now(),
                    sequence,
                    request_refresh && state.leader_peer_id == peer_id && state.playing,
                );
            }
            true
        }
        WireMessage::PlaybackBufferCancel {
            operation_id,
            session_id,
            leader_peer_id,
            reason,
            ..
        } => {
            ctx.buffer_coordinator
                .retire(leader_peer_id.clone(), operation_id.clone());
            if !ctx.buffer_coordinator.active().is_some_and(|op| {
                op.state.session_id == session_id && op.state.leader_peer_id == leader_peer_id
            }) {
                return true;
            }
            if let Some(operation) = ctx.buffer_coordinator.cancel(&operation_id) {
                if let Some(player) = ctx.audio_player.as_mut() {
                    player.stop();
                }
                let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
                send_status(
                    ui,
                    if reason.starts_with("superseded by ") {
                        Event::detail(
                            "playback.superseded",
                            "Another playback action superseded this preparation.",
                        )
                    } else {
                        preparation_failure_event(
                            "playback.remote_cancel",
                            &operation.state,
                            &reason,
                        )
                    }
                    .reference("operation", &operation_id)
                    .recovers("playback.waiting"),
                )
                .await;
            }
            true
        }
        WireMessage::QueueState { state, .. } => {
            if apply_remote_queue_state(ui, ctx, swarm, &targets, state).await {
                if let Err(err) =
                    resolve_active_vote_after_queue_apply(ctx, swarm, &targets, ui).await
                {
                    send_status(
                        ui,
                        Event::error(
                            "vote.apply_failed",
                            "Could not apply the room’s vote result.",
                        )
                        .cause(&err),
                    )
                    .await;
                }
            }
            true
        }
        WireMessage::VoteProposal { proposal, .. } => {
            if proposal.eligible_peers.is_empty()
                || proposal.eligible_peers.len() > directory::MAX_PEERS
                || proposal
                    .eligible_peers
                    .iter()
                    .any(|id| id.parse::<PeerId>().is_err())
                || !proposal.eligible_peers.contains(&proposal.proposer)
            {
                return true;
            }
            if proposal.proposer == ctx.local_peer_id.to_string() {
                return true;
            }
            match ctx
                .music
                .receive_vote_proposal(proposal.clone(), Instant::now() + VOTE_TIMEOUT)
            {
                Ok(()) => {
                    let known_version = ctx.music.queue_version;
                    let known_updated_at_micros = ctx.music.queue_updated_at;
                    let room_peer_total = swarm.member_count();
                    send_vote_view(
                        ui,
                        ctx.music,
                        majority_threshold(room_peer_total),
                        room_peer_total,
                        ctx.local_peer_id,
                    )
                    .await;
                    send_status(
                        ui,
                        Event::info(
                            "vote.opened",
                            format!(
                                "A peer opened a vote to {}.",
                                describe_vote_action(&proposal.action, &ctx.music.queue)
                            ),
                        )
                        .reference("vote", &proposal.vote_id)
                        .reference("peer", &proposal.proposer),
                    )
                    .await;
                    request_queue_for_vote_context(
                        &proposal,
                        known_version,
                        known_updated_at_micros,
                        ctx.queue_request_times,
                        swarm,
                        ctx.topic,
                        &targets,
                        ctx.local_peer_id,
                        ui,
                    )
                    .await;
                }
                Err("another vote is active") => {
                    send_status(
                        ui,
                        Event::detail(
                            "vote.busy",
                            "Ignored a proposal while another vote was active.",
                        )
                        .reference("vote", &proposal.vote_id),
                    )
                    .await;
                }
                Err(reason) => {
                    send_status(
                        ui,
                        Event::detail("vote.stale", "Ignored an outdated vote proposal.")
                            .reference("vote", &proposal.vote_id)
                            .label("reason", reason),
                    )
                    .await;
                }
            }
            true
        }
        WireMessage::VoteBallot {
            vote_id,
            peer_id,
            approve,
            ..
        } => {
            let room_peer_total = swarm.member_count();
            let threshold = majority_threshold(room_peer_total);
            let mut changed_vote = false;
            if ctx.music.cast_vote_for(&vote_id, peer_id.clone(), approve) {
                changed_vote = true;
                if let Some(vote) = ctx.music.active_vote.as_ref() {
                    send_status(
                        ui,
                        Event::detail("vote.ballot", "A room member cast a ballot.")
                            .reference("vote", &vote_id)
                            .reference("peer", &peer_id)
                            .field("approved", approve)
                            .field("approvals", vote.approval_count())
                            .field("required", threshold),
                    )
                    .await;
                }
            }
            if changed_vote {
                send_vote_view(ui, ctx.music, threshold, room_peer_total, ctx.local_peer_id).await;
            }

            if let Err(err) = resolve_active_vote(
                ctx.music,
                ctx.audio_player,
                ctx.http_client,
                ctx.local_media,
                ctx.failed_audio_sessions,
                ctx.buffer_coordinator,
                swarm,
                ctx.topic,
                &targets,
                ctx.local_peer_id,
                room_peer_total,
                ctx.queue_request_times,
                ui,
            )
            .await
            {
                send_status(
                    ui,
                    Event::error(
                        "vote.apply_failed",
                        "Could not apply the room’s vote result.",
                    )
                    .cause(&err),
                )
                .await;
            }
            true
        }
    }
}

async fn apply_chat_message(
    ctx: &mut HistoryContext<'_>,
    ui: &mpsc::Sender<UiEvent>,
    id: Option<String>,
    peer_id: String,
    joined_at: Option<i64>,
    seq: u64,
    causal_frontier: BTreeMap<String, u64>,
    name: String,
    text: String,
    sent_at: i64,
    source_peer_id: PeerId,
) -> bool {
    let claimed_peer_id = parse_peer_id(&peer_id).unwrap_or(source_peer_id);
    if remember_peer_name(
        claimed_peer_id,
        &name,
        ctx.local_peer_id,
        &mut *ctx.peer_names,
        joined_at,
    )
    .await
    {
        send_peer_names(ui, &*ctx.peer_names).await;
    }

    let id = id.unwrap_or_else(|| new_message_id(source_peer_id, sent_at, 0, &text));
    let record = ChatRecord {
        id,
        peer_id: claimed_peer_id.to_string(),
        joined_at,
        seq,
        causal_frontier,
        author: name,
        text,
        sent_at,
    };

    let inserted = insert_record(ctx.history, ctx.seen_messages, record);
    if inserted {
        send_history_snapshot(ui, ctx.history).await;
        if claimed_peer_id != ctx.local_peer_id {
            let _ = ui.send(UiEvent::IncomingChat).await;
        }
    }
    inserted
}

fn insert_record(
    history: &mut Vec<ChatRecord>,
    seen_messages: &mut HashSet<String>,
    record: ChatRecord,
) -> bool {
    if !seen_messages.insert(record.id.clone()) {
        return false;
    }

    history.push(record);
    sort_history_causally(history);

    if history.len() > MAX_MESSAGES {
        let overflow = history.len() - MAX_MESSAGES;
        for removed in history.drain(0..overflow) {
            seen_messages.remove(&removed.id);
        }
    }

    true
}

fn sort_history_causally(history: &mut Vec<ChatRecord>) {
    let mut remaining = (0..history.len()).collect::<Vec<_>>();
    let mut ordered = Vec::with_capacity(history.len());

    while !remaining.is_empty() {
        let mut ready = remaining
            .iter()
            .copied()
            .filter(|candidate| {
                !remaining.iter().copied().any(|other| {
                    candidate != &other && chat_depends_on(&history[*candidate], &history[other])
                })
            })
            .collect::<Vec<_>>();

        if ready.is_empty() {
            let fallback = remaining
                .iter()
                .copied()
                .min_by(|left, right| chat_fallback_order(&history[*left], &history[*right]))
                .expect("remaining is not empty");
            ready.push(fallback);
        }

        ready.sort_by(|left, right| chat_fallback_order(&history[*left], &history[*right]));
        for index in ready {
            ordered.push(history[index].clone());
            remaining.retain(|remaining| *remaining != index);
        }
    }

    *history = ordered;
}

fn chat_depends_on(record: &ChatRecord, candidate_dependency: &ChatRecord) -> bool {
    if record.id == candidate_dependency.id {
        return false;
    }
    if candidate_dependency.seq == 0 || candidate_dependency.peer_id.is_empty() {
        return false;
    }
    let Some(candidate_key) = chat_record_actor_key(candidate_dependency) else {
        return false;
    };
    let record_key = chat_record_actor_key(record);
    if record_key.as_ref() == Some(&candidate_key)
        && record.seq > 0
        && candidate_dependency.seq < record.seq
    {
        return true;
    }

    record
        .causal_frontier
        .get(&candidate_key)
        .is_some_and(|latest_seen| candidate_dependency.seq <= *latest_seen)
}

fn chat_fallback_order(left: &ChatRecord, right: &ChatRecord) -> std::cmp::Ordering {
    normalize_timestamp_micros(left.sent_at)
        .cmp(&normalize_timestamp_micros(right.sent_at))
        .then_with(|| left.id.cmp(&right.id))
}

fn history_frontier(history: &[ChatRecord]) -> BTreeMap<String, u64> {
    let mut frontier = BTreeMap::new();
    for record in history {
        let Some(actor_key) = chat_record_actor_key(record) else {
            continue;
        };

        frontier
            .entry(actor_key)
            .and_modify(|seq: &mut u64| *seq = (*seq).max(record.seq))
            .or_insert(record.seq);
    }
    frontier
}

fn chat_record_actor_key(record: &ChatRecord) -> Option<String> {
    if record.seq == 0 || record.peer_id.is_empty() {
        return None;
    }
    Some(chat_actor_key(&record.peer_id, record.joined_at))
}

fn chat_actor_key(peer_id: &str, joined_at: Option<i64>) -> String {
    joined_at.map_or_else(
        || peer_id.to_string(),
        |joined_at| format!("{peer_id}@{joined_at}"),
    )
}

async fn send_history_snapshot(ui: &mpsc::Sender<UiEvent>, history: &[ChatRecord]) {
    let _ = ui.send(UiEvent::History(history.to_vec())).await;
}

async fn request_peer_queue(
    ui: &mpsc::Sender<UiEvent>,
    ctx: &mut HistoryContext<'_>,
    swarm: &mut Network,
    peer_id: &str,
) {
    if !should_request_queue(ctx.queue_request_times, peer_id) {
        return;
    }
    let request = WireMessage::QueueRequest {
        requester: ctx.local_peer_id.to_string(),
        target: peer_id.to_owned(),
        known_version: ctx.music.queue_version,
        known_updated_at_micros: ctx.music.queue_updated_at,
        known_digest: Some(queue_digest(&ctx.music.queue)),
        nonce: new_nonce(ctx.local_peer_id),
    };

    match publish_room_wire_with_outcome(swarm, ctx.topic, &request) {
        Ok(RoomPublishOutcome::Published) => {
            ctx.queue_request_times
                .insert(peer_id.to_owned(), Instant::now());
            send_status(
                ui,
                Event::detail("sync.queue_requested", "Requested the latest queue.")
                    .reference("peer", peer_id),
            )
            .await;
        }
        Ok(RoomPublishOutcome::NoSubscribers) => {
            send_status(
                ui,
                Event::detail(
                    "sync.queue_no_route",
                    "Queue synchronization is waiting for a room subscriber.",
                ),
            )
            .await;
        }
        Ok(RoomPublishOutcome::Congested) => {
            send_status(
                ui,
                Event::warn(
                    "sync.queue_congested",
                    "Queue synchronization is delayed because peer queues are full.",
                ),
            )
            .await;
        }
        Err(err) => {
            send_status(
                ui,
                Event::warn("sync.queue_failed", "Could not exchange the current queue.")
                    .cause(&err),
            )
            .await;
        }
    }
}

async fn apply_remote_queue_state(
    ui: &mpsc::Sender<UiEvent>,
    ctx: &mut HistoryContext<'_>,
    swarm: &mut Network,
    targets: &PublishTargets<'_>,
    state: QueueState,
) -> bool {
    let Some(outcome) = ctx.music.apply_remote_queue_state(state) else {
        return false;
    };

    if outcome.merged {
        if let Err(err) =
            publish_queue_snapshot(swarm, ctx.topic, targets, ctx.local_peer_id, ctx.music)
        {
            send_status(
                ui,
                Event::warn("sync.queue_failed", "Could not announce the merged queue.")
                    .cause(&err),
            )
            .await;
        }
    }
    // A concurrent edit can change which item won the front slot. Only a
    // local coordinator can drop its own reservation here. A follower might
    // simply be seeing the removal before its matching playback commit.
    if ctx.buffer_coordinator.active().is_some_and(|op| {
        op.kind == PlaybackBufferOperationKind::Start
            && op.state.leader_peer_id == ctx.local_peer_id.to_string()
            && op.queue_item_id.as_ref() != ctx.music.queue.front().map(|item| &item.item_id)
    }) {
        abandon_local_buffer_operation(
            ctx.buffer_coordinator,
            swarm,
            ctx.topic,
            targets,
            ctx.local_peer_id,
            "superseded by queue reconciliation",
            ui,
        )
        .await;
        if let Some(player) = ctx.audio_player.as_mut() {
            player.stop();
        }
    }
    let _ = ui.send(UiEvent::Queue(outcome.state.clone())).await;
    if let Some(invalidated) = outcome.invalidated_vote {
        let _ = ui.send(UiEvent::Vote(None)).await;
        send_status(
            ui,
            Event::info(
                "vote.invalidated",
                "The queue changed and the pending vote closed.",
            )
            .label("reason", invalidated.reason),
        )
        .await;
    }
    send_status(
        ui,
        Event::detail("sync.queue_applied", "Applied a newer room queue.")
            .field("merged", outcome.merged)
            .reference("peer", &outcome.state.updated_by)
            .field("items", outcome.state.items.len())
            .field("version", outcome.state.version),
    )
    .await;

    true
}

async fn resolve_active_vote_after_queue_apply(
    ctx: &mut HistoryContext<'_>,
    swarm: &mut Network,
    targets: &PublishTargets<'_>,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let room_peer_total = swarm.member_count();
    resolve_active_vote(
        ctx.music,
        ctx.audio_player,
        ctx.http_client,
        ctx.local_media,
        ctx.failed_audio_sessions,
        ctx.buffer_coordinator,
        swarm,
        ctx.topic,
        targets,
        ctx.local_peer_id,
        room_peer_total,
        ctx.queue_request_times,
        ui,
    )
    .await
}

async fn send_queue_view(ui: &mpsc::Sender<UiEvent>, local_peer_id: PeerId, music: &MusicState) {
    let _ = ui
        .send(UiEvent::Queue(music.queue_state(local_peer_id)))
        .await;
}

async fn send_vote_view(
    ui: &mpsc::Sender<UiEvent>,
    music: &MusicState,
    threshold: usize,
    eligible_peers: usize,
    local_peer_id: PeerId,
) {
    let _ = ui
        .send(UiEvent::Vote(music.vote_view(
            threshold,
            eligible_peers,
            &local_peer_id.to_string(),
        )))
        .await;
}

async fn remember_peer_name(
    peer_id: PeerId,
    name: &str,
    local_peer_id: PeerId,
    peer_names: &mut HashMap<String, PeerNameClaim>,
    joined_at: Option<i64>,
) -> bool {
    if peer_id == local_peer_id {
        return false;
    }

    let peer_id = peer_id.to_string();
    let next = PeerNameClaim {
        name: name.to_string(),
        joined_at,
    };
    let changed = peer_names
        .get(&peer_id)
        .is_none_or(|current| current.name != next.name || current.joined_at != next.joined_at);
    peer_names.insert(peer_id, next);
    changed
}

fn forget_peer_name(peer_id: PeerId, peer_names: &mut HashMap<String, PeerNameClaim>) -> bool {
    let peer_id = peer_id.to_string();
    peer_names.remove(&peer_id).is_some()
}

async fn send_peer_names(ui: &mpsc::Sender<UiEvent>, peer_names: &HashMap<String, PeerNameClaim>) {
    let mut names = peer_names
        .iter()
        .map(|(peer_id, claim)| PeerNameView {
            peer_id: peer_id.clone(),
            name: claim.name.clone(),
            joined_at: claim.joined_at,
        })
        .collect::<Vec<_>>();
    names.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.peer_id.cmp(&right.peer_id))
    });
    let _ = ui.send(UiEvent::PeerNames(names)).await;
}

fn parse_peer_id(value: &str) -> Option<PeerId> {
    if value.is_empty() {
        return None;
    }

    value.parse().ok()
}

fn peer_field_matches_source(value: &str, source_peer_id: PeerId) -> bool {
    parse_peer_id(value) == Some(source_peer_id)
}

fn queue_vote_needs_newer_state(proposal: &VoteProposal, local_queue_version: u64) -> bool {
    matches!(
        proposal.action,
        VoteAction::Remove { .. } | VoteAction::Move { .. }
    ) && proposal.queue_version > local_queue_version
}

async fn request_queue_for_vote_context(
    proposal: &VoteProposal,
    known_version: u64,
    known_updated_at_micros: i64,
    queue_request_times: &mut HashMap<String, Instant>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    _targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) {
    if !queue_vote_needs_newer_state(proposal, known_version)
        || !should_request_queue(queue_request_times, &proposal.proposer)
    {
        return;
    }

    let request = WireMessage::QueueRequest {
        requester: local_peer_id.to_string(),
        target: proposal.proposer.clone(),
        known_version,
        known_updated_at_micros,
        known_digest: None,
        nonce: new_nonce(local_peer_id),
    };

    match publish_room_wire_with_outcome(swarm, topic, &request) {
        Ok(RoomPublishOutcome::Published) => {
            queue_request_times.insert(proposal.proposer.clone(), Instant::now());
            send_status(
                ui,
                Event::detail(
                    "sync.vote_queue",
                    "Requested a newer queue to evaluate a vote.",
                )
                .reference("vote", &proposal.vote_id),
            )
            .await;
        }
        Ok(RoomPublishOutcome::NoSubscribers) => {
            send_status(
                ui,
                Event::detail(
                    "sync.queue_no_route",
                    "Queue synchronization is waiting for a room subscriber.",
                ),
            )
            .await;
        }
        Ok(RoomPublishOutcome::Congested) => {
            send_status(
                ui,
                Event::warn(
                    "sync.queue_congested",
                    "Queue synchronization is delayed because peer queues are full.",
                ),
            )
            .await;
        }
        Err(err) => {
            send_status(
                ui,
                Event::warn("sync.queue_failed", "Could not exchange the current queue.")
                    .cause(&err),
            )
            .await;
        }
    }
}

fn validate_wire_source(message: &WireMessage, source_peer_id: PeerId) -> Result<(), &'static str> {
    match message {
        WireMessage::Chat { peer_id, .. }
            if !peer_id.is_empty() && !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("chat peer_id does not match source")
        }
        WireMessage::NameClaim { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("name claim peer_id does not match source")
        }
        WireMessage::HistorySummary { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("history summary peer_id does not match source")
        }
        WireMessage::HistoryRequest { requester, .. }
            if !peer_field_matches_source(requester, source_peer_id) =>
        {
            Err("history request requester does not match source")
        }
        WireMessage::QueueSummary { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("queue summary peer_id does not match source")
        }
        WireMessage::QueueRequest { requester, .. }
            if !peer_field_matches_source(requester, source_peer_id) =>
        {
            Err("queue request requester does not match source")
        }
        WireMessage::QueueState { state, .. }
            if !peer_field_matches_source(&state.updated_by, source_peer_id) =>
        {
            Err("queue state updated_by does not match source")
        }
        WireMessage::QueueResponse { state, .. }
            if !peer_field_matches_source(&state.updated_by, source_peer_id) =>
        {
            Err("queue response updated_by does not match source")
        }
        WireMessage::PlaybackState { state, .. } | WireMessage::PlaybackPrepare { state, .. }
            if !peer_field_matches_source(&state.leader_peer_id, source_peer_id) =>
        {
            Err("playback leader does not match source")
        }
        WireMessage::PlaybackReady { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("playback ready peer does not match source")
        }
        WireMessage::PlaybackCancel { leader_peer_id, .. }
            if !peer_field_matches_source(leader_peer_id, source_peer_id) =>
        {
            Err("playback cancel leader does not match source")
        }
        WireMessage::PlaybackBufferPrepare { leader_peer_id, .. }
        | WireMessage::PlaybackBufferCancel { leader_peer_id, .. }
            if !peer_field_matches_source(leader_peer_id, source_peer_id) =>
        {
            Err("playback buffer leader does not match source")
        }
        WireMessage::PlaybackBufferStatus { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("playback buffer status peer does not match source")
        }
        WireMessage::PlaybackBufferHealth { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("playback buffer health peer does not match source")
        }
        WireMessage::VoteProposal { proposal, .. }
            if !peer_field_matches_source(&proposal.proposer, source_peer_id) =>
        {
            Err("vote proposer does not match source")
        }
        WireMessage::VoteBallot { peer_id, .. }
            if !peer_field_matches_source(peer_id, source_peer_id) =>
        {
            Err("vote ballot peer does not match source")
        }
        _ => Ok(()),
    }
}

fn should_request_history(history_request_times: &HashMap<String, Instant>, peer_id: &str) -> bool {
    history_request_times
        .get(peer_id)
        .is_none_or(|last_request| last_request.elapsed() >= HISTORY_REQUEST_COOLDOWN)
}

fn should_request_queue(queue_request_times: &HashMap<String, Instant>, peer_id: &str) -> bool {
    queue_request_times
        .get(peer_id)
        .is_none_or(|last_request| last_request.elapsed() >= QUEUE_REQUEST_COOLDOWN)
}

fn history_digest(history: &[ChatRecord]) -> String {
    let mut ids = history.iter().map(|r| r.id.as_str()).collect::<Vec<_>>();
    ids.sort_unstable();
    format!(
        "{:x}",
        md5::compute(serde_json::to_vec(&ids).expect("serializable message IDs"))
    )
}

fn history_pages(
    history: &[ChatRecord],
    known: &std::collections::BTreeSet<String>,
) -> Vec<Vec<ChatRecord>> {
    // Leave space for the target, packet envelope and gossipsub signature.
    const PAGE_BYTES: usize = 48 * 1024;
    let mut pages = Vec::new();
    let mut page = Vec::new();
    let mut bytes = 0;
    for record in history.iter().rev().filter(|r| !known.contains(&r.id)) {
        let size = serde_json::to_vec(record)
            .expect("serializable chat record")
            .len()
            + 1;
        if !page.is_empty() && bytes + size > PAGE_BYTES {
            pages.push(std::mem::take(&mut page));
            bytes = 0;
        }
        page.push(record.clone());
        bytes += size;
    }
    if !page.is_empty() {
        pages.push(page);
    }
    pages
}
fn history_summary_is_newer(
    history: &[ChatRecord],
    remote_count: usize,
    remote_newest_at: Option<i64>,
) -> bool {
    if remote_count > history.len() {
        return true;
    }

    let Some(remote_newest_at) = remote_newest_at.map(normalize_timestamp_micros) else {
        return false;
    };
    let Some(local_newest_at) = history_newest_at(history) else {
        return remote_count > 0;
    };

    remote_newest_at > local_newest_at
}

fn history_newest_at(history: &[ChatRecord]) -> Option<i64> {
    history
        .iter()
        .map(|record| normalize_timestamp_micros(record.sent_at))
        .max()
}

fn publish_chat_wire(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    _targets: &PublishTargets<'_>,
    message: &WireMessage,
) -> Result<RoomPublishOutcome> {
    publish_room_wire_with_outcome(swarm, topic, message)
}

fn classify_room_publish_error(error: &gossipsub::PublishError) -> RoomPublishPlan {
    match error {
        gossipsub::PublishError::Duplicate => RoomPublishPlan::Published,
        gossipsub::PublishError::NoPeersSubscribedToTopic => RoomPublishPlan::NoSubscribers,
        gossipsub::PublishError::AllQueuesFull(_) => RoomPublishPlan::Congested,
        _ => RoomPublishPlan::Failed,
    }
}

fn publish_room_wire_with_outcome(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    message: &WireMessage,
) -> Result<RoomPublishOutcome> {
    swarm.publish_room(topic, message)
}

fn publish_room_wire(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    _targets: &PublishTargets<'_>,
    message: &WireMessage,
) -> Result<()> {
    publish_room_wire_with_outcome(swarm, topic, message).map(|_| ())
}

fn publish_queue_state(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    music: &mut MusicState,
    local_peer_id: PeerId,
) -> Result<()> {
    music.mark_queue_changed(current_timestamp_micros());
    publish_queue_snapshot(swarm, topic, targets, local_peer_id, music)
}

fn publish_queue_snapshot(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    music: &MusicState,
) -> Result<()> {
    if music.queue_version == 0 && music.queue.is_empty() {
        return Ok(());
    }

    let state = build_queue_state(local_peer_id, music);

    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::QueueState {
            state,
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_music_snapshot(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    music: &MusicState,
) -> Result<()> {
    publish_queue_snapshot(swarm, topic, targets, local_peer_id, music)?;

    if let Some(state) = music.playback_state() {
        if state.leader_peer_id == local_peer_id.to_string() {
            publish_playback_state(swarm, topic, targets, state)?;
        }
    }

    Ok(())
}

fn publish_music_snapshot_if_due(
    sync: &mut SyncAnnouncementState,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    music: &MusicState,
) -> Result<()> {
    let now = Instant::now();
    if !should_publish_music_snapshot(sync, now) {
        return Ok(());
    }
    publish_music_snapshot(swarm, topic, targets, local_peer_id, music)?;
    sync.last_music_snapshot = Some(now);
    Ok(())
}

fn should_publish_music_snapshot(sync: &SyncAnnouncementState, now: Instant) -> bool {
    sync.last_music_snapshot
        .is_none_or(|last| now.saturating_duration_since(last) >= MUSIC_SNAPSHOT_MIN_INTERVAL)
}

fn build_queue_state(local_peer_id: PeerId, music: &MusicState) -> QueueState {
    music.queue_state(local_peer_id)
}

async fn ensure_audio_output(
    audio_player: &mut Option<player::AudioPlayer>,
    open_output: Option<&player::OutputSettings>,
    ui: &mpsc::Sender<UiEvent>,
    context: &str,
) -> bool {
    if audio_player.is_some() {
        return true;
    }

    let Some(settings) = open_output else {
        return false;
    };
    match player::AudioPlayer::with_output(settings, true) {
        Ok(player) => {
            *audio_player = Some(player);
            send_status(
                ui,
                Event::info(
                    "output.recovered",
                    "Audio output is available again on this device.",
                )
                .label("during", context)
                .recovers("output.unavailable"),
            )
            .await;
            true
        }
        Err(err) => {
            send_status(
                ui,
                Event::warn(
                    "output.unavailable",
                    "Local audio output is unavailable. Other listeners can continue while this device retries.")
                    .cause(&err)
                    .label("during",context),
            )
            .await;
            false
        }
    }
}

async fn handle_local_audio_output_error(
    audio_player: &mut Option<player::AudioPlayer>,
    ui: &mpsc::Sender<UiEvent>,
    context: &str,
    error: &anyhow::Error,
) -> bool {
    if !is_audio_output_error(error) {
        return false;
    }

    *audio_player = None;
    send_status(
        ui,
        Event::warn(
            "output.unavailable",
            "Local audio output is unavailable. Other listeners can continue while this device retries.")
            .cause(error)
            .label("during",context),
    )
    .await;
    true
}

fn is_audio_output_error(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}").to_ascii_lowercase();
    [
        "audio output",
        "output device",
        "default output",
        "audio sink",
        "sink after reopening",
        "failed to configure default",
        "failed to open default",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

fn describe_playback(
    mut event: Event,
    state: Option<&PlaybackState>,
    audio_player: &Option<player::AudioPlayer>,
) -> Event {
    let Some(state) = state else { return event };
    event = event
        .reference("session", &state.session_id)
        .reference("leader", &state.leader_peer_id)
        .field("state_version", state.state_version)
        .field(
            "room_position_ms",
            playback_position_ms(state, current_timestamp_micros()),
        );
    if let Some(track) = &state.track {
        event = event
            .reference("track_ref", &track.track_id)
            .field("duration_ms", track.duration_ms);
        if let Some(player) = audio_player.as_ref().filter(|player| {
            player.current_session_id() == Some(&state.session_id)
                && player.current_track_id() == Some(&track.track_id)
        }) {
            return player.describe_stream(event);
        }
    }
    event
}

async fn handle_audio_player_events(
    events: Vec<player::AudioPlayerEvent>,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer: &mut BufferCoordinator,
    playback_health: &mut PlaybackHealth,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    for event in events {
        match event {
            player::AudioPlayerEvent::Prepared {
                operation_id,
                session_id,
                track_id,
                buffered_until_ms,
            } => {
                if let Some(operation_id) = operation_id {
                    if active_buffer_operation_matches(
                        buffer,
                        &operation_id,
                        &session_id,
                        &track_id,
                    ) {
                        let _ = publish_local_buffer_health(
                            playback_health,
                            swarm,
                            topic,
                            local_peer_id,
                            &session_id,
                            PlaybackBufferStatusKind::Ready,
                            Some(buffered_until_ms),
                            false,
                        );
                        let _ = buffer.mark_status(
                            &operation_id,
                            &session_id,
                            &local_peer_id.to_string(),
                            PlaybackBufferStatusKind::Ready,
                            Some(buffered_until_ms),
                            None,
                            Instant::now(),
                        );
                        if let Some(status) = describe_buffer_publish_result(
                            "buffer ready status",
                            publish_playback_buffer_status(
                                swarm,
                                topic,
                                targets,
                                &operation_id,
                                &session_id,
                                local_peer_id,
                                PlaybackBufferStatusKind::Ready,
                                Some(buffered_until_ms),
                                None,
                            ),
                        ) {
                            send_status(ui, status).await;
                        }
                        resolve_buffer_operation(
                            buffer,
                            music,
                            audio_player,
                            client,
                            local_media,
                            failed_audio_sessions,
                            swarm,
                            topic,
                            targets,
                            local_peer_id,
                            ui,
                        )
                        .await?;
                        send_buffer_view(ui, buffer, local_peer_id).await;
                    }
                } else if stream_event_matches_active_operation(
                    buffer,
                    &session_id,
                    &track_id,
                    None,
                ) {
                    continue;
                } else if music.has_pending_playback() {
                    if !music_stream_event_matches(music, &session_id, &track_id) {
                        continue;
                    }
                    let outcome = music.mark_playback_ready(
                        &session_id,
                        &local_peer_id.to_string(),
                        local_peer_id,
                    );
                    if matches!(outcome, PlaybackReadyOutcome::Marked { .. }) {
                        let _ = publish_local_buffer_health(
                            playback_health,
                            swarm,
                            topic,
                            local_peer_id,
                            &session_id,
                            PlaybackBufferStatusKind::Ready,
                            Some(buffered_until_ms),
                            false,
                        );
                        maybe_start_pending_playback(
                            music,
                            swarm,
                            topic,
                            targets,
                            local_peer_id,
                            ui,
                        )
                        .await?;
                        publish_playback_ready(swarm, topic, targets, &session_id, local_peer_id)?;
                    }
                } else if music.playback_state().is_some_and(|state| {
                    playback_state_matches_track(state, &session_id, &track_id)
                }) {
                    let _ = publish_local_buffer_health(
                        playback_health,
                        swarm,
                        topic,
                        local_peer_id,
                        &session_id,
                        PlaybackBufferStatusKind::Ready,
                        Some(buffered_until_ms),
                        false,
                    );
                    if let Some(state) = music.playback_state().cloned() {
                        sync_loaded_player_to_state(
                            audio_player,
                            &state,
                            current_timestamp_micros(),
                        )?;
                    }
                }
            }
            player::AudioPlayerEvent::Cache {
                operation_id,
                decoder_finished,
                view,
            } => {
                if !stream_event_matches_current(
                    buffer,
                    music,
                    operation_id.as_deref(),
                    &view.session_id,
                    &view.track_id,
                ) {
                    continue;
                }
                let status = match view.status {
                    PlaybackCacheStatus::Ready => PlaybackBufferStatusKind::Ready,
                    PlaybackCacheStatus::Preparing | PlaybackCacheStatus::Buffering => {
                        PlaybackBufferStatusKind::Buffering
                    }
                    PlaybackCacheStatus::Failed => PlaybackBufferStatusKind::Failed,
                };
                let ready_through_end = view.ready_through_track_end(decoder_finished);
                let health_end_ms = if ready_through_end {
                    view.duration_ms
                } else {
                    view.buffered_until_ms
                };
                let _ = publish_local_buffer_health(
                    playback_health,
                    swarm,
                    topic,
                    local_peer_id,
                    &view.session_id,
                    status,
                    Some(health_end_ms),
                    ready_through_end,
                );
                let _ = ui.send(UiEvent::PlaybackCache(Some(view))).await;
            }
            player::AudioPlayerEvent::Buffering {
                operation_id,
                session_id,
                track_id,
                buffered_from_ms,
                buffered_until_ms,
            } => {
                if !stream_event_matches_current(
                    buffer,
                    music,
                    operation_id.as_deref(),
                    &session_id,
                    &track_id,
                ) {
                    continue;
                }
                let duration_ms = track_duration_for_session(music, &session_id, &track_id)
                    .unwrap_or(buffered_until_ms);
                let view = PlaybackCacheView {
                    session_id: session_id.clone(),
                    track_id,
                    status: PlaybackCacheStatus::Buffering,
                    buffered_from_ms,
                    buffered_until_ms,
                    duration_ms,
                    error: None,
                };
                let _ = publish_local_buffer_health(
                    playback_health,
                    swarm,
                    topic,
                    local_peer_id,
                    &session_id,
                    PlaybackBufferStatusKind::Buffering,
                    Some(buffered_until_ms),
                    false,
                );
                let _ = ui.send(UiEvent::PlaybackCache(Some(view))).await;
            }
            player::AudioPlayerEvent::DownloadStatus {
                operation_id,
                session_id,
                track_id,
                event,
            } => {
                if !stream_event_matches_current(
                    buffer,
                    music,
                    operation_id.as_deref(),
                    &session_id,
                    &track_id,
                ) {
                    continue;
                }
                let event = event.reference("session", &session_id);
                let event = if let Some(op) = operation_id {
                    event.reference("operation", op)
                } else {
                    event
                };
                send_status(ui, event).await;
            }
            player::AudioPlayerEvent::Failed {
                operation_id,
                session_id,
                track_id,
                title,
                stage,
                error,
            } => {
                let preparing = operation_id.as_deref().is_some_and(|id| {
                    active_buffer_operation_matches(buffer, id, &session_id, &track_id)
                });
                let playing = !buffer.is_active()
                    && music_stream_event_matches(music, &session_id, &track_id)
                    && audio_player
                        .as_ref()
                        .is_some_and(|p| p.decoder_operation() == operation_id.as_deref());
                if !preparing && !playing {
                    continue;
                }
                if let Some(track) = buffer
                    .active()
                    .filter(|operation| {
                        operation.state.session_id == session_id
                            && operation
                                .state
                                .track
                                .as_ref()
                                .is_some_and(|track| track.track_id == track_id)
                    })
                    .and_then(|operation| operation.state.track.as_ref())
                    .or_else(|| {
                        music
                            .playback_state()
                            .filter(|state| {
                                playback_state_matches_track(state, &session_id, &track_id)
                            })
                            .and_then(|state| state.track.as_ref())
                    })
                {
                    local_media.invalidate(track);
                }
                let _ = publish_local_buffer_health(
                    playback_health,
                    swarm,
                    topic,
                    local_peer_id,
                    &session_id,
                    PlaybackBufferStatusKind::Failed,
                    None,
                    false,
                );
                let view = PlaybackCacheView {
                    session_id: session_id.clone(),
                    track_id: track_id.clone(),
                    status: PlaybackCacheStatus::Failed,
                    buffered_from_ms: 0,
                    buffered_until_ms: 0,
                    duration_ms: track_duration_for_session(music, &session_id, &track_id)
                        .unwrap_or(0),
                    error: Some(error.clone()),
                };
                let _ = ui.send(UiEvent::PlaybackCache(Some(view))).await;
                let state = if preparing {
                    buffer.active().map(|op| &op.state)
                } else {
                    music.playback_state()
                };
                let title = state.map(playback_state_title).unwrap_or(&title);
                let mut event =
                    Event::track_message("playback.stream_failed", Level::Error, title, |title| {
                        format!("Could not read audio for “{title}”.")
                    })
                    .field("stage", stage)
                    .field("preparing", preparing)
                    .field("cause", "Unclassified audio failure")
                    .cause(&error);
                if let Some(op) = &operation_id {
                    event = event.reference("operation", op);
                }
                send_status(ui, describe_playback(event, state, audio_player)).await;

                if let Some(operation_id) = operation_id.filter(|_| preparing) {
                    if let Some(state) = buffer
                        .active()
                        .filter(|operation| {
                            operation.operation_id == operation_id
                                && operation.state.session_id == session_id
                        })
                        .map(|operation| operation.state.clone())
                    {
                        handle_buffer_prepare_failure(
                            buffer,
                            audio_player,
                            music,
                            failed_audio_sessions,
                            swarm,
                            topic,
                            targets,
                            local_peer_id,
                            &state,
                            format!("audio stream failed: {error}"),
                            ui,
                        )
                        .await?;
                    }
                } else if let Some(state) = music
                    .playback_state()
                    .filter(|state| playback_state_matches_track(state, &session_id, &track_id))
                    .cloned()
                {
                    if state.leader_peer_id == local_peer_id.to_string() {
                        handle_local_leader_audio_failure(
                            music,
                            audio_player,
                            failed_audio_sessions,
                            swarm,
                            topic,
                            targets,
                            local_peer_id,
                            &state,
                            &error,
                            ui,
                        )
                        .await?;
                        start_next_if_idle(
                            music,
                            audio_player,
                            client,
                            local_media,
                            failed_audio_sessions,
                            buffer,
                            swarm,
                            topic,
                            targets,
                            local_peer_id,
                            ui,
                        )
                        .await?;
                    } else {
                        mark_local_audio_session_failed(
                            audio_player,
                            music,
                            failed_audio_sessions,
                            &state,
                            format!("audio stream failed: {error}"),
                            ui,
                        )
                        .await;
                    }
                }
            }
            player::AudioPlayerEvent::OutputDeviceError { error } => {
                if audio_player
                    .as_ref()
                    .and_then(|player| player.current_track_id())
                    .is_none()
                {
                    *audio_player = None;
                    send_status(
                        ui,
                        Event::warn(
                            "output.unavailable",
                            "The idle output disconnected. It will reopen when playback starts.",
                        )
                        .cause(error),
                    )
                    .await;
                    continue;
                }
                send_status(
                    ui,
                    Event::warn(
                        "output.unavailable",
                        "Local playback lost its output device. Reopening the output.",
                    )
                    .cause(error),
                )
                .await;
                match audio_player
                    .as_mut()
                    .map(|player| player.recover_output_device(current_timestamp_micros()))
                {
                    Some(Ok(true)) => {
                        send_status(
                            ui,
                            Event::info(
                                "output.recovered",
                                "Audio output reopened and local playback was reattached.",
                            )
                            .recovers("output.unavailable"),
                        )
                        .await;
                    }
                    Some(Ok(false)) => {
                        send_status(
                            ui,
                            Event::info("output.recovered", "Audio output reopened.")
                                .recovers("output.unavailable"),
                        )
                        .await;
                    }
                    Some(Err(err)) => {
                        send_status(
                            ui,
                            Event::warn(
                                "output.unavailable",
                                "The local output could not reopen. Recovery will retry.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                    None => {
                        send_status(
                            ui,
                            Event::warn(
                                "output.unavailable",
                                "No usable audio output is available on this device.",
                            ),
                        )
                        .await;
                    }
                }
            }
            player::AudioPlayerEvent::OutputDeviceChanged { .. } => {
                if audio_player
                    .as_ref()
                    .and_then(|player| player.current_track_id())
                    .is_none()
                {
                    *audio_player = None;
                    send_status(
                        ui,
                        Event::detail(
                            "output.changed_idle",
                            "The output device changed while idle. Playback will open the new device."),
                    )
                    .await;
                    continue;
                }
                send_status(
                    ui,
                    Event::info(
                        "output.changed",
                        "The output device changed. Reattaching local playback.",
                    ),
                )
                .await;
                match audio_player
                    .as_mut()
                    .map(|player| player.recover_output_device(current_timestamp_micros()))
                {
                    Some(Ok(true)) => {
                        send_status(
                            ui,
                            Event::info(
                                "output.recovered",
                                "Audio output reopened and local playback was reattached.",
                            )
                            .recovers("output.unavailable"),
                        )
                        .await;
                    }
                    Some(Ok(false)) => {
                        send_status(
                            ui,
                            Event::info("output.recovered", "Audio output reopened.")
                                .recovers("output.unavailable"),
                        )
                        .await;
                    }
                    Some(Err(err)) => {
                        send_status(
                            ui,
                            Event::warn(
                                "output.unavailable",
                                "The local output could not reopen. Recovery will retry.",
                            )
                            .cause(&err),
                        )
                        .await;
                    }
                    None => {
                        send_status(
                            ui,
                            Event::warn(
                                "output.unavailable",
                                "No usable audio output is available on this device.",
                            ),
                        )
                        .await;
                    }
                }
            }
            player::AudioPlayerEvent::Ended {
                operation_id,
                session_id,
                track_id,
            } => {
                if !buffer.is_active()
                    && music_stream_event_matches(music, &session_id, &track_id)
                    && audio_player.as_ref().is_some_and(|player| {
                        player.current_session_id() == Some(&session_id)
                            && player.current_track_id() == Some(&track_id)
                            && player.decoder_operation() == operation_id.as_deref()
                    })
                {
                    let event = Event::detail(
                        "playback.ended_local",
                        "This device consumed the final decoded audio sample.",
                    );
                    send_status(
                        ui,
                        describe_playback(event, music.playback_state(), audio_player),
                    )
                    .await;
                }
            }
        }
    }

    Ok(())
}

fn stream_event_matches_current(
    buffer: &BufferCoordinator,
    music: &MusicState,
    operation_id: Option<&str>,
    session_id: &str,
    track_id: &str,
) -> bool {
    if let Some(operation) = buffer.active().filter(|operation| {
        operation.state.session_id == session_id
            && operation
                .state
                .track
                .as_ref()
                .is_some_and(|track| track.track_id == track_id)
    }) {
        return operation_id == Some(operation.operation_id.as_str());
    }

    music_stream_event_matches(music, session_id, track_id)
}

fn stream_event_matches_active_operation(
    buffer: &BufferCoordinator,
    session_id: &str,
    track_id: &str,
    operation_id: Option<&str>,
) -> bool {
    buffer.active().is_some_and(|operation| {
        operation.state.session_id == session_id
            && operation
                .state
                .track
                .as_ref()
                .is_some_and(|track| track.track_id == track_id)
            && operation_id
                .is_none_or(|operation_id| operation_id == operation.operation_id.as_str())
    })
}

fn active_buffer_operation_matches(
    buffer: &BufferCoordinator,
    operation_id: &str,
    session_id: &str,
    track_id: &str,
) -> bool {
    buffer.active().is_some_and(|operation| {
        operation.operation_id == operation_id
            && operation.state.session_id == session_id
            && operation
                .state
                .track
                .as_ref()
                .is_some_and(|track| track.track_id == track_id)
    })
}

fn preparing_another_session(buffer: &BufferCoordinator, state: &PlaybackState) -> bool {
    buffer.active().is_some_and(|op| {
        op.kind == PlaybackBufferOperationKind::Start && op.state.session_id != state.session_id
    })
}

fn should_sync_player_to_playback_state(buffer: &BufferCoordinator, state: &PlaybackState) -> bool {
    if preparing_another_session(buffer, state) {
        return false;
    }
    let Some(track) = state.track.as_ref() else {
        // The previous idle state is still authoritative while a start prepares.
        // It must not overwrite the new decoder's local view on every clock tick.
        return !buffer.is_active();
    };

    !buffer.active().is_some_and(|operation| {
        operation.state.session_id == state.session_id
            && operation
                .state
                .track
                .as_ref()
                .is_some_and(|operation_track| operation_track.track_id == track.track_id)
    })
}

fn music_stream_event_matches(music: &MusicState, session_id: &str, track_id: &str) -> bool {
    music
        .playback_state()
        .is_some_and(|state| playback_state_matches_track(state, session_id, track_id))
}

fn playback_state_matches_track(state: &PlaybackState, session_id: &str, track_id: &str) -> bool {
    state.session_id == session_id
        && state
            .track
            .as_ref()
            .is_some_and(|track| track.track_id == track_id)
}

async fn maybe_pause_for_buffer_health_loss(
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer: &mut BufferCoordinator,
    playback_health: &mut PlaybackHealth,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    rendezvous_nodes: &HashSet<PeerId>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    if buffer.is_active() {
        return Ok(());
    }

    let Some(current) = music.playback_state().cloned() else {
        playback_health.clear();
        let _ = ui.send(UiEvent::PlaybackCache(None)).await;
        return Ok(());
    };
    if !current.playing {
        return Ok(());
    }

    let Some(track) = current.track.as_ref() else {
        return Ok(());
    };
    let local_id = local_peer_id.to_string();
    if let Some(until) =
        playback_health.take_pending_ready(&current.session_id, &local_id, Instant::now())
    {
        let _ = publish_playback_buffer_health(
            swarm,
            topic,
            &current.session_id,
            local_peer_id,
            PlaybackBufferStatusKind::Ready,
            Some(until),
            false,
        );
    }
    if current.leader_peer_id != local_id {
        return Ok(());
    }
    let now = current_timestamp_micros();
    if now < current.anchor_time_micros {
        return Ok(());
    }
    let position_ms = playback_position_ms(&current, now);
    if position_ms >= track.duration_ms {
        return Ok(()); // Let the normal track-finished transition advance the queue.
    }
    let expected = playback_members(swarm, rendezvous_nodes);
    let evaluated_at = Instant::now();
    match playback_health.evaluate(
        &current.session_id,
        &expected,
        position_ms,
        track.duration_ms,
        evaluated_at,
    ) {
        PlaybackHealthDecision::MajorityLost { healthy, threshold } => {
            let gaps =
                playback_health.gaps(&expected, position_ms, track.duration_ms, evaluated_at);
            let Some(item) = queue_item_from_playback_state(&current) else {
                return Ok(());
            };
            let now = current_timestamp_micros();
            if let Some(state) = music.pause_playback_for_vote(local_peer_id, now) {
                if let Some(player) = audio_player.as_mut() {
                    player.set_playing(false, now)?;
                }
                publish_playback_state(swarm, topic, targets, &state)?;
                send_playback_view(ui, &state).await;
            }
            let event = Event::warn(
                "playback.quorum_lost",
                format!(
                    "Room playback paused for buffering at {}. {healthy} of {} listeners have enough audio and {threshold} are required.",
                    display_position(position_ms), expected.len()
                ),
            )
            .field("healthy", healthy)
            .field("required", threshold)
            .field("missing_reports", gaps.missing)
            .field("not_ready_reports", gaps.not_ready)
            .field("stale_ready_reports", gaps.stale_ready)
            .field("short_ready_reports", gaps.short_ready)
            .field("position_ms", position_ms)
            .field("low_watermark_ms", media_cache::LOW_WATERMARK_MS.min(track.duration_ms.saturating_sub(position_ms)));
            send_status(ui, describe_playback(event, Some(&current), audio_player)).await;
            begin_buffer_operation(
                buffer,
                music,
                item,
                PlaybackBufferOperationKind::Resume,
                position_ms,
                audio_player,
                client,
                local_media,
                failed_audio_sessions,
                swarm,
                topic,
                targets,
                local_peer_id,
                ui,
            )
            .await?;
        }
        PlaybackHealthDecision::Stable { healthy, threshold }
            if healthy < threshold && expected.len() > 1 =>
        {
            if let Some(local) = playback_health.take_refresh_request(&local_id, evaluated_at) {
                let _ = publish_playback_buffer_health(
                    swarm,
                    topic,
                    &current.session_id,
                    local_peer_id,
                    local.status,
                    local.buffered_until_ms,
                    true,
                );
            }
        }
        PlaybackHealthDecision::Stable { .. } => {}
    }

    Ok(())
}

async fn handle_local_leader_audio_failure(
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    failed_audio_sessions: &mut HashSet<String>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    state: &PlaybackState,
    reason: &str,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    failed_audio_sessions.insert(state.session_id.clone());
    if let Some(player) = audio_player.as_mut() {
        player.stop();
    }

    if let Some(cancel) =
        music.take_local_pending_cancel(local_peer_id, "local audio stream failed")
    {
        publish_playback_cancel(
            swarm,
            topic,
            targets,
            &cancel.session_id,
            local_peer_id,
            &cancel.reason,
        )?;
        let _ = ui.send(UiEvent::Playback(None)).await;
        send_status(ui, leader_failure_event(state, reason)).await;
        return Ok(());
    }

    if music
        .playback_state()
        .is_some_and(|current| current.session_id == state.session_id)
    {
        // Explain the stop to listeners without sending the raw decoder error.
        // A missed cancellation must not block the authoritative idle state.
        let _ = publish_playback_cancel(
            swarm,
            topic,
            targets,
            &state.session_id,
            local_peer_id,
            "local audio stream failed",
        );
        let idle = music.stop_current_playback(local_peer_id, current_timestamp_micros());
        publish_playback_state(swarm, topic, targets, &idle)?;
        send_playback_view(ui, &idle).await;
    }

    send_status(ui, leader_failure_event(state, reason)).await;
    Ok(())
}

fn leader_failure_event(state: &PlaybackState, reason: &str) -> Event {
    Event::track_message(
        "playback.leader_failed",
        Level::Error,
        playback_state_title(state),
        |title| format!("Playback failed for “{title}”. The queue is advancing."),
    )
    .reference("session", &state.session_id)
    .cause(reason)
}

fn preparation_failure_event(code: &'static str, state: &PlaybackState, reason: &str) -> Event {
    let explanation = if reason.starts_with("buffer quorum impossible") {
        "too few listeners could buffer it"
    } else if reason.starts_with("buffer timed out") {
        "buffering timed out"
    } else {
        "audio preparation failed"
    };
    let cause = reason.split_once(" | ").map_or(reason, |(_, label)| label);
    Event::track_message(code, Level::Error, playback_state_title(state), |title| {
        format!("Skipped “{title}” because {explanation}.")
    })
    .reference("session", &state.session_id)
    .cause(cause)
}

async fn handle_buffer_prepare_failure(
    buffer: &mut BufferCoordinator,
    audio_player: &mut Option<player::AudioPlayer>,
    music: &mut MusicState,
    failed_audio_sessions: &mut HashSet<String>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    state: &PlaybackState,
    reason: String,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    failed_audio_sessions.insert(state.session_id.clone());
    if let Some(player) = audio_player.as_mut() {
        player.stop();
    }

    let Some(operation_id) = buffer
        .active()
        .filter(|operation| operation.state.session_id == state.session_id)
        .map(|operation| operation.operation_id.clone())
    else {
        mark_local_audio_session_failed(
            audio_player,
            music,
            failed_audio_sessions,
            state,
            reason,
            ui,
        )
        .await;
        return Ok(());
    };

    let is_leader = state.leader_peer_id == local_peer_id.to_string();
    // Lower-level errors can contain signed URLs and local paths.
    let public_reason = if reason.starts_with("buffer quorum impossible")
        || reason.starts_with("buffer timed out")
    {
        reason.clone()
    } else {
        Event::cause_label(&reason)
            .unwrap_or("audio preparation failed")
            .to_string()
    };
    if is_leader {
        if let Some(operation) = buffer.clear() {
            publish_playback_buffer_cancel(
                swarm,
                topic,
                targets,
                &operation.operation_id,
                &operation.state.session_id,
                local_peer_id,
                &public_reason,
            )?;
            let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
            send_status(
                ui,
                preparation_failure_event("playback.prepare_abandoned", &operation.state, &reason)
                    .reference("operation", &operation.operation_id)
                    .recovers("playback.waiting"),
            )
            .await;
            if matches!(operation.kind, PlaybackBufferOperationKind::Start) {
                remove_buffer_queue_item(music, &operation);
                publish_queue_state(swarm, topic, targets, music, local_peer_id)?;
                send_queue_view(ui, local_peer_id, music).await;
            } else if music
                .playback_state()
                .is_some_and(|current| current.session_id == state.session_id)
            {
                stop_current_playback(
                    music,
                    audio_player,
                    swarm,
                    topic,
                    targets,
                    local_peer_id,
                    "playback preparation failed; advancing queue",
                    ui,
                )
                .await?;
            }
        }
    } else {
        let _ = buffer.mark_status(
            &operation_id,
            &state.session_id,
            &local_peer_id.to_string(),
            PlaybackBufferStatusKind::Failed,
            None,
            Some(public_reason.clone()),
            Instant::now(),
        );
        if let Some(status) = describe_buffer_publish_result(
            "buffer failure status",
            publish_playback_buffer_status(
                swarm,
                topic,
                targets,
                &operation_id,
                &state.session_id,
                local_peer_id,
                PlaybackBufferStatusKind::Failed,
                None,
                Some(public_reason),
            ),
        ) {
            send_status(ui, status).await;
        }
        mark_local_audio_session_failed(
            audio_player,
            music,
            failed_audio_sessions,
            state,
            reason,
            ui,
        )
        .await;
        // Keep the failed status available for retries until the leader resolves this operation.
    }
    send_buffer_view(ui, buffer, local_peer_id).await;
    Ok(())
}

fn buffer_action(kind: &PlaybackBufferOperationKind) -> &'static str {
    match kind {
        PlaybackBufferOperationKind::Start => "Start",
        PlaybackBufferOperationKind::Resume => "Resume",
        PlaybackBufferOperationKind::Seek => "Seek",
    }
}

fn prepare_wait(op: &BufferOperation) -> Event {
    let count = op.expected_peers.len();
    let threshold = majority_threshold(count);
    let ready = op
        .statuses
        .values()
        .filter(|s| s.status == PlaybackBufferStatusKind::Ready)
        .count();
    let position = op.state.position_ms;
    let title = track_label(playback_state_title(&op.state));
    let mut event = Event::info(
        "playback.waiting",
        format!(
            "{} at {} is waiting for audio for “{title}”. {ready} of {count} listeners ready, {threshold} required.",
            buffer_action(&op.kind), display_position(position)
        ),
    )
        .reference("operation", &op.operation_id)
        .reference("session", &op.state.session_id)
        .reference("leader", &op.state.leader_peer_id)
        .field("state_version", op.state.state_version)
        .field("action", buffer_action(&op.kind))
        .field("position_ms", position)
        .field("expected", count)
        .field("ready", ready)
        .field("required", threshold);
    if let Some(track) = &op.state.track {
        event = event
            .reference("track_ref", &track.track_id)
            .field("duration_ms", track.duration_ms);
    }
    if let Some(item_id) = &op.queue_item_id {
        event = event.reference("item", item_id);
    }
    event
}

async fn resolve_buffer_operation(
    buffer: &mut BufferCoordinator,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let now = Instant::now();
    let Some(operation) = buffer.active() else {
        return Ok(());
    };
    if operation.state.leader_peer_id != local_peer_id.to_string() {
        // The overlay elects a successor on its next tick. Do not discard
        // the pending item just because a signed departure arrived first.
        if now >= operation.deadline && !should_take_over_preparation(swarm, operation) {
            let id = operation.operation_id.clone();
            buffer.clear();
            if let Some(player) = audio_player.as_mut() {
                player.stop();
            }
            let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
            send_status(
                ui,
                Event::warn(
                    "playback.leader_expired",
                    "Preparation expired while waiting for the leader. Local playback stopped.",
                )
                .reference("operation", &id)
                .recovers("playback.waiting"),
            )
            .await;
        }
        return Ok(());
    }

    let Some(quorum) = buffer.quorum(now) else {
        return Ok(());
    };

    match quorum {
        BufferQuorum::Ready { ready, threshold } => {
            let Some(operation) = buffer.active().cloned() else {
                return Ok(());
            };
            let local_peer = local_peer_id.to_string();
            let local_status = operation.statuses.get(&local_peer);
            let local_ready =
                local_status.is_some_and(|status| status.status == PlaybackBufferStatusKind::Ready);
            if audio_player.is_some() && !local_ready {
                let already_buffering = local_status
                    .is_some_and(|status| status.status == PlaybackBufferStatusKind::Buffering);
                if !already_buffering {
                    let _ = buffer.mark_status(
                        &operation.operation_id,
                        &operation.state.session_id,
                        &local_peer,
                        PlaybackBufferStatusKind::Buffering,
                        Some(operation.state.position_ms),
                        None,
                        Instant::now(),
                    );
                    if let Some(status) = describe_buffer_publish_result(
                        "buffer local status",
                        publish_playback_buffer_status(
                            swarm,
                            topic,
                            targets,
                            &operation.operation_id,
                            &operation.state.session_id,
                            local_peer_id,
                            PlaybackBufferStatusKind::Buffering,
                            Some(operation.state.position_ms),
                            None,
                        ),
                    ) {
                        send_status(ui, status).await;
                    }
                    send_status(
                        ui,
                        Event::detail(
                            "playback.wait_local",
                            "A majority is ready. The leader is still preparing its own audio.",
                        )
                        .reference("operation", &operation.operation_id),
                    )
                    .await;
                }
                send_buffer_view(ui, buffer, local_peer_id).await;
                return Ok(());
            }
            let committed = commit_buffer_operation(
                &operation,
                music,
                audio_player,
                client,
                local_media,
                swarm,
                topic,
                targets,
                local_peer_id,
                ui,
            )
            .await;
            let committed = match committed {
                Ok(value) => value,
                Err(err) => {
                    handle_buffer_prepare_failure(
                        buffer,
                        audio_player,
                        music,
                        failed_audio_sessions,
                        swarm,
                        topic,
                        targets,
                        local_peer_id,
                        &operation.state,
                        format!("playback commit failed: {err:#}"),
                        ui,
                    )
                    .await?;
                    return Ok(());
                }
            };
            if !committed {
                let already_buffering = operation
                    .statuses
                    .get(&local_peer)
                    .is_some_and(|status| status.status == PlaybackBufferStatusKind::Buffering);
                let _ = buffer.mark_status(
                    &operation.operation_id,
                    &operation.state.session_id,
                    &local_peer,
                    PlaybackBufferStatusKind::Buffering,
                    Some(operation.state.position_ms),
                    None,
                    Instant::now(),
                );
                if !already_buffering {
                    if let Some(status) = describe_buffer_publish_result(
                        "buffer local status",
                        publish_playback_buffer_status(
                            swarm,
                            topic,
                            targets,
                            &operation.operation_id,
                            &operation.state.session_id,
                            local_peer_id,
                            PlaybackBufferStatusKind::Buffering,
                            Some(operation.state.position_ms),
                            None,
                        ),
                    ) {
                        send_status(ui, status).await;
                    }
                    send_status(
                        ui,
                        Event::detail(
                            "playback.wait_local",
                            "A majority is ready. The leader is still preparing its own audio.",
                        )
                        .reference("operation", &operation.operation_id),
                    )
                    .await;
                }
                send_buffer_view(ui, buffer, local_peer_id).await;
                return Ok(());
            }
            let _ = buffer.cancel(&operation.operation_id);
            let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
            if operation.kind == PlaybackBufferOperationKind::Resume {
                send_status(
                    ui,
                    Event::info(
                        "playback.quorum_recovered",
                        "Enough listeners have buffered audio again. Room playback is resuming.",
                    )
                    .reference("session", &operation.state.session_id)
                    .only_on_recovery("playback.quorum_lost"),
                )
                .await;
            }
            send_status(
                ui,
                Event::info(
                    "playback.committed",
                    format!("Playback started at {}. {ready} listeners are ready and {threshold} are required.",display_position(operation.state.position_ms)))
                    .reference("operation",&operation.operation_id)
                    .reference("session",&operation.state.session_id)
                    .field("ready",ready)
                    .field("required",threshold)
                    .recovers("playback.waiting"),
            )
            .await;
        }
        BufferQuorum::Impossible { .. } | BufferQuorum::TimedOut { .. } => {
            let mut reason = match quorum {
                BufferQuorum::Impossible {
                    ready,
                    failed,
                    threshold,
                } => format!(
                    "buffer quorum impossible ({ready} ready, {failed} failed, {threshold} required)"
                ),
                BufferQuorum::TimedOut { ready, threshold } => format!(
                    "buffer timed out after {}s ({ready} ready, {threshold} required)",
                    BUFFER_OPERATION_TIMEOUT.as_secs()
                ),
                _ => unreachable!(),
            };
            let failure = operation
                .statuses
                .values()
                .filter(|s| s.status == PlaybackBufferStatusKind::Failed)
                .filter_map(|s| s.error.as_deref().and_then(Event::cause_label))
                .min();
            if let Some(label) = failure {
                reason.push_str(&format!(" | {label}"));
            }
            let cause = match quorum {
                BufferQuorum::TimedOut { .. } => "The preparation deadline expired",
                _ => "Too many listeners failed to prepare audio",
            };
            let view = operation.view(&local_peer_id.to_string(), now);
            send_status(
                ui,
                Event::warn(
                    "playback.quorum_failed",
                    format!("{cause} for {} at {}. {} of {} listeners ready, {} required. Advancing the queue.", buffer_action(&operation.kind).to_lowercase(),display_position(operation.state.position_ms), view.ready,view.eligible_peers,view.threshold))
                    .reference("operation",&operation.operation_id)
                    .field("ready",view.ready)
                    .field("failed",view.failed)
                    .field("cause",failure)
                    .field("required",view.threshold)
                    .recovers("playback.waiting"),
            ).await;
            let state = operation.state.clone();
            handle_buffer_prepare_failure(
                buffer,
                audio_player,
                music,
                failed_audio_sessions,
                swarm,
                topic,
                targets,
                local_peer_id,
                &state,
                reason,
                ui,
            )
            .await?;
        }
        BufferQuorum::Waiting { .. } => {
            if let Some(operation) =
                buffer.prepare_republish_due(now, BUFFER_PREPARE_REPUBLISH_INTERVAL)
            {
                if let Some(status) = describe_buffer_publish_result(
                    "buffer prepare republish",
                    publish_playback_buffer_prepare(
                        swarm,
                        topic,
                        targets,
                        &operation,
                        local_peer_id,
                    ),
                ) {
                    send_status(ui, status).await;
                }
            }
            send_buffer_view(ui, buffer, local_peer_id).await;
        }
    }

    Ok(())
}

async fn commit_buffer_operation(
    operation: &BufferOperation,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<bool> {
    let mut state = operation.state.clone();
    if let (Some(player), Some(track)) = (audio_player.as_mut(), state.track.as_ref()) {
        if !player.start_prepared_stream(
            &state.session_id,
            &track.track_id,
            state.position_ms,
            false,
        )? {
            local_media.prepare_stream(
                player,
                client,
                Some(operation.operation_id.clone()),
                state.session_id.clone(),
                track,
                state.position_ms,
            )?;
            return Ok(false);
        }
    }

    let now = current_timestamp_micros();
    music.playback_version = music.playback_version.saturating_add(1);
    state.state_version = music.playback_version;
    state.issued_at_micros = now;
    state.playing = true;
    state.anchor_time_micros = now + duration_micros(MUSIC_START_DELAY);

    if matches!(operation.kind, PlaybackBufferOperationKind::Start) {
        remove_buffer_queue_item(music, operation);
        publish_queue_state(swarm, topic, targets, music, local_peer_id)?;
        send_queue_view(ui, local_peer_id, music).await;
    }

    let _ = music.set_playback_state(state.clone());
    publish_playback_state(swarm, topic, targets, &state)?;
    send_playback_view(ui, &state).await;
    Ok(true)
}

fn remove_buffer_queue_item(music: &mut MusicState, operation: &BufferOperation) {
    let Some(item_id) = operation.queue_item_id.as_ref() else {
        return;
    };
    if let Some(index) = music.queue.iter().position(|item| &item.item_id == item_id) {
        music.queue.remove(index);
    }
}

fn playback_state_resolves_buffer_prepare(
    current: Option<&PlaybackState>,
    session_id: &str,
    track_id: &str,
    leader_peer_id: &str,
) -> bool {
    let Some(current) = current else {
        return false;
    };
    if current.session_id != session_id || current.leader_peer_id != leader_peer_id {
        return false;
    }
    let Some(track) = current.track.as_ref() else {
        return false;
    };

    track.track_id == track_id
}

fn find_buffer_track<'a>(
    music: &'a MusicState,
    track_id: &str,
) -> Option<&'a crate::core::PlaybackTrack> {
    music
        .playback_state()
        .and_then(|state| state.track.as_ref())
        .filter(|track| track.track_id == track_id)
        .or_else(|| {
            music
                .queue
                .iter()
                .find(|item| item.track.track_id == track_id)
                .map(|item| &item.track)
        })
}

fn queue_item_from_playback_state(state: &PlaybackState) -> Option<QueueItem> {
    let track = state.track.clone()?;
    Some(QueueItem {
        item_id: format!("playback-{}", state.session_id),
        requested_by: state
            .track_requested_by
            .clone()
            .unwrap_or_else(|| state.leader_peer_id.clone()),
        added_at_micros: state.issued_at_micros,
        track,
    })
}

fn track_duration_for_session(music: &MusicState, session_id: &str, track_id: &str) -> Option<u64> {
    music
        .playback_state()
        .filter(|state| state.session_id == session_id)
        .and_then(|state| state.track.as_ref())
        .filter(|track| track.track_id == track_id)
        .map(|track| track.duration_ms)
        .or_else(|| {
            music
                .queue
                .iter()
                .find(|item| item.track.track_id == track_id)
                .map(|item| item.track.duration_ms)
        })
}

async fn send_unavailable_playback(ui: &mpsc::Sender<UiEvent>, state: &PlaybackState) {
    let _ = ui.send(UiEvent::Playback(None)).await;
    if let Some(track) = &state.track {
        let _ = ui
            .send(UiEvent::PlaybackUnavailable {
                session_id: state.session_id.clone(),
                track_id: track.track_id.clone(),
                title: track.title.clone(),
                source_url: crate::core::track_source_url(&track.track_id),
            })
            .await;
    }
}

async fn mark_local_audio_session_failed(
    audio_player: &mut Option<player::AudioPlayer>,
    music: &mut MusicState,
    failed_audio_sessions: &mut HashSet<String>,
    state: &PlaybackState,
    reason: String,
    ui: &mpsc::Sender<UiEvent>,
) {
    failed_audio_sessions.insert(state.session_id.clone());
    if let Some(player) = audio_player.as_mut() {
        player.stop();
    }

    if music
        .playback_state()
        .is_some_and(|current| current.session_id == state.session_id)
    {
        send_unavailable_playback(ui, state).await;
    }

    send_status(
        ui,
        Event::track_message(
            "playback.listener_failed",
            Level::Error,
            playback_state_title(state),
            |title| format!("Local playback stopped for “{title}”. The room session continues."),
        )
        .reference("session", &state.session_id)
        .cause(&reason),
    )
    .await;
}

fn playback_state_uses_failed_audio_session(
    failed_audio_sessions: &HashSet<String>,
    state: &PlaybackState,
) -> bool {
    state.track.is_some() && failed_audio_sessions.contains(&state.session_id)
}

fn playback_state_title(state: &PlaybackState) -> &str {
    state
        .track
        .as_ref()
        .map_or("playback", |track| track.title.as_str())
}

fn queue_start_leader<'a>(
    item: &QueueItem,
    members: &'a std::collections::BTreeSet<String>,
) -> Option<&'a String> {
    members.get(&item.requested_by).or_else(|| members.first())
}

fn should_take_over_preparation(swarm: &Network, op: &BufferOperation) -> bool {
    if op.kind == PlaybackBufferOperationKind::Start
        && let Some(requester) = &op.state.track_requested_by
        && !swarm.lost_member(requester)
    {
        return requester == &swarm.local_peer_id().to_string()
            && swarm.lost_member(&op.state.leader_peer_id);
    }
    swarm.elected_after_loss(&op.state.leader_peer_id)
}

async fn start_next_if_idle(
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    if !music.can_start_next() {
        return Ok(());
    }
    if buffer.is_active() {
        return Ok(());
    }

    let Some(item) = music.queue.front().cloned() else {
        return Ok(());
    };
    if queue_start_leader(&item, &swarm.listeners_in_room()) != Some(&local_peer_id.to_string()) {
        return Ok(());
    }
    begin_buffer_operation(
        buffer,
        music,
        item,
        PlaybackBufferOperationKind::Start,
        0,
        audio_player,
        client,
        local_media,
        failed_audio_sessions,
        swarm,
        topic,
        targets,
        local_peer_id,
        ui,
    )
    .await
}

async fn begin_buffer_operation(
    buffer: &mut BufferCoordinator,
    music: &mut MusicState,
    item: QueueItem,
    kind: PlaybackBufferOperationKind,
    position_ms: u64,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let now = current_timestamp_micros();
    let operation_id = format!("{local_peer_id}:{now}:buffer:{:?}", kind);
    let takeover = buffer.active().filter(|op| {
        op.state
            .track
            .as_ref()
            .is_some_and(|t| t.track_id == item.track.track_id)
            && op.kind == kind
            && should_take_over_preparation(swarm, op)
    });
    // Remote operations include ten extra seconds to receive the commit.
    // A takeover must not turn that allowance into extra preparation time.
    let deadline = takeover.map_or_else(
        || Instant::now() + BUFFER_OPERATION_TIMEOUT,
        |op| op.deadline - BUFFER_COMMIT_GRACE,
    );
    let session_id = if let Some(op) = takeover {
        op.state.session_id.clone()
    } else {
        match kind {
            PlaybackBufferOperationKind::Start => {
                format!("{local_peer_id}:{now}:{}", item.track.track_id)
            }
            PlaybackBufferOperationKind::Seek => music
                .playback_state()
                .map(|state| state.session_id.clone())
                .unwrap_or_else(|| format!("{local_peer_id}:{now}:{}", item.track.track_id)),
            PlaybackBufferOperationKind::Resume => music
                .playback_state()
                .map(|state| state.session_id.clone())
                .unwrap_or_else(|| format!("{local_peer_id}:{now}:{}", item.track.track_id)),
        }
    };
    let expected_peers = playback_members(swarm, targets.rendezvous_nodes);
    // An assisted lookup can finish while the media route to its helper
    // is still being repaired. Don't disable fallback for the whole session.
    local_media.has_room_peers = swarm.members().len() > 1;
    let state = PlaybackState {
        session_id,
        leader_peer_id: local_peer_id.to_string(),
        track: Some(item.track.clone()),
        track_requested_by: Some(item.requested_by.clone()),
        state_version: music.playback_version.saturating_add(1),
        issued_at_micros: now,
        playing: false,
        position_ms,
        anchor_time_micros: now,
        rate: 1.0,
    };
    let queue_item_id = matches!(kind, PlaybackBufferOperationKind::Start).then_some(item.item_id);
    let operation = buffer
        .start_leader_operation(
            operation_id.clone(),
            state.clone(),
            kind,
            queue_item_id,
            expected_peers,
            deadline,
        )
        .clone();

    if let Some(player) = audio_player.as_mut() {
        player.set_playing(false, now)?;
    }
    if let Some(status) = describe_buffer_publish_result(
        "buffer prepare",
        publish_playback_buffer_prepare(swarm, topic, targets, &operation, local_peer_id),
    ) {
        send_status(ui, status).await;
    }
    let _ = buffer.mark_prepare_published(&operation.operation_id, Instant::now());
    let _ = buffer.mark_status(
        &operation.operation_id,
        &operation.state.session_id,
        &local_peer_id.to_string(),
        PlaybackBufferStatusKind::Buffering,
        Some(position_ms),
        None,
        Instant::now(),
    );
    if let Some(status) = describe_buffer_publish_result(
        "buffer local status",
        publish_playback_buffer_status(
            swarm,
            topic,
            targets,
            &operation.operation_id,
            &operation.state.session_id,
            local_peer_id,
            PlaybackBufferStatusKind::Buffering,
            Some(position_ms),
            None,
        ),
    ) {
        send_status(ui, status).await;
    }
    send_buffer_view(ui, buffer, local_peer_id).await;
    send_status(ui, prepare_wait(&operation)).await;

    if failed_audio_sessions.contains(&state.session_id) {
        // A newly elected coordinator may already have failed this session
        // as a follower. Resolve it explicitly instead of reviving stale audio.
        return handle_buffer_prepare_failure(
            buffer,
            audio_player,
            music,
            failed_audio_sessions,
            swarm,
            topic,
            targets,
            local_peer_id,
            &state,
            "local audio already failed for this session".into(),
            ui,
        )
        .await;
    }
    let Some(track) = state.track.as_ref() else {
        return Ok(());
    };
    if let Some(player) = audio_player.as_mut() {
        let result = local_media.prepare_stream(
            player,
            client,
            Some(operation.operation_id.clone()),
            operation.state.session_id.clone(),
            track,
            position_ms,
        );
        if let Err(err) = result {
            handle_buffer_prepare_failure(
                buffer,
                audio_player,
                music,
                failed_audio_sessions,
                swarm,
                topic,
                targets,
                local_peer_id,
                &state,
                format!("stream prepare failed: {err:#}"),
                ui,
            )
            .await?;
        }
    } else {
        let buffered_until = Some(
            position_ms
                .saturating_add(BUFFER_READY_WINDOW_MS)
                .min(track.duration_ms),
        );
        let _ = buffer.mark_status(
            &operation.operation_id,
            &operation.state.session_id,
            &local_peer_id.to_string(),
            PlaybackBufferStatusKind::Ready,
            buffered_until,
            None,
            Instant::now(),
        );
        resolve_buffer_operation(
            buffer,
            music,
            audio_player,
            client,
            local_media,
            failed_audio_sessions,
            swarm,
            topic,
            targets,
            local_peer_id,
            ui,
        )
        .await?;
    }

    Ok(())
}

async fn stop_current_playback(
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    reason: &str,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let stopped = describe_playback(
        Event::info("playback.stopped", "Room playback stopped.").label("reason", reason),
        music.playback_state(),
        audio_player,
    );
    if let Some(player) = audio_player.as_mut() {
        player.stop();
    }
    if let Some(cancel) = music.take_local_pending_cancel(local_peer_id, reason) {
        publish_playback_cancel(
            swarm,
            topic,
            targets,
            &cancel.session_id,
            local_peer_id,
            &cancel.reason,
        )?;
    }

    let state = music.stop_current_playback(local_peer_id, current_timestamp_micros());
    publish_playback_state(swarm, topic, targets, &state)?;
    send_playback_view(ui, &state).await;
    send_status(ui, stopped).await;
    Ok(())
}

async fn propose_or_execute_vote(
    action: VoteAction,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer_coordinator: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    room_peer_count: usize,
    queue_request_times: &mut HashMap<String, Instant>,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    if music.active_vote.is_some() {
        send_status(
            ui,
            Event::warn(
                "vote.already_open",
                "Finish the current vote before opening another.",
            ),
        )
        .await;
        return Ok(());
    }

    let eligible_peers = swarm.members();
    if matches!(action, VoteAction::Remove { .. }) && eligible_peers.len() < 2 {
        send_status(
            ui,
            Event::warn(
                "vote.independent_required",
                "Removing another listener’s song requires a ballot from another room member.",
            ),
        )
        .await;
        return Ok(());
    }
    let now = current_timestamp_micros();
    let proposal = VoteProposal {
        eligible_peers,
        vote_id: new_vote_id(local_peer_id, now),
        proposer: local_peer_id.to_string(),
        action,
        queue_version: music.queue_version,
        playback_session_id: music.playback_state().map(|state| state.session_id.clone()),
        created_at_micros: now,
    };
    if let Some(reason) = music.stale_vote_reason(&proposal) {
        send_status(
            ui,
            Event::info(
                "vote.stale",
                "The vote no longer applies to the current room state.",
            )
            .label("reason", reason),
        )
        .await;
        return Ok(());
    }

    music.start_vote(proposal.clone(), Instant::now() + VOTE_TIMEOUT);
    publish_vote_proposal(swarm, topic, targets, &proposal, local_peer_id)?;
    publish_vote_ballot(
        swarm,
        topic,
        targets,
        &proposal.vote_id,
        local_peer_id,
        true,
    )?;
    let approval_count = music
        .active_vote
        .as_ref()
        .map_or(0, |vote| vote.approval_count());
    let threshold = majority_threshold(room_peer_count);
    send_vote_view(ui, music, threshold, room_peer_count, local_peer_id).await;
    send_status(
        ui,
        Event::info(
            "vote.opened",
            format!(
                "Opened a vote to {}. {approval_count} approvals so far, {threshold} required.",
                describe_vote_action(&proposal.action, &music.queue)
            ),
        )
        .reference("vote", &proposal.vote_id),
    )
    .await;

    resolve_active_vote(
        music,
        audio_player,
        client,
        local_media,
        failed_audio_sessions,
        buffer_coordinator,
        swarm,
        topic,
        targets,
        local_peer_id,
        room_peer_count,
        queue_request_times,
        ui,
    )
    .await
}

async fn cast_vote(
    approve: bool,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer_coordinator: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    room_peer_count: usize,
    queue_request_times: &mut HashMap<String, Instant>,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    if music.active_vote.as_ref().is_some_and(|v| {
        !v.proposal
            .eligible_peers
            .contains(&local_peer_id.to_string())
    }) {
        send_status(
            ui,
            Event::warn(
                "vote.ineligible",
                "Only listeners present when the vote opened can cast a ballot.",
            ),
        )
        .await;
        return Ok(());
    }
    let Some(vote_outcome) = music.cast_vote(local_peer_id.to_string(), approve) else {
        send_status(ui, Event::warn("vote.missing", "There is no open vote.")).await;
        return Ok(());
    };
    let vote_id = match vote_outcome {
        VoteCastOutcome::Accepted { vote_id } => vote_id,
        VoteCastOutcome::Duplicate { vote_id } => {
            send_status(
                ui,
                Event::warn("vote.already_cast", "Your ballot was already recorded.")
                    .reference("vote", &vote_id),
            )
            .await;
            return Ok(());
        }
    };

    publish_vote_ballot(swarm, topic, targets, &vote_id, local_peer_id, approve)?;
    send_status(
        ui,
        Event::detail("vote.ballot", "Your ballot was recorded.")
            .reference("vote", &vote_id)
            .field("approved", approve),
    )
    .await;
    send_vote_view(
        ui,
        music,
        majority_threshold(room_peer_count),
        room_peer_count,
        local_peer_id,
    )
    .await;

    resolve_active_vote(
        music,
        audio_player,
        client,
        local_media,
        failed_audio_sessions,
        buffer_coordinator,
        swarm,
        topic,
        targets,
        local_peer_id,
        room_peer_count,
        queue_request_times,
        ui,
    )
    .await
}

async fn resolve_active_vote(
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer_coordinator: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    room_peer_count: usize,
    queue_request_times: &mut HashMap<String, Instant>,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let threshold = majority_threshold(room_peer_count);
    if let Some(proposal) = music.ready_vote_waiting_for_queue(threshold) {
        request_queue_for_vote_context(
            &proposal,
            music.queue_version,
            music.queue_updated_at,
            queue_request_times,
            swarm,
            topic,
            targets,
            local_peer_id,
            ui,
        )
        .await;
        return Ok(());
    }

    let Some(resolution) = music.resolve_vote(threshold, room_peer_count) else {
        return Ok(());
    };

    send_vote_view(ui, music, threshold, room_peer_count, local_peer_id).await;
    let proposal = match resolution {
        VoteResolution::Passed(proposal) => {
            send_status(
                ui,
                Event::info(
                    "vote.passed",
                    format!(
                        "The room voted to {}.",
                        describe_vote_action(&proposal.action, &music.queue)
                    ),
                )
                .reference("vote", &proposal.vote_id),
            )
            .await;
            proposal
        }
        VoteResolution::Rejected(proposal) => {
            send_status(
                ui,
                Event::info(
                    "vote.rejected",
                    format!(
                        "The room rejected the proposal to {}.",
                        describe_vote_action(&proposal.action, &music.queue)
                    ),
                )
                .reference("vote", &proposal.vote_id),
            )
            .await;
            return Ok(());
        }
    };

    if let Some(reason) = music.stale_vote_reason(&proposal) {
        send_status(
            ui,
            Event::info(
                "vote.stale",
                "The vote no longer applies to the current room state.",
            )
            .label("reason", reason),
        )
        .await;
        return Ok(());
    }

    if music.should_execute_vote_locally(&proposal, local_peer_id) {
        execute_vote_action(
            proposal,
            music,
            audio_player,
            client,
            local_media,
            failed_audio_sessions,
            buffer_coordinator,
            swarm,
            topic,
            targets,
            local_peer_id,
            ui,
        )
        .await?;
    }

    Ok(())
}

async fn execute_vote_action(
    proposal: VoteProposal,
    music: &mut MusicState,
    audio_player: &mut Option<player::AudioPlayer>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    failed_audio_sessions: &mut HashSet<String>,
    buffer_coordinator: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let actor_peer_id = parse_peer_id(&proposal.proposer).unwrap_or(local_peer_id);
    match proposal.action {
        VoteAction::Pause => {
            let now = proposal.created_at_micros;
            if let Some(state) = music.pause_playback_for_vote(actor_peer_id, now) {
                if let Some(player) = audio_player.as_mut() {
                    player.set_playing(false, now)?;
                }
                publish_playback_state_if_local_source(
                    swarm,
                    topic,
                    targets,
                    &state,
                    local_peer_id,
                )?;
                send_playback_view(ui, &state).await;
            }
        }
        VoteAction::Resume => {
            if proposal.proposer != local_peer_id.to_string() {
                return Ok(());
            }
            let now = proposal.created_at_micros;
            let Some(current) = music.playback_state().cloned() else {
                return Ok(());
            };
            let Some(item) = queue_item_from_playback_state(&current) else {
                return Ok(());
            };
            let position_ms = playback_position_ms(&current, now);
            if let Some(state) = music.pause_playback_for_vote(actor_peer_id, now) {
                if let Some(player) = audio_player.as_mut() {
                    player.set_playing(false, now)?;
                }
                publish_playback_state_if_local_source(
                    swarm,
                    topic,
                    targets,
                    &state,
                    local_peer_id,
                )?;
                send_playback_view(ui, &state).await;
            }
            begin_buffer_operation(
                buffer_coordinator,
                music,
                item,
                PlaybackBufferOperationKind::Resume,
                position_ms,
                audio_player,
                client,
                local_media,
                failed_audio_sessions,
                swarm,
                topic,
                targets,
                local_peer_id,
                ui,
            )
            .await?;
        }
        VoteAction::Skip => {
            // Stopping playback replaces the track with an idle state.
            let Some(track) = music
                .playback_state()
                .and_then(|state| state.track.as_ref())
            else {
                return Ok(());
            };
            let skipped =
                Event::track_message("playback.skipped", Level::Info, &track.title, |title| {
                    format!("The room skipped “{title}”.")
                })
                .reference("vote", &proposal.vote_id);
            let skipped = describe_playback(skipped, music.playback_state(), audio_player);
            if let Some(player) = audio_player.as_mut() {
                player.stop();
            }
            let state =
                music.stop_current_playback_for_vote(actor_peer_id, proposal.created_at_micros);
            send_status(ui, skipped).await;
            publish_playback_state_if_local_source(swarm, topic, targets, &state, local_peer_id)?;
            send_playback_view(ui, &state).await;
            if proposal.proposer == local_peer_id.to_string() {
                start_next_if_idle(
                    music,
                    audio_player,
                    client,
                    local_media,
                    failed_audio_sessions,
                    buffer_coordinator,
                    swarm,
                    topic,
                    targets,
                    local_peer_id,
                    ui,
                )
                .await?;
            }
        }
        VoteAction::Seek { position_ms } => {
            if proposal.proposer != local_peer_id.to_string() {
                return Ok(());
            }
            let now = proposal.created_at_micros;
            let Some(current) = music.playback_state().cloned() else {
                return Ok(());
            };
            let Some(item) = queue_item_from_playback_state(&current) else {
                return Ok(());
            };
            let position_ms = position_ms.min(item.track.duration_ms);
            if let Some(state) = music.pause_playback_for_vote(actor_peer_id, now) {
                if let Some(player) = audio_player.as_mut() {
                    player.set_playing(false, now)?;
                }
                publish_playback_state_if_local_source(
                    swarm,
                    topic,
                    targets,
                    &state,
                    local_peer_id,
                )?;
                send_playback_view(ui, &state).await;
            }
            begin_buffer_operation(
                buffer_coordinator,
                music,
                item,
                PlaybackBufferOperationKind::Seek,
                position_ms,
                audio_player,
                client,
                local_media,
                failed_audio_sessions,
                swarm,
                topic,
                targets,
                local_peer_id,
                ui,
            )
            .await?;
        }
        VoteAction::Remove { item_id } => {
            if let Some(index) = music.queue.iter().position(|item| item.item_id == item_id) {
                let removed = music.queue.remove(index);
                music.mark_queue_vote_applied(proposal.created_at_micros);
                publish_queue_snapshot(swarm, topic, targets, local_peer_id, music)?;
                send_queue_view(ui, local_peer_id, music).await;
                if let Some(item) = removed {
                    send_status(
                        ui,
                        Event::info(
                            "queue.removed",
                            format!(
                                "Removed “{}” from the queue.",
                                track_label(&item.track.title)
                            ),
                        ),
                    )
                    .await;
                }
            } else {
                send_status(
                    ui,
                    Event::info(
                        "vote.target_gone",
                        "The voted change was discarded because the song has already left the queue."),
                )
                .await;
            }
        }
        VoteAction::Move { item_id, to_index } => {
            if let Some(index) = music.queue.iter().position(|item| item.item_id == item_id) {
                if let Some(item) = music.queue.remove(index) {
                    let to_index = to_index.min(music.queue.len());
                    music.queue.insert(to_index, item);
                    music.mark_queue_vote_applied(proposal.created_at_micros);
                    publish_queue_snapshot(swarm, topic, targets, local_peer_id, music)?;
                    send_queue_view(ui, local_peer_id, music).await;
                    send_status(
                        ui,
                        Event::info(
                            "queue.moved",
                            format!("Moved the song to queue position {}.", to_index + 1),
                        ),
                    )
                    .await;
                }
            } else {
                send_status(
                    ui,
                    Event::info(
                        "vote.target_gone",
                        "The voted change was discarded because the song has already left the queue."),
                )
                .await;
            }
        }
    }

    Ok(())
}

fn publish_vote_proposal(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    proposal: &VoteProposal,
    local_peer_id: PeerId,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::VoteProposal {
            proposal: proposal.clone(),
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_vote_ballot(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    vote_id: &str,
    local_peer_id: PeerId,
    approve: bool,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::VoteBallot {
            vote_id: vote_id.to_string(),
            peer_id: local_peer_id.to_string(),
            approve,
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_playback_state(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    state: &PlaybackState,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::PlaybackState {
            ordered: true,
            state: state.clone(),
            nonce: new_nonce(
                state
                    .leader_peer_id
                    .parse()
                    .unwrap_or_else(|_| *swarm.local_peer_id()),
            ),
        },
    )
}

fn publish_playback_state_if_local_source(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    state: &PlaybackState,
    local_peer_id: PeerId,
) -> Result<()> {
    if state.leader_peer_id == local_peer_id.to_string() {
        publish_playback_state(swarm, topic, targets, state)?;
    }
    Ok(())
}

fn publish_playback_ready(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    session_id: &str,
    local_peer_id: PeerId,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::PlaybackReady {
            session_id: session_id.to_string(),
            peer_id: local_peer_id.to_string(),
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_playback_cancel(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    session_id: &str,
    local_peer_id: PeerId,
    reason: &str,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::PlaybackCancel {
            session_id: session_id.to_string(),
            leader_peer_id: local_peer_id.to_string(),
            reason: reason.to_string(),
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_playback_buffer_prepare(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    _targets: &PublishTargets<'_>,
    operation: &BufferOperation,
    local_peer_id: PeerId,
) -> Result<RoomPublishOutcome> {
    let track_id = operation
        .state
        .track
        .as_ref()
        .map_or_else(String::new, |track| track.track_id.clone());
    publish_room_wire_with_outcome(
        swarm,
        topic,
        &WireMessage::PlaybackBufferPrepare {
            queue_item_id: operation.queue_item_id.clone(),
            commit_version: Some(operation.state.state_version),
            ordered: true,
            operation_id: operation.operation_id.clone(),
            session_id: operation.state.session_id.clone(),
            track_id,
            position_ms: operation.state.position_ms,
            kind: operation.kind.clone(),
            expected_peers: operation.expected_peers.iter().cloned().collect(),
            leader_peer_id: local_peer_id.to_string(),
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_playback_buffer_status(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    _targets: &PublishTargets<'_>,
    operation_id: &str,
    session_id: &str,
    local_peer_id: PeerId,
    status: PlaybackBufferStatusKind,
    buffered_until_ms: Option<u64>,
    error: Option<String>,
) -> Result<RoomPublishOutcome> {
    let error = error
        .as_deref()
        .and_then(Event::cause_label)
        .map(str::to_owned);
    publish_room_wire_with_outcome(
        swarm,
        topic,
        &WireMessage::PlaybackBufferStatus {
            operation_id: operation_id.to_string(),
            session_id: session_id.to_string(),
            peer_id: local_peer_id.to_string(),
            status,
            buffered_until_ms,
            error,
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn describe_buffer_publish_result(
    action: &str,
    result: Result<RoomPublishOutcome>,
) -> Option<Event> {
    match result {
        Ok(RoomPublishOutcome::Published) => None,
        Ok(RoomPublishOutcome::NoSubscribers) => Some(
            Event::detail(
                "sync.buffer_no_route",
                "Buffer coordination is waiting for a room subscriber.",
            )
            .label("action", action),
        ),
        Ok(RoomPublishOutcome::Congested) => Some(
            Event::warn(
                "sync.buffer_congested",
                "Buffer coordination is delayed because peer queues are full.",
            )
            .label("action", action),
        ),
        Err(err) => Some(
            Event::warn(
                "sync.buffer_publish_failed",
                "Could not publish a buffer coordination update.",
            )
            .label("action", action)
            .cause(&err),
        ),
    }
}

fn publish_local_buffer_health(
    playback_health: &mut PlaybackHealth,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    local_peer_id: PeerId,
    session_id: &str,
    status: PlaybackBufferStatusKind,
    buffered_until_ms: Option<u64>,
    ready_through_end: bool,
) -> Result<()> {
    let should_publish = playback_health.mark_local_status_for_publish(
        session_id,
        &local_peer_id.to_string(),
        status.clone(),
        buffered_until_ms,
        Instant::now(),
        ready_through_end,
    );
    if !should_publish {
        return Ok(());
    }
    let ready = status == PlaybackBufferStatusKind::Ready;
    let outcome = publish_playback_buffer_health(
        swarm,
        topic,
        session_id,
        local_peer_id,
        status,
        buffered_until_ms,
        false,
    );
    // One delayed retry, coalesced with any newer progress. A failed retry
    // must not start an endless publish loop in an empty room.
    if ready && !matches!(outcome, Ok(RoomPublishOutcome::Published)) {
        playback_health.retry_ready();
    }
    outcome.map(|_| ())
}

fn publish_playback_buffer_health(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    session_id: &str,
    local_peer_id: PeerId,
    status: PlaybackBufferStatusKind,
    buffered_until_ms: Option<u64>,
    request_refresh: bool,
) -> Result<RoomPublishOutcome> {
    publish_room_wire_with_outcome(
        swarm,
        topic,
        &WireMessage::PlaybackBufferHealth {
            session_id: session_id.to_string(),
            peer_id: local_peer_id.to_string(),
            status,
            buffered_until_ms,
            sequence: NONCE_SEQ.fetch_add(1, Ordering::Relaxed) + 1,
            request_refresh,
            nonce: new_nonce(local_peer_id),
        },
    )
}

fn publish_playback_buffer_cancel(
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    operation_id: &str,
    session_id: &str,
    local_peer_id: PeerId,
    reason: &str,
) -> Result<()> {
    publish_room_wire(
        swarm,
        topic,
        targets,
        &WireMessage::PlaybackBufferCancel {
            operation_id: operation_id.to_string(),
            session_id: session_id.to_string(),
            leader_peer_id: local_peer_id.to_string(),
            reason: reason.to_string(),
            nonce: new_nonce(local_peer_id),
        },
    )
}

async fn abandon_local_buffer_operation(
    buffer: &mut BufferCoordinator,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    reason: &str,
    ui: &mpsc::Sender<UiEvent>,
) {
    let Some(operation) = buffer.clear_if_local_leader(&local_peer_id.to_string()) else {
        return;
    };

    if let Err(err) = publish_playback_buffer_cancel(
        swarm,
        topic,
        targets,
        &operation.operation_id,
        &operation.state.session_id,
        local_peer_id,
        reason,
    ) {
        send_status(
            ui,
            Event::warn(
                "playback.cancel_failed",
                "Could not announce a canceled preparation.",
            )
            .cause(&err),
        )
        .await;
    }
    let _ = ui.send(UiEvent::PlaybackBuffer(None)).await;
    send_status(
        ui,
        Event::detail(
            "playback.superseded",
            "Another playback action superseded this preparation.",
        )
        .reference("operation", &operation.operation_id)
        .recovers("playback.waiting"),
    )
    .await;
}

fn cancel_local_pending_playback(
    music: &mut MusicState,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    reason: &str,
) {
    if let Some(cancel) = music.take_local_pending_cancel(local_peer_id, reason) {
        let _ = publish_playback_cancel(
            swarm,
            topic,
            targets,
            &cancel.session_id,
            local_peer_id,
            &cancel.reason,
        );
    }
}

async fn maybe_start_pending_playback(
    music: &mut MusicState,
    swarm: &mut Network,
    topic: &gossipsub::IdentTopic,
    targets: &PublishTargets<'_>,
    local_peer_id: PeerId,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    if let Some(start) = music.maybe_start_pending_playback(
        local_peer_id,
        Instant::now(),
        current_timestamp_micros(),
        MUSIC_START_DELAY,
    ) {
        publish_playback_state(swarm, topic, targets, &start.state)?;
        send_playback_view(ui, &start.state).await;
        send_status(
            ui,
            Event::info("playback.scheduled", "Playback is scheduled to start.")
                .field("ready", start.ready)
                .field("expected", start.expected)
                .field("delay_ms", MUSIC_START_DELAY.as_millis() as u64)
                .label("reason", start.reason),
        )
        .await;
    }

    Ok(())
}

async fn apply_playback_prepare(
    open_output: Option<&player::OutputSettings>,
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    audio_player: &mut Option<player::AudioPlayer>,
    music: &mut MusicState,
    state: &PlaybackState,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<bool> {
    let now = current_timestamp_micros();
    let invalidated_vote = music.set_remote_playback_prepare(state.clone());
    if let Some(player) = audio_player.as_mut() {
        player.set_playing(false, now)?;
    }

    send_playback_view(ui, state).await;
    if let Some(invalidated_vote) = invalidated_vote {
        let _ = ui.send(UiEvent::Vote(None)).await;
        send_status(
            ui,
            Event::info(
                "vote.invalidated",
                "A playback change closed the pending vote.",
            )
            .label("reason", invalidated_vote.reason),
        )
        .await;
    }

    let Some(track) = &state.track else {
        return Ok(true);
    };

    send_status(
        ui,
        Event::detail("playback.preparing", "Preparing audio for this listener.")
            .label("track", &track.title),
    )
    .await;
    if !ensure_audio_output(audio_player, open_output, ui, "playback prepare").await {
        send_status(
            ui,
            Event::detail(
                "output.ready_without_device",
                "Reported ready so other listeners can continue while local output is unavailable.",
            ),
        )
        .await;
        return Ok(true);
    }

    send_status(
        ui,
        Event::detail(
            "playback.streaming",
            "Opened the audio stream for this listener.",
        )
        .label("track", &track.title),
    )
    .await;
    if let Some(player) = audio_player.as_mut() {
        local_media.prepare_stream(
            player,
            client,
            None,
            state.session_id.clone(),
            track,
            state.position_ms,
        )?;
    }
    Ok(false)
}

async fn apply_playback_cancel(
    audio_player: &mut Option<player::AudioPlayer>,
    music: &mut MusicState,
    session_id: &str,
    reason: &str,
    ui: &mpsc::Sender<UiEvent>,
) {
    let Some(state) = music
        .playback_state()
        .filter(|state| state.session_id == session_id)
    else {
        return;
    };
    let event = if reason == "local audio stream failed" {
        leader_failure_event(state, reason)
    } else {
        Event::detail("playback.remote_stopped", "The leader canceled playback.")
            .reference("session", session_id)
            .cause(reason)
    };

    if let Some(player) = audio_player.as_mut() {
        player.stop();
    }
    let invalidated_vote = music.cancel_playback(session_id);
    let _ = ui.send(UiEvent::Playback(None)).await;
    if let Some(invalidated_vote) = invalidated_vote {
        let _ = ui.send(UiEvent::Vote(None)).await;
        send_status(
            ui,
            Event::info(
                "vote.invalidated",
                "A playback change closed the pending vote.",
            )
            .label("reason", invalidated_vote.reason),
        )
        .await;
    }
    send_status(ui, event).await;
}

fn sync_loaded_player_to_state(
    audio_player: &mut Option<player::AudioPlayer>,
    state: &PlaybackState,
    now_micros: i64,
) -> Result<()> {
    let Some(track) = &state.track else {
        return Ok(());
    };
    let Some(player) = audio_player.as_mut() else {
        return Ok(());
    };
    if player.current_track_id() != Some(track.track_id.as_str()) {
        return Ok(());
    }
    if player.current_session_id().is_some()
        && player.current_session_id() != Some(state.session_id.as_str())
    {
        return Ok(());
    }

    let desired_position = playback_position_ms(state, now_micros);
    let should_play = playback_should_be_audible(state, now_micros);
    let current_position = player.position_ms(now_micros);
    let drift = current_position.abs_diff(desired_position);

    if drift > MUSIC_DRIFT_SEEK_THRESHOLD_MS || (should_play && !player.is_playing()) {
        player.seek(desired_position, should_play, now_micros)?;
    } else {
        player.set_playing(should_play, now_micros)?;
    }

    Ok(())
}

fn finished_playback_role(
    state: &PlaybackState,
    local_peer_id: PeerId,
    now_micros: i64,
    local_audio_finished: bool,
) -> Option<FinishedPlaybackRole> {
    if state.track.is_none() || !state.playing || now_micros < state.anchor_time_micros {
        return None;
    }

    let finished = !can_play_at_position(state, playback_position_ms(state, now_micros))
        || local_audio_finished;
    if !finished {
        return None;
    }

    if state.leader_peer_id == local_peer_id.to_string() {
        Some(FinishedPlaybackRole::Leader)
    } else {
        Some(FinishedPlaybackRole::Follower)
    }
}

fn playback_members(swarm: &Network, infrastructure: &HashSet<PeerId>) -> HashSet<String> {
    swarm
        .listeners_in_room()
        .into_iter()
        .filter(|id| {
            id.parse::<PeerId>()
                .is_ok_and(|p| !infrastructure.contains(&p))
        })
        .collect()
}

async fn apply_remote_playback_state(
    client: &reqwest::Client,
    local_media: &mut LocalMediaResolver,
    audio_player: &mut Option<player::AudioPlayer>,
    music: &mut MusicState,
    state: &PlaybackState,
    ui: &mpsc::Sender<UiEvent>,
) -> Result<()> {
    let now = current_timestamp_micros();
    let desired_position = playback_position_ms(state, now);
    if let Some(previous) = music.playback_state().filter(|previous| {
        previous.track.is_some()
            && (state.track.is_none() || state.session_id != previous.session_id)
    }) {
        let event = Event::detail(
            "playback.remote_transition",
            "A room playback update replaced the active track.",
        )
        .reference("next_session", &state.session_id)
        .reference("next_leader", &state.leader_peer_id)
        .field("next_idle", state.track.is_none())
        .field("next_state_version", state.state_version);
        send_status(ui, describe_playback(event, Some(previous), audio_player)).await;
    }
    if state.track.is_none() {
        if let Some(player) = audio_player.as_mut() {
            player.stop();
        }
        let invalidated_vote = music.set_playback_state(state.clone());
        send_playback_view(ui, state).await;
        if let Some(invalidated_vote) = invalidated_vote {
            let _ = ui.send(UiEvent::Vote(None)).await;
            send_status(
                ui,
                Event::info(
                    "vote.invalidated",
                    "A playback change closed the pending vote.",
                )
                .label("reason", invalidated_vote.reason),
            )
            .await;
        }
        return Ok(());
    }

    let invalidated_vote = music.set_playback_state(state.clone());
    send_playback_view(ui, state).await;
    if let Some(invalidated_vote) = invalidated_vote {
        let _ = ui.send(UiEvent::Vote(None)).await;
        send_status(
            ui,
            Event::info(
                "vote.invalidated",
                "A playback change closed the pending vote.",
            )
            .label("reason", invalidated_vote.reason),
        )
        .await;
    }

    if let Some(track) = &state.track {
        if let Some(player) = audio_player.as_mut() {
            if player.current_track_id() != Some(track.track_id.as_str())
                || player.current_session_id() != Some(state.session_id.as_str())
            {
                send_status(
                    ui,
                    Event::detail(
                        "playback.streaming",
                        "Opened the audio stream for this listener.",
                    )
                    .label("track", &track.title),
                )
                .await;
                local_media.prepare_stream(
                    player,
                    client,
                    None,
                    state.session_id.clone(),
                    track,
                    desired_position,
                )?;
            } else {
                // Periodic snapshots and local clock ticks must use the same catch-up path.
                sync_loaded_player_to_state(audio_player, state, now)?;
            }
        }
    }

    Ok(())
}

async fn send_playback_view(ui: &mpsc::Sender<UiEvent>, state: &PlaybackState) {
    let now = current_timestamp_micros();
    let playback = state.track.as_ref().map(|track| PlaybackView {
        session_id: state.session_id.clone(),
        track_id: track.track_id.clone(),
        source_url: crate::core::track_source_url(&track.track_id),
        title: track.title.clone(),
        playing: playback_should_be_audible(state, now),
        position_ms: playback_position_ms(state, now),
        duration_ms: track.duration_ms,
        leader_peer_id: state.leader_peer_id.clone(),
    });
    let _ = ui.send(UiEvent::Playback(playback)).await;
}

async fn send_buffer_view(
    ui: &mpsc::Sender<UiEvent>,
    buffer: &BufferCoordinator,
    local_peer_id: PeerId,
) {
    let view = buffer
        .active()
        .map(|operation| operation.view(&local_peer_id.to_string(), Instant::now()));
    let _ = ui.send(UiEvent::PlaybackBuffer(view)).await;
}

fn current_timestamp_micros() -> i64 {
    Local::now().timestamp_micros()
}

fn new_nonce(peer_id: PeerId) -> u64 {
    let mut hasher = DefaultHasher::new();
    let sequence = NONCE_SEQ.fetch_add(1, Ordering::Relaxed);
    peer_id.hash(&mut hasher);
    current_timestamp_micros().hash(&mut hasher);
    sequence.hash(&mut hasher);
    hasher.finish()
}

fn new_message_id(peer_id: PeerId, sent_at: i64, sequence: u64, text: &str) -> String {
    let mut hasher = DefaultHasher::new();
    peer_id.hash(&mut hasher);
    sent_at.hash(&mut hasher);
    sequence.hash(&mut hasher);
    text.hash(&mut hasher);
    format!("{peer_id}-{sent_at}-{:x}", hasher.finish())
}

fn new_queue_item_id(peer_id: PeerId, track_id: &str, now: i64) -> String {
    let mut hasher = DefaultHasher::new();
    peer_id.hash(&mut hasher);
    now.hash(&mut hasher);
    track_id.hash(&mut hasher);
    format!("q-{peer_id}-{now}-{:x}", hasher.finish())
}

fn new_vote_id(peer_id: PeerId, created_at_micros: i64) -> String {
    let mut hasher = DefaultHasher::new();
    peer_id.hash(&mut hasher);
    created_at_micros.hash(&mut hasher);
    NONCE_SEQ.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);
    format!("v-{peer_id}-{created_at_micros}-{:x}", hasher.finish())
}

async fn send_status(ui: &mpsc::Sender<UiEvent>, event: Event) {
    let _ = ui.send(UiEvent::Log(event)).await;
}

async fn send_peer_views(
    ui: &mpsc::Sender<UiEvent>,
    connections: &ConnectionState,
    rendezvous_nodes: &HashSet<PeerId>,
) {
    let _ = ui
        .send(UiEvent::Peers(connections.peer_views(rendezvous_nodes)))
        .await;
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use libp2p::identity;
    use tokio::task::JoinHandle;

    use crate::connection_state::{
        DIRECT_PROMOTION_FAILURE_DEDUP_WINDOW, DIRECT_PROMOTION_MAX_FAILURES,
        DIRECT_PROMOTION_MEDIUM_RETRY_FAILURES, DIRECT_PROMOTION_MEDIUM_RETRY_INTERVAL,
        DIRECT_PROMOTION_RETRY_INTERVAL, DIRECT_PROMOTION_SLOW_RETRY_FAILURES,
        DIRECT_PROMOTION_SLOW_RETRY_INTERVAL, DirectPromotionBackoff,
        DirectPromotionFailureOutcome, normalize_direct_peer_address,
    };

    use super::*;

    fn peer_id() -> PeerId {
        identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    #[test]
    fn zero_peer_recovery_schedules_full_discovery_burst_and_repeats() {
        let now = Instant::now();
        let mut recovery = ZeroPeerRecovery::default();

        assert!(recovery.start(now));
        assert!(!recovery.start(now));
        assert!(recovery.active);
        assert_eq!(recovery.discover_deadlines.len(), 5);

        assert!(recovery.pop_due_discovery(now));
        assert!(!recovery.pop_due_discovery(now + Duration::from_secs(4)));
        assert!(recovery.pop_due_discovery(now + Duration::from_secs(5)));
        assert!(recovery.pop_due_discovery(now + Duration::from_secs(10)));
        assert!(recovery.pop_due_discovery(now + Duration::from_secs(20)));
        assert!(recovery.pop_due_discovery(now + Duration::from_secs(30)));

        assert_eq!(
            recovery.discover_deadlines.front().copied(),
            Some(now + Duration::from_secs(60))
        );
        assert!(!recovery.pop_due_discovery(now + Duration::from_secs(59)));
        assert!(recovery.pop_due_discovery(now + Duration::from_secs(60)));
    }

    #[test]
    fn zero_peer_recovery_clears_when_a_room_peer_returns() {
        let now = Instant::now();
        let mut recovery = ZeroPeerRecovery::default();

        assert!(recovery.start(now));
        assert!(recovery.finish());

        assert!(!recovery.active);
        assert!(recovery.discover_deadlines.is_empty());
        assert!(!recovery.pop_due_discovery(now + Duration::from_secs(60)));
        assert!(!recovery.finish());

        let later = now + Duration::from_secs(90);
        assert!(recovery.start(later));
        assert_eq!(recovery.discover_deadlines.front().copied(), Some(later));
    }

    #[test]
    fn sync_burst_scheduling_is_coalesced() {
        let mut sync = SyncAnnouncementState::default();

        schedule_sync_burst(&mut sync);
        assert_eq!(sync.pending.len(), 3);
        let first = sync.pending.clone();

        schedule_sync_burst(&mut sync);
        assert_eq!(sync.pending, first);
    }

    #[test]
    fn immediate_sync_and_music_snapshot_are_rate_limited() {
        let now = Instant::now();
        let mut sync = SyncAnnouncementState::default();

        assert!(should_publish_immediate_sync(&sync, now));
        sync.last_immediate = Some(now);
        assert!(!should_publish_immediate_sync(
            &sync,
            now + Duration::from_millis(999)
        ));
        assert!(should_publish_immediate_sync(
            &sync,
            now + SYNC_IMMEDIATE_MIN_INTERVAL
        ));

        assert!(should_publish_music_snapshot(&sync, now));
        sync.last_music_snapshot = Some(now);
        assert!(!should_publish_music_snapshot(
            &sync,
            now + Duration::from_millis(999)
        ));
        assert!(should_publish_music_snapshot(
            &sync,
            now + MUSIC_SNAPSHOT_MIN_INTERVAL
        ));
    }

    fn record(id: impl Into<String>, sent_at: i64) -> ChatRecord {
        ChatRecord {
            id: id.into(),
            peer_id: "peer".to_string(),
            joined_at: Some(1_700_000_000_000_000),
            seq: 0,
            causal_frontier: BTreeMap::new(),
            author: "alice".to_string(),
            text: "hello".to_string(),
            sent_at,
        }
    }

    fn track(id: &str, duration_ms: u64) -> crate::core::PlaybackTrack {
        crate::core::PlaybackTrack {
            track_id: id.to_string(),
            title: id.to_string(),
            source_kind: "bilibili".to_string(),
            bvid: "BV1A4411N7".to_string(),
            part: 1,
            duration_ms,
            audio_url: "https://example.test/audio.m4a".to_string(),
            audio_backups: Vec::new(),
            referer: "https://www.bilibili.com/video/BV1A4411N7".to_string(),
            media_init_range: None,
            media_index_range: None,
            media_is_progressive: false,
            local_audio: None,
        }
    }

    #[test]
    fn local_media_key_uses_bilibili_identity() {
        let media = track("bilibili:BV1Aa411N7ab:1:123", 120_000);

        assert_eq!(local_media_key(&media), Some(media.track_id.clone()));
    }

    #[tokio::test]
    async fn resolution_cooldown_reuses_only_the_matching_cached_part() {
        let resolver = LocalMediaResolver::new().unwrap();
        *resolver.last_block.lock().await = Some(Instant::now());
        let mut cached = track("bilibili:BV1Aa411N7ab:1:123", 60_000);
        cached.bvid = "BV1Aa411N7ab".into();
        resolver.remember(&cached);
        let http = bilibili::client().unwrap();
        assert_eq!(
            resolver
                .resolve(&http, &cached.bvid, 1, None)
                .await
                .unwrap()
                .track_id,
            cached.track_id
        );
        for (part, id) in [(2, None), (1, Some("bilibili:BV1Aa411N7ab:1:456"))] {
            let err = resolver
                .resolve(&http, &cached.bvid, part, id)
                .await
                .unwrap_err();
            assert!(err.is::<bilibili::ResolutionCooldown>());
        }
    }

    #[test]
    fn local_media_key_ignores_non_bilibili_or_incomplete_identity() {
        let mut media = track("track", 120_000);
        media.source_kind = "http".to_string();
        assert!(local_media_key(&media).is_none());

        media = track("track", 120_000);
        media.bvid.clear();
        assert!(local_media_key(&media).is_none());

        media = track("track", 120_000);
        media.part = 0;
        assert!(local_media_key(&media).is_none());
    }

    #[test]
    fn local_media_merge_preserves_shared_metadata_and_uses_local_media() {
        let mut shared = track("shared-track", 120_000);
        shared.audio_url = "https://remote.example/audio.m4a".to_string();
        shared.referer = "https://remote.example/referer".to_string();

        let mut local = shared.clone();
        local.track_id = "local-track".to_string();
        local.title = "local title".to_string();
        local.duration_ms = 240_000;
        local.audio_url = "https://local.example/audio.m4a".to_string();
        local.audio_backups = vec!["https://backup.example/audio.m4a".into()];
        local.referer = "https://local.example/referer".to_string();
        local.media_init_range = Some(crate::core::PlaybackByteRange {
            start: 10,
            end_inclusive: 20,
        });
        local.media_index_range = Some(crate::core::PlaybackByteRange {
            start: 30,
            end_inclusive: 40,
        });

        let playable = merge_local_media(&shared, &local);

        assert_eq!(playable.track_id, shared.track_id);
        assert_eq!(playable.title, shared.title);
        assert_eq!(playable.duration_ms, shared.duration_ms);
        assert_eq!(playable.source_kind, shared.source_kind);
        assert_eq!(playable.bvid, shared.bvid);
        assert_eq!(playable.part, shared.part);
        assert_eq!(playable.audio_url, local.audio_url);
        assert_eq!(playable.audio_backups, local.audio_backups);
        assert!(
            !serde_json::to_string(&playable)
                .unwrap()
                .contains("backup.example")
        );
        assert_eq!(playable.referer, local.referer);
        assert_eq!(playable.media_init_range, local.media_init_range);
        assert_eq!(playable.media_index_range, local.media_index_range);
    }

    fn playback_state(
        leader: PeerId,
        playing: bool,
        position_ms: u64,
        anchor_time_micros: i64,
        duration_ms: u64,
    ) -> PlaybackState {
        PlaybackState {
            session_id: "session".to_string(),
            leader_peer_id: leader.to_string(),
            track: Some(track("track", duration_ms)),
            track_requested_by: Some(leader.to_string()),
            state_version: 1,
            issued_at_micros: anchor_time_micros,
            playing,
            position_ms,
            anchor_time_micros,
            rate: 1.0,
        }
    }

    #[test]
    fn playback_failures_keep_song_punctuation_and_filter_raw_errors() {
        let mut state = playback_state(peer_id(), true, 0, 0, 60_000);
        let title = "A & B: Live / 2026";
        state.track.as_mut().unwrap().title = title.into();
        let reason = "HTTP 403 https://cdn.example/private";
        for event in [
            preparation_failure_event("playback.remote_cancel", &state, reason),
            leader_failure_event(&state, reason),
        ] {
            let feedback = event.live_feedback().unwrap();
            assert!(feedback.message.contains(title));
            assert_eq!(feedback.details["cause"], "Access refused by media service");
            assert!(
                !serde_json::to_string(&feedback)
                    .unwrap()
                    .contains("cdn.example")
            );
            assert_eq!(event.message, feedback.message);
            let serialized = serde_json::to_string(&event).unwrap();
            assert!(serialized.contains(title));
            assert!(!serialized.contains("cdn.example"));
        }
    }

    #[test]
    fn failure_notice_identifies_track_and_cause_without_exposing_the_request() {
        let state = playback_state(peer_id(), true, 0, 0, 60_000);
        let failed = preparation_failure_event(
            "playback.prepare_abandoned",
            &state,
            "media range request failed with HTTP 403 https://cdn.example/private",
        );
        assert!(failed.message.contains("track"));
        assert_eq!(failed.details["cause"], "Access refused by media service");
        assert!(
            !serde_json::to_string(&failed)
                .unwrap()
                .contains("cdn.example")
        );
        let remote = preparation_failure_event(
            "playback.remote_cancel",
            &state,
            "buffer quorum impossible (1 ready, 3 failed, 3 required)",
        );
        assert!(remote.message.contains("too few listeners"));
        assert_eq!(failed.details["session"], remote.details["session"]);
        let explained = preparation_failure_event(
            "playback.remote_cancel",
            &state,
            "buffer quorum impossible (1 ready, 1 failed, 2 required) | HTTP 403 https://cdn.example/private",
        );
        assert_eq!(
            explained.details["cause"],
            "Access refused by media service"
        );
        assert!(
            !serde_json::to_string(&explained)
                .unwrap()
                .contains("cdn.example")
        );
        assert_eq!(Event::cause_label("https://cdn.example/private"), None);
    }

    struct TestBackend {
        commands: mpsc::Sender<NetworkCommand>,
        events: mpsc::Receiver<UiEvent>,
        task: JoinHandle<Result<()>>,
    }

    impl TestBackend {
        #[track_caller]
        fn recv_matching<T>(
            &mut self,
            timeout: Duration,
            mut matcher: impl FnMut(UiEvent) -> Option<T>,
        ) -> impl std::future::Future<Output = T> {
            let caller = std::panic::Location::caller();
            async move {
                time::timeout(timeout, async {
                    loop {
                        let event = self
                            .events
                            .recv()
                            .await
                            .expect("backend event channel open");
                        if let Some(value) = matcher(event) {
                            return value;
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| {
                    panic!("timed out after {timeout:?} waiting for backend event at {caller}")
                })
            }
        }

        fn abort(self) {
            self.task.abort();
        }
    }

    fn spawn_test_backend(
        name: &str,
        topic: &str,
        listen: Vec<Multiaddr>,
        peer: Vec<Multiaddr>,
    ) -> TestBackend {
        let config = BackendConfig {
            name: name.to_string(),
            topic: topic.to_string(),
            listen,
            peer,
            relay: Vec::new(),
            no_mdns: true,
        };
        test_network(config)
    }
    fn test_network(config: BackendConfig) -> TestBackend {
        let (commands, command_rx) = mpsc::channel(32);
        let (ui_tx, events) = mpsc::channel(1024);
        // Network-only peers have no playback device. They still use the same
        // swarm, timers, subscriptions and message handlers as the desktop.
        let task = tokio::spawn(run_network_with_output(config, command_rx, ui_tx, None));
        TestBackend {
            commands,
            events,
            task,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn queue_input_blocked_listener_uses_room_metadata_and_keeps_ownership() {
        use crate::core::QueueReply;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn provider(blocked: bool) -> (String, JoinHandle<()>) {
            let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/details", server.local_addr().unwrap());
            let task = tokio::spawn(async move {
                let mut served_video = false;
                while let Ok((mut socket, _)) = server.accept().await {
                    let mut data = [0; 4096];
                    let n = socket.read(&mut data).await.unwrap();
                    let line = String::from_utf8_lossy(&data[..n]);
                    let (status, body) = if !blocked && line.starts_with("GET /details?id=42&") {
                        (
                            "200 OK",
                            r#"{"code":200,"songs":[{"id":42,"name":"Song","fee":0,"duration":130000}]}"#,
                        )
                    } else if !blocked
                        && !served_video
                        && line.starts_with("GET /details?bvid=BV196Ex61ES1 ")
                    {
                        served_video = true;
                        (
                            "200 OK",
                            r#"{"code":0,"data":{"title":"Concert","pages":[{"cid":10,"part":"Intro","duration":35},{"cid":11,"part":"Finale","duration":91}]}}"#,
                        )
                    } else {
                        ("412 Precondition Failed", "")
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                }
            });
            (url, task)
        }

        let (mut donor, _, addr) = listen_test_peer("helper", "music", vec![]).await;
        donor
            .commands
            .send(NetworkCommand::Chat("ready".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut donor, "ready").await;
        let (mut listener, requester, _) = listen_test_peer("blocked", "music", vec![addr]).await;
        wait_for_history_text(&mut listener, "ready").await;
        let (local, local_server) = provider(true).await;
        let (remote, remote_server) = provider(false).await;
        donor
            .commands
            .send(NetworkCommand::TestEnableMixer(Some(remote)))
            .await
            .unwrap();
        listener
            .commands
            .send(NetworkCommand::TestEnableMixer(Some(local)))
            .await
            .unwrap();
        let commands = listener.commands.clone();
        let submit = async |input: &str| {
            let (reply, rx) = tokio::sync::oneshot::channel();
            commands
                .send(NetworkCommand::EnqueueOnline {
                    room: "music".into(),
                    input: input.into(),
                    reply,
                })
                .await
                .unwrap();
            time::timeout(Duration::from_secs(12), rx)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        };
        let QueueReply::ChoosePart { bvid, parts, .. } = submit("BV196Ex61ES1").await else {
            panic!("missing delegated part picker");
        };
        assert_eq!(bvid, "BV196Ex61ES1");
        assert_eq!(parts[1].title, "Finale");
        commands.send(NetworkCommand::ShowQueue).await.unwrap();
        listener
            .recv_matching(Duration::from_secs(4), |event| match event {
                UiEvent::Queue(q) => Some(assert!(q.items.is_empty())),
                _ => None,
            })
            .await;

        assert!(matches!(
            submit("https://music.163.com/#/song?id=42").await,
            QueueReply::Queued
        ));
        assert!(matches!(
            submit("BV196Ex61ES1?p=2").await,
            QueueReply::Queued
        ));
        for peer in [&mut listener, &mut donor] {
            let items = peer
                .recv_matching(Duration::from_secs(12), |event| match event {
                    UiEvent::Queue(q) if q.items.len() >= 2 => Some(q.items),
                    _ => None,
                })
                .await;
            assert_eq!(items.len(), 2);
            assert!(
                items
                    .iter()
                    .all(|i| i.requested_by == requester.to_string())
            );
            assert!(netease::valid_shared_track(&items[0].track));
            assert_eq!(items[0].track.track_id, "netease:42");
            assert_eq!(items[1].track.track_id, "bilibili:BV196Ex61ES1:2:11");
            assert_eq!(items[1].track.title, "Concert - Finale");
            assert_eq!(items[1].track.duration_ms, 91_000);
            assert!(items[1].track.audio_url.is_empty());
            assert!(crate::buffered_audio::format_for(&items[1].track).is_some());
        }
        donor.abort();
        listener.abort();
        local_server.abort();
        remote_server.abort();
    }

    #[tokio::test]
    async fn queue_input_waits_for_parts_without_blocking_the_room_or_leaking_across_joins() {
        use crate::core::QueueReply;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let view = format!("http://{}/view", server.local_addr().unwrap());
        let mut listener = spawn_test_backend("listener", "parts", vec![], vec![]);
        wait_for_local_peer(&mut listener).await;
        let limit = Duration::from_secs(6);
        listener
            .recv_matching(limit, |event| {
                matches!(event, UiEvent::Queue(_)).then_some(())
            })
            .await;
        let tx = listener.commands.clone();
        tx.send(NetworkCommand::TestEnableMixer(Some(view)))
            .await
            .unwrap();
        let submit = async |input: &str| {
            let (reply, rx) = tokio::sync::oneshot::channel();
            tx.send(NetworkCommand::EnqueueOnline {
                room: "parts".into(),
                input: input.to_owned(),
                reply,
            })
            .await
            .unwrap();
            rx
        };
        let lookup = submit("BV196Ex61ES1").await;
        let (mut socket, _) = time::timeout(limit, server.accept())
            .await
            .unwrap()
            .unwrap();
        let mut request = [0; 4096];
        time::timeout(limit, socket.read(&mut request))
            .await
            .unwrap()
            .unwrap();
        tx.send(NetworkCommand::ShowQueue).await.unwrap();
        listener
            .recv_matching(limit, |event| match event {
                UiEvent::Queue(q) => Some(assert!(q.items.is_empty())),
                _ => None,
            })
            .await;
        let json = r#"{"code":0,"data":{"title":"Concert","pages":[{"cid":10,"part":"Intro","duration":35},{"cid":11,"part":"Finale","duration":91}]}}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                    json.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let QueueReply::ChoosePart { parts, title, bvid } = time::timeout(limit, lookup)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            panic!("multipart video must wait for selection")
        };
        assert_eq!(title, "Concert");
        assert_eq!(bvid, "BV196Ex61ES1");
        assert_eq!(parts.len(), 2);
        assert_eq!(
            (
                parts[1].number,
                parts[1].title.as_str(),
                parts[1].duration_ms
            ),
            (2, "Finale", 91_000)
        );
        let invalid = submit("BV196Ex61ES1?p=3").await;
        assert!(
            time::timeout(limit, invalid)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err()
                .contains("part")
        );
        let stale = submit("BV1xx411c7mD").await;
        let _pending = time::timeout(limit, server.accept())
            .await
            .unwrap()
            .unwrap();
        tx.send(NetworkCommand::LeaveRoom).await.unwrap();
        assert!(time::timeout(limit, stale).await.unwrap().is_err());
        listener.abort();
    }

    async fn wait_for_local_peer(backend: &mut TestBackend) -> PeerId {
        backend
            .recv_matching(Duration::from_secs(5), |event| match event {
                UiEvent::LocalPeerId(peer_id) => peer_id.parse().ok(),
                _ => None,
            })
            .await
    }

    async fn wait_for_tcp_listen_addr(backend: &mut TestBackend) -> Multiaddr {
        backend
            .recv_matching(Duration::from_secs(5), |event| match event {
                UiEvent::TestListenAddress(address) => {
                    address.parse::<Multiaddr>().ok().filter(|address| {
                        address
                            .iter()
                            .any(|protocol| matches!(protocol, libp2p::multiaddr::Protocol::Tcp(_)))
                    })
                }
                _ => None,
            })
            .await
    }

    async fn wait_for_peer_count(backend: &mut TestBackend, expected: usize) {
        backend
            .recv_matching(Duration::from_secs(8), |event| match event {
                UiEvent::PeerCount(count) if count >= expected => Some(()),
                _ => None,
            })
            .await
    }

    #[track_caller]
    fn wait_for_history_text(
        backend: &mut TestBackend,
        text: &str,
    ) -> impl std::future::Future<Output = ()> {
        backend.recv_matching(Duration::from_secs(8), move |event| match event {
            UiEvent::History(records) if records.iter().any(|record| record.text == text) => {
                Some(())
            }
            _ => None,
        })
    }

    fn confirmed_room_hop(event: &UiEvent, member: &str, neighbor: &str) -> bool {
        matches!(event, UiEvent::NetworkMetrics { confirmation_neighbors, .. }
            if confirmation_neighbors.iter().any(|lane| lane.get(member).is_some_and(|via| via == neighbor)))
    }

    #[test]
    fn insert_record_dedups_and_orders_by_normalized_timestamp() {
        let mut history = Vec::new();
        let mut seen_messages = HashSet::new();

        assert!(insert_record(
            &mut history,
            &mut seen_messages,
            record("later-seconds", 1_700_000_001)
        ));
        assert!(insert_record(
            &mut history,
            &mut seen_messages,
            record("older-micros", 1_700_000_000_250_000)
        ));
        assert!(insert_record(
            &mut history,
            &mut seen_messages,
            record("middle-millis", 1_700_000_000_500)
        ));
        assert!(!insert_record(
            &mut history,
            &mut seen_messages,
            record("middle-millis", 1_700_000_000_500)
        ));

        let ids = history
            .iter()
            .map(|record| record.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["older-micros", "middle-millis", "later-seconds"]);
        assert_eq!(seen_messages.len(), 3);
    }

    #[test]
    fn insert_record_orders_causal_dependencies_before_clock_time() {
        let mut history = Vec::new();
        let mut seen_messages = HashSet::new();
        let mut frontier = BTreeMap::new();
        let joined_at = Some(1_700_000_000_000_000);
        frontier.insert(chat_actor_key("alice", joined_at), 1);

        let alice = ChatRecord {
            id: "alice-1".to_string(),
            peer_id: "alice".to_string(),
            joined_at,
            seq: 1,
            causal_frontier: BTreeMap::new(),
            author: "alice".to_string(),
            text: "question".to_string(),
            sent_at: 1_700_000_000_200_000,
        };
        let bob = ChatRecord {
            id: "bob-1".to_string(),
            peer_id: "bob".to_string(),
            joined_at,
            seq: 1,
            causal_frontier: frontier,
            author: "bob".to_string(),
            text: "answer".to_string(),
            sent_at: 1_700_000_000_100_000,
        };

        assert!(insert_record(&mut history, &mut seen_messages, bob));
        assert!(insert_record(&mut history, &mut seen_messages, alice));

        let ids = history
            .iter()
            .map(|record| record.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["alice-1", "bob-1"]);
    }

    #[test]
    fn insert_record_trims_old_history_and_seen_messages() {
        let mut history = Vec::new();
        let mut seen_messages = HashSet::new();
        let base = 1_700_000_000_000_000_i64;

        for index in 0..MAX_MESSAGES + 2 {
            assert!(insert_record(
                &mut history,
                &mut seen_messages,
                record(format!("id-{index}"), base + index as i64)
            ));
        }

        assert_eq!(history.len(), MAX_MESSAGES);
        assert_eq!(
            history.first().map(|record| record.id.as_str()),
            Some("id-2")
        );
        assert!(!seen_messages.contains("id-0"));
        assert!(!seen_messages.contains("id-1"));
        assert!(seen_messages.contains(&format!("id-{}", MAX_MESSAGES + 1)));
    }

    #[test]
    fn peer_address_normalization_appends_or_rejects_peer_ids() {
        let peer = peer_id();
        let other_peer = peer_id();

        let base: Multiaddr = "/ip4/192.0.2.10/tcp/4001".parse().unwrap();
        let normalized = normalize_peer_address(peer, base.clone()).unwrap();
        assert_eq!(peer_id_from_multiaddr(&normalized), Some(peer));

        let wrong_peer: Multiaddr = format!("/ip4/192.0.2.10/tcp/4001/p2p/{other_peer}")
            .parse()
            .unwrap();
        assert!(normalize_peer_address(peer, wrong_peer.clone()).is_none());

        let unspecified: Multiaddr = "/ip4/0.0.0.0/tcp/4001".parse().unwrap();
        assert!(normalize_peer_address(peer, unspecified).is_none());

        let direct = normalize_direct_peer_address(peer, base).unwrap();
        assert_eq!(peer_id_from_multiaddr(&direct), Some(peer));
        assert!(normalize_direct_peer_address(peer, wrong_peer).is_none());

        let relay_addr: Multiaddr =
            format!("/ip4/192.0.2.20/tcp/4001/p2p/{other_peer}/p2p-circuit/p2p/{peer}")
                .parse()
                .unwrap();
        assert!(normalize_direct_peer_address(peer, relay_addr).is_none());
    }

    async fn test_relay_server() -> (Multiaddr, JoinHandle<()>) {
        let (endpoint, server, _) = test_relay_with_source_port().await;
        (endpoint, server)
    }

    async fn test_relay_with_source_port() -> (
        Multiaddr,
        JoinHandle<()>,
        tokio::sync::oneshot::Receiver<u16>,
    ) {
        let mut relay = libp2p::SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                relay::Behaviour::new(
                    key.public().to_peer_id(),
                    relay::Config {
                        max_circuit_bytes: 0,
                        ..Default::default()
                    },
                )
            })
            .unwrap()
            .build();
        relay
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let endpoint = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = relay.select_next_some().await {
                relay.add_external_address(address.clone());
                break address.with(libp2p::multiaddr::Protocol::P2p(*relay.local_peer_id()));
            }
        };
        let (tx, port) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut tx = Some(tx);
            loop {
                if let SwarmEvent::ConnectionEstablished { endpoint, .. } =
                    relay.select_next_some().await
                    && let Some(tx) = tx.take()
                    && let Some(libp2p::multiaddr::Protocol::Tcp(port)) =
                        endpoint.get_remote_address().iter().last()
                {
                    let _ = tx.send(port);
                }
            }
        });
        (endpoint, server, port)
    }

    // Shape actual TCP egress without changing the relay protocol. The
    // random pair hash decides which first route gets the 3 Mbps bottleneck.
    async fn shaped_relay() -> (
        Multiaddr,
        std::sync::Arc<AtomicU64>,
        JoinHandle<()>,
        JoinHandle<()>,
    ) {
        use libp2p::multiaddr::Protocol;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        let (endpoint, server) = test_relay_server().await;
        let port = endpoint
            .iter()
            .find_map(|p| match p {
                Protocol::Tcp(port) => Some(port),
                _ => None,
            })
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = peer_id_from_multiaddr(&endpoint).unwrap();
        let addr = format!(
            "/ip4/127.0.0.1/tcp/{}/p2p/{relay}",
            listener.local_addr().unwrap().port()
        )
        .parse()
        .unwrap();
        let speed = std::sync::Arc::new(AtomicU64::new(200));
        let limit = speed.clone();
        let proxy = tokio::spawn(async move {
            let mut sockets = tokio::task::JoinSet::new();
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let upstream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                let mbps = limit.clone();
                sockets.spawn(async move {
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_relay, mut to_relay) = upstream.into_split();
                    let forward = tokio::io::copy(&mut from_client, &mut to_relay);
                    let receive = async {
                        let mut buf = [0u8; 16384];
                        let mut next = Instant::now();
                        loop {
                            let n = from_relay.read(&mut buf).await?;
                            if n == 0 {
                                return io::Result::Ok(());
                            }
                            next = next.max(Instant::now() - Duration::from_millis(5))
                                + Duration::from_micros(
                                    n as u64 * 8 / mbps.load(Ordering::Relaxed),
                                );
                            time::sleep_until(next).await;
                            to_client.write_all(&buf[..n]).await?;
                        }
                    };
                    tokio::select! { _ = forward => {}, _ = receive => {} }
                });
            }
        });
        (addr, speed, proxy, server)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_relays_move_verified_pieces_off_a_congested_circuit() {
        use libp2p::multiaddr::Protocol;
        let servers = [
            shaped_relay().await,
            shaped_relay().await,
            shaped_relay().await,
        ];
        let config = |name: &str, peer| BackendConfig {
            name: name.into(),
            topic: "balancing".into(),
            listen: vec!["/memory/1".parse().unwrap()],
            peer,
            relay: servers.iter().map(|s| s.0.clone()).collect(),
            no_mdns: true,
        };
        let mut owner = test_network(config("source", vec![]));
        let source = wait_for_local_peer(&mut owner).await;
        for _ in 0..3 {
            owner.recv_matching(Duration::from_secs(15), |e| {
                matches!(e, UiEvent::Log(e) if e.code == "network.listening" && e.details["circuit"] == true).then_some(())
            }).await;
        }
        let seeds = servers
            .iter()
            .map(|s| {
                s.0.clone()
                    .with(Protocol::P2pCircuit)
                    .with(Protocol::P2p(source))
            })
            .collect();
        let mut listener = test_network(config("listener", seeds));
        let first = listener
            .recv_matching(Duration::from_secs(15), |e| match e {
                UiEvent::Log(e) if e.code == "network.circuit_connected" => {
                    e.details["relay"].as_str().map(str::to_owned)
                }
                _ => None,
            })
            .await;
        let mut others = [12, 200].into_iter();
        for (endpoint, rate, _, _) in &servers {
            let mbps = if crate::diagnostics::short_ref(peer_id_from_multiaddr(endpoint).unwrap())
                == first
            {
                3
            } else {
                others.next().unwrap()
            };
            rate.store(mbps, Ordering::Relaxed);
        }
        wait_for_peer_count(&mut owner, 1).await;
        owner
            .commands
            .send(NetworkCommand::MediaUploadLimit(4096))
            .await
            .unwrap();
        let file = crate::local_audio::tests::wav(1800);
        let d = import_test_audio(&mut owner, &file, "balancing").await;
        let client = test_media_client(&listener).await;
        let mut fetches = futures::stream::iter(0..d.count() - 1)
            .map(|i| client.fetch(&d, i, false))
            .buffer_unordered(6);
        let mut completed = 0;
        let mut observed = HashSet::new();
        let mut switched = None;
        time::timeout(Duration::from_secs(48), async {
            loop {
                tokio::select! {
                    Some(piece) = fetches.next() => { piece.unwrap(); completed += 1; }
                    Some(event) = listener.events.recv() => match event {
                        UiEvent::LocalTraffic {relays, peers} => {
                            for r in relays {
                                if r.rates.audio_rx > 0 && r.rates.rx > 0 {
                                    assert!(peers.iter().any(|p| p.peer == source.to_string() &&
                                        p.relay.as_ref() == Some(&r.peer) && p.rates.audio_rx > 0));
                                    observed.insert(r.reference);
                                }
                            }
                        }
                        UiEvent::Log(e) if e.code == "network.relay_switched" => {
                            switched = e.details["relay"].as_str().map(str::to_owned);
                            break;
                        }
                        UiEvent::Log(e) if e.code.starts_with("network.relay_trial") => {
                            eprintln!("{} {:?}", e.code, e.details);
                        }
                        _ => {}
                    }
                }
            }
        })
        .await
        .expect("a verified faster circuit should win");
        let winner = switched.unwrap();
        assert_ne!(winner, first);
        assert!(completed > 10 && observed.contains(&first) && observed.contains(&winner));
        owner
            .recv_matching(Duration::from_secs(5), |event| match event {
                UiEvent::LocalTraffic { relays, peers } => relays.into_iter().find_map(|r| {
                    (r.reference == winner
                        && r.rates.tx > 0
                        && r.rates.audio_tx > 0
                        && peers
                            .iter()
                            .any(|p| p.relay.as_ref() == Some(&r.peer) && p.rates.audio_tx > 0))
                    .then_some(())
                }),
                _ => None,
            })
            .await;
        drop(fetches);
        let end = d.count() - 1;
        let final_piece = time::timeout(Duration::from_secs(10), client.fetch(&d, end, false))
            .await
            .unwrap()
            .unwrap();
        assert!(final_piece.valid(&d, end));
        owner.abort();
        listener.abort();
        for (_, _, proxy, server) in servers {
            proxy.abort();
            server.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn relay_reservations_survive_another_relays_failed_endpoint() {
        let (a, server_a, port_a) = test_relay_with_source_port().await;
        let (b, server_b, port_b) = test_relay_with_source_port().await;
        let relay_ref = |addr| crate::diagnostics::short_ref(peer_id_from_multiaddr(addr).unwrap());
        let wrong = format!(
            "/ip4/127.0.0.1/tcp/0/p2p/{}",
            peer_id_from_multiaddr(&b).unwrap()
        );
        let mut client = test_network(BackendConfig {
            name: "dual".into(),
            topic: "dual".into(),
            listen: vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
            peer: vec![],
            relay: vec![wrong.parse().unwrap(), a.clone(), b.clone()],
            no_mdns: true,
        });
        let mut reserved = HashSet::new();
        let mut retried = false;
        client
            .recv_matching(Duration::from_secs(20), |event| {
                if let UiEvent::Log(e) = event {
                    match e.code.as_str() {
                        "network.relay_dial_failed" if e.details["peer"] == relay_ref(&b) => {
                            retried = true
                        }
                        "network.relay_reserved" => {
                            reserved.insert(e.details["peer"].as_str().unwrap().to_owned());
                        }
                        "network.reservation_closed"
                        | "network.last_link_closed"
                        | "network.incompatible" => panic!("{e:?}"),
                        _ => {}
                    }
                }
                (reserved.len() == 2).then_some(())
            })
            .await;
        assert!(retried);
        assert_ne!(port_a.await.unwrap(), port_b.await.unwrap());
        assert_eq!(reserved, HashSet::from([relay_ref(&a), relay_ref(&b)]));
        client.abort();
        server_a.abort();
        server_b.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_relay_seeds_restore_audio_after_selected_relay_stops() {
        use libp2p::multiaddr::Protocol;
        let (a, server_a) = test_relay_server().await;
        let (b, server_b) = test_relay_server().await;
        let relays = vec![a.clone(), b.clone()];
        let config = |name: &str, peer| BackendConfig {
            name: name.into(),
            topic: "two-relays".into(),
            listen: vec!["/memory/1".parse().unwrap()],
            peer,
            relay: relays.clone(),
            no_mdns: true,
        };
        let mut west = test_network(config("west", vec![]));
        let west_id = wait_for_local_peer(&mut west).await;
        for _ in 0..2 {
            west.recv_matching(Duration::from_secs(12), |e| {
                matches!(e, UiEvent::Log(e) if e.code == "network.listening" && e.details["circuit"] == true).then_some(())
            }).await;
        }
        let seeds = relays
            .iter()
            .cloned()
            .map(|a| a.with(Protocol::P2pCircuit).with(Protocol::P2p(west_id)))
            .collect();
        let mut east = test_network(config("east", seeds));
        let selected = |e| match e {
            UiEvent::Log(e) if e.code == "network.circuit_connected" => {
                e.details["relay"].as_str().map(str::to_owned)
            }
            _ => None,
        };
        let first = east.recv_matching(Duration::from_secs(15), selected).await;
        wait_for_peer_count(&mut west, 1).await;
        west.commands
            .send(NetworkCommand::Chat("first route".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "first route").await;
        let relay_ref = |addr| crate::diagnostics::short_ref(peer_id_from_multiaddr(addr).unwrap());
        if first == relay_ref(&a) {
            server_a.abort();
        } else {
            assert_eq!(first, relay_ref(&b));
            server_b.abort();
        }
        // A circuit can open before the forwarding trees and room
        // subscriptions recover. Require a round trip on the new route.
        let west_id = west_id.to_string();
        let mut replacement = None;
        let second = east
            .recv_matching(Duration::from_secs(35), |event| {
                if confirmed_room_hop(&event, &west_id, &west_id) {
                    return replacement.take();
                }
                if let Some(relay) = selected(event) {
                    replacement = Some(relay);
                }
                None
            })
            .await;
        assert_ne!(first, second);
        east.commands
            .send(NetworkCommand::Chat("second route".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut west, "second route").await;
        let file = crate::local_audio::tests::wav(10);
        let descriptor = import_test_audio(&mut west, &file, "two-relays").await;
        let client = test_media_client(&east).await;
        let piece = time::timeout(Duration::from_secs(20), client.fetch(&descriptor, 1, false))
            .await
            .unwrap()
            .unwrap();
        assert!(piece.valid(&descriptor, 1));
        west.abort();
        east.abort();
        server_a.abort();
        server_b.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn relay_only_peers_reconnect_after_their_only_bridge_exits() {
        check_relay_bridge_loss("relay-only").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn browsers_recover_discovery_after_their_only_relayed_bridge_exits() {
        check_relay_bridge_loss("").await;
    }

    async fn check_relay_bridge_loss(initial_room: &str) {
        let (relay, server) = test_relay_server().await;
        let config = |name: &str, relay, peer| BackendConfig {
            name: name.into(),
            topic: initial_room.into(),
            // No usable direct listeners or rendezvous service in this fixture.
            listen: vec!["/memory/1".parse().unwrap()],
            peer,
            relay,
            no_mdns: true,
        };
        let mut bridge = test_network(config("bridge", vec![relay.clone()], vec![]));
        let bridge_id = wait_for_local_peer(&mut bridge).await;
        bridge.recv_matching(Duration::from_secs(12), |e| {
            matches!(e, UiEvent::Log(e) if e.code == "network.listening" && e.details["circuit"] == true).then_some(())
        }).await;
        let seed = relay
            .with(libp2p::multiaddr::Protocol::P2pCircuit)
            .with(libp2p::multiaddr::Protocol::P2p(bridge_id));
        let mut west = test_network(config("west", vec![], vec![seed.clone()]));
        let mut east = test_network(config("east", vec![], vec![seed]));
        let west_id = wait_for_local_peer(&mut west).await.to_string();
        let east_id = wait_for_local_peer(&mut east).await.to_string();
        let mut bridge_events = bridge.events;
        tokio::spawn(async move { while bridge_events.recv().await.is_some() {} });
        let bridge_id = bridge_id.to_string();
        let via_bridge = |e| {
            matches!(e, UiEvent::Topology(g) if g.links.len() == 2 &&
            g.links.iter().all(|l| !l.direct && l.lanes != 0 && (l.source == bridge_id || l.target == bridge_id))).then_some(())
        };
        tokio::join!(
            west.recv_matching(Duration::from_secs(15), via_bridge),
            east.recv_matching(Duration::from_secs(15), via_bridge)
        );
        if !initial_room.is_empty() {
            west.commands
                .send(NetworkCommand::Chat("through the middle peer".into()))
                .await
                .unwrap();
            wait_for_history_text(&mut east, "through the middle peer").await;
        }
        bridge.task.abort();
        let _ = bridge.task.await;
        let restored = |e| {
            matches!(e, UiEvent::Topology(g) if g.links.iter().any(|l| {
                !l.direct && l.lanes != 0 && ((l.source == east_id && l.target == west_id)
                    || (l.source == west_id && l.target == east_id))
            }))
            .then_some(())
        };
        tokio::join!(
            west.recv_matching(Duration::from_secs(30), restored),
            east.recv_matching(Duration::from_secs(30), restored)
        );
        if initial_room.is_empty() {
            let room = "created after repair";
            west.commands
                .send(NetworkCommand::JoinRoom(room.into()))
                .await
                .unwrap();
            east.recv_matching(Duration::from_secs(12), |e| {
                matches!(e, UiEvent::RoomDirectory { active: None, rooms } if rooms.get(room) == Some(&1)).then_some(())
            }).await;
            east.commands
                .send(NetworkCommand::JoinRoom(room.into()))
                .await
                .unwrap();
            wait_for_peer_count(&mut west, 1).await;
        }
        east.commands
            .send(NetworkCommand::Chat("east after bridge exit".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut west, "east after bridge exit").await;
        west.commands
            .send(NetworkCommand::Chat("west after bridge exit".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "west after bridge exit").await;
        if !initial_room.is_empty() {
            let file = crate::local_audio::tests::wav(30);
            let descriptor = import_test_audio(&mut west, &file, initial_room).await;
            let client = test_media_client(&east).await;
            let piece = time::timeout(Duration::from_secs(25), client.fetch(&descriptor, 1, false))
                .await
                .unwrap()
                .unwrap();
            assert!(piece.valid(&descriptor, 1));
            east.recv_matching(Duration::from_secs(8), |e| match e {
                UiEvent::MediaMetrics { neighbors, .. }
                    if neighbors.get(&west_id).is_some_and(|n| {
                        n[1] == crate::local_audio::PIECE as u64 && n[2] == n[1]
                    }) =>
                {
                    Some(())
                }
                _ => None,
            })
            .await;
        }
        west.abort();
        east.abort();
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn circuit_handoff_and_recovery_across_a_peer_bridge() {
        check_circuit_handoff(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn voice_circuit_handoff_and_bridge_loss() {
        check_circuit_handoff(true).await;
    }

    async fn check_circuit_handoff(with_voice: bool) {
        let (endpoint, server) = test_relay_server().await;
        // Only the relay is a listener. Both endpoints can dial out.
        let config = |name: &str, relays, peer| BackendConfig {
            name: name.into(),
            topic: "circuit-room".into(),
            listen: vec!["/memory/1".parse().unwrap()],
            peer,
            relay: relays,
            no_mdns: true,
        };
        let mut west = test_network(config("west", vec![endpoint.clone()], vec![]));
        let id = wait_for_local_peer(&mut west).await;
        west.recv_matching(Duration::from_secs(12),|e|matches!(e,UiEvent::Log(e) if e.code == "network.listening" && e.details["circuit"] == true).then_some(())).await;
        let target = endpoint
            .with(libp2p::multiaddr::Protocol::P2pCircuit)
            .with(libp2p::multiaddr::Protocol::P2p(id));
        let mut east = test_network(config("east", vec![], vec![target]));
        let east_id = wait_for_local_peer(&mut east).await.to_string();
        let west_id = id.to_string();
        wait_for_peer_count(&mut west, 1).await;
        west.commands
            .send(NetworkCommand::Chat("over circuit".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "over circuit").await;
        let talk = crate::voice::Voice::detached();
        let hear = crate::voice::Voice::detached();
        let wait_for_voice = async || {
            if !with_voice {
                return;
            }
            while hear.received().is_some() {}
            time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Some(item) = hear.received() {
                        assert_eq!(item.peer, id.to_string());
                        break;
                    }
                    time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("voice did not follow the room route");
        };
        let mut speaking = None;
        if with_voice {
            for (peer, endpoint) in [(&west, &talk), (&east, &hear)] {
                peer.commands
                    .send(NetworkCommand::AttachVoice(endpoint.clone()))
                    .await
                    .unwrap();
            }
            time::timeout(Duration::from_secs(12), async {
                while talk.view().room.is_none() {
                    time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap();
            talk.control(crate::voice::Command::Activate {
                room: "circuit-room".into(),
                push: false,
            })
            .unwrap();
            let voice = talk.clone();
            speaking = Some(tokio::spawn(async move {
                while voice.live().is_some() {
                    voice.inject(vec![0xf8, 0xff, 0xfe]);
                    time::sleep(Duration::from_millis(80)).await;
                }
            }));
            wait_for_voice().await;
        }
        east.recv_matching(Duration::from_secs(12), |e| {
            matches!(e,UiEvent::NetworkMetrics{circuit_payload_bytes,..} if circuit_payload_bytes>0)
                .then_some(())
        })
        .await;
        let (helper, helper_id, helper_addr) =
            listen_test_peer("helper", "another room", vec![]).await;
        let helper_id = helper_id.to_string();
        west.commands
            .send(NetworkCommand::DialTestPeer(helper_addr.clone()))
            .await
            .unwrap();
        // Force the harder ordering: the relay and one direct edge form a
        // complete tree before the second direct edge replaces the relay.
        east.recv_matching(Duration::from_secs(15), |event| {
            matches!(event, UiEvent::Topology(g) if g.links.len() == 2 && g.links.iter().any(|l| {
                l.direct && l.lanes != 0 && (l.source == helper_id || l.target == helper_id)
            }))
            .then_some(())
        })
        .await;
        east.commands
            .send(NetworkCommand::DialTestPeer(helper_addr))
            .await
            .unwrap();
        tokio::spawn(async move { while west.events.recv().await.is_some() {} });
        let mut helper_events = helper.events;
        tokio::spawn(async move { while helper_events.recv().await.is_some() {} });
        let peer_ref = crate::diagnostics::short_ref(id);
        // Allow for delivery probes and the ten-second grace period, but
        // require promotion before the 60-second hold for cost-only changes.
        east.recv_matching(Duration::from_secs(45), |e| {
            matches!(e, UiEvent::Log(s) if s.code == "network.last_link_closed" && s.details["peer"] == peer_ref)
                .then_some(())
        })
        .await;
        west.commands
            .send(NetworkCommand::Chat("over repaired peer path".into()))
            .await
            .unwrap();
        // Keep the helper alive across an introduction interval. A premature
        // redial could otherwise be consumed by the wait for chat history.
        let mut delivered = false;
        let mut samples = 0;
        east.recv_matching(Duration::from_secs(15), |event| {
            match event {
                UiEvent::Log(e)
                    if e.code == "network.circuit_connected" && e.details["peer"] == peer_ref =>
                {
                    panic!("reopened the circuit while the verified bridge was healthy")
                }
                UiEvent::History(records) => {
                    delivered |= records.iter().any(|r| r.text == "over repaired peer path");
                }
                event if confirmed_room_hop(&event, &west_id, &helper_id) => samples += 1,
                _ => {}
            }
            (delivered && samples >= 2).then_some(())
        })
        .await;
        wait_for_voice().await;
        helper.task.abort();
        let _ = helper.task.await;
        // Wait for reciprocal forwarding over the seed, beyond socket setup.
        east.recv_matching(Duration::from_secs(45), |e| {
            matches!(e, UiEvent::Topology(g) if g.links.iter().any(|l| {
                !l.direct && l.lanes != 0 && ((l.source == east_id && l.target == west_id)
                    || (l.source == west_id && l.target == east_id))
            }))
            .then_some(())
        })
        .await;
        west.commands
            .send(NetworkCommand::Chat("back on circuit".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "back on circuit").await;
        wait_for_voice().await;
        if let Some(task) = speaking {
            task.abort();
        }
        west.task.abort();
        east.abort();
        server.abort();
    }

    async fn listen_test_peer(
        name: &str,
        room: &str,
        seed: Vec<Multiaddr>,
    ) -> (TestBackend, PeerId, Multiaddr) {
        let mut backend = spawn_test_backend(
            name,
            room,
            vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
            seed,
        );
        let id = wait_for_local_peer(&mut backend).await;
        let address = wait_for_tcp_listen_addr(&mut backend)
            .await
            .with(libp2p::multiaddr::Protocol::P2p(id));
        (backend, id, address)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_listeners_continue_online_track_after_coordinator_leaves() {
        check_online_handoff(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_listeners_finish_preparing_after_coordinator_disconnects() {
        check_online_handoff(true).await;
    }

    async fn wait_for_handoff_routes(peer: &mut TestBackend, name: &str, others: [PeerId; 2]) {
        // PeerCount only reflects signed directory entries. Queue and playback
        // messages need a usable gossip tree, including the return path for
        // readiness reports. Check the same fresh probes used for routing.
        let others = others.map(|id| id.to_string());
        let mut count = 0;
        peer.recv_matching(Duration::from_secs(30), |event| {
            match event {
                UiEvent::PeerCount(n) => count = n,
                UiEvent::NetworkMetrics { confirmation_neighbors, worst_receiver_p95_ms, .. } => {
                    let ready = (0..2).any(|lane| {
                        worst_receiver_p95_ms[lane].is_some()
                            && others.iter().all(|id| confirmation_neighbors[lane].contains_key(id))
                    });
                    if count == others.len() && ready {
                        return Some(());
                    }
                    eprintln!("{name} awaiting handoff setup: {count} peers, tree delays {worst_receiver_p95_ms:?}, confirmations {confirmation_neighbors:?}");
                }
                _ => {}
            }
            None
        }).await;
    }

    async fn check_online_handoff(during_prepare: bool) {
        let (mut owner, first, address) = listen_test_peer("owner", "music", vec![]).await;
        let (mut a, a_id, a_addr) = listen_test_peer("a", "music", vec![address.clone()]).await;
        let (mut b, b_id, _) = listen_test_peer("b", "music", vec![address, a_addr]).await;
        tokio::join!(
            wait_for_handoff_routes(&mut owner, "owner", [a_id, b_id]),
            wait_for_handoff_routes(&mut a, "a", [first, b_id]),
            wait_for_handoff_routes(&mut b, "b", [first, a_id]),
        );
        let mut song = track("online", 180_000);
        // Leave the requester's opening HTTP request pending until it exits.
        let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        if during_prepare {
            owner
                .commands
                .send(NetworkCommand::TestEnableMixer(None))
                .await
                .unwrap();
            song.audio_url = format!("http://{}/audio", stalled.local_addr().unwrap());
        }
        owner
            .commands
            .send(NetworkCommand::EnqueueTestTrack(song))
            .await
            .unwrap();
        let timeout = Duration::from_secs(15);
        let await_start = async |peer: &mut TestBackend, name: &str| {
            peer.recv_matching(timeout, |e| match e {
                UiEvent::PlaybackBuffer(Some(v)) => {
                    eprintln!(
                        "{name} preparing: {}/{} ready, {} failed",
                        v.ready, v.eligible_peers, v.failed
                    );
                    (during_prepare && v.title == "online" && v.eligible_peers == 3)
                        .then_some(v.session_id)
                }
                UiEvent::Playback(Some(v))
                    if !during_prepare
                        && v.title == "online"
                        && v.leader_peer_id == first.to_string() =>
                {
                    Some(v.session_id)
                }
                UiEvent::Log(e)
                    if e.code.starts_with("playback.") || e.code.starts_with("sync.queue") =>
                {
                    eprintln!("{name} awaiting initial playback: {e:?}");
                    None
                }
                _ => None,
            })
            .await
        };
        let (session, other_session) =
            tokio::join!(await_start(&mut a, "a"), await_start(&mut b, "b"));
        assert_eq!(session, other_session);
        if during_prepare {
            owner.task.abort();
        } else {
            owner
                .commands
                .send(NetworkCommand::LeaveRoom)
                .await
                .unwrap();
        }
        let successor = a_id.to_string().min(b_id.to_string());
        for peer in [&mut a, &mut b] {
            let mut reissued = false;
            peer.recv_matching(timeout, |e| match e {
                UiEvent::Log(e) if during_prepare && e.code == "playback.waiting" => {
                    assert_eq!(e.details["expected"], 2);
                    assert_eq!(e.details["required"], 2);
                    reissued = true;
                    None
                }
                UiEvent::Playback(Some(v))
                    if v.title == "online" && v.leader_peer_id == successor =>
                {
                    assert_eq!(v.session_id, session, "takeover restarted the song");
                    Some(())
                }
                UiEvent::Log(e) if e.code == "playback.quorum_failed" => panic!("{e:?}"),
                _ => None,
            })
            .await;
            assert!(!during_prepare || reissued);
        }
        owner.abort();
        a.abort();
        b.abort();
    }

    async fn test_media_client(peer: &TestBackend) -> crate::local_audio::Client {
        let (tx, rx) = tokio::sync::oneshot::channel();
        peer.commands
            .send(NetworkCommand::TestMediaClient(tx))
            .await
            .unwrap();
        rx.await.unwrap()
    }
    async fn import_test_audio(
        peer: &mut TestBackend,
        file: &tempfile::NamedTempFile,
        room: &str,
    ) -> crate::local_audio::Descriptor {
        peer.commands
            .send(NetworkCommand::EnqueueLocal {
                room: room.into(),
                id: "fixture".into(),
                path: file.path().into(),
            })
            .await
            .unwrap();
        peer.recv_matching(Duration::from_secs(15), |e| match e {
            UiEvent::Queue(q) => q.items.first().and_then(|i| i.track.local_audio.clone()),
            _ => None,
        })
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn off_tree_members_recover_missing_piece_and_share_the_device_limit() {
        let (mut owner, _, addr) = listen_test_peer("owner", "music", vec![]).await;
        let (mut a, aid, _) = listen_test_peer("a", "music", vec![addr.clone()]).await;
        let (mut b, bid, _) = listen_test_peer("b", "music", vec![addr]).await;
        for p in [&mut owner, &mut a, &mut b] {
            wait_for_peer_count(p, 2).await;
            // Keep the signed directory and both gossip trees running while
            // making their ordinary media routes unavailable.
            p.commands
                .send(NetworkCommand::TestWithoutMediaTrees)
                .await
                .unwrap();
        }
        owner
            .commands
            .send(NetworkCommand::MediaUploadLimit(768))
            .await
            .unwrap();
        let file = crate::local_audio::tests::wav(600);
        let d = import_test_audio(&mut owner, &file, "music").await;
        let ca = test_media_client(&a).await;
        let cb = test_media_client(&b).await;
        let first = time::timeout(Duration::from_secs(20), async {
            tokio::join!(ca.fetch(&d, 0, false), cb.fetch(&d, 0, false))
        })
        .await
        .expect("a signed member with a copy should be discovered");
        assert!(first.0.unwrap().valid(&d, 0) && first.1.unwrap().valid(&d, 0));
        let start = Instant::now();
        let transfers = futures::stream::iter(1..=48)
            .map(|i| {
                let client = if i % 2 == 1 { &ca } else { &cb };
                client.fetch(&d, i, false)
            })
            .buffer_unordered(8);
        let data = time::timeout(Duration::from_secs(30), transfers.collect::<Vec<_>>())
            .await
            .unwrap();
        assert!(data.iter().all(|p| p.is_ok()));
        let elapsed = start.elapsed();
        let total = 48 * crate::local_audio::PIECE;
        assert!(total as f64 <= (elapsed.as_secs_f64() + 0.3) * 768. * 1024.);
        owner
            .recv_matching(Duration::from_secs(10), |e| match e {
                UiEvent::LocalTraffic { peers, .. } => {
                    let uploads = peers
                        .iter()
                        .filter(|p| p.peer == aid.to_string() || p.peer == bid.to_string())
                        .map(|p| p.rates.audio_tx)
                        .filter(|rate| *rate > 0)
                        .collect::<Vec<_>>();
                    (uploads.len() == 2 && uploads.iter().sum::<u64>() > 256 * 1024).then_some(())
                }
                _ => None,
            })
            .await;
        for p in [owner, a, b] {
            p.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn direct_mp3_seek_transfers_only_target_pieces() {
        use crate::local_audio::{PIECE, tests::long_mp3};
        let (mut owner, owner_id, address) = listen_test_peer("owner", "music", vec![]).await;
        let (mut listener, _, _) = listen_test_peer("listener", "music", vec![address]).await;
        wait_for_peer_count(&mut owner, 1).await;
        let file = long_mp3();
        let descriptor = import_test_audio(&mut owner, &file, "music").await;
        listener
            .recv_matching(Duration::from_secs(30), |e| {
                matches!(e, UiEvent::Playback(Some(ref v)) if v.title == descriptor.info.title)
                    .then_some(())
            })
            .await;
        let position = 503_123u64;
        let (pieces, elapsed) = player::tests::measure_local_seek(
            test_media_client(&listener).await,
            &descriptor,
            position,
        )
        .await
        .unwrap();
        let first = descriptor
            .info
            .seek_points
            .iter()
            .rev()
            .find(|p| p[0] <= (position - 1000) * u64::from(descriptor.info.sample_rate) / 1000)
            .unwrap()[1]
            / PIECE as u64;
        assert_eq!(
            pieces,
            (first..first + pieces.len() as u64).collect::<Vec<_>>()
        );
        assert!(pieces.len() >= 5 && pieces.len() <= 12, "{pieces:?}");
        let ready_bytes = pieces.len() as u64 * PIECE as u64;
        let stats = listener
            .recv_matching(Duration::from_secs(10), |e| match e {
                UiEvent::MediaMetrics { neighbors, .. } => neighbors
                    .get(&owner_id.to_string())
                    .filter(|s| s[1] >= ready_bytes)
                    .copied(),
                _ => None,
            })
            .await;
        eprintln!(
            "direct MP3 seek to {position} ms: pieces {pieces:?}, {ready_bytes} decoded-input bytes received at readiness in {elapsed:?}, {} total media bytes received of {}, {} relay bytes",
            stats[1], descriptor.info.length, stats[2]
        );
        assert!(stats[1] <= 12 * PIECE as u64);
        assert_eq!(stats[2], 0);
        listener.abort();
        owner.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bilibili_412_listener_prepares_from_a_partially_buffered_room_peer() {
        check_peer_audio(PeerAudioCase::Bilibili412).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_remaining_listeners_share_audio_after_bilibili_lookup_failure() {
        check_peer_audio(PeerAudioCase::BilibiliAfterDeparture).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn netease_listener_prepares_and_seeks_from_a_room_peer_after_download_failure() {
        check_peer_audio(PeerAudioCase::NeteaseDownload).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn netease_requester_uses_peer_audio_instead_of_skipping_after_download_failure() {
        check_peer_audio(PeerAudioCase::NeteaseRequester).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queue_input_delegated_netease_requester_commits_and_seeks_using_peer_audio() {
        check_peer_audio(PeerAudioCase::DelegatedNetease).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn slow_listener_uses_signed_opus_without_restarting_the_room() {
        check_peer_audio(PeerAudioCase::SlowListener).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_one_mbps_circuits_sustain_full_quality_together() {
        check_peer_audio(PeerAudioCase::Striped).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn high_latency_pcm_increases_concurrency_and_keeps_decoder() {
        check_peer_audio(PeerAudioCase::HighLatency).await;
    }

    // Delay a TCP byte stream without serializing writes behind the delay.
    // A full request window should still use the entire link.
    async fn delayed_direct(endpoint: Multiaddr) -> (Multiaddr, JoinHandle<()>) {
        use libp2p::multiaddr::Protocol;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::{TcpListener, TcpStream},
        };
        let port = endpoint
            .iter()
            .find_map(|p| {
                if let Protocol::Tcp(port) = p {
                    Some(port)
                } else {
                    None
                }
            })
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!(
            "/ip4/127.0.0.1/tcp/{}/p2p/{}",
            listener.local_addr().unwrap().port(),
            peer_id_from_multiaddr(&endpoint).unwrap()
        )
        .parse()
        .unwrap();
        let task = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut remote = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let (mut up, mut send) = client.split();
            let (mut down, mut forward) = remote.split();
            let (tx, mut rx) = mpsc::channel::<(Instant, Vec<u8>)>(256);
            let read = async {
                let mut buf = [0; 16384];
                while let Ok(n) = down.read(&mut buf).await {
                    if n == 0
                        || tx
                            .send((
                                Instant::now() + Duration::from_millis(320),
                                buf[..n].to_vec(),
                            ))
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
            };
            let write = async {
                while let Some((due, data)) = rx.recv().await {
                    time::sleep_until(due).await;
                    if send.write_all(&data).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {_=read=>{},_=write=>{},_=tokio::io::copy(&mut up,&mut forward)=>{}}
        });
        (addr, task)
    }

    enum PeerAudioCase {
        HighLatency,
        Striped,
        SlowListener,
        Bilibili412,
        BilibiliAfterDeparture,
        NeteaseDownload,
        NeteaseRequester,
        DelegatedNetease,
    }

    async fn check_peer_audio(case: PeerAudioCase) {
        use std::sync::Arc;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let latency = matches!(case, PeerAudioCase::HighLatency);
        let striped = matches!(case, PeerAudioCase::Striped);
        let slow = matches!(case, PeerAudioCase::SlowListener);
        let after_departure = matches!(case, PeerAudioCase::BilibiliAfterDeparture);
        let delegated = matches!(case, PeerAudioCase::DelegatedNetease);
        let listener_leads = delegated || matches!(case, PeerAudioCase::NeteaseRequester);
        let netease = listener_leads || matches!(case, PeerAudioCase::NeteaseDownload);
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let data = if netease {
            // 120 seconds of 48 kHz MPEG-1 Layer III silence at 192 kbit/s.
            let mut frame = [0u8; 576];
            frame[..4].copy_from_slice(&[0xff, 0xfb, 0xb4, 0]);
            frame.repeat(5000)
        } else {
            std::fs::read(crate::local_audio::tests::wav(120).path()).unwrap()
        };
        let blocks = Arc::new(AtomicU64::new(0));
        let count = blocks.clone();
        let failed_probes = Arc::new(AtomicU64::new(0));
        let probes = failed_probes.clone();
        let server_task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = server.accept().await {
                let mut lines = tokio::io::BufReader::new(&mut socket).lines();
                let path = lines.next_line().await.unwrap().unwrap();
                let mut range = None;
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((start, end)) = line
                        .to_ascii_lowercase()
                        .strip_prefix("range: bytes=")
                        .and_then(|v| v.split_once('-'))
                    {
                        range = Some((
                            start.parse::<usize>().unwrap(),
                            end.parse::<usize>().unwrap(),
                        ));
                    }
                }
                if delegated && path.starts_with("GET /audio?id=42&") {
                    let body = r#"{"code":200,"songs":[{"id":42,"name":"Delegated song","fee":0,"duration":120000}]}"#;
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                } else if delegated && path.starts_with("GET /primary?id=42&") {
                    socket.write_all(b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                } else if path.starts_with("GET /view?") {
                    count.fetch_add(1, Ordering::Relaxed);
                    let status = if after_departure {
                        "403 Forbidden"
                    } else {
                        "412 Precondition Failed"
                    };
                    socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
                } else if path.starts_with("GET /primary ") {
                    probes.fetch_add(1, Ordering::Relaxed);
                    let status = if netease {
                        "404 Not Found"
                    } else {
                        "403 Forbidden"
                    };
                    socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
                } else {
                    assert!(path.starts_with("GET /audio "));
                    let (status, start, end) = range
                        .map_or(("200 OK", 0, data.len() - 1), |(s, e)| {
                            ("206 Partial Content", s, e.min(data.len() - 1))
                        });
                    let header = format!(
                        "HTTP/1.1 {status}\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        data.len(),
                        end - start + 1
                    );
                    socket.write_all(header.as_bytes()).await.unwrap();
                    let _ = socket.write_all(&data[start..=end]).await;
                }
            }
        });
        let mut delay_task = None;
        let mut servers = Vec::new();
        let (mut donor, donor_id, direct, mut listener) = if striped {
            use libp2p::multiaddr::Protocol;
            servers.push(shaped_relay().await);
            servers.push(shaped_relay().await);
            let config = |name: &str, peer| BackendConfig {
                name: name.into(),
                topic: "music".into(),
                listen: vec!["/memory/1".parse().unwrap()],
                peer,
                relay: servers.iter().map(|s| s.0.clone()).collect(),
                no_mdns: true,
            };
            let mut donor = test_network(config("donor", vec![]));
            let id = wait_for_local_peer(&mut donor).await;
            for (_, rate, _, _) in &servers {
                donor.recv_matching(Duration::from_secs(15),|e|matches!(e,UiEvent::Log(e) if e.code=="network.listening" && e.details["circuit"]==true).then_some(())).await;
                rate.store(1, Ordering::Relaxed);
            }
            let seeds = servers
                .iter()
                .map(|s| {
                    s.0.clone()
                        .with(Protocol::P2pCircuit)
                        .with(Protocol::P2p(id))
                })
                .collect();
            (
                donor,
                id,
                Multiaddr::empty(),
                test_network(config("listener", seeds)),
            )
        } else {
            let (donor, id, direct) = listen_test_peer("donor", "music", vec![]).await;
            let direct = if latency {
                let (addr, task) = delayed_direct(direct).await;
                delay_task = Some(task);
                addr
            } else {
                direct
            };
            let (listener, _, _) =
                listen_test_peer("listener", "music", vec![direct.clone()]).await;
            (donor, id, direct, listener)
        };
        wait_for_peer_count(&mut donor, 1).await;
        if delegated {
            donor
                .commands
                .send(NetworkCommand::Chat("metadata ready".into()))
                .await
                .unwrap();
            wait_for_history_text(&mut listener, "metadata ready").await;
        }
        if after_departure {
            let (departing, _, _) = listen_test_peer("leaving", "music", vec![direct]).await;
            wait_for_peer_count(&mut donor, 2).await;
            wait_for_peer_count(&mut listener, 2).await;
            departing
                .commands
                .send(NetworkCommand::LeaveRoom)
                .await
                .unwrap();
            for peer in [&mut donor, &mut listener] {
                peer.recv_matching(Duration::from_secs(15), |event| {
                    matches!(event, UiEvent::PeerCount(1)).then_some(())
                })
                .await;
            }
            departing.abort();
        }
        if slow {
            donor
                .commands
                .send(NetworkCommand::MediaUploadLimit(104))
                .await
                .unwrap();
        }
        let audio = format!("http://{address}/audio");
        let primary = format!("http://{address}/primary");
        let (song, donor_url, listener_url, blocked_code, received_code) = if netease {
            (
                netease::test_track(120_000),
                Some(audio),
                primary,
                "media.netease_blocked",
                "media.netease_peer_audio",
            )
        } else {
            let mut song = track("bilibili:BV1Aa411N7ab:1:123", 120_000);
            song.bvid = "BV1Aa411N7ab".into();
            song.audio_url = primary;
            song.audio_backups = vec![audio];
            (
                song,
                None,
                format!("http://{address}/view"),
                "media.bilibili_blocked",
                "media.bilibili_peer_audio",
            )
        };
        donor
            .commands
            .send(NetworkCommand::TestEnableMixer(donor_url))
            .await
            .unwrap();
        listener
            .commands
            .send(NetworkCommand::TestEnableMixer(Some(listener_url)))
            .await
            .unwrap();
        let requester = if listener_leads { &listener } else { &donor };
        if delegated {
            let (reply, rx) = tokio::sync::oneshot::channel();
            requester
                .commands
                .send(NetworkCommand::EnqueueOnline {
                    room: "music".into(),
                    input: "42".into(),
                    reply,
                })
                .await
                .unwrap();
            assert!(matches!(
                time::timeout(Duration::from_secs(15), rx)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                crate::core::QueueReply::Queued
            ));
        } else {
            requester
                .commands
                .send(NetworkCommand::EnqueueTestTrack(song))
                .await
                .unwrap();
        }
        let policy = test_media_client(&listener).await.policy;
        let mut concurrency = 0;
        let mut combined = false;
        let mut opus = false;
        let mut blocked = false;
        let mut received = false;
        let mut ready = false;
        let mut direct_bytes = 0;
        let mut committed = false;
        let mut playing = false;
        let mut observe_commit = |event: &UiEvent| {
            match event {
                UiEvent::Log(log) if log.code == "playback.committed" => {
                    assert_eq!(log.details["ready"], 2);
                    assert_eq!(log.details["required"], 2);
                    committed = true;
                }
                UiEvent::Playback(Some(view)) if view.playing && committed => playing = true,
                _ => {}
            }
            playing
        };
        listener
            .recv_matching(Duration::from_secs(80), |e| {
                concurrency = concurrency.max(policy.lock().unwrap().concurrency);
                let started = !listener_leads || observe_commit(&e);
                match e {
                    UiEvent::Log(log) => match log.code.as_str() {
                        "media.decoder_rebased" if latency => {
                            panic!("a progressing high-latency decoder was reset")
                        }
                        "media.opus" => {
                            assert!(slow,"unexpected quality switch after {direct_bytes} payload bytes, concurrency {concurrency}");
                            opus = true;
                        }
                        code if code == blocked_code => blocked = true,
                        code if code == received_code => received = true,
                        "playback.listener_failed" | "playback.leader_failed" => panic!("{log:?}"),
                        _ => {}
                    },
                    UiEvent::PlaybackCache(Some(cache))
                        if cache.status == PlaybackCacheStatus::Ready =>
                    {
                        ready |= cache.buffered_until_ms >= media_cache::READY_WINDOW_MS;
                    }
                    UiEvent::LocalTraffic { peers, .. } if striped => {
                        let paths = peers
                            .iter()
                            .filter(|p| p.peer == donor_id.to_string() && p.relay.is_some())
                            .flat_map(|p| &p.paths)
                            .filter(|p| p.foreground_bps > 0)
                            .collect::<Vec<_>>();
                        eprintln!("PCM path rates (payload, verified, queued) {:?}", peers.iter().filter(|p|p.peer==donor_id.to_string())
                            .map(|p|(p.rates.audio_rx,p.paths.iter().map(|p|(p.foreground_bps,p.queued_bytes)).collect::<Vec<_>>())).collect::<Vec<_>>());
                        combined |= paths.len() == 2
                            && paths.iter().map(|p| p.foreground_bps).sum::<u64>() >= 192000;
                    }
                    UiEvent::MediaMetrics { neighbors, .. } => {
                        if let Some(stats) = neighbors.get(&donor_id.to_string()) {
                            direct_bytes = stats[1];
                            if !striped {
                                assert_eq!(stats[2], 0);
                            }
                        }
                    }
                    _ => {}
                }
                (started
                    && blocked
                    && received
                    && ready
                    && (!striped || combined)
                    && if slow {
                        opus && direct_bytes > 0
                    } else {
                        direct_bytes
                            >= media_cache::READY_WINDOW_MS * crate::buffered_audio::BYTES_PER_MS
                    })
                .then_some(())
            })
            .await;
        assert_eq!(opus, slow);
        if latency {
            assert!(concurrency > 4, "pipeline stayed at {concurrency}");
        }
        assert!(direct_bytes < 120_000 * crate::buffered_audio::BYTES_PER_MS);
        if !listener_leads {
            donor
                .recv_matching(Duration::from_secs(15), |e| {
                    observe_commit(&e).then_some(())
                })
                .await;
        }
        let seek = 61_123;
        let requester = if listener_leads { &listener } else { &donor };
        requester
            .commands
            .send(NetworkCommand::Seek(seek))
            .await
            .unwrap();
        listener.recv_matching(Duration::from_secs(55), |e| {
            matches!(e, UiEvent::PlaybackCache(Some(view)) if view.status == PlaybackCacheStatus::Ready
                && view.buffered_from_ms == seek && view.buffered_until_ms >= seek + media_cache::READY_WINDOW_MS).then_some(())
        }).await;
        assert_eq!(blocks.load(Ordering::Relaxed), u64::from(!netease));
        assert_eq!(failed_probes.load(Ordering::Relaxed), 1);
        donor.abort();
        listener.abort();
        server_task.abort();
        if let Some(task) = delay_task {
            task.abort();
        }
        for (_, _, server, proxy) in servers {
            server.abort();
            proxy.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn four_listeners_fetch_one_copy_over_a_foreign_bridge() {
        let (mut west, _, wa) = listen_test_peer("west", "music", vec![]).await;
        let (mut helper, _, ha) = listen_test_peer("helper", "other", vec![wa]).await;
        let (mut east, east_id, ea) = listen_test_peer("east", "music", vec![ha]).await;
        let mut peers = vec![];
        for n in 0..3 {
            peers.push(
                listen_test_peer(&format!("listener{n}"), "music", vec![ea.clone()])
                    .await
                    .0,
            );
        }
        west.recv_matching(Duration::from_secs(75), |e| {
            matches!(e,UiEvent::PeerCount(n) if n>=4).then_some(())
        })
        .await;
        // A directory member can be visible before its forwarding leases are reciprocal.
        west.recv_matching(Duration::from_secs(75), |e| match e {
            UiEvent::NetworkMetrics {
                confirmation_neighbors,
                ..
            } if confirmation_neighbors
                .iter()
                .any(|lane| lane.contains_key(&east_id.to_string())) =>
            {
                Some(())
            }
            _ => None,
        })
        .await;
        let file = crate::local_audio::tests::wav(600);
        let d = import_test_audio(&mut west, &file, "music").await;
        let mut clients = vec![test_media_client(&east).await];
        for peer in &peers {
            clients.push(test_media_client(peer).await);
        }
        let desc = d.clone();
        let transfer = futures::future::join_all(clients.iter().map(|client| async {
            for i in 0..4 {
                assert!(client.fetch(&desc, i, false).await.unwrap().valid(&desc, i))
            }
        }));
        let controls = async {
            east.recv_matching(Duration::from_secs(30), |e| {
                matches!(e, UiEvent::Playback(Some(view)) if view.title == d.info.title)
                    .then_some(())
            })
            .await;
            east.commands
                .send(NetworkCommand::Chat("chat during piece transfer".into()))
                .await
                .unwrap();
            wait_for_history_text(&mut west, "chat during piece transfer").await;
            east.commands.send(NetworkCommand::Pause).await.unwrap();
            west.recv_matching(Duration::from_secs(8), |e| {
                matches!(e, UiEvent::Vote(Some(_))).then_some(())
            })
            .await;
        };
        time::timeout(Duration::from_secs(50), async {
            tokio::join!(transfer, controls);
        })
        .await
        .unwrap();
        let bytes = (4 * crate::local_audio::PIECE) as u64;
        let stats = helper
            .recv_matching(Duration::from_secs(8), |e| match e {
                UiEvent::MediaMetrics { neighbors, .. }
                    if neighbors.values().map(|n| n[0]).sum::<u64>() >= bytes =>
                {
                    Some(neighbors)
                }
                _ => None,
            })
            .await;
        assert_eq!(stats.values().map(|n| n[0]).sum::<u64>(), bytes);
        assert_eq!(stats.values().map(|n| n[1]).sum::<u64>(), bytes);
        assert!(stats.values().all(|n| n[2] == 0));
        let helper_client = test_media_client(&helper).await;
        let demand = std::sync::Arc::new(());
        let (tx, rx) = tokio::sync::oneshot::channel();
        helper_client
            .tx
            .send(crate::local_audio::Need {
                demand: std::sync::Arc::downgrade(&demand),
                descriptor: d,
                index: 0,
                speculative: false,
                started: Instant::now(),
                retry: false,
                reply: tx,
            })
            .await
            .unwrap();
        assert!(rx.await.unwrap().is_none());
        helper.abort();
        east.abort();
        west.abort();
        for p in peers {
            p.abort()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_media_balances_two_crossings_and_survives_source_loss() {
        let (mut west, _, wa) = listen_test_peer("source", "music", vec![]).await;
        let (first, aid, aa) = listen_test_peer("first", "other", vec![wa.clone()]).await;
        let (second, bid, ba) = listen_test_peer("second", "other", vec![wa]).await;
        let (mut east, eid, ea) = listen_test_peer("east", "music", vec![aa, ba]).await;
        let (mut listener, lid, _) = listen_test_peer("listener", "music", vec![ea]).await;
        west.recv_matching(Duration::from_secs(75), |e| match e {
            UiEvent::NetworkMetrics {
                confirmation_neighbors,
                ..
            } if confirmation_neighbors[0]
                .get(&eid.to_string())
                .zip(confirmation_neighbors[1].get(&eid.to_string()))
                .is_some_and(|(a, b)| a != b) =>
            {
                Some(())
            }
            _ => None,
        })
        .await;
        let file = crate::local_audio::tests::wav(600);
        let d = import_test_audio(&mut west, &file, "music").await;
        let client = test_media_client(&east).await;
        time::timeout(Duration::from_secs(60), async {
            for i in 0..32 {
                assert!(client.fetch(&d, i, false).await.unwrap().valid(&d, i))
            }
        })
        .await
        .unwrap();
        let total = (32 * crate::local_audio::PIECE) as u64;
        let (a, b, p95) = east
            .recv_matching(Duration::from_secs(10), |e| match e {
                UiEvent::MediaMetrics {
                    neighbors,
                    receiver_p95_ms: Some(ms),
                    ..
                } => {
                    assert!(neighbors.values().all(|v| v[2] == 0));
                    let a = neighbors.get(&aid.to_string()).map_or(0, |n| n[1]);
                    let b = neighbors.get(&bid.to_string()).map_or(0, |n| n[1]);
                    (a + b >= total).then_some((a, b, ms))
                }
                _ => None,
            })
            .await;
        eprintln!("local media crossing bytes [{a}, {b}], receiver p95 {p95}ms");
        assert!((35..=65).contains(&(100 * a / (a + b))));
        first
            .commands
            .send(NetworkCommand::MediaUploadLimit(32))
            .await
            .unwrap();
        for i in 32..56 {
            client.fetch(&d, i, false).await.unwrap();
        }
        let after = east
            .recv_matching(Duration::from_secs(10), |e| match e {
                UiEvent::MediaMetrics { neighbors, .. }
                    if neighbors.values().map(|v| v[1]).sum::<u64>()
                        >= 56 * crate::local_audio::PIECE as u64 =>
                {
                    Some(neighbors)
                }
                _ => None,
            })
            .await;
        assert!(
            after[&bid.to_string()][1] - b > after[&aid.to_string()][1] - a,
            "congestion did not shift media bytes"
        );
        first.abort();
        assert!(
            time::timeout(Duration::from_secs(30), client.fetch(&d, 56, false))
                .await
                .unwrap()
                .unwrap()
                .valid(&d, 56)
        );
        let other = test_media_client(&listener).await;
        assert!(other.fetch(&d, 2, false).await.unwrap().valid(&d, 2));
        let state = async |peer: &TestBackend| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            peer.commands
                .send(NetworkCommand::TestPlayback(tx))
                .await
                .unwrap();
            rx.await.unwrap()
        };
        let original = state(&listener).await.unwrap();
        let expected = eid.to_string().min(lid.to_string());
        west.commands.send(NetworkCommand::LeaveRoom).await.unwrap();
        time::timeout(Duration::from_secs(70), async {
            loop {
                if let Some(next) = state(&listener).await
                    && next.leader_peer_id == expected
                {
                    assert_eq!(next.session_id, original.session_id);
                    assert!(
                        playback_position_ms(&next, current_timestamp_micros())
                            >= original.position_ms
                    );
                    break;
                }
                time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        listener
            .recv_matching(Duration::from_secs(65), |e| match e {
                UiEvent::PeerCount(n) if n == 1 => Some(()),
                _ => None,
            })
            .await;
        assert!(
            time::timeout(Duration::from_secs(12), other.fetch(&d, 31, false))
                .await
                .unwrap()
                .unwrap()
                .valid(&d, 31)
        );
        let demand = std::sync::Arc::new(());
        let (tx, rx) = tokio::sync::oneshot::channel();
        other
            .tx
            .send(crate::local_audio::Need {
                demand: std::sync::Arc::downgrade(&demand),
                descriptor: d,
                index: 77,
                speculative: false,
                started: Instant::now(),
                retry: false,
                reply: tx,
            })
            .await
            .unwrap();
        assert!(
            time::timeout(Duration::from_secs(12), rx)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        listener
            .recv_matching(Duration::from_secs(6), |e| {
                matches!(e,UiEvent::Log(e) if e.code=="media.source_missing").then_some(())
            })
            .await;
        second.abort();
        west.abort();
        east.abort();
        listener.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn voice_shares_upload_with_verified_music_and_recovers() {
        use crate::voice::{Command, Voice};
        let (mut west, _, addr) = listen_test_peer("alice", "music", vec![]).await;
        let (mut east, _, _) = listen_test_peer("bob", "music", vec![addr]).await;
        let (a, b) = (Voice::detached(), Voice::detached());
        for (peer, v) in [(&mut west, &a), (&mut east, &b)] {
            peer.commands
                .send(NetworkCommand::AttachVoice(v.clone()))
                .await
                .unwrap();
            wait_for_peer_count(peer, 1).await;
        }
        time::timeout(Duration::from_secs(20), async {
            while ![&a, &b]
                .iter()
                .all(|v| v.view().speakers.iter().any(|p| p.ready))
            {
                time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        for v in [&a, &b] {
            v.control(Command::Activate {
                room: "music".into(),
                push: false,
            })
            .unwrap();
        }
        let upload = async |limit| {
            west.commands
                .send(NetworkCommand::MediaUploadLimit(limit))
                .await
                .unwrap()
        };
        upload(1).await;
        let emit = async |left: Voice, right: Voice| {
            let mut timer = time::interval(Duration::from_millis(20));
            timer.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                for v in [&left, &right] {
                    v.inject(vec![0xf8, 0xff, 0xfe]);
                }
            }
        };
        let speaking = tokio::spawn(emit(a.clone(), b.clone()));
        time::timeout(Duration::from_secs(6), async {
            while !a.limited() {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        upload(80).await;
        let file = crate::local_audio::tests::wav(60);
        let d = import_test_audio(&mut west, &file, "music").await;
        let client = test_media_client(&east).await;
        for v in [&a, &b] {
            while v.received().is_some() {}
        }
        let started = Instant::now();
        time::timeout(Duration::from_secs(20), async {
            for i in 0..5 {
                assert!(client.fetch(&d, i, false).await.unwrap().valid(&d, i));
            }
        })
        .await
        .unwrap();
        assert!(started.elapsed() > Duration::from_secs(2));
        for v in [&a, &b] {
            assert!(std::iter::from_fn(|| v.received()).count() > 5);
        }
        west.commands
            .send(NetworkCommand::MediaUploadLimit(1024))
            .await
            .unwrap();
        time::timeout(Duration::from_secs(12), async {
            while a.limited() {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        speaking.abort();
        west.abort();
        east.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn voice_direct_loopback() {
        check_room_voice(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn voice_across_foreign_bridge() {
        check_room_voice(true, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn voice_relay_only() {
        check_room_voice(false, true).await;
    }

    async fn check_room_voice(bridged: bool, circuit: bool) {
        use crate::voice::{Command, Voice};
        let mut server = None;
        let config = |name: &str, relay, peer| BackendConfig {
            name: name.into(),
            topic: "music".into(),
            listen: vec!["/memory/1".parse().unwrap()],
            relay,
            peer,
            no_mdns: true,
        };
        let (west, owner, mut addr) = if circuit {
            let (endpoint, task) = test_relay_server().await;
            server = Some(task);
            let mut west = test_network(config("west", vec![endpoint.clone()], vec![]));
            let owner = wait_for_local_peer(&mut west).await;
            west.recv_matching(Duration::from_secs(12),|e|matches!(e,UiEvent::Log(e) if e.code == "network.listening" && e.details["circuit"] == true).then_some(())).await;
            let target = endpoint
                .with(libp2p::multiaddr::Protocol::P2pCircuit)
                .with(libp2p::multiaddr::Protocol::P2p(owner));
            (west, owner, target)
        } else {
            listen_test_peer("west", "music", vec![]).await
        };
        let talk = Voice::detached();
        let hear = Voice::detached();
        let transit = Voice::detached();
        let mut helper = None;
        if bridged {
            let (middle, _, next) = listen_test_peer("middle", "other", vec![addr]).await;
            middle
                .commands
                .send(NetworkCommand::AttachVoice(transit.clone()))
                .await
                .unwrap();
            helper = Some(middle);
            addr = next;
        }
        let east = if circuit {
            test_network(config("east", vec![], vec![addr]))
        } else {
            listen_test_peer("east", "music", vec![addr]).await.0
        };
        for (backend, endpoint) in [(&west, &talk), (&east, &hear)] {
            backend
                .commands
                .send(NetworkCommand::AttachVoice(endpoint.clone()))
                .await
                .unwrap();
        }
        let ready = |v: &Voice| v.view().speakers.iter().any(|p| p.ready);
        time::timeout(Duration::from_secs(25), async {
            while !ready(&talk) || !ready(&hear) {
                time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "voice setup failed {:?} {:?}",
                talk.view().speakers,
                hear.view().speakers
            )
        });
        assert!(talk.live().is_none());
        talk.control(Command::Activate {
            room: "music".into(),
            push: false,
        })
        .unwrap();
        let mut encoder =
            opus2::Encoder::new(48000, opus2::Channels::Mono, opus2::Application::Voip).unwrap();
        let mut decoder = opus2::Decoder::new(48000, opus2::Channels::Mono).unwrap();
        let mut delays = Vec::new();
        for n in 0..18 {
            let tone: [f32; 960] =
                std::array::from_fn(|i| ((n * 960 + i) as f32 * 0.04).sin() * 0.3);
            let mut packet = vec![0; 400];
            let size = encoder.encode_float(&tone, &mut packet).unwrap();
            packet.truncate(size);
            let start = Instant::now();
            talk.inject(packet.clone());
            let received = time::timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(item) = hear.received() {
                        break item;
                    }
                    time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(received.peer, owner.to_string());
            assert_eq!(received.audio.data, packet);
            let mut pcm = [0.; 960];
            assert_eq!(
                decoder
                    .decode_float(&received.audio.data, &mut pcm, false)
                    .unwrap(),
                960
            );
            assert!(pcm.iter().any(|x| x.abs() > 0.001));
            delays.push(start.elapsed());
            time::sleep(Duration::from_millis(20)).await;
        }
        delays.sort();
        eprintln!(
            "Voice loopback, bridge={bridged}, relay={circuit}, injection-to-decode median {:?}, max {:?}",
            delays[9], delays[17]
        );
        assert!(transit.received().is_none());
        if !bridged && !circuit {
            talk.control(Command::Test).unwrap();
            assert!(talk.live().is_none());
            talk.control(Command::CancelTest).unwrap();
            assert!(talk.live().is_none());
            talk.control(Command::Activate {
                room: "music".into(),
                push: false,
            })
            .unwrap();
            crate::voice::simulate_playout(&talk, &hear, &owner.to_string()).await;
        }
        west.commands.send(NetworkCommand::LeaveRoom).await.unwrap();
        time::timeout(Duration::from_secs(5), async {
            while talk.live().is_some() || ready(&hear) {
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(talk.view().room.is_none());
        if !bridged && !circuit {
            west.commands
                .send(NetworkCommand::JoinRoom("music".into()))
                .await
                .unwrap();
            time::timeout(Duration::from_secs(20), async {
                while !ready(&hear) || !ready(&talk) {
                    time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap();
            assert!(talk.live().is_none());
            talk.control(Command::Activate {
                room: "music".into(),
                push: false,
            })
            .unwrap();
            talk.inject(vec![1, 2, 3]);
            time::timeout(Duration::from_secs(3), async {
                while hear.received().is_none() {
                    time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }
        if let Some(s) = server {
            s.abort();
        }
        if let Some(h) = helper {
            h.abort();
        }
        west.abort();
        east.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn directory_and_room_transit_across_a_foreign_bridge() {
        let (mut west, _, wa) = listen_test_peer("west", "west-room", vec![]).await;
        let (mut helper, _, ha) = listen_test_peer("helper", "helper-room", vec![wa]).await;
        let (mut east, id, _) = listen_test_peer("east", "", vec![ha]).await;
        east.recv_matching(Duration::from_secs(12), |e| match e {
            UiEvent::RoomDirectory {
                active: None,
                rooms,
            } if rooms.len() == 2 => Some(()),
            _ => None,
        })
        .await;
        east.commands
            .send(NetworkCommand::JoinRoom("west-room".into()))
            .await
            .unwrap();
        wait_for_peer_count(&mut west, 1).await;
        west.commands
            .send(NetworkCommand::Chat("across the bridge".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "across the bridge").await;
        east.commands.send(NetworkCommand::LeaveRoom).await.unwrap();
        east.recv_matching(Duration::from_secs(5), |e| {
            matches!(e, UiEvent::RoomDirectory { active: None, .. }).then_some(())
        })
        .await;
        east.commands
            .send(NetworkCommand::JoinRoom("helper-room".into()))
            .await
            .unwrap();
        east.commands
            .send(NetworkCommand::Chat("same identity".into()))
            .await
            .unwrap();
        let author = helper
            .recv_matching(Duration::from_secs(15), |e| match e {
                UiEvent::History(records) => {
                    assert!(records.iter().all(|r| r.text != "across the bridge"));
                    records
                        .into_iter()
                        .find(|r| r.text == "same identity")
                        .map(|r| r.peer_id)
                }
                _ => None,
            })
            .await;
        assert_eq!(author, id.to_string());
        west.abort();
        east.abort();
        helper.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_crossings_share_payload_and_survive_bridge_loss() {
        let (mut west, west_id, wa) = listen_test_peer("west", "music", vec![]).await;
        let (mut first, aid, aa) = listen_test_peer("first", "other", vec![wa.clone()]).await;
        let (mut second, bid, ba) = listen_test_peer("second", "other", vec![wa]).await;
        let (mut east, east_id, _) = listen_test_peer("east", "music", vec![aa]).await;
        // The public directory excludes loopback addresses. Supply the missing
        // candidate locally and leave the decision to dial to bridge detection.
        wait_for_peer_count(&mut east, 1).await;
        east.commands
            .send(NetworkCommand::LearnTestCandidate(ba))
            .await
            .unwrap();
        // Drain inactive UI consumers as a desktop would.
        tokio::spawn(async move { while first.events.recv().await.is_some() {} });
        tokio::spawn(async move { while second.events.recv().await.is_some() {} });
        let a = aid.to_string();
        let b = bid.to_string();
        west.recv_matching(Duration::from_secs(100), |e| match e {
            UiEvent::NetworkMetrics {
                worst_receiver_p95_ms: [Some(_), Some(_)],
                confirmation_neighbors,
                ..
            } if confirmation_neighbors[0]
                .get(&east_id.to_string())
                .zip(confirmation_neighbors[1].get(&east_id.to_string()))
                .is_some_and(|(first, second)| first != second) =>
            {
                Some(())
            }
            _ => None,
        })
        .await;
        let (crossing_tx, mut west_crossings) = tokio::sync::watch::channel([0u64; 2]);
        let (batch_tx, batch_received) = tokio::sync::oneshot::channel();
        let gateways = [a.clone(), b.clone()];
        tokio::spawn(async move {
            let mut batch = Some(batch_tx);
            while let Some(event) = west.events.recv().await {
                match event {
                    UiEvent::NetworkMetrics { received_bytes, .. } => {
                        crossing_tx.send_replace(std::array::from_fn(|i| {
                            received_bytes.get(&gateways[i]).into_iter().flatten().sum()
                        }));
                    }
                    UiEvent::History(records)
                        if batch.is_some()
                            && records
                                .iter()
                                .filter(|r| r.text.starts_with("congested-"))
                                .count()
                                == 32 =>
                    {
                        batch.take().unwrap().send(()).ok();
                    }
                    _ => {}
                }
            }
        });
        let before = east
            .recv_matching(Duration::from_secs(110), |e| match e {
                UiEvent::NetworkMetrics {
                    received_bytes,
                    confirmation_neighbors,
                    ..
                } if confirmation_neighbors[0]
                    .get(&west_id.to_string())
                    .zip(confirmation_neighbors[1].get(&west_id.to_string()))
                    .is_some_and(|(first, second)| first != second) =>
                {
                    Some(received_bytes)
                }
                _ => None,
            })
            .await;
        for i in 0..80 {
            west.commands
                .send(NetworkCommand::Chat(format!(
                    "burst-{i}-{}",
                    "x".repeat(900)
                )))
                .await
                .unwrap();
            time::sleep(Duration::from_millis(20)).await;
        }
        // Judge the entire publication burst, including any delayed deliveries.
        // A periodic metrics event can arrive while chat commands are still in flight.
        let mut burst_delivered = false;
        let (bytes, p95, misses_before) = east
            .recv_matching(Duration::from_secs(25), |e| match e {
                UiEvent::History(records) => {
                    burst_delivered = records
                        .iter()
                        .filter(|r| r.text.starts_with("burst-"))
                        .count()
                        == 80;
                    None
                }
                UiEvent::NetworkMetrics {
                    received_bytes,
                    circuit_payload_bytes,
                    worst_receiver_p95_ms,
                    missed_probes,
                    ..
                } => {
                    assert_eq!(circuit_payload_bytes, 0);
                    let delta = |p: &String| {
                        received_bytes
                            .get(p)
                            .copied()
                            .unwrap_or_default()
                            .iter()
                            .sum::<u64>()
                            - before
                                .get(p)
                                .copied()
                                .unwrap_or_default()
                                .iter()
                                .sum::<u64>()
                    };
                    let x = [delta(&a), delta(&b)];
                    (burst_delivered
                        && x[0] + x[1] > 75_000
                        && worst_receiver_p95_ms.iter().all(Option::is_some))
                    .then_some((x, worst_receiver_p95_ms, missed_probes))
                }
                _ => None,
            })
            .await;
        let share = bytes[0] as f64 / (bytes[0] + bytes[1]) as f64;
        eprintln!("received room payload per crossing {bytes:?} bytes; receiver p95 {p95:?} ms");
        assert!((0.35..=0.65).contains(&share), "crossing share {share}");
        first
            .commands
            .send(NetworkCommand::LimitTestTransit(0))
            .await
            .unwrap();
        east.recv_matching(Duration::from_secs(50), |e| match e {
            UiEvent::NetworkMetrics {
                worst_receiver_p95_ms,
                confirmation_neighbors,
                missed_probes,
                ..
            } => {
                let healthy = worst_receiver_p95_ms.iter().position(Option::is_some)?;
                (missed_probes >= misses_before + 2
                    && worst_receiver_p95_ms[1 - healthy].is_none()
                    && confirmation_neighbors[healthy].get(&west_id.to_string()) == Some(&b))
                .then_some(())
            }
            _ => None,
        })
        .await;
        // Start the measurement at a fresh receiver snapshot after degradation.
        west_crossings.borrow_and_update();
        time::timeout(Duration::from_secs(10), west_crossings.changed())
            .await
            .unwrap()
            .unwrap();
        let baseline = *west_crossings.borrow_and_update();
        for i in 0..32 {
            east.commands
                .send(NetworkCommand::Chat(format!(
                    "congested-{i}-{}",
                    "x".repeat(700)
                )))
                .await
                .unwrap();
        }
        time::timeout(Duration::from_secs(25), batch_received)
            .await
            .expect("west should receive all 32 publications after congestion")
            .unwrap();
        let observed = time::timeout(
            Duration::from_secs(10),
            west_crossings.wait_for(|bytes| bytes[1] - baseline[1] > 20_000),
        )
        .await
        .expect("healthy gateway should carry the batch")
        .unwrap();
        assert_eq!(
            observed[0], baseline[0],
            "exhausted gateway carried room payload"
        );
        drop(observed);
        first.task.abort();
        west.commands
            .send(NetworkCommand::Chat("after gateway loss".into()))
            .await
            .unwrap();
        wait_for_history_text(&mut east, "after gateway loss").await;
        east.abort();
        west.task.abort();
        second.task.abort();
    }

    #[tokio::test]
    async fn peer_names_allow_duplicate_display_aliases() {
        let local = peer_id();
        let alice_one = peer_id();
        let alice_two = peer_id();
        let mut peer_names = HashMap::new();

        remember_peer_name(alice_one, "alice", local, &mut peer_names, Some(1)).await;
        remember_peer_name(alice_two, "alice", local, &mut peer_names, Some(2)).await;

        assert_eq!(peer_names.len(), 2);
        assert_eq!(
            peer_names
                .get(&alice_one.to_string())
                .map(|claim| claim.name.as_str()),
            Some("alice")
        );
        assert_eq!(
            peer_names
                .get(&alice_two.to_string())
                .map(|claim| claim.name.as_str()),
            Some("alice")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_loopback_smoke_syncs_chat_history_between_two_backends() {
        let topic = format!("light-ear.test.{}", current_timestamp_micros());
        let mut alice = spawn_test_backend(
            "alice",
            &topic,
            vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
            Vec::new(),
        );
        let alice_peer_id = wait_for_local_peer(&mut alice).await;
        let alice_addr = wait_for_tcp_listen_addr(&mut alice)
            .await
            .with(libp2p::multiaddr::Protocol::P2p(alice_peer_id));

        let earlier = "sent before bob joined";
        alice
            .commands
            .send(NetworkCommand::Chat(earlier.into()))
            .await
            .unwrap();
        wait_for_history_text(&mut alice, earlier).await;
        let mut bob = spawn_test_backend(
            "bob",
            &topic,
            vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
            vec![alice_addr],
        );
        // Wait for the history response so both directions are subscribed before
        // testing live delivery. Replaying the existing record must stay quiet.
        bob.recv_matching(Duration::from_secs(20), |event| match event {
            UiEvent::IncomingChat => panic!("backfilled history raised a new-message hint"),
            UiEvent::History(records) if records.iter().any(|r| r.text == earlier) => Some(()),
            _ => None,
        })
        .await;

        let text = "hello from loopback smoke";
        alice
            .commands
            .send(NetworkCommand::Chat(text.to_string()))
            .await
            .expect("alice command channel open");

        alice
            .recv_matching(Duration::from_secs(8), |event| match event {
                UiEvent::IncomingChat => panic!("local message raised a new-message hint"),
                UiEvent::History(records) if records.iter().any(|r| r.text == text) => Some(()),
                _ => None,
            })
            .await;
        bob.recv_matching(Duration::from_secs(8), |event| match event {
            UiEvent::IncomingChat => panic!("unexpected hint before live chat delivery"),
            UiEvent::History(records) if records.iter().any(|r| r.text == text) => Some(()),
            _ => None,
        })
        .await;
        bob.recv_matching(Duration::from_secs(8), |event| {
            matches!(event, UiEvent::IncomingChat).then_some(())
        })
        .await;

        alice.abort();
        bob.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn room_queue_reserves_one_start_and_requires_a_second_removal_ballot() {
        let room = "queue-vote";
        let (mut owner, id, address) = listen_test_peer("owner", room, vec![]).await;
        let (mut guest, _, _) = listen_test_peer("guest", room, vec![address]).await;
        let timeout = Duration::from_secs(15);
        owner
            .recv_matching(timeout, |e| {
                matches!(e,UiEvent::RoomDirectory { rooms, .. } if rooms.get(room) == Some(&2))
                    .then_some(())
            })
            .await;
        owner
            .commands
            .send(NetworkCommand::EnqueueTestTrack(track("playing", 180_000)))
            .await
            .unwrap();
        let prepared = guest
            .recv_matching(timeout, |e| match e {
                UiEvent::PlaybackBuffer(Some(v))
                    if v.kind == PlaybackBufferOperationKind::Start =>
                {
                    Some(v)
                }
                _ => None,
            })
            .await;
        assert!(prepared.queue_item_id.is_some());
        assert_eq!(prepared.eligible_peers, 2);
        let leader = guest
            .recv_matching(timeout, |e| match e {
                UiEvent::Playback(Some(v)) => Some(v.leader_peer_id),
                _ => None,
            })
            .await;
        assert_eq!(leader, id.to_string());
        owner
            .commands
            .send(NetworkCommand::EnqueueTestTrack(track("queued", 180_000)))
            .await
            .unwrap();
        let queued = guest
            .recv_matching(timeout, |e| match e {
                UiEvent::Queue(q)
                    if q.items.len() == 1 && q.items[0].track.track_id == "queued" =>
                {
                    Some(q.items[0].item_id.clone())
                }
                _ => None,
            })
            .await;
        guest
            .commands
            .send(NetworkCommand::RemoveQueueItem {
                index: 1,
                item_id: Some(queued.clone()),
            })
            .await
            .unwrap();
        let pending = owner
            .recv_matching(timeout, |e| match e {
                UiEvent::Vote(Some(v)) => Some(v),
                _ => None,
            })
            .await;
        assert_eq!(
            (pending.approvals, pending.threshold, pending.local_vote),
            (1, 2, None)
        );
        owner
            .commands
            .send(NetworkCommand::ShowQueue)
            .await
            .unwrap();
        owner
            .recv_matching(timeout, |e| {
                matches!(e,UiEvent::Queue(q) if q.items.iter().any(|i| i.item_id == queued))
                    .then_some(())
            })
            .await;
        owner
            .commands
            .send(NetworkCommand::Vote(true))
            .await
            .unwrap();
        guest
            .recv_matching(timeout, |e| {
                matches!(e,UiEvent::Queue(q) if q.items.is_empty()).then_some(())
            })
            .await;
        owner.abort();
        guest.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn completed_skip_names_the_song_in_chat_and_logs_but_not_in_notifications() {
        let room = "skip-notice";
        let (mut owner, _, address) = listen_test_peer("owner", room, vec![]).await;
        let (mut guest, _, _) = listen_test_peer("guest", room, vec![address]).await;
        let timeout = Duration::from_secs(15);
        owner
            .recv_matching(timeout, |e| {
                matches!(e, UiEvent::RoomDirectory { rooms, .. } if rooms.get(room) == Some(&2))
                    .then_some(())
            })
            .await;
        let title = "A & B / Live: Encore?";
        let mut song = track("playing", 180_000);
        song.title = title.into();
        owner
            .commands
            .send(NetworkCommand::EnqueueTestTrack(song))
            .await
            .unwrap();
        guest
            .recv_matching(timeout, |e| {
                matches!(e, UiEvent::Playback(Some(view)) if view.title == title).then_some(())
            })
            .await;
        guest.commands.send(NetworkCommand::Skip).await.unwrap();
        let vote = owner
            .recv_matching(timeout, |e| match e {
                UiEvent::Vote(Some(v)) => Some(v),
                _ => None,
            })
            .await;
        assert!(vote.local_eligible && vote.local_vote.is_none());
        assert!(!vote.action_label.contains(title));
        owner
            .commands
            .send(NetworkCommand::Vote(true))
            .await
            .unwrap();
        for peer in [&mut owner, &mut guest] {
            let skipped = peer
                .recv_matching(timeout, |e| match e {
                    UiEvent::Log(event) if event.code == "playback.skipped" => Some(event),
                    _ => None,
                })
                .await;
            assert_eq!(
                skipped.live_feedback().unwrap().message,
                format!("The room skipped “{title}”.")
            );
            assert_eq!(
                skipped.details["vote"],
                crate::diagnostics::short_ref(&vote.vote_id)
            );
            assert!(skipped.details["session"].is_string());
            assert!(skipped.details["track_ref"].is_string());
            assert!(skipped.details["room_position_ms"].is_u64());
            assert!(serde_json::to_string(&skipped).unwrap().contains(title));
        }
        owner.abort();
        guest.abort();
    }

    #[test]
    fn finished_playback_role_distinguishes_leader_and_follower() {
        let leader = peer_id();
        let follower = peer_id();
        let state = playback_state(leader, true, 0, 1_000_000, 1_000);

        assert_eq!(
            finished_playback_role(&state, leader, 2_000_000, false),
            Some(FinishedPlaybackRole::Leader)
        );
        assert_eq!(
            finished_playback_role(&state, follower, 2_000_000, false),
            Some(FinishedPlaybackRole::Follower)
        );
    }

    #[test]
    fn finished_playback_role_ignores_unfinished_or_inaudible_states() {
        let leader = peer_id();
        let not_done = playback_state(leader, true, 0, 1_000_000, 2_000);
        let future_anchor = playback_state(leader, true, 0, 3_000_000, 1_000);
        let paused_at_end = playback_state(leader, false, 1_000, 1_000_000, 1_000);

        assert_eq!(
            finished_playback_role(&not_done, leader, 2_000_000, false),
            None
        );
        assert_eq!(
            finished_playback_role(&future_anchor, leader, 2_000_000, true),
            None
        );
        assert_eq!(
            finished_playback_role(&paused_at_end, leader, 2_000_000, true),
            None
        );
        assert_eq!(
            finished_playback_role(&not_done, leader, 1_500_000, true),
            Some(FinishedPlaybackRole::Leader)
        );
    }

    #[test]
    fn failed_audio_session_blocks_track_state_but_not_idle_state() {
        let leader = peer_id();
        let mut failed_audio_sessions = HashSet::new();
        failed_audio_sessions.insert("session".to_string());

        let active = playback_state(leader, true, 0, 1_000_000, 1_000);
        assert!(playback_state_uses_failed_audio_session(
            &failed_audio_sessions,
            &active
        ));

        let mut idle = active.clone();
        idle.track = None;
        idle.track_requested_by = None;
        assert!(!playback_state_uses_failed_audio_session(
            &failed_audio_sessions,
            &idle
        ));

        let mut other_session = active;
        other_session.session_id = "other-session".to_string();
        assert!(!playback_state_uses_failed_audio_session(
            &failed_audio_sessions,
            &other_session
        ));
    }

    #[test]
    fn stream_event_matching_requires_current_session_and_track() {
        let leader = peer_id();
        let state = playback_state(leader, true, 0, 1_000_000, 10_000);
        let mut music = MusicState::default();
        let buffer = BufferCoordinator::new();

        music.set_playback_state(state.clone());

        assert!(music_stream_event_matches(&music, "session", "track"));
        assert!(stream_event_matches_current(
            &buffer, &music, None, "session", "track"
        ));
        assert!(!music_stream_event_matches(
            &music,
            "session",
            "other-track"
        ));
        assert!(!music_stream_event_matches(
            &music,
            "other-session",
            "track"
        ));

        let mut idle = state;
        idle.track = None;
        music.set_playback_state(idle);
        assert!(!music_stream_event_matches(&music, "session", "track"));
    }

    #[test]
    fn seek_log_reports_the_requested_position_and_the_signed_electorate() {
        let leader = peer_id();
        let state = playback_state(leader, false, 195_000, 0, 600_000);
        let id = format!("{leader}:session:seek");
        let mut buffer = BufferCoordinator::new();
        let now = Instant::now();
        buffer.start_leader_operation(
            id.clone(),
            state,
            PlaybackBufferOperationKind::Seek,
            None,
            HashSet::from([
                leader.to_string(),
                peer_id().to_string(),
                peer_id().to_string(),
            ]),
            now + BUFFER_OPERATION_TIMEOUT,
        );
        buffer.mark_status(
            &id,
            "session",
            &leader.to_string(),
            PlaybackBufferStatusKind::Ready,
            Some(207_000),
            None,
            now,
        );
        let e = prepare_wait(buffer.active().unwrap());
        assert!(e.message.contains("Seek at 03:15"));
        assert!(e.message.contains("1 of 3 listeners ready, 2 required"));
        assert_eq!(e.details["position_ms"], 195000);
        assert_eq!(e.details["operation"], crate::diagnostics::short_ref(id));
        assert_eq!(
            e.details["session"],
            crate::diagnostics::short_ref("session")
        );
        assert_eq!(e.details["leader"], crate::diagnostics::short_ref(leader));
        assert!(
            !serde_json::to_string(&e)
                .unwrap()
                .contains(&leader.to_string())
        );
    }

    #[test]
    fn stream_event_matching_accepts_only_active_buffer_operation() {
        let leader = peer_id();
        let mut buffer = BufferCoordinator::new();
        let music = MusicState::default();
        let state = playback_state(leader, false, 2_000, 1_000_000, 10_000);

        buffer.start_leader_operation(
            "op".to_string(),
            state,
            PlaybackBufferOperationKind::Seek,
            None,
            HashSet::from([leader.to_string()]),
            Instant::now() + Duration::from_secs(10),
        );

        assert!(active_buffer_operation_matches(
            &buffer, "op", "session", "track"
        ));
        assert!(stream_event_matches_current(
            &buffer,
            &music,
            Some("op"),
            "session",
            "track"
        ));
        assert!(!stream_event_matches_current(
            &buffer, &music, None, "session", "track"
        ));
        assert!(!stream_event_matches_current(
            &buffer,
            &music,
            Some("other-op"),
            "session",
            "track"
        ));
        assert!(!active_buffer_operation_matches(
            &buffer, "other-op", "session", "track"
        ));
        assert!(!active_buffer_operation_matches(
            &buffer,
            "op",
            "other-session",
            "track"
        ));
        assert!(!active_buffer_operation_matches(
            &buffer,
            "op",
            "session",
            "other-track"
        ));
        assert!(!stream_event_matches_current(
            &buffer,
            &music,
            Some("op"),
            "other-session",
            "track"
        ));
    }

    #[test]
    fn delayed_previous_song_tick_cannot_displace_the_next_reservation() {
        let leader = peer_id();
        let previous = playback_state(leader, true, 119_000, 1_000_000, 120_000);
        let mut next = playback_state(leader, false, 0, 2_000_000, 120_000);
        next.session_id = "new-session".into();
        next.state_version = previous.state_version + 2;
        let mut buffer = BufferCoordinator::new();
        buffer.receive_remote_operation(
            "next".into(),
            Some("queued".into()),
            next.clone(),
            PlaybackBufferOperationKind::Start,
            HashSet::new(),
            Duration::from_secs(90),
            Instant::now(),
        );
        assert!(preparing_another_session(&buffer, &previous));
        assert!(!should_sync_player_to_playback_state(&buffer, &previous));
        assert!(!preparing_another_session(&buffer, &next));
        next.playing = true;
        assert!(buffer.clear_matching_playback_state(&next).is_some());
        assert!(should_sync_player_to_playback_state(&buffer, &next));
    }

    #[test]
    fn player_sync_waits_while_same_track_buffer_operation_is_active() {
        let leader = peer_id();
        let mut buffer = BufferCoordinator::new();
        let playback = playback_state(leader, false, 2_000, 1_000_000, 120_000);
        let mut seek_operation = playback.clone();
        seek_operation.position_ms = 60_000;

        buffer.start_leader_operation(
            "op".to_string(),
            seek_operation,
            PlaybackBufferOperationKind::Seek,
            None,
            HashSet::from([leader.to_string()]),
            Instant::now() + Duration::from_secs(10),
        );

        assert!(!should_sync_player_to_playback_state(&buffer, &playback));

        let mut other_track = playback.clone();
        other_track.track = Some(track("other-track", 120_000));
        assert!(should_sync_player_to_playback_state(&buffer, &other_track));

        let mut idle = playback;
        idle.track = None;
        assert!(!should_sync_player_to_playback_state(&buffer, &idle));
        assert!(should_sync_player_to_playback_state(
            &BufferCoordinator::new(),
            &idle
        ));
    }

    #[test]
    fn active_playback_resolves_stale_start_buffer_prepare() {
        let leader = peer_id();
        let playback = playback_state(leader, true, 0, 1_000_000, 120_000);

        assert!(playback_state_resolves_buffer_prepare(
            Some(&playback),
            "session",
            "track",
            &leader.to_string()
        ));
        assert!(!playback_state_resolves_buffer_prepare(
            Some(&playback),
            "other-session",
            "track",
            &leader.to_string()
        ));

        let mut paused = playback.clone();
        paused.playing = false;
        assert!(playback_state_resolves_buffer_prepare(
            Some(&paused),
            "session",
            "track",
            &leader.to_string()
        ));

        let other_leader = peer_id();
        assert!(!playback_state_resolves_buffer_prepare(
            Some(&playback),
            "session",
            "track",
            &other_leader.to_string()
        ));
    }

    #[test]
    fn only_the_requester_or_one_elected_survivor_starts_the_queue() {
        let requester = peer_id();
        let state = playback_state(requester, true, 0, 2_000_000, 120_000);
        let item = queue_item_from_playback_state(&state).unwrap();
        let mut members: std::collections::BTreeSet<_> =
            [peer_id().to_string(), peer_id().to_string()].into();
        let fallback = members.first().cloned().unwrap();
        members.insert(item.requested_by.clone());
        assert_eq!(
            queue_start_leader(&item, &members),
            Some(&item.requested_by)
        );
        members.remove(&item.requested_by);
        assert_eq!(queue_start_leader(&item, &members), Some(&fallback));
    }

    #[test]
    fn audio_output_error_classification_is_narrow() {
        assert!(is_audio_output_error(&anyhow!(
            "failed to create audio sink after reopening output device"
        )));
        assert!(is_audio_output_error(&anyhow!(
            "failed to configure default audio output"
        )));
        assert!(!is_audio_output_error(&anyhow!(
            "failed to decode streaming audio packet"
        )));
        assert!(!is_audio_output_error(&anyhow!(
            "media range request failed"
        )));
    }

    #[tokio::test]
    async fn local_audio_failure_keeps_room_playback_state_for_convergence() {
        let leader = peer_id();
        let state = playback_state(leader, false, 0, 1_000_000, 1_000);
        let mut music = MusicState::default();
        music.set_remote_playback_prepare(state.clone());
        let mut failed_audio_sessions = HashSet::new();
        let (ui_tx, mut ui_rx) = mpsc::channel(4);

        mark_local_audio_session_failed(
            &mut None,
            &mut music,
            &mut failed_audio_sessions,
            &state,
            "decode failed".to_string(),
            &ui_tx,
        )
        .await;

        assert!(failed_audio_sessions.contains(&state.session_id));
        assert_eq!(
            music
                .playback_state()
                .map(|state| state.session_id.as_str()),
            Some(state.session_id.as_str())
        );
        assert!(!music.can_start_next());
        assert!(matches!(ui_rx.recv().await, Some(UiEvent::Playback(None))));
        assert!(
            matches!(ui_rx.recv().await, Some(UiEvent::PlaybackUnavailable {session_id, ..}) if session_id == state.session_id)
        );
        assert!(
            matches!(ui_rx.recv().await, Some(UiEvent::Log(e)) if e.code=="playback.listener_failed" && e.details["cause"]=="Audio decoding failed")
        );
    }

    #[test]
    fn room_publish_error_classification_reports_no_subscribers() {
        assert_eq!(
            classify_room_publish_error(&gossipsub::PublishError::Duplicate),
            RoomPublishPlan::Published
        );
        assert_eq!(
            classify_room_publish_error(&gossipsub::PublishError::NoPeersSubscribedToTopic),
            RoomPublishPlan::NoSubscribers
        );
        assert_eq!(
            classify_room_publish_error(&gossipsub::PublishError::AllQueuesFull(1)),
            RoomPublishPlan::Congested
        );
    }

    #[test]
    fn history_repair_pages_include_only_missing_records_and_fit_gossip_frames() {
        let mut history = Vec::new();
        for i in 0..140 {
            let mut r = record(&format!("id-{i}"), i);
            r.text = "x".repeat(1000);
            history.push(r);
        }
        let known = history.iter().take(15).map(|r| r.id.clone()).collect();
        let pages = history_pages(&history, &known);
        assert!(pages.len() > 1);
        assert_eq!(pages.iter().map(Vec::len).sum::<usize>(), 125);
        for page in pages {
            assert!(page.iter().all(|r| !known.contains(&r.id)));
            assert!(serde_json::to_vec(&page).unwrap().len() < 50 * 1024);
        }
    }
    #[test]
    fn history_summary_newer_uses_count_or_newest_timestamp() {
        let mut history = vec![
            record("newer", 1_700_000_000_500_000),
            record("older", 1_700_000_000_000_000),
        ];

        assert!(history_summary_is_newer(&history, 3, None));
        assert!(history_summary_is_newer(
            &history,
            2,
            Some(1_700_000_001_000_000)
        ));
        assert!(!history_summary_is_newer(
            &history,
            2,
            Some(1_700_000_000_250_000)
        ));
        assert!(!history_summary_is_newer(&history, 2, None));

        history.clear();
        assert!(history_summary_is_newer(
            &history,
            1,
            Some(1_700_000_000_000_000)
        ));
        assert!(!history_summary_is_newer(
            &history,
            0,
            Some(1_700_000_000_000_000)
        ));
    }

    #[test]
    fn queue_vote_sync_is_needed_only_for_future_queue_versions() {
        let proposer = peer_id();
        let future = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote".to_string(),
            proposer: proposer.to_string(),
            action: VoteAction::Move {
                item_id: "item".to_string(),
                to_index: 0,
            },
            queue_version: 3,
            playback_session_id: None,
            created_at_micros: 1_700_000_000_000_000,
        };
        let current = VoteProposal {
            queue_version: 2,
            ..future.clone()
        };
        let playback = VoteProposal {
            action: VoteAction::Pause,
            queue_version: 4,
            playback_session_id: Some("session".to_string()),
            ..future.clone()
        };

        assert!(queue_vote_needs_newer_state(&future, 2));
        assert!(!queue_vote_needs_newer_state(&current, 2));
        assert!(!queue_vote_needs_newer_state(&playback, 2));
    }

    #[test]
    fn wire_source_validation_accepts_matching_actor_messages() {
        let source = peer_id();
        let proposal = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote".to_string(),
            proposer: source.to_string(),
            action: VoteAction::Skip,
            queue_version: 1,
            playback_session_id: Some("session".to_string()),
            created_at_micros: 1_700_000_000_000_000,
        };

        assert!(
            validate_wire_source(
                &WireMessage::Chat {
                    id: None,
                    peer_id: source.to_string(),
                    joined_at: None,
                    seq: 1,
                    causal_frontier: BTreeMap::new(),
                    name: "alice".to_string(),
                    text: "hello".to_string(),
                    sent_at: 1_700_000_000_000_000,
                },
                source
            )
            .is_ok()
        );
        assert!(
            validate_wire_source(
                &WireMessage::Chat {
                    id: None,
                    peer_id: String::new(),
                    joined_at: None,
                    seq: 1,
                    causal_frontier: BTreeMap::new(),
                    name: "alice".to_string(),
                    text: "hello".to_string(),
                    sent_at: 1_700_000_000_000_000,
                },
                source
            )
            .is_ok()
        );
        assert!(
            validate_wire_source(&WireMessage::VoteProposal { proposal, nonce: 1 }, source).is_ok()
        );
        assert!(
            validate_wire_source(
                &WireMessage::VoteBallot {
                    vote_id: "vote".to_string(),
                    peer_id: source.to_string(),
                    approve: true,
                    nonce: 1,
                },
                source
            )
            .is_ok()
        );
        assert!(
            validate_wire_source(
                &WireMessage::PlaybackBufferPrepare {
                    queue_item_id: None,
                    commit_version: None,
                    ordered: false,
                    operation_id: "op".to_string(),
                    session_id: "session".to_string(),
                    track_id: "track".to_string(),
                    position_ms: 0,
                    kind: PlaybackBufferOperationKind::Start,
                    expected_peers: vec![source.to_string()],
                    leader_peer_id: source.to_string(),
                    nonce: 1,
                },
                source,
            )
            .is_ok()
        );
        assert!(
            validate_wire_source(
                &WireMessage::PlaybackBufferStatus {
                    operation_id: "op".to_string(),
                    session_id: "session".to_string(),
                    peer_id: source.to_string(),
                    status: PlaybackBufferStatusKind::Ready,
                    buffered_until_ms: Some(12_000),
                    error: None,
                    nonce: 1,
                },
                source,
            )
            .is_ok()
        );
        assert!(
            validate_wire_source(
                &WireMessage::PlaybackBufferHealth {
                    session_id: "session".to_string(),
                    peer_id: source.to_string(),
                    sequence: 1,
                    request_refresh: true,
                    status: PlaybackBufferStatusKind::Ready,
                    buffered_until_ms: Some(12_000),
                    nonce: 1,
                },
                source,
            )
            .is_ok()
        );
    }

    #[test]
    fn wire_source_validation_rejects_mismatched_actor_messages() {
        let source = peer_id();
        let other = peer_id();
        let proposal = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote".to_string(),
            proposer: other.to_string(),
            action: VoteAction::Skip,
            queue_version: 1,
            playback_session_id: Some("session".to_string()),
            created_at_micros: 1_700_000_000_000_000,
        };
        let playback = PlaybackState {
            session_id: "session".to_string(),
            leader_peer_id: other.to_string(),
            track: None,
            track_requested_by: None,
            state_version: 1,
            issued_at_micros: 1_700_000_000_000_000,
            playing: false,
            position_ms: 0,
            anchor_time_micros: 1_700_000_000_000_000,
            rate: 1.0,
        };
        let queue = QueueState {
            version: 1,
            updated_at_micros: 1_700_000_000_000_000,
            updated_by: other.to_string(),
            items: Vec::new(),
            observed_adds: None,
        };

        assert_eq!(
            validate_wire_source(
                &WireMessage::NameClaim {
                    peer_id: other.to_string(),
                    name: "mallory".to_string(),
                    joined_at: None,
                    nonce: 1,
                },
                source,
            ),
            Err("name claim peer_id does not match source")
        );
        assert_eq!(
            validate_wire_source(&WireMessage::VoteProposal { proposal, nonce: 1 }, source),
            Err("vote proposer does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::PlaybackReady {
                    session_id: "session".to_string(),
                    peer_id: other.to_string(),
                    nonce: 1,
                },
                source,
            ),
            Err("playback ready peer does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::PlaybackState {
                    ordered: true,
                    state: playback,
                    nonce: 1,
                },
                source,
            ),
            Err("playback leader does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::QueueState {
                    state: queue,
                    nonce: 1
                },
                source
            ),
            Err("queue state updated_by does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::PlaybackBufferPrepare {
                    queue_item_id: None,
                    commit_version: Some(2),
                    ordered: true,
                    operation_id: "op".to_string(),
                    session_id: "session".to_string(),
                    track_id: "track".to_string(),
                    position_ms: 0,
                    kind: PlaybackBufferOperationKind::Seek,
                    expected_peers: vec![source.to_string()],
                    leader_peer_id: other.to_string(),
                    nonce: 1,
                },
                source,
            ),
            Err("playback buffer leader does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::PlaybackBufferStatus {
                    operation_id: "op".to_string(),
                    session_id: "session".to_string(),
                    peer_id: other.to_string(),
                    status: PlaybackBufferStatusKind::Ready,
                    buffered_until_ms: Some(12_000),
                    error: None,
                    nonce: 1,
                },
                source,
            ),
            Err("playback buffer status peer does not match source")
        );
        assert_eq!(
            validate_wire_source(
                &WireMessage::PlaybackBufferHealth {
                    session_id: "session".to_string(),
                    peer_id: other.to_string(),
                    sequence: 1,
                    request_refresh: true,
                    status: PlaybackBufferStatusKind::Ready,
                    buffered_until_ms: Some(12_000),
                    nonce: 1,
                },
                source,
            ),
            Err("playback buffer health peer does not match source")
        );
    }

    #[test]
    fn wire_source_validation_allows_history_response_records_from_other_peers() {
        let source = peer_id();
        let other = peer_id();
        let mut record = record("from-other", 1_700_000_000_000_000);
        record.peer_id = other.to_string();

        assert!(
            validate_wire_source(
                &WireMessage::HistoryResponse {
                    target: Some(source.to_string()),
                    messages: vec![record],
                    nonce: 1,
                },
                source,
            )
            .is_ok()
        );
    }

    #[test]
    fn direct_promotion_backoff_tiers_and_suspends() {
        let mut backoff = DirectPromotionBackoff::default();
        let mut now = Instant::now();

        assert!(matches!(
            backoff.mark_failure(now),
            DirectPromotionFailureOutcome::Counted {
                failures: 1,
                retry_after: Some(DIRECT_PROMOTION_RETRY_INTERVAL),
            }
        ));
        assert!(matches!(
            backoff.mark_failure(now + Duration::from_secs(1)),
            DirectPromotionFailureOutcome::Duplicate
        ));

        for expected_failures in 2..=DIRECT_PROMOTION_MAX_FAILURES {
            now += DIRECT_PROMOTION_FAILURE_DEDUP_WINDOW + Duration::from_secs(1);
            let outcome = backoff.mark_failure(now);
            let expected_retry_after = match expected_failures {
                DIRECT_PROMOTION_MAX_FAILURES => None,
                0..DIRECT_PROMOTION_MEDIUM_RETRY_FAILURES => Some(DIRECT_PROMOTION_RETRY_INTERVAL),
                DIRECT_PROMOTION_MEDIUM_RETRY_FAILURES..DIRECT_PROMOTION_SLOW_RETRY_FAILURES => {
                    Some(DIRECT_PROMOTION_MEDIUM_RETRY_INTERVAL)
                }
                _ => Some(DIRECT_PROMOTION_SLOW_RETRY_INTERVAL),
            };

            assert!(matches!(
                outcome,
                DirectPromotionFailureOutcome::Counted {
                    failures,
                    retry_after,
                } if failures == expected_failures && retry_after == expected_retry_after
            ));
        }

        assert_eq!(backoff.failures, DIRECT_PROMOTION_MAX_FAILURES);
        assert!(!backoff.should_attempt(now));
    }
}
