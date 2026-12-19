use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

pub const MAX_MESSAGES: usize = 300;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatRecord {
    pub id: String,
    #[serde(default)]
    pub peer_id: String,
    #[serde(default)]
    pub joined_at: Option<i64>,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub causal_frontier: BTreeMap<String, u64>,
    pub author: String,
    pub text: String,
    pub sent_at: i64,
}

#[derive(Debug, Clone)]
pub struct PeerNameClaim {
    pub name: String,
    pub joined_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerNameView {
    pub peer_id: String,
    pub name: String,
    pub joined_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackTrack {
    pub track_id: String,
    pub title: String,
    pub source_kind: String,
    pub bvid: String,
    pub part: usize,
    pub duration_ms: u64,
    pub audio_url: String,
    // Alternative CDN endpoints belong to this listener's resolved rendition.
    #[serde(skip)]
    pub audio_backups: Vec<String>,
    pub referer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_init_range: Option<PlaybackByteRange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_index_range: Option<PlaybackByteRange>,
    #[serde(default)]
    pub media_is_progressive: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_audio: Option<crate::local_audio::Descriptor>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct PlaybackByteRange {
    pub start: u64,
    pub end_inclusive: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueItem {
    pub item_id: String,
    pub track: PlaybackTrack,
    pub requested_by: String,
    pub added_at_micros: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueState {
    pub version: u64,
    pub updated_at_micros: i64,
    pub updated_by: String,
    pub items: Vec<QueueItem>,
    /// Highest ordered append seen from each requester, including consumed items.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_adds: Option<BTreeMap<String, i64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackState {
    #[serde(default)]
    pub session_id: String,
    pub leader_peer_id: String,
    pub track: Option<PlaybackTrack>,
    #[serde(default)]
    pub track_requested_by: Option<String>,
    pub state_version: u64,
    #[serde(default)]
    pub issued_at_micros: i64,
    pub playing: bool,
    pub position_ms: u64,
    pub anchor_time_micros: i64,
    pub rate: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum VoteAction {
    Pause,
    Resume,
    Skip,
    Seek { position_ms: u64 },
    Remove { item_id: String },
    Move { item_id: String, to_index: usize },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteProposal {
    pub eligible_peers: std::collections::BTreeSet<String>,
    pub vote_id: String,
    pub proposer: String,
    pub action: VoteAction,
    pub queue_version: u64,
    pub playback_session_id: Option<String>,
    pub created_at_micros: i64,
}

/// Derive a public page from a shared identity. Never open a peer's media URL,
/// referrer, or a path from a local import.
pub fn track_source_url(track_id: &str) -> Option<String> {
    if let Some(id) = crate::netease::song_id_from_track_id(track_id) {
        return Some(format!("{}/song?id={id}", crate::netease::ORIGIN));
    }
    if !crate::buffered_audio::valid_bilibili_id(track_id) {
        return None;
    }
    let mut fields = track_id.split(':').skip(1);
    let bvid = fields.next()?;
    let part = fields.next()?.parse::<u64>().ok()?;
    Some(format!("https://www.bilibili.com/video/{bvid}/?p={part}"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackView {
    pub session_id: String,
    pub track_id: String,
    pub source_url: Option<String>,
    pub title: String,
    pub playing: bool,
    pub position_ms: u64,
    pub duration_ms: u64,
    pub leader_peer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackCacheStatus {
    Preparing,
    Ready,
    Buffering,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackCacheView {
    pub session_id: String,
    pub track_id: String,
    pub status: PlaybackCacheStatus,
    #[serde(default)]
    pub buffered_from_ms: u64,
    pub buffered_until_ms: u64,
    pub duration_ms: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackBufferOperationKind {
    Start,
    Seek,
    Resume,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackBufferStatusKind {
    Ready,
    Buffering,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybackBufferView {
    pub queue_item_id: Option<String>,
    pub title: String,
    pub operation_id: String,
    pub session_id: String,
    pub track_id: String,
    pub source_url: Option<String>,
    pub kind: PlaybackBufferOperationKind,
    pub local_status: PlaybackBufferStatusKind,
    pub ready: usize,
    pub buffering: usize,
    pub failed: usize,
    pub threshold: usize,
    pub eligible_peers: usize,
    pub position_ms: u64,
    pub buffered_until_ms: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteView {
    pub vote_id: String,
    pub proposer: String,
    pub action_label: String,
    pub approvals: usize,
    pub rejections: usize,
    pub threshold: usize,
    pub eligible_peers: usize,
    pub pending: usize,
    pub local_vote: Option<bool>,
    #[serde(default)]
    pub local_eligible: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConnectionView {
    pub peer_id: String,
    pub kind: String,
    pub route: String,
    pub direct_connections: usize,
    pub relayed_connections: usize,
    pub direct_address_count: usize,
    pub chat_subscribed: bool,
    pub direct_promotion_attempts: u32,
    pub direct_promotion_failures: u32,
    pub direct_promotion_in_flight: bool,
    pub direct_promotion_suspended: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopologyLink {
    pub source: String,
    pub target: String,
    pub direct: bool,
    pub lanes: u8,
    pub rtt_ms: u32,
    pub degraded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopologyView {
    pub rooms_by_peer: std::collections::BTreeMap<String, Option<String>>,
    pub links: Vec<TopologyLink>,
}

/// Local rates in bytes per second. Audio is a subset of stream traffic.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrafficRates {
    pub rx: u64,
    pub tx: u64,
    pub audio_rx: u64,
    pub audio_tx: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerTraffic {
    pub peer: String,
    pub relay: Option<String>,
    pub rates: TrafficRates,
    pub paths: Vec<MediaPath>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaPath {
    pub connection: String,
    pub rtt_ms: Option<u64>,
    pub verified_bps: u64,
    pub foreground_bps: u64,
    pub queued_bytes: u64,
    pub flush_ms: Option<u64>,
    pub failures: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayTraffic {
    pub capacity: Option<crate::relay_capacity::Report>,
    pub peer: String,
    pub reference: String,
    pub endpoint: String,
    pub circuits: usize,
    pub rtt_ms: Option<u32>,
    pub status: String,
    pub rates: TrafficRates,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
pub enum FrontendEvent {
    LocalTraffic {
        relays: Vec<RelayTraffic>,
        peers: Vec<PeerTraffic>,
    },
    Topology(TopologyView),
    QueueLookupAssistance(bool),
    AudioImport {
        id: String,
        title: String,
        percent: u8,
        finished: bool,
    },
    MediaMetrics {
        neighbors: BTreeMap<String, [u64; 3]>,
        lane_bytes: [u64; 2],
        retries: u64,
        receiver_p95_ms: Option<u64>,
        worst_receiver_p95_ms: Option<u64>,
        waiting: bool,
        shortfall_kib_s: Option<u64>,
        received_bps: u64,
        required_bps: u64,
        ahead_ms: u64,
        suppliers: usize,
        representation: Option<String>,
        upload_limited: bool,
        duplicate_bytes: u64,
    },
    NetworkMetrics {
        received_bytes: BTreeMap<String, [u64; 2]>,
        circuit_payload_bytes: u64,
        directory_bytes: u64,
        published_bytes: [u64; 2],
        worst_receiver_p95_ms: [Option<u64>; 2],
        missed_probes: u64,
        confirmation_neighbors: [BTreeMap<String, String>; 2],
    },
    RoomDirectory {
        active: Option<String>,
        rooms: BTreeMap<String, usize>,
    },
    Log(crate::diagnostics::Event),
    #[cfg(test)]
    TestListenAddress(String),
    PeerCount(usize),
    LocalPeerId(String),
    History(Vec<ChatRecord>),
    /// A newly accepted live chat from another peer in the joined room.
    IncomingChat,
    Playback(Option<PlaybackView>),
    /// Room metadata only. This device has no playable stream for the session.
    PlaybackUnavailable {
        session_id: String,
        track_id: String,
        title: String,
        source_url: Option<String>,
    },
    PlaybackCache(Option<PlaybackCacheView>),
    PlaybackBuffer(Option<PlaybackBufferView>),
    Queue(QueueState),
    Vote(Option<VoteView>),
    Peers(Vec<PeerConnectionView>),
    PeerNames(Vec<PeerNameView>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WireMessage {
    Chat {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        peer_id: String,
        #[serde(default)]
        joined_at: Option<i64>,
        #[serde(default)]
        seq: u64,
        #[serde(default)]
        causal_frontier: BTreeMap<String, u64>,
        name: String,
        text: String,
        sent_at: i64,
    },
    NameClaim {
        peer_id: String,
        name: String,
        #[serde(default)]
        joined_at: Option<i64>,
        #[serde(default)]
        nonce: u64,
    },
    HistorySummary {
        peer_id: String,
        count: usize,
        newest_at: Option<i64>,
        digest: String,
        #[serde(default)]
        nonce: u64,
    },
    HistoryRequest {
        requester: String,
        target: String,
        known_count: usize,
        known_ids: std::collections::BTreeSet<String>,
        #[serde(default)]
        nonce: u64,
    },
    HistoryResponse {
        target: Option<String>,
        messages: Vec<ChatRecord>,
        #[serde(default)]
        nonce: u64,
    },
    // The signed gossip author is the requester or supplier. These messages
    // carry no queue edit, requester credentials, or playable media address.
    QueueLookupRequest {
        target: String,
        nonce: u64,
        query: QueueQuery,
    },
    QueueLookupResponse {
        target: String,
        nonce: u64,
        result: Option<QueueMetadata>,
    },
    PlaybackState {
        state: PlaybackState,
        /// The sender carries the observed revision across room leadership changes.
        #[serde(default)]
        ordered: bool,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackPrepare {
        state: PlaybackState,
        expected_peers: Vec<String>,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackReady {
        session_id: String,
        peer_id: String,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackCancel {
        session_id: String,
        leader_peer_id: String,
        reason: String,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackBufferPrepare {
        #[serde(default)]
        queue_item_id: Option<String>,
        /// Version the leader expects to publish when this preparation commits.
        #[serde(default)]
        commit_version: Option<u64>,
        #[serde(default)]
        ordered: bool,
        operation_id: String,
        session_id: String,
        track_id: String,
        position_ms: u64,
        kind: PlaybackBufferOperationKind,
        expected_peers: Vec<String>,
        leader_peer_id: String,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackBufferStatus {
        operation_id: String,
        session_id: String,
        peer_id: String,
        status: PlaybackBufferStatusKind,
        buffered_until_ms: Option<u64>,
        error: Option<String>,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackBufferHealth {
        session_id: String,
        peer_id: String,
        status: PlaybackBufferStatusKind,
        buffered_until_ms: Option<u64>,
        #[serde(default)]
        sequence: u64,
        #[serde(default)]
        request_refresh: bool,
        #[serde(default)]
        nonce: u64,
    },
    PlaybackBufferCancel {
        operation_id: String,
        session_id: String,
        leader_peer_id: String,
        reason: String,
        #[serde(default)]
        nonce: u64,
    },
    QueueState {
        state: QueueState,
        #[serde(default)]
        nonce: u64,
    },
    QueueSummary {
        peer_id: String,
        version: u64,
        updated_at_micros: i64,
        item_count: usize,
        #[serde(default)]
        digest: Option<u64>,
        #[serde(default)]
        nonce: u64,
    },
    QueueRequest {
        requester: String,
        target: String,
        known_version: u64,
        known_updated_at_micros: i64,
        #[serde(default)]
        known_digest: Option<u64>,
        #[serde(default)]
        nonce: u64,
    },
    QueueResponse {
        target: String,
        state: QueueState,
        #[serde(default)]
        nonce: u64,
    },
    VoteProposal {
        proposal: VoteProposal,
        #[serde(default)]
        nonce: u64,
    },
    VoteBallot {
        vote_id: String,
        peer_id: String,
        approve: bool,
        #[serde(default)]
        nonce: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
pub enum QueueQuery {
    Bilibili {
        bvid: String,
        part: Option<usize>,
    },
    Netease {
        id: std::num::NonZeroU64,
    },
    Short {
        host: String,
        code: String,
        part: Option<usize>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum QueueMetadata {
    Bilibili {
        bvid: String,
        part: usize,
        cid: u64,
        title: String,
        duration_ms: u64,
    },
    Parts {
        bvid: String,
        title: String,
        parts: Vec<VideoPart>,
    },
    Netease {
        id: std::num::NonZeroU64,
        title: String,
        duration_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoPart {
    pub number: usize,
    pub title: String,
    pub duration_ms: u64,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QueueReply {
    Queued,
    ChoosePart {
        bvid: String,
        title: String,
        parts: Vec<VideoPart>,
    },
}

pub type QueueResponder = tokio::sync::oneshot::Sender<Result<QueueReply, String>>;

#[derive(Debug)]
pub enum NetworkCommand {
    AttachVoice(crate::voice::Voice),
    #[cfg(test)]
    TestPlayback(tokio::sync::oneshot::Sender<Option<PlaybackState>>),
    #[cfg(test)]
    TestWithoutMediaTrees,
    #[cfg(test)]
    TestMediaClient(tokio::sync::oneshot::Sender<crate::local_audio::Client>),
    #[cfg(test)]
    TestEnableMixer(Option<String>),
    #[cfg(test)]
    DialTestPeer(libp2p::Multiaddr),
    #[cfg(test)]
    LearnTestCandidate(libp2p::Multiaddr),
    #[cfg(test)]
    LimitTestTransit(usize),
    #[cfg(test)]
    EnqueueTestTrack(PlaybackTrack),
    JoinRoom(String),
    LeaveRoom,
    Chat(String),
    EnqueueOnline {
        room: String,
        input: String,
        reply: QueueResponder,
    },
    EnqueueBilibili {
        bvid: String,
        part: usize,
        position: Option<usize>,
    },
    EnqueueNetease {
        song: String,
    },
    EnqueueLocal {
        path: std::path::PathBuf,
        room: String,
        id: String,
    },
    CancelImport(String),
    MediaUploadLimit(usize),
    ShowQueue,
    Pause,
    Resume,
    Seek(u64),
    SetVolume(u8),
    SetOutputDevice(
        Option<String>,
        tokio::sync::oneshot::Sender<Result<(), String>>,
    ),
    OutputMixerForTest(tokio::sync::oneshot::Sender<Option<crate::player::OutputMixer>>),
    Skip,
    RemoveQueueItem {
        index: usize,
        item_id: Option<String>,
    },
    MoveQueueItem {
        from: usize,
        to: usize,
    },
    Vote(bool),
    Shutdown,
}

pub struct PendingPlayback {
    pub state: PlaybackState,
    pub expected_peers: HashSet<String>,
    pub ready_peers: HashSet<String>,
    pub deadline: Instant,
}

pub struct ActiveVote {
    pub proposal: VoteProposal,
    pub approvals: HashSet<String>,
    pub rejections: HashSet<String>,
    pub deadline: Instant,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum VoteTerminalOutcome {
    Pending,
    Passed,
    Rejected,
}

impl PendingPlayback {
    pub fn new(state: PlaybackState, expected_peers: HashSet<String>, deadline: Instant) -> Self {
        Self {
            state,
            expected_peers,
            ready_peers: HashSet::new(),
            deadline,
        }
    }

    pub fn mark_ready(&mut self, peer_id: String) -> bool {
        if self.expected_peers.contains(&peer_id) {
            self.ready_peers.insert(peer_id)
        } else {
            false
        }
    }

    pub fn ready_count(&self) -> usize {
        self.ready_peers.len()
    }

    pub fn expected_count(&self) -> usize {
        self.expected_peers.len()
    }

    pub fn is_ready(&self) -> bool {
        self.expected_peers.is_subset(&self.ready_peers)
    }
}

impl ActiveVote {
    pub(crate) fn counts(&self, threshold: usize, count: usize) -> (usize, usize) {
        let n = self.proposal.eligible_peers.len();
        let (majority, members) = if n == 0 {
            (threshold, count)
        } else {
            (n / 2 + 1, n)
        };
        // Removing another member's request always needs an independent ballot.
        if matches!(self.proposal.action, VoteAction::Remove { .. }) {
            (majority.max(2), members)
        } else {
            (majority, members)
        }
    }
    pub fn new(proposal: VoteProposal, deadline: Instant) -> Self {
        Self {
            proposal,
            approvals: HashSet::new(),
            rejections: HashSet::new(),
            deadline,
        }
    }

    pub fn vote(&mut self, peer_id: String, approve: bool) -> bool {
        if (!self.proposal.eligible_peers.is_empty()
            && !self.proposal.eligible_peers.contains(&peer_id))
            || self.approvals.contains(&peer_id)
            || self.rejections.contains(&peer_id)
        {
            return false;
        }

        if approve {
            self.approvals.insert(peer_id)
        } else {
            self.rejections.insert(peer_id)
        }
    }

    pub fn approval_count(&self) -> usize {
        self.approvals.len()
    }

    pub fn rejection_count(&self) -> usize {
        self.rejections.len()
    }

    pub fn local_vote(&self, peer_id: &str) -> Option<bool> {
        if self.approvals.contains(peer_id) {
            Some(true)
        } else if self.rejections.contains(peer_id) {
            Some(false)
        } else {
            None
        }
    }

    pub fn pending_count(&self, eligible_peers: usize) -> usize {
        eligible_peers.saturating_sub(self.approvals.len() + self.rejections.len())
    }

    pub fn terminal_outcome(&self, threshold: usize, eligible_peers: usize) -> VoteTerminalOutcome {
        if self.approvals.len() >= threshold {
            return VoteTerminalOutcome::Passed;
        }

        if self
            .approvals
            .len()
            .saturating_add(self.pending_count(eligible_peers))
            < threshold
        {
            return VoteTerminalOutcome::Rejected;
        }

        VoteTerminalOutcome::Pending
    }
}

pub fn normalize_timestamp_micros(timestamp: i64) -> i64 {
    let abs = timestamp.saturating_abs();
    if abs < TIMESTAMP_SECONDS_CUTOFF {
        timestamp.saturating_mul(1_000_000)
    } else if abs < TIMESTAMP_MILLIS_CUTOFF {
        timestamp.saturating_mul(1_000)
    } else {
        timestamp
    }
}

pub fn format_duration_ms(duration_ms: u64) -> String {
    let total_seconds = duration_ms / 1000;
    let minutes = total_seconds / 60;
    let seconds = total_seconds % 60;
    format!("{minutes:02}:{seconds:02}")
}

const TIMESTAMP_SECONDS_CUTOFF: i64 = 10_000_000_000;
const TIMESTAMP_MILLIS_CUTOFF: i64 = 10_000_000_000_000;

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tokio::time::{Duration, Instant};

    use super::*;

    fn playback_state() -> PlaybackState {
        PlaybackState {
            session_id: "session".to_string(),
            leader_peer_id: "leader".to_string(),
            track: None,
            track_requested_by: None,
            state_version: 1,
            issued_at_micros: 1_700_000_000_000_000,
            playing: false,
            position_ms: 0,
            anchor_time_micros: 1_700_000_000_000_000,
            rate: 1.0,
        }
    }

    #[test]
    fn track_source_url_preserves_parts_and_only_opens_public_pages() {
        assert_eq!(
            track_source_url("bilibili:BV196Ex61ES1:12:123").as_deref(),
            Some("https://www.bilibili.com/video/BV196Ex61ES1/?p=12")
        );
        assert_eq!(
            track_source_url("bilibili:BV196Ex61ES1:1:456").as_deref(),
            Some("https://www.bilibili.com/video/BV196Ex61ES1/?p=1")
        );
        assert_eq!(
            track_source_url("netease:420664").as_deref(),
            Some("https://music.163.com/song?id=420664")
        );
        for id in [
            "local-1234567890",
            "file:///song.mp3",
            "https://example.org/",
            "netease:0",
            "netease:420664&redirect=example.org",
            "bilibili:BV196Ex61ES1:0:456",
            "bilibili:BV196Ex61ES1:2:456:extra",
            "bilibili:BV196Ex61ES/:2:456",
        ] {
            assert_eq!(track_source_url(id), None, "{id}");
        }
    }

    #[test]
    fn normalize_timestamp_micros_handles_seconds_millis_and_micros() {
        assert_eq!(
            normalize_timestamp_micros(1_700_000_000),
            1_700_000_000_000_000
        );
        assert_eq!(
            normalize_timestamp_micros(1_700_000_000_123),
            1_700_000_000_123_000
        );
        assert_eq!(
            normalize_timestamp_micros(1_700_000_000_123_456),
            1_700_000_000_123_456
        );
    }

    #[test]
    fn format_duration_ms_uses_total_minutes() {
        assert_eq!(format_duration_ms(65_000), "01:05");
        assert_eq!(format_duration_ms(3_665_000), "61:05");
    }

    #[test]
    fn pending_playback_tracks_expected_ready_subset() {
        let expected = HashSet::from(["alice".to_string(), "bob".to_string()]);
        let mut pending = PendingPlayback::new(
            playback_state(),
            expected,
            Instant::now() + Duration::from_secs(1),
        );

        assert_eq!(pending.expected_count(), 2);
        assert_eq!(pending.ready_count(), 0);
        assert!(!pending.is_ready());
        assert!(!pending.mark_ready("carol".to_string()));

        assert!(pending.mark_ready("alice".to_string()));
        assert_eq!(pending.ready_count(), 1);
        assert!(!pending.is_ready());

        assert!(pending.mark_ready("bob".to_string()));
        assert_eq!(pending.ready_count(), 2);
        assert!(pending.is_ready());
    }

    #[test]
    fn active_vote_accepts_only_one_ballot_per_peer() {
        let proposal = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote-1".to_string(),
            proposer: "alice".to_string(),
            action: VoteAction::Pause,
            queue_version: 1,
            playback_session_id: Some("session".to_string()),
            created_at_micros: 1_700_000_000_000_000,
        };
        let mut vote = ActiveVote::new(proposal, Instant::now() + Duration::from_secs(1));

        assert!(vote.vote("bob".to_string(), true));
        assert_eq!(vote.approval_count(), 1);
        assert_eq!(vote.rejections.len(), 0);

        assert!(!vote.vote("bob".to_string(), false));
        assert_eq!(vote.approval_count(), 1);
        assert_eq!(vote.rejections.len(), 0);

        assert!(vote.vote("carol".to_string(), false));
        assert_eq!(vote.approval_count(), 1);
        assert_eq!(vote.rejections.len(), 1);
        assert_eq!(vote.local_vote("bob"), Some(true));
        assert_eq!(vote.local_vote("carol"), Some(false));
        assert_eq!(vote.local_vote("dave"), None);
    }

    #[test]
    fn active_vote_terminal_outcome_detects_pass_and_impossible_pass() {
        let proposal = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote-1".to_string(),
            proposer: "alice".to_string(),
            action: VoteAction::Pause,
            queue_version: 1,
            playback_session_id: Some("session".to_string()),
            created_at_micros: 1_700_000_000_000_000,
        };
        let mut vote = ActiveVote::new(proposal, Instant::now() + Duration::from_secs(1));

        assert!(vote.vote("alice".to_string(), true));
        assert_eq!(vote.terminal_outcome(2, 3), VoteTerminalOutcome::Pending);

        assert!(vote.vote("bob".to_string(), false));
        assert_eq!(vote.terminal_outcome(2, 3), VoteTerminalOutcome::Pending);

        assert!(vote.vote("carol".to_string(), false));
        assert_eq!(vote.terminal_outcome(2, 3), VoteTerminalOutcome::Rejected);

        let proposal = VoteProposal {
            eligible_peers: Default::default(),
            vote_id: "vote-2".to_string(),
            proposer: "alice".to_string(),
            action: VoteAction::Pause,
            queue_version: 1,
            playback_session_id: Some("session".to_string()),
            created_at_micros: 1_700_000_000_000_000,
        };
        let mut vote = ActiveVote::new(proposal, Instant::now() + Duration::from_secs(1));
        assert!(vote.vote("alice".to_string(), true));
        assert!(vote.vote("bob".to_string(), true));
        assert_eq!(vote.terminal_outcome(2, 3), VoteTerminalOutcome::Passed);
    }
}
