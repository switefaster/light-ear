//! On-demand, hop-by-hop transfer. Binary framing bounds each field before allocation.
use super::*;
use crate::local_audio::{self, Client, Descriptor, Need, PIECE, Piece, PieceKey};
use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use std::sync::Arc;
use tokio::sync::oneshot;

#[path = "media_assist.rs"]
mod assist;
#[path = "media_exchange.rs"]
mod exchange;
pub(in crate::backend) use exchange::Exchange;
use libp2p::swarm::ConnectionId;
type Inbound = (ConnectionId, rr::InboundRequestId);
#[derive(Clone, Default)]
pub(in crate::backend) struct Codec;
#[derive(Debug, Clone)]
pub(in crate::backend) struct Request {
    d: Descriptor,
    i: u64,
    lane: usize,
    trail: Vec<String>,
    speculative: bool,
    have: Vec<u64>,
    probe: bool,
    assist: bool,
}
#[async_trait::async_trait]
impl rr::Codec for Codec {
    type Protocol = libp2p::StreamProtocol;
    type Request = Request;
    type Response = Option<Piece>;
    async fn read_request<T: AsyncRead + Unpin + Send>(
        &mut self,
        protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Request> {
        let mut buf = Vec::new();
        const MAX_HEADER: usize = 48 * 1024;
        io.take(MAX_HEADER as u64 + 1).read_to_end(&mut buf).await?;
        if buf.len() > MAX_HEADER {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let mut input = buf.as_slice();
        fn take<'a>(input: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
            let (v, tail) = input
                .split_at_checked(n)
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            *input = tail;
            Ok(v)
        }
        let flags = take(&mut input, 1)?[0];
        if flags > 15 || (flags > 3 && protocol.as_ref() != "/light-ear/media/2") {
            return Err(invalid());
        }
        let i = u64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap());
        let len = u16::from_be_bytes(take(&mut input, 2)?.try_into().unwrap()) as usize;
        let d: Descriptor = serde_json::from_slice(take(&mut input, len)?)?;
        if crate::buffered_audio::is_opus(&d.info.format)
            && protocol.as_ref() != "/light-ear/media/2"
        {
            return Err(invalid());
        }
        let hops = u16::from_be_bytes(take(&mut input, 2)?.try_into().unwrap()) as usize;
        if hops > directory::MAX_PEERS {
            return Err(invalid());
        }
        let mut trail = Vec::new();
        for _ in 0..hops {
            let n = take(&mut input, 1)?[0] as usize;
            trail.push(
                PeerId::from_bytes(take(&mut input, n)?)
                    .map_err(|_| invalid())?
                    .to_string(),
            );
        }
        if input.len() > 32 * 8 || !input.len().is_multiple_of(8) {
            return Err(invalid());
        }
        let have = input
            .chunks_exact(8)
            .map(|v| u64::from_be_bytes(v.try_into().unwrap()))
            .collect();
        Ok(Request {
            d,
            i,
            lane: usize::from(flags & 1),
            speculative: flags & 2 != 0,
            trail,
            have,
            probe: flags & 4 != 0,
            assist: flags & 8 != 0,
        })
    }
    async fn write_request<T: AsyncWrite + Unpin + Send>(
        &mut self,
        protocol: &Self::Protocol,
        io: &mut T,
        r: Request,
    ) -> io::Result<()> {
        if (r.probe || r.assist || crate::buffered_audio::is_opus(&r.d.info.format))
            && protocol.as_ref() != "/light-ear/media/2"
        {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let descriptor = serde_json::to_vec(&r.d)?;
        let mut buf = vec![
            r.lane as u8
                | ((r.speculative as u8) << 1)
                | ((r.probe as u8) << 2)
                | ((r.assist as u8) << 3),
        ];
        buf.extend(r.i.to_be_bytes());
        buf.extend(
            u16::try_from(descriptor.len())
                .map_err(io::Error::other)?
                .to_be_bytes(),
        );
        buf.extend(descriptor);
        buf.extend((r.trail.len() as u16).to_be_bytes());
        for hop in r.trail {
            let p = hop.parse::<PeerId>().map_err(io::Error::other)?.to_bytes();
            buf.push(p.len() as u8);
            buf.extend(p)
        }
        for i in r.have {
            buf.extend(i.to_be_bytes())
        }
        io.write_all(&buf).await
    }
    async fn read_response<T: AsyncRead + Unpin + Send>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Option<Piece>> {
        let mut header = [0u8; 1];
        io.read_exact(&mut header).await?;
        if header[0] == 255 {
            return Ok(None);
        }
        if header[0] > 32 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut proof = vec![[0; 32]; header[0] as usize];
        for h in &mut proof {
            io.read_exact(h).await?
        }
        let mut bytes = Vec::new();
        io.take(PIECE as u64 + 1).read_to_end(&mut bytes).await?;
        if bytes.is_empty() || bytes.len() > PIECE {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Some(Piece { proof, bytes }))
    }
    async fn write_response<T: AsyncWrite + Unpin + Send>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        p: Option<Piece>,
    ) -> io::Result<()> {
        let Some(p) = p else {
            return io.write_all(&[255]).await;
        };
        io.write_all(&[p.proof.len() as u8]).await?;
        for h in p.proof {
            io.write_all(&h).await?
        }
        io.write_all(&p.bytes).await
    }
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    use rr::Codec as _;

    #[tokio::test]
    async fn foreign_bridge_keeps_verified_pieces_across_queue_to_playback_handoff() {
        // Submitting the read to the same worker also waits for all prior cache jobs.
        async fn cached(helper: &Media, d: &Descriptor) -> bool {
            let (tx, rx) = oneshot::channel();
            let d = d.clone();
            helper.disk.submit(move |store| {
                let _ = tx.send(store.read(&d, 0).is_some());
            });
            rx.await.unwrap()
        }
        let file = local_audio::tests::wav(10);
        let (d, source) = local_audio::tests::scan(&file);
        let mut owner = local_audio::Store::default();
        owner.source(&d, source);
        let piece = owner.read(&d, 0).unwrap();
        let queue = |version, items| WireMessage::QueueState {
            state: QueueState {
                version,
                updated_at_micros: version as i64,
                updated_by: d.info.owner.clone(),
                items,
                observed_adds: None,
            },
            nonce: 0,
        };
        let item = QueueItem {
            item_id: "item".into(),
            track: d.track(),
            requested_by: d.info.owner.clone(),
            added_at_micros: 1,
        };
        let mut helper = Media::default();
        let start = Instant::now();
        let leases = HashSet::from(["music".to_owned()]);
        helper.observe_transit_audio("music", &queue(1, vec![item]), start);
        let descriptor = d.clone();
        helper
            .disk
            .submit(move |store| store.put(&descriptor, 0, &piece).unwrap());

        // The leader consumes the reservation before publishing playback.
        // Both snapshots travel independently, possibly over different trees.
        let commit = start + exchange::REQUEST_TIMEOUT;
        helper.observe_transit_audio("music", &queue(2, vec![]), commit);
        helper.maintain_transit_cache(commit, None, leases.clone());
        assert!(
            cached(&helper, &d).await,
            "the bridge would fetch piece zero twice"
        );
        let playback = |version, playing: bool| WireMessage::PlaybackState {
            ordered: true,
            state: PlaybackState {
                session_id: "start".into(),
                leader_peer_id: d.info.owner.clone(),
                track: playing.then(|| d.track()),
                track_requested_by: playing.then(|| d.info.owner.clone()),
                state_version: version,
                issued_at_micros: version as i64 + 2,
                playing,
                position_ms: 0,
                anchor_time_micros: 3,
                rate: 1.,
            },
            nonce: 0,
        };
        let playing = commit + Duration::from_secs(1);
        helper.observe_transit_audio("music", &playback(1, true), playing);
        let idle = playing + exchange::REQUEST_TIMEOUT;
        helper.maintain_transit_cache(idle, None, leases.clone());
        assert!(cached(&helper, &d).await);

        helper.observe_transit_audio("music", &playback(2, false), idle);
        helper.maintain_transit_cache(idle + exchange::REQUEST_TIMEOUT, None, leases);
        assert!(
            !cached(&helper, &d).await,
            "an unreferenced piece should expire"
        );

        // Losing the forwarding lease must bypass the handoff grace.
        let restart = idle + exchange::REQUEST_TIMEOUT;
        helper.observe_transit_audio("music", &playback(3, true), restart);
        let piece = owner.read(&d, 0).unwrap();
        let descriptor = d.clone();
        helper
            .disk
            .submit(move |store| store.put(&descriptor, 0, &piece).unwrap());
        assert!(cached(&helper, &d).await);
        helper.maintain_transit_cache(restart, None, HashSet::new());
        assert!(!cached(&helper, &d).await);
    }

    #[tokio::test]
    async fn legacy_pcm_and_v2_inventory_negotiate_separately() {
        let key = identity::Keypair::generate_ed25519();
        let d =
            crate::buffered_audio::request("r", &crate::netease::test_track(60_000), &key).unwrap();
        let mut req = Request {
            d,
            i: 123,
            lane: 1,
            trail: vec![key.public().to_peer_id().to_string()],
            speculative: false,
            have: vec![],
            probe: false,
            assist: false,
        };
        let old = libp2p::StreamProtocol::new("/light-ear/media/1");
        let new = libp2p::StreamProtocol::new("/light-ear/media/2");
        let mut bytes = vec![];
        Codec
            .write_request(&old, &mut bytes, req.clone())
            .await
            .unwrap();
        assert_eq!(bytes[0], 1);
        let parsed = Codec.read_request(&old, &mut &bytes[..]).await.unwrap();
        assert!(!parsed.probe && !parsed.assist && parsed.d.valid("r"));
        req.probe = true;
        req.assist = true;
        bytes.clear();
        assert!(
            Codec
                .write_request(&old, &mut bytes, req.clone())
                .await
                .is_err()
        );
        Codec
            .write_request(&new, &mut bytes, req.clone())
            .await
            .unwrap();
        assert!(Codec.read_request(&old, &mut &bytes[..]).await.is_err());
        let parsed = Codec.read_request(&new, &mut &bytes[..]).await.unwrap();
        assert!(parsed.probe && parsed.assist);
        req.d = crate::buffered_audio::compressed(&req.d, &key).unwrap();
        req.probe = false;
        req.assist = false;
        bytes.clear();
        assert!(Codec.write_request(&old, &mut bytes, req).await.is_err());
    }
}
type Channel = rr::ResponseChannel<Option<Piece>>;
enum Waiter {
    Local(oneshot::Sender<Option<Piece>>, Instant, std::sync::Weak<()>),
    Remote(PeerId, Inbound, Channel, usize),
}
struct Flight {
    retry_avoiding: Option<ConnectionId>,
    hedged: bool,
    winner: Option<(PeerId, ConnectionId)>,
    scope: Arc<std::sync::atomic::AtomicBool>,
    req: Request,
    wait: Vec<Waiter>,
    tried: HashSet<PeerId>,
    started: Instant,
    generation: u64,
}
impl Drop for Flight {
    fn drop(&mut self) {
        self.scope.store(false, Ordering::Release)
    }
}
struct Upload {
    room: String,
    root: local_audio::Hash,
    peer: PeerId,
    id: Inbound,
    channel: Channel,
    lane: usize,
    p: Arc<Piece>,
    speculative: bool,
}
struct DiskResult(PieceKey, u64, Option<Piece>);
type DiskJob = Box<dyn FnOnce(&mut local_audio::Store) + Send>;
/// A single ordered worker owns files and cache accounting. Slow removable storage and
/// unlinking an entire room cannot block the swarm or race a later import of the same file.
struct Disk(std::sync::mpsc::Sender<DiskJob>);
impl Default for Disk {
    fn default() -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<DiskJob>();
        std::thread::spawn(move || {
            let mut store = local_audio::Store::default();
            for job in rx {
                job(&mut store)
            }
        });
        Self(tx)
    }
}
impl Disk {
    fn submit(&self, job: impl FnOnce(&mut local_audio::Store) + Send + 'static) {
        let _ = self.0.send(Box::new(job));
    }
}
#[derive(Default)]
struct LinkStats {
    rx: u64,
    tx: u64,
    relay: u64,
    latency_ms: u64,
    outstanding_bytes: u64,
}
struct PendingRequest {
    key: PieceKey,
    generation: u64,
    peer: PeerId,
    lane: usize,
    started: Instant,
    bytes: u64,
}
#[derive(Default)]
struct TransitReferences {
    queue_version: (u64, i64),
    queue: HashSet<local_audio::Hash>,
    playback_version: (u64, i64),
    playing: Vec<local_audio::Hash>,
    prune_after: Option<Instant>,
}
pub(in crate::backend) struct Media {
    #[cfg(test)]
    pub(in crate::backend) no_tree: bool,
    access: assist::Access,
    disk: Disk,
    disk_slots: Arc<tokio::sync::Semaphore>,
    transit_refs: HashMap<String, TransitReferences>,
    pub(in crate::backend) client: Client,
    pub(in crate::backend) needs: mpsc::Receiver<Need>,
    disk_tx: mpsc::Sender<DiskResult>,
    disk_rx: mpsc::Receiver<DiskResult>,
    flights: HashMap<PieceKey, Flight>,
    outbound: HashMap<(ConnectionId, rr::OutboundRequestId), PendingRequest>,
    uploads: VecDeque<Upload>,
    sent: HashMap<Inbound, (usize, usize, Instant)>,
    links: BTreeMap<String, LinkStats>,
    copies: HashMap<(PeerId, PieceKey), Instant>,
    pub(in crate::backend) limit: usize,
    credit: f64,
    tick: Instant,
    report: Instant,
    generation: u64,
    retries: u64,
    lane_bytes: [u64; 2],
    assigned: [u64; 2],
    samples: VecDeque<(Instant, u64)>,
    pub(in crate::backend) refs: HashSet<local_audio::Hash>,
    pub(super) p95: Option<u64>,
    pub(super) upload_utilization: u8,
    pub(super) delivery: crate::delivery::Controller,
    throttled: Option<Instant>,
    recent_voice: Option<Instant>,
    last_tx: u64,
    logged_audio: [u64; 2],
    missing: std::collections::BTreeMap<u64, std::sync::Weak<()>>,
    waiting: Option<Instant>,
    foreground: Option<(String, local_audio::Hash)>,
    report_changed: bool,
    have_updates: HashMap<(PeerId, String, local_audio::Hash), Request>,
    next_have: Instant,
    notices: VecDeque<Event>,
}
impl Default for Media {
    fn default() -> Self {
        let (tx, needs) = mpsc::channel(64);
        let (disk_tx, disk_rx) = mpsc::channel(128);
        Self {
            #[cfg(test)]
            no_tree: false,
            access: Default::default(),
            disk: Default::default(),
            disk_slots: Arc::new(tokio::sync::Semaphore::new(128)),
            transit_refs: Default::default(),
            client: Client {
                policy: Default::default(),
                tx,
                wake: Default::default(),
            },
            needs,
            disk_tx,
            disk_rx,
            flights: Default::default(),
            outbound: Default::default(),
            uploads: Default::default(),
            sent: Default::default(),
            links: Default::default(),
            copies: Default::default(),
            limit: 1024 * 1024,
            credit: PIECE as f64,
            tick: Instant::now(),
            report: Instant::now(),
            generation: 0,
            retries: 0,
            lane_bytes: [0; 2],
            assigned: [0; 2],
            samples: Default::default(),
            refs: Default::default(),
            p95: None,
            upload_utilization: 0,
            delivery: Default::default(),
            throttled: None,
            recent_voice: None,
            last_tx: 0,
            logged_audio: [0; 2],
            missing: Default::default(),
            waiting: None,
            foreground: None,
            report_changed: false,
            have_updates: Default::default(),
            next_have: Instant::now(),
            notices: Default::default(),
        }
    }
}

impl Media {
    fn refill(&mut self, now: Instant) {
        self.credit = (self.credit + (now - self.tick).as_secs_f64() * self.limit as f64)
            .min(PIECE.max(self.limit / 4) as f64);
        self.tick = now;
    }

    pub(super) fn voice_rate(&self, recovering: bool) -> usize {
        // A waiting foreground piece must eventually accumulate its full cost
        // even when a device's entire uplink is smaller than one voice stream.
        if self.uploads.iter().all(|u| u.speculative) {
            self.limit
        } else if recovering || self.delivery.assist {
            self.limit / 4
        } else {
            self.limit * 3 / 4
        }
    }

    pub(super) fn voice_budget(&mut self, bytes: usize, now: Instant) -> bool {
        self.refill(now);
        self.credit >= bytes as f64
    }

    pub(super) fn charge_voice(&mut self, bytes: usize) {
        self.credit -= bytes as f64;
        self.recent_voice = Some(self.tick);
    }

    pub(in crate::backend) fn register_source(
        &mut self,
        d: Descriptor,
        source: local_audio::Source,
    ) {
        self.refs.insert(d.info.root);
        self.disk.submit(move |store| store.source(&d, source));
    }
    pub(in crate::backend) fn retain_room(
        &mut self,
        room: &str,
        roots: &HashSet<local_audio::Hash>,
    ) {
        self.flights
            .retain(|k, _| k.0 != room || roots.contains(&k.1));
        self.uploads
            .retain(|u| u.room != room || roots.contains(&u.root));
        let name = room.to_owned();
        let retained = roots.clone();
        self.disk.submit(move |s| s.retain(&name, &retained));
        self.have_updates
            .retain(|(_, r, h), _| r != room || roots.contains(h));
        if self
            .foreground
            .as_ref()
            .is_some_and(|(r, h)| r == room && !roots.contains(h))
        {
            self.foreground = None;
            self.report_changed = true;
            self.missing.clear();
            self.waiting = None;
            self.delivery = Default::default();
            *self.client.policy.lock().unwrap() = Default::default();
        }
    }
    pub(in crate::backend) fn busy(&self) -> bool {
        !self.flights.is_empty() || !self.uploads.is_empty()
    }
    fn wanted(&self, key: &PieceKey, generation: u64) -> bool {
        self.flights.get(key).is_some_and(|f| {
            f.generation == generation
                && f.winner.is_none()
                && f.wait.iter().any(|w| match w {
                    Waiter::Local(tx, ..) => !tx.is_closed(),
                    Waiter::Remote(_, _, ch, _) => ch.is_open(),
                })
        })
    }
    pub(super) fn supplier_limited(&self, id: ConnectionId) -> bool {
        self.access.limited(id)
    }
    pub(super) fn pressure(&self, id: ConnectionId) -> u64 {
        self.outbound
            .iter()
            .filter(|((c, _), r)| *c == id && self.wanted(&r.key, r.generation))
            .map(|(_, r)| r.bytes)
            .sum()
    }
    pub(super) fn outstanding(&self, id: ConnectionId) -> (usize, Option<Instant>, bool) {
        let mut count = 0;
        let mut receiving = false;
        let oldest = self
            .outbound
            .iter()
            .filter_map(|(&(c, _), req)| {
                (c == id && self.wanted(&req.key, req.generation)).then_some(req.started)
            })
            .inspect(|_| receiving = true)
            .chain(
                self.sent
                    .iter()
                    .filter_map(|(&(c, _), &(_, _, start))| (c == id).then_some(start)),
            )
            .inspect(|_| count += 1)
            .min();
        (count, oldest, receiving)
    }
    /// Helpers retain only byte-cache references. They never install remote queue or player state.
    pub(super) fn observe_transit_audio(&mut self, room: &str, wire: &WireMessage, now: Instant) {
        let view = self.transit_refs.entry(room.into()).or_default();
        match wire {
            WireMessage::QueueState { state, .. } | WireMessage::QueueResponse { state, .. }
                if (state.version, state.updated_at_micros) > view.queue_version =>
            {
                view.queue_version = (state.version, state.updated_at_micros);
                view.queue = state
                    .items
                    .iter()
                    .flat_map(|q| crate::buffered_audio::references(room, &q.track))
                    .collect();
            }
            WireMessage::PlaybackState { state, .. }
            | WireMessage::PlaybackPrepare { state, .. }
                if (state.state_version, state.issued_at_micros) > view.playback_version =>
            {
                view.playback_version = (state.state_version, state.issued_at_micros);
                view.playing = state
                    .track
                    .as_ref()
                    .into_iter()
                    .flat_map(|t| crate::buffered_audio::references(room, t))
                    .collect();
            }
            _ => return,
        }
        // Queue removal and playback commit arrive separately. A helper can
        // see neither reference for a moment even while forwarding the track.
        // Allow one request interval for the two snapshots to converge.
        view.prune_after = Some(now + exchange::REQUEST_TIMEOUT);
    }

    fn maintain_transit_cache(
        &mut self,
        now: Instant,
        joined: Option<String>,
        leases: HashSet<String>,
    ) {
        self.transit_refs
            .retain(|room, _| leases.contains(room) && Some(room) != joined.as_ref());
        for (room, view) in &mut self.transit_refs {
            if view.prune_after.is_none_or(|deadline| now < deadline) {
                continue;
            }
            view.prune_after = None;
            let mut roots = view.queue.clone();
            roots.extend(view.playing.iter().copied());
            // Foreign snapshots are cache hints. Only the live downstream
            // request and route admission govern work already in progress.
            roots.extend(self.flights.keys().filter(|k| &k.0 == room).map(|k| k.1));
            roots.extend(
                self.uploads
                    .iter()
                    .filter(|u| &u.room == room)
                    .map(|u| u.root),
            );
            let room = room.clone();
            self.disk.submit(move |s| s.retain(&room, &roots));
        }
        self.disk
            .submit(move |s| s.expire_transit(joined.as_ref(), &leases));
    }
}

impl Network {
    pub(in crate::backend) fn signer(&self) -> identity::Keypair {
        self.key.clone()
    }
    pub(super) fn media_admits(&self, room: &str, lane: usize, p: &PeerId) -> bool {
        #[cfg(test)]
        if self.media.no_tree {
            return false;
        }
        if lane > 1
            || !self
                .directory
                .records
                .get(&self.local_peer_id().to_string())
                .is_some_and(|s| {
                    s.record.issued + 90 > clock()
                        && (s.record.room.as_deref() == Some(room)
                            || s.record.leases[lane].iter().any(|r| r == room))
                })
            || !self.plan.rooms[lane].contains(room)
            || !self.plan.neighbors[lane].contains(&p.to_string())
            || !self.inner.is_connected(p)
        {
            return false;
        }
        self.directory.records.get(&p.to_string()).is_some_and(|s| {
            s.record.issued + 90 > clock()
                && (s.record.room.as_deref() == Some(room)
                    || s.record.leases[lane].iter().any(|r| r == room))
                && s.record.links.iter().any(|l| {
                    l.peer == self.local_peer_id().to_string() && l.lanes & (1 << lane) != 0
                })
        })
    }
    fn buffered_member(&self, peer: &str, room: &str) -> bool {
        self.directory.records.get(peer).is_some_and(|entry| {
            entry.record.room.as_deref() == Some(room) && entry.record.issued + 90 > clock()
        })
    }
    fn media_authorized(&self, d: &Descriptor) -> bool {
        if d.buffered() && !self.buffered_member(&d.info.owner, &d.info.room) {
            return false;
        }
        if self.room.as_ref() == Some(&d.info.room) {
            self.media.refs.contains(&d.info.root)
        } else {
            self.plan
                .rooms
                .iter()
                .any(|rooms| rooms.contains(&d.info.room))
        }
    }
    pub(in crate::backend) fn media_need(&mut self, n: Need) {
        if n.reply.is_closed() {
            return;
        }
        if self.room.as_ref() != Some(&n.descriptor.info.room)
            || n.index >= n.descriptor.count()
            || !self.media_authorized(&n.descriptor)
        {
            let _ = n.reply.send(None);
            return;
        }
        if !n.speculative {
            let root = (n.descriptor.info.room.clone(), n.descriptor.info.root);
            if self.media.foreground.as_ref() != Some(&root) {
                self.media.foreground = Some(root);
                self.media.missing.clear();
                self.media.waiting = None;
                self.media.delivery = Default::default();
            }
        }
        if !n.speculative {
            self.media.delivery.begin(&n.descriptor);
        }
        let lane = if self.media.assigned[0] == self.media.assigned[1] {
            (n.index % 2) as usize
        } else {
            usize::from(self.media.assigned[1] < self.media.assigned[0])
        };
        let req = Request {
            d: n.descriptor,
            i: n.index,
            lane,
            trail: vec![],
            speculative: n.speculative,
            have: vec![],
            probe: false,
            assist: false,
        };
        if n.retry {
            self.media.retries += 1
        }
        self.media_begin(req, Waiter::Local(n.reply, n.started, n.demand), None);
    }
    fn media_begin(&mut self, req: Request, w: Waiter, source: Option<player::BufferedSource>) {
        let key = req.d.key(req.i);
        if let Some(f) = self.media.flights.get_mut(&key) {
            if f.req.d.info.length != req.d.info.length {
                return;
            }
            if let Waiter::Remote(peer, _, _, _) = &w
                && f.tried.contains(peer)
            {
                return;
            }
            if !req.speculative {
                f.req.speculative = false
            }
            if f.wait.len() < 64 {
                f.wait.push(w)
            }
            return;
        }
        if self.media.flights.len() >= 96 {
            return;
        }
        self.media.generation += 1;
        let gen_id = self.media.generation;
        let Ok(slot) = self.media.disk_slots.clone().try_acquire_owned() else {
            return;
        };
        let tx = self.media.disk_tx.clone();
        let d = req.d.clone();
        let index = req.i;
        let member_key = (d.buffered()
            && self.room.as_ref() == Some(&d.info.room)
            && matches!(w, Waiter::Remote(..)))
        .then(|| self.signer());
        let pin = matches!(w, Waiter::Local(..)) && !req.speculative;
        self.media.flights.insert(
            key.clone(),
            Flight {
                retry_avoiding: None,
                hedged: false,
                winner: None,
                scope: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                req,
                wait: vec![w],
                tried: Default::default(),
                started: Instant::now(),
                generation: gen_id,
            },
        );
        self.media.disk.submit(move |s| {
            let _slot = slot;
            if pin {
                s.pin(&d, index)
            }
            let p = match (s.read(&d, index), member_key) {
                // Members can vouch for a verified cached slice after its donor leaves.
                (Some(piece), Some(key)) => {
                    crate::buffered_audio::sign(&d, index, piece.bytes, &key)
                }
                (None, Some(key)) => source.and_then(|window| {
                    let piece = window.read(&d, index, &key)?;
                    if crate::buffered_audio::is_opus(&d.info.format) {
                        let _ = s.put(&d, index, &piece);
                    }
                    Some(piece)
                }),
                (cached, None) => cached,
            };
            let _ = tx.blocking_send(DiskResult(key, gen_id, p));
        });
    }
    fn retry_other_socket(&mut self, key: &PieceKey, p: PeerId, id: ConnectionId) {
        if self
            .routes
            .get(&p)
            .is_some_and(|r| r.keys().any(|other| *other != id))
            && let Some(f) = self.media.flights.get_mut(key)
            && f.retry_avoiding.is_none()
        {
            f.retry_avoiding = Some(id);
            f.tried.remove(&p);
        }
    }

    fn media_route(&mut self, key: &PieceKey, hedge: bool) {
        let Some(f) = self.media.flights.get(key) else {
            return;
        };
        if f.winner.is_some() {
            return;
        }
        let pending = self
            .media
            .outbound
            .values()
            .any(|r| r.key == *key && r.generation == f.generation);
        // Only the one explicit hedge may overlap an existing request.
        // A failed hedge cannot recursively create another duplicate.
        if pending && !hedge {
            return;
        }
        if !self.media_authorized(&f.req.d) || f.req.trail.len() >= directory::MAX_PEERS {
            self.media_finish(key, None);
            return;
        }
        let local = *self.local_peer_id();
        let mut choices = Vec::new();
        for lane in 0..2 {
            // Distances from the owner along each tree, excluding the requesting branch.
            let mut dist = HashMap::new();
            // A buffered request is signed by the listener. Its signer gives no
            // information about which branch already has the audio.
            let mut todo = VecDeque::new();
            if !f.req.d.buffered() {
                todo.push_back((f.req.d.info.owner.clone(), 0usize));
            }
            let mut neighbors: HashMap<&str, Vec<&str>> = HashMap::new();
            for (a, b) in &self.plan.trees[lane] {
                neighbors.entry(a).or_default().push(b);
                neighbors.entry(b).or_default().push(a)
            }
            while let Some((v, n)) = todo.pop_front() {
                if dist.contains_key(&v) || v == local.to_string() {
                    continue;
                }
                for next in neighbors.get(v.as_str()).into_iter().flatten() {
                    todo.push_back((next.to_string(), n + 1))
                }
                dist.insert(v, n);
            }
            for id in &self.plan.neighbors[lane] {
                let Ok(p) = id.parse::<PeerId>() else {
                    continue;
                };
                if f.tried.contains(&p)
                    || f.req.trail.contains(id)
                    || !self.media_admits(&key.0, lane, &p)
                {
                    continue;
                }
                let hint = self.media.access.hint(p, key);
                let near = hint == Some(true)
                    || self
                        .media
                        .copies
                        .get(&(p, key.clone()))
                        .is_some_and(|t| t.elapsed() < Duration::from_secs(60));
                let recent_supplier = f.req.d.buffered()
                    && (1..=4).any(|back| {
                        key.2
                            .checked_sub(back * crate::buffered_audio::SLICE_MS)
                            .and_then(|at| self.media.copies.get(&(p, f.req.d.key(at))))
                            .is_some_and(|t| t.elapsed() < Duration::from_secs(15))
                    });
                let cost = self.media.links.get(id).map_or(0, |s| {
                    s.latency_ms / 150 + s.outstanding_bytes.div_ceil(PIECE as u64)
                });
                let utilization = self
                    .directory
                    .records
                    .get(id)
                    .map_or(0, |s| s.record.upload_utilization as u64 / 40);
                let eta = self
                    .routes
                    .get(&p)
                    .and_then(|r| {
                        r.keys()
                            .map(|id| {
                                self.balance.estimate(
                                    *id,
                                    self.media.pressure(*id),
                                    f.req.d.piece_len(key.2).unwrap_or(PIECE as u64),
                                )
                            })
                            .min()
                    })
                    .unwrap_or(5000);
                // A cached neighbor and an owner-facing branch can both supply the piece.
                // Outstanding work and confirmed transfer time can outweigh locality.
                let exploration = key.2 % 32 == 0 && lane == f.req.lane;
                let delay = if exploration { 0 } else { cost };
                choices.push((
                    !near && !dist.contains_key(id),
                    eta.saturating_sub(350) / 150
                        + if hint == Some(false) && f.req.d.buffered() {
                            4
                        } else {
                            0
                        },
                    delay
                        + utilization
                        + 2 * u64::from(lane != f.req.lane)
                        + u64::from(!near && !recent_supplier),
                    dist.get(id).copied().unwrap_or(512),
                    lane,
                    p,
                ));
            }
        }
        if f.req.trail.is_empty() && !f.req.speculative {
            for (&id, &peer) in &self.media.access.assisting {
                if !f.tried.contains(&peer)
                    && self.assist_allowed(peer, &f.req.d)
                    && self.media.access.can_serve(id, key)
                {
                    let cost = self.balance.estimate(
                        id,
                        self.media.pressure(id),
                        f.req.d.piece_len(key.2).unwrap_or(48000),
                    );
                    choices.push((false, cost / 150, 0, 0, 2, peer));
                }
            }
        }
        let Some((_, _, _, _, lane, p)) = choices.into_iter().min() else {
            if !pending {
                self.media_finish(key, None);
            }
            return;
        };
        let selected = if lane == 2 {
            self.media.access.assisting.iter().find_map(|(&id, &peer)| {
                (peer == p && self.media.access.can_serve(id, key)).then_some(id)
            })
        } else {
            self.media_connection(p, f.retry_avoiding, f.req.d.piece_len(key.2))
        };
        let Some(connection) = selected else {
            if !pending {
                self.media_finish(key, None);
            }
            return;
        };
        let f = self.media.flights.get_mut(key).unwrap();
        let mut req = f.req.clone();
        req.lane = lane % 2;
        req.assist = lane == 2;
        req.trail.push(local.to_string());
        if !f.tried.is_empty() {
            self.media.retries += 1
        }
        let bytes = f.req.d.piece_len(key.2).expect("admitted piece index");
        if f.req.trail.is_empty() && f.tried.is_empty() {
            self.media.assigned[lane % 2] += bytes;
        }
        f.tried.insert(p);
        let Some(id) = self
            .inner
            .behaviour_mut()
            .media
            .send_request(p, connection, req)
        else {
            if !pending {
                self.media_finish(key, None);
            }
            return;
        };
        self.media.outbound.insert(
            id,
            PendingRequest {
                key: key.clone(),
                generation: f.generation,
                peer: p,
                lane,
                started: Instant::now(),
                bytes,
            },
        );
        self.media
            .links
            .entry(p.to_string())
            .or_default()
            .outstanding_bytes += bytes;
    }
    fn media_finish(&mut self, key: &PieceKey, p: Option<Piece>) {
        let Some(mut f) = self.media.flights.remove(key) else {
            return;
        };
        let p = p.map(Arc::new);
        if let Some(piece) = p.as_ref()
            && !f.req.speculative
            && !f.tried.is_empty()
            && f.wait
                .iter()
                .any(|w| matches!(w, Waiter::Local(tx, ..) if !tx.is_closed()))
        {
            let now = Instant::now();
            if let Some((peer, id)) = f.winner
                && self
                    .media
                    .foreground
                    .as_ref()
                    .is_some_and(|r| r.0 == key.0 && r.1 == key.1)
            {
                self.media.delivery.record(
                    now,
                    peer,
                    id,
                    key.2,
                    piece.bytes.len() as u64,
                    (now - f.started).as_millis() as u64,
                );
            }
        }
        for w in std::mem::take(&mut f.wait) {
            match w {
                Waiter::Local(tx, requested, demand) => {
                    if tx.is_closed() {
                        continue;
                    }
                    if self
                        .media
                        .foreground
                        .as_ref()
                        .is_none_or(|r| r.0 != key.0 || r.1 != key.1)
                    {
                        let _ = tx.send(p.as_deref().cloned());
                        continue;
                    }
                    if p.is_some() && !f.req.speculative {
                        self.media.missing.remove(&key.2);
                        if self.media.missing.is_empty() && self.media.waiting.take().is_some() {
                            self.media.notices.push_back(
                                Event::info(
                                    "media.source_recovered",
                                    "A peer supplied requested audio again.",
                                )
                                .reference("source", format!("{:x?}", f.req.d.info.root))
                                .label("track", &f.req.d.info.title)
                                .recovers("media.source_missing"),
                            );
                        }
                        self.media
                            .samples
                            .push_back((Instant::now(), requested.elapsed().as_millis() as u64));
                    } else if p.is_none() && !f.req.speculative {
                        if self.media.missing.len() < 64 {
                            self.media.missing.insert(key.2, demand);
                        }
                        if (!f.req.d.buffered() || self.media.delivery.ahead < 12_000)
                            && self
                                .media
                                .waiting
                                .is_none_or(|t| t.elapsed() > Duration::from_secs(8))
                        {
                            self.media.waiting = Some(Instant::now());
                            self.media
                            .notices
                            .push_back(Event::warn(
                                    "media.source_missing",
                                    "Waiting for an audio source. No reachable peer supplied the requested piece.")
                                    .reference("source",format!("{:x?}",f.req.d.info.root))
                                    .label("track",&f.req.d.info.title)
                                    .field("piece",f.req.i)
                                    .field("ahead_ms",self.media.delivery.ahead)
                                    .field("peers_tried",f.tried.len())
                                    .field("waiting_ms",requested.elapsed().as_millis() as u64)
                                    .field("availability",self.media.access.availability(key)));
                        }
                    }
                    let _ = tx.send(p.as_deref().cloned());
                }
                Waiter::Remote(peer, id, channel, lane) => {
                    if let Some(piece) = p.as_ref().filter(|_| self.media.uploads.len() < 128) {
                        self.media.uploads.push_back(Upload {
                            room: key.0.clone(),
                            root: key.1,
                            peer,
                            id,
                            channel,
                            lane,
                            p: piece.clone(),
                            speculative: f.req.speculative,
                        });
                    } else {
                        let _ = self
                            .inner
                            .behaviour_mut()
                            .media
                            .send_response(id.0, channel, None);
                    }
                }
            }
        }
    }
    pub(in crate::backend) fn media_event(
        &mut self,
        e: rr::Event<Request, Option<Piece>>,
        player: Option<&player::AudioPlayer>,
    ) {
        match e {
            rr::Event::Message {
                peer,
                connection_id,
                message:
                    rr::Message::Request {
                        request: r,
                        channel,
                        request_id,
                    },
                ..
            } => {
                // A listener may be striping across direct and relayed sockets.
                let allowed = if r.assist {
                    r.trail.len() == 1
                        && r.have.is_empty()
                        && !r.speculative
                        && self.assist_allowed(peer, &r.d)
                        && (r.probe || self.media.access.granted(connection_id, r.d.info.root))
                } else {
                    self.media_admits(&r.d.info.room, r.lane, &peer)
                };
                if !allowed
                    || !self.media_authorized(&r.d)
                    || r.i >= r.d.count()
                    || r.trail.len() > directory::MAX_PEERS
                    || r.trail.last() != Some(&peer.to_string())
                    || r.trail.contains(&self.local_peer_id().to_string())
                    || !r.d.valid(&r.d.info.room)
                    || r.have.len() > 32
                {
                    let _ = self.inner.behaviour_mut().media.send_response(
                        connection_id,
                        channel,
                        None,
                    );
                    return;
                }
                if r.probe {
                    self.answer_probe(peer, (connection_id, request_id), channel, r, player);
                    return;
                }
                if !r.have.is_empty() {
                    if self.media.copies.len() < 8192 {
                        for i in r.have {
                            if i < r.d.count() {
                                self.media.copies.insert((peer, r.d.key(i)), Instant::now());
                            }
                        }
                    }
                    let _ = self.inner.behaviour_mut().media.send_response(
                        connection_id,
                        channel,
                        None,
                    );
                    return;
                }
                let lane = if r.assist { 2 } else { r.lane };
                let source = (self.room.as_ref() == Some(&r.d.info.room))
                    .then(|| player.and_then(|p| p.buffered_source(&r.d)))
                    .flatten();
                self.balance.requested(connection_id, Instant::now());
                self.media_begin(
                    r,
                    Waiter::Remote(peer, (connection_id, request_id), channel, lane),
                    source,
                )
            }
            rr::Event::Message {
                peer,
                connection_id,
                message:
                    rr::Message::Response {
                        request_id,
                        response,
                    },
                ..
            } => {
                if self.probe_response(peer, (connection_id, request_id), response.as_ref()) {
                    return;
                }
                let Some(PendingRequest {
                    key,
                    generation: g,
                    lane,
                    started: start,
                    bytes,
                    ..
                }) = self.media.outbound.remove(&(connection_id, request_id))
                else {
                    return;
                };
                let s = self.media.links.entry(peer.to_string()).or_default();
                s.outstanding_bytes = s.outstanding_bytes.saturating_sub(bytes);
                let direct = self
                    .routes
                    .get(&peer)
                    .and_then(|r| r.get(&connection_id))
                    .is_some_and(|v| v.0);
                if let Some(p) = &response {
                    s.rx += p.bytes.len() as u64;
                    if !direct {
                        s.relay += p.bytes.len() as u64;
                    }
                    self.count_audio(peer, connection_id, p.bytes.len(), 0);
                }
                if !self.media.wanted(&key, g) {
                    if let Some(p) = response
                        && self
                            .media
                            .foreground
                            .as_ref()
                            .is_some_and(|r| r.0 == key.0 && r.1 == key.1)
                    {
                        self.media.delivery.duplicates += p.bytes.len() as u64;
                    }
                    return;
                }
                let f = &self.media.flights[&key];
                if !self.media_authorized(&f.req.d) {
                    self.media_finish(&key, None);
                    return;
                }
                if !(if lane == 2 {
                    self.assist_allowed(peer, &f.req.d)
                        && self.media.access.assisting.get(&connection_id) == Some(&peer)
                } else {
                    self.media_admits(&key.0, lane, &peer)
                }) {
                    self.media_route(&key, false);
                    return;
                }
                if let Some(p) = response.filter(|p| {
                    (!f.req.d.buffered()
                        || crate::buffered_audio::signer(p).is_some_and(|key| {
                            self.buffered_member(&key.to_peer_id().to_string(), &f.req.d.info.room)
                        }))
                        && p.valid(&f.req.d, key.2)
                }) {
                    let link = self.media.links.entry(peer.to_string()).or_default();
                    link.latency_ms =
                        (3 * link.latency_ms + start.elapsed().as_millis() as u64) / 4;
                    self.balance
                        .media(connection_id, start, p.bytes.len(), Instant::now());
                    if f.req.d.buffered() && self.media.copies.len() < 8192 {
                        self.media
                            .copies
                            .insert((peer, key.clone()), Instant::now());
                    }
                    let d = f.req.d.clone();
                    let scope = f.scope.clone();
                    self.media.flights.get_mut(&key).unwrap().winner = Some((peer, connection_id));
                    let tx = self.media.disk_tx.clone();
                    let Ok(slot) = self.media.disk_slots.clone().try_acquire_owned() else {
                        self.media_finish(&key, None);
                        return;
                    };
                    self.media.disk.submit(move |s| {
                        let _slot = slot;
                        let stored = scope.load(Ordering::Acquire) && s.put(&d, key.2, &p).is_ok();
                        let _ = tx.blocking_send(DiskResult(key, g, stored.then_some(p)));
                    });
                } else {
                    self.retry_other_socket(&key, peer, connection_id);
                    self.media_route(&key, false)
                }
            }
            rr::Event::OutboundFailure {
                request_id,
                connection_id,
                error,
                ..
            } => {
                if self.media.access.failed((connection_id, request_id)) {
                    return;
                }
                if let Some(PendingRequest {
                    key,
                    generation: g,
                    peer: p,
                    bytes,
                    ..
                }) = self.media.outbound.remove(&(connection_id, request_id))
                {
                    if !self.media.wanted(&key, g) {
                        let link = self.media.links.entry(p.to_string()).or_default();
                        link.outstanding_bytes = link.outstanding_bytes.saturating_sub(bytes);
                        return;
                    }
                    // A handoff closes streams on the retired circuit. Retry
                    // them on the surviving socket without penalizing the peer.
                    let handoff = matches!(error, rr::OutboundFailure::ConnectionClosed)
                        && self
                            .routes
                            .get(&p)
                            .is_some_and(|r| r.keys().any(|id| *id != connection_id));
                    if !handoff
                        && matches!(
                            error,
                            rr::OutboundFailure::Timeout | rr::OutboundFailure::ConnectionClosed
                        )
                    {
                        self.balance.failed(connection_id);
                        self.congestion(p)
                    }
                    let s = self.media.links.entry(p.to_string()).or_default();
                    s.outstanding_bytes = s.outstanding_bytes.saturating_sub(bytes);
                    if !handoff {
                        s.latency_ms = s.latency_ms.max(500);
                    }
                    if self
                        .media
                        .flights
                        .get(&key)
                        .is_some_and(|f| f.generation == g)
                    {
                        self.retry_other_socket(&key, p, connection_id);
                        self.media_route(&key, false)
                    }
                }
            }
            rr::Event::ResponseSent {
                peer,
                connection_id,
                request_id,
                ..
            } => {
                if let Some((bytes, lane, started)) =
                    self.media.sent.remove(&(connection_id, request_id))
                {
                    if bytes > 0 {
                        self.balance.sent(connection_id, started, Instant::now());
                        self.count_audio(peer, connection_id, 0, bytes);
                    }
                    if lane < 2 {
                        self.media.lane_bytes[lane] += bytes as u64;
                    }
                    let s = self.media.links.entry(peer.to_string()).or_default();
                    s.tx += bytes as u64;
                    if !self
                        .routes
                        .get(&peer)
                        .and_then(|r| r.get(&connection_id))
                        .is_some_and(|r| r.0)
                    {
                        s.relay += bytes as u64
                    }
                }
            }
            rr::Event::InboundFailure {
                connection_id,
                request_id,
                ..
            } => {
                if self
                    .media
                    .sent
                    .remove(&(connection_id, request_id))
                    .is_some()
                {
                    self.balance.failed(connection_id);
                }
            }
        }
    }
    pub(in crate::backend) fn update_delivery(&mut self, player: Option<&player::AudioPlayer>) {
        let now = Instant::now();
        let extra = self.media.client.policy.lock().unwrap().extra_ms;
        if let Some((session, ahead, playing)) = player.and_then(|p| p.delivery_window(extra)) {
            let d = &mut self.media.delivery;
            if d.session.as_ref().is_some_and(|s| s != &session) {
                self.media.missing.clear();
                self.media.waiting = None;
                *d = Default::default();
            }
            d.session = Some(session);
            d.coverage(now, ahead, playing);
        } else if self.media.delivery.session.is_some() {
            self.media.delivery = Default::default();
            self.media.missing.clear();
            self.media.waiting = None;
            *self.media.client.policy.lock().unwrap() = Default::default();
            self.media.report_changed = true;
        }
        self.media
            .missing
            .retain(|_, demand| demand.strong_count() > 0);
        if self.media.missing.is_empty() {
            self.media.waiting = None;
        }
        let mut pending =
            !self.media.missing.is_empty() && self.media.delivery.descriptor.is_some();
        let mut oldest = None;
        for (key, f) in &self.media.flights {
            if !f.req.speculative
                && f.wait
                    .iter()
                    .any(|w| matches!(w,Waiter::Local(tx,..) if !tx.is_closed()))
            {
                pending = true;
                self.media.delivery.begin(&f.req.d);
                if f.winner.is_none()
                    && !f.hedged
                    && !f.tried.is_empty()
                    && now - f.started > Duration::from_secs(2)
                    && oldest.as_ref().is_none_or(|k: &PieceKey| k.2 > key.2)
                {
                    oldest = Some(key.clone());
                }
            }
        }
        let mut rtt = 0;
        let mut outstanding = 0;
        for ((id, _), r) in &self.media.outbound {
            if self.media.wanted(&r.key, r.generation)
                && self.media.flights[&r.key]
                    .wait
                    .iter()
                    .any(|w| matches!(w,Waiter::Local(tx,..) if !tx.is_closed()))
            {
                rtt = rtt.max(self.balance.latency(*id).unwrap_or(0));
                outstanding += r.bytes;
            }
        }
        self.media.delivery.update(now, pending, rtt, outstanding);
        let first = self
            .media
            .missing
            .keys()
            .next()
            .copied()
            .into_iter()
            .chain(
                self.media
                    .flights
                    .iter()
                    .filter(|(_, f)| {
                        !f.req.speculative
                            && f.wait
                                .iter()
                                .any(|w| matches!(w,Waiter::Local(tx,..) if !tx.is_closed()))
                    })
                    .map(|(k, _)| k.2),
            )
            .min();
        self.maintain_assistance(now, first);
        let limited = self
            .media
            .throttled
            .is_some_and(|t| now - t < Duration::from_secs(2));
        let d = &mut self.media.delivery;
        let mut policy = d.policy();
        if d.assist && d.descriptor.as_ref().is_some_and(|desc| desc.buffered()) {
            policy.later_window =
                first.and_then(|at| self.media.access.later_window(policy.root, at));
        }
        if d.needs_opus(now)
            && first.is_some_and(|i| self.media.access.supports_opus(policy.root, i))
            && let Some(desc) = d.descriptor.as_ref()
        {
            policy.opus = crate::buffered_audio::compressed(desc, &self.key);
        }
        let concurrency = policy.concurrency;
        *self.media.client.policy.lock().unwrap() = policy;
        let totals = self.traffic.totals;
        let audio = [totals[2], totals[3]];
        if (pending || limited || self.media.logged_audio != audio)
            && d.last_report
                .is_none_or(|t| now - t >= Duration::from_secs(10))
        {
            self.media.logged_audio = audio;
            d.last_report = Some(now);
            let mut event = Event::detail(
                "media.delivery",
                "Measured audio delivery and buffer coverage.",
            )
            .field("transport_rx_bytes", totals[0])
            .field("transport_tx_bytes", totals[1])
            .field("audio_rx_bytes", totals[2])
            .field("audio_tx_bytes", totals[3])
            .field("verified_bytes", d.verified)
            .field("received_bps", d.rate)
            .field("required_bps", d.demand)
            .field("ahead_ms", d.ahead)
            .field("rtt_ms", d.rtt_ms)
            .field("p95_ms", d.p95_ms)
            .field("suppliers", d.suppliers)
            .field("outstanding_bytes", outstanding)
            .field("duplicate_bytes", d.duplicates)
            .field("upload_limited", limited)
            .field("upload_limit_bps", self.media.limit)
            .field("recovering", d.assist)
            .field("pipeline", concurrency as u64)
            .field("falling", d.falling)
            .field(
                "paths",
                self.routes
                    .values()
                    .flat_map(|r| r.keys())
                    .filter(|&&id| d.rate_for(id) > 0)
                    .count(),
            );
            if let Some((session, _)) = &d.session {
                event = event.reference("session", session);
            }
            self.media.notices.push_back(event);
        }
        // A long queue on a busy path can make many requests older than
        // two seconds. Only hedge the first gap, and only once delivery stops.
        if let Some(key) = oldest
            && first == Some(key.2)
            && self.media.delivery.assist
            && self
                .media
                .delivery
                .last_progress
                .is_none_or(|at| now - at >= Duration::from_secs(2))
        {
            let f = self.media.flights.get_mut(&key).unwrap();
            f.hedged = true;
            if let Some((&(id, _), r)) = self
                .media
                .outbound
                .iter()
                .find(|(_, r)| r.key == key && r.generation == f.generation && r.lane != 2)
            {
                self.retry_other_socket(&key, r.peer, id);
            }
            self.media_route(&key, true);
        }
    }
    pub(in crate::backend) async fn media_tick(&mut self, ui: &mpsc::Sender<UiEvent>) {
        let now = Instant::now();
        self.send_probe_replies();
        self.media.flights.retain(|_, f| {
            f.wait.retain(|w| match w {
                Waiter::Local(tx, ..) => !tx.is_closed(),
                Waiter::Remote(_, _, ch, _) => ch.is_open(),
            });
            !f.wait.is_empty()
        });
        while let Ok(DiskResult(key, g, p)) = self.media.disk_rx.try_recv() {
            let Some(f) = self.media.flights.get(&key).filter(|f| f.generation == g) else {
                continue;
            };
            if !self.media_authorized(&f.req.d) {
                self.media_finish(&key, None);
                continue;
            }
            if p.is_none() {
                if f.req.assist && !f.wait.iter().any(|w| matches!(w, Waiter::Local(..))) {
                    self.media_finish(&key, None);
                    continue;
                }
                if f.winner.is_some() {
                    self.media_finish(&key, None);
                    continue;
                }
                self.media_route(&key, false);
                continue;
            }
            if !f.tried.is_empty() {
                let req = &f.req;
                let mut announcements = Vec::new();
                for lane in 0..2 {
                    for id in &self.plan.neighbors[lane] {
                        if let Ok(peer) = id.parse::<PeerId>()
                            && !f.tried.contains(&peer)
                            && self.media_admits(&key.0, lane, &peer)
                        {
                            announcements.push((
                                peer,
                                Request {
                                    d: req.d.clone(),
                                    i: req.i,
                                    have: vec![req.i],
                                    probe: false,
                                    assist: false,
                                    lane,
                                    trail: vec![self.local_peer_id().to_string()],
                                    speculative: true,
                                },
                            ));
                        }
                    }
                }
                announcements.sort_by_key(|v| v.0);
                announcements.dedup_by_key(|v| v.0);
                for (peer, request) in announcements {
                    let key = (peer, request.d.info.room.clone(), request.d.info.root);
                    if let Some(batch) = self.media.have_updates.get_mut(&key) {
                        if batch.have.len() < 32 {
                            batch.have.push(request.i);
                        }
                    } else if self.media.have_updates.len() < 256 {
                        self.media.have_updates.insert(key, request);
                    }
                }
            }
            self.media_finish(&key, p)
        }
        if now >= self.media.next_have {
            self.media.next_have = now + Duration::from_millis(250);
            for ((peer, room, _), req) in std::mem::take(&mut self.media.have_updates) {
                if self.media_admits(&room, req.lane, &peer)
                    && self.media_authorized(&req.d)
                    && let Some(id) = self.media_connection(peer, None, None)
                {
                    self.inner.behaviour_mut().media.send_request(peer, id, req);
                }
            }
        }
        self.media.refill(now);
        self.media
            .uploads
            .make_contiguous()
            .sort_by_key(|u| (u.speculative, self.room.as_deref() != Some(&u.room)));
        let count = self.media.uploads.len();
        for _ in 0..count {
            let u = self.media.uploads.pop_front().unwrap();
            let bytes = u.p.bytes.len();
            if !u.channel.is_open()
                || !(if u.lane == 2 {
                    self.media.access.granted(u.id.0, u.root)
                        && self.buffered_member(&u.peer.to_string(), &u.room)
                        && self.buffered_member(&self.local_peer_id().to_string(), &u.room)
                        && self.room.as_ref() == Some(&u.room)
                } else {
                    self.media_admits(&u.room, u.lane, &u.peer)
                })
                || (self.room.as_ref() == Some(&u.room) && !self.media.refs.contains(&u.root))
            {
                continue;
            }
            // Leave a small burst for live speech before sending lookahead.
            let reserve = if u.speculative
                && self
                    .media
                    .recent_voice
                    .is_some_and(|t| now - t < Duration::from_millis(250))
            {
                (self.media.limit / 10).min(8192)
            } else {
                0
            };
            if self.media.credit < (bytes + reserve) as f64 {
                self.media.throttled = Some(now);
                self.media.uploads.push_front(u);
                break;
            }
            if self.room.as_ref() != Some(&u.room) {
                let helpers = self
                    .plan
                    .rooms
                    .iter()
                    .flatten()
                    .filter(|r| Some(*r) != self.room.as_ref())
                    .collect::<HashSet<_>>()
                    .len()
                    .max(1);
                let rate = self.transit_rate / helpers;
                let slot = self.credits.entry(u.room.clone()).or_insert((now, 0));
                let drained = ((now - slot.0).as_secs_f64() * rate as f64) as usize;
                if drained > 0 {
                    slot.0 = now;
                    slot.1 = slot.1.saturating_sub(drained)
                }
                if rate == 0 || (slot.1 > 0 && slot.1 + bytes > (rate * 9 / 10).max(PIECE)) {
                    self.media.uploads.push_back(u);
                    continue;
                }
                slot.1 += bytes;
                self.interval_charge += bytes;
            }
            if self
                .inner
                .behaviour_mut()
                .media
                .send_response(u.id.0, u.channel, Some((*u.p).clone()))
                .is_ok()
            {
                self.media.sent.insert(u.id, (bytes, u.lane, now));
                self.media.credit -= bytes as f64;
            }
        }
        if let Some(event) = self.media.notices.pop_front() {
            send_status(ui, event).await;
        }
        if now - self.media.report >= Duration::from_secs(1) {
            let elapsed = (now - self.media.report).as_secs_f64();
            let leases = self
                .plan
                .rooms
                .iter()
                .flatten()
                .cloned()
                .collect::<HashSet<_>>();
            self.media
                .maintain_transit_cache(now, self.room.clone(), leases);
            self.media.report = now;
            self.media
                .copies
                .retain(|_, at| at.elapsed() < Duration::from_secs(60));
            self.media
                .samples
                .retain(|(t, _)| t.elapsed() < Duration::from_secs(60));
            if !self.media.links.is_empty()
                || !self.media.samples.is_empty()
                || self.media.waiting.is_some()
                || std::mem::take(&mut self.media.report_changed)
            {
                let mut samples = self.media.samples.iter().map(|v| v.1).collect::<Vec<_>>();
                samples.sort_unstable();
                let p95 = samples
                    .get((samples.len() * 95).div_ceil(100).saturating_sub(1))
                    .copied();
                self.media.p95 = p95;
                let tx = self.media.links.values().map(|s| s.tx).sum::<u64>();
                self.media.upload_utilization = ((tx.saturating_sub(self.media.last_tx)) as f64
                    * 100.
                    / elapsed
                    / self.media.limit as f64)
                    .min(100.) as u8;
                self.media.last_tx = tx;
                let worst = self
                    .directory
                    .records
                    .values()
                    .filter(|r| {
                        r.record.room == self.room
                            && r.record.owner != self.local_peer_id().to_string()
                    })
                    .filter_map(|r| r.record.media_p95_ms)
                    .chain(p95)
                    .max();
                let _ = ui.try_send(UiEvent::MediaMetrics {
                    neighbors: self
                        .media
                        .links
                        .iter()
                        .map(|(p, s)| (p.clone(), [s.tx, s.rx, s.relay]))
                        .collect(),
                    lane_bytes: self.media.lane_bytes,
                    retries: self.media.retries,
                    receiver_p95_ms: p95,
                    worst_receiver_p95_ms: worst,
                    waiting: self.media.waiting.is_some(),
                    shortfall_kib_s: self.media.delivery.shortfall,
                    received_bps: self.media.delivery.rate,
                    required_bps: self.media.delivery.demand,
                    ahead_ms: self.media.delivery.ahead,
                    suppliers: self.media.delivery.suppliers,
                    representation: self
                        .media
                        .delivery
                        .descriptor
                        .as_ref()
                        .map(|d| d.info.format.clone()),
                    upload_limited: self
                        .media
                        .throttled
                        .is_some_and(|t| now - t < Duration::from_secs(2)),
                    duplicate_bytes: self.media.delivery.duplicates,
                });
            }
        }
    }
}
