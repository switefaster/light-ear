//! Version two adds bounded inventory probes. An off-tree lease only permits
//! reads from a current member's own cache and PCM window, never forwarding.
use super::*;
type Out = (ConnectionId, rr::OutboundRequestId);
type Root = local_audio::Hash;
const LEASE: Duration = Duration::from_secs(10);
#[derive(Serialize, Deserialize, Debug, Default)]
struct Inventory {
    cached: Option<[u64; 2]>,
    decoded: Option<[u64; 2]>,
    busy: bool,
    #[serde(default)]
    upload_limited: bool,
    opus: bool,
}
impl Inventory {
    fn covers(&self, i: u64) -> bool {
        !self.busy
            && [self.cached, self.decoded]
                .into_iter()
                .flatten()
                .any(|[a, b]| a <= i && i < b)
    }
}
struct Answer(Inbound, Channel, PeerId, Descriptor, Inventory);
struct Extra {
    peer: PeerId,
    opened: Instant,
    media_only: bool,
}
pub(super) struct Access {
    queries: HashMap<Out, (PeerId, PieceKey, bool)>,
    hints: HashMap<ConnectionId, (Instant, PeerId, Root, Inventory)>,
    cooldown: HashMap<ConnectionId, Instant>,
    grants: HashMap<ConnectionId, (Root, Instant)>,
    pub(super) assisting: HashMap<ConnectionId, PeerId>,
    extra: HashMap<ConnectionId, Extra>,
    direct: HashMap<PeerId, Vec<Multiaddr>>,
    legacy: HashSet<PeerId>,
    endpoints: HashMap<ConnectionId, Multiaddr>,
    tried: HashMap<(PeerId, Multiaddr), Instant>,
    next_dial: Option<Instant>,
    tx: mpsc::Sender<Answer>,
    rx: mpsc::Receiver<Answer>,
    last_query: HashMap<ConnectionId, Instant>,
}
impl Default for Access {
    fn default() -> Self {
        let (tx, rx) = mpsc::channel(32);
        Self {
            queries: Default::default(),
            hints: Default::default(),
            cooldown: Default::default(),
            grants: Default::default(),
            assisting: Default::default(),
            extra: Default::default(),
            direct: Default::default(),
            legacy: Default::default(),
            endpoints: Default::default(),
            tried: Default::default(),
            next_dial: None,
            tx,
            rx,
            last_query: Default::default(),
        }
    }
}
impl Access {
    pub(super) fn granted(&self, id: ConnectionId, root: Root) -> bool {
        self.grants
            .get(&id)
            .is_some_and(|(r, t)| *r == root && t.elapsed() < LEASE)
    }
    pub(super) fn limited(&self, id: ConnectionId) -> bool {
        self.hints
            .get(&id)
            .is_some_and(|(at, _, _, h)| at.elapsed() < LEASE && h.upload_limited)
    }
    pub(super) fn can_serve(&self, id: ConnectionId, key: &PieceKey) -> bool {
        self.hints
            .get(&id)
            .is_some_and(|(t, _, root, h)| *root == key.1 && t.elapsed() < LEASE && h.covers(key.2))
    }
    pub(super) fn hint(&self, peer: PeerId, key: &PieceKey) -> Option<bool> {
        self.hints
            .values()
            .filter(|(t, p, r, _)| {
                *p == peer && *r == key.1 && t.elapsed() < Duration::from_secs(4)
            })
            .max_by_key(|v| v.0)
            .map(|v| v.3.covers(key.2))
    }
    pub(super) fn failed(&mut self, id: Out) -> bool {
        if self.queries.remove(&id).is_none() {
            return false;
        }
        self.cooldown
            .insert(id.0, Instant::now() + Duration::from_secs(30));
        true
    }
    pub(super) fn availability(&self, key: &PieceKey) -> &'static str {
        let mut status = "unknown";
        for (t, _, root, h) in self.hints.values() {
            if *root != key.1 || t.elapsed() >= LEASE {
                continue;
            }
            if h.covers(key.2) {
                return "advertised";
            }
            if h.busy {
                return "busy";
            }
            if h.decoded.is_some() || h.cached.is_some() {
                status = "outside_range"
            } else if status == "unknown" {
                status = "unavailable"
            }
        }
        status
    }
    pub(super) fn supports_opus(&self, root: Root, at: u64) -> bool {
        self.hints.values().any(|(t, _, r, h)| {
            *r == root
                && t.elapsed() < LEASE
                && h.opus
                && !h.busy
                && h.decoded
                    .is_some_and(|[start, end]| start <= at && at < end)
        })
    }
}
impl Network {
    pub(super) fn assist_allowed(&self, peer: PeerId, d: &Descriptor) -> bool {
        let room = &d.info.room;
        self.room.as_ref() == Some(room)
            && self.media.refs.contains(&d.info.root)
            && self.buffered_member(&peer.to_string(), room)
            && self.buffered_member(&self.local_peer_id().to_string(), room)
            && self.media_authorized(d)
    }
    pub(super) fn answer_probe(
        &mut self,
        peer: PeerId,
        id: Inbound,
        ch: Channel,
        r: Request,
        player: Option<&player::AudioPlayer>,
    ) {
        let access = &mut self.media.access;
        let now = Instant::now();
        if access
            .last_query
            .get(&id.0)
            .is_some_and(|t| now - *t < Duration::from_millis(500))
            || (r.assist && !access.grants.contains_key(&id.0) && access.grants.len() >= 2)
        {
            let _ = self
                .inner
                .behaviour_mut()
                .media
                .send_response(id.0, ch, None);
            return;
        }
        access.last_query.insert(id.0, now);
        if r.assist {
            access.grants.insert(id.0, (r.d.info.root, now));
        }
        let Some(slot) = self.media.disk_slots.clone().try_acquire_owned().ok() else {
            return;
        };
        let tx = access.tx.clone();
        let decoded = player
            .and_then(|p| p.buffered_source(&r.d))
            .and_then(|s| s.window());
        let upload_limited = self
            .media
            .throttled
            .is_some_and(|t| t.elapsed() < Duration::from_secs(2));
        let busy = self.media.uploads.len() >= 96 || self.media.flights.len() >= 90;
        self.media.disk.submit(move |store| {
            let _slot = slot;
            let answer = Inventory {
                cached: store.cached_range(&r.d, r.i),
                decoded,
                busy,
                upload_limited,
                opus: decoded.is_some(),
            };
            let _ = tx.try_send(Answer(id, ch, peer, r.d, answer));
        });
    }
    pub(super) fn send_probe_replies(&mut self) {
        while let Ok(Answer(id, ch, peer, d, h)) = self.media.access.rx.try_recv() {
            if self.media_authorized(&d)
                && (self.assist_allowed(peer, &d)
                    || (0..2).any(|l| self.media_admits(&d.info.room, l, &peer)))
            {
                let piece = serde_json::to_vec(&h).ok().map(|bytes| Piece {
                    bytes,
                    proof: vec![],
                });
                let _ = self
                    .inner
                    .behaviour_mut()
                    .media
                    .send_response(id.0, ch, piece);
            }
        }
    }
    pub(super) fn probe_response(&mut self, p: PeerId, id: Out, reply: Option<&Piece>) -> bool {
        let Some((peer, key, off_tree)) = self.media.access.queries.remove(&id) else {
            return false;
        };
        let answer = reply
            .filter(|v| v.proof.is_empty() && v.bytes.len() <= 512)
            .and_then(|v| serde_json::from_slice::<Inventory>(&v.bytes).ok());
        if peer == p
            && self
                .media
                .foreground
                .as_ref()
                .is_some_and(|r| r.0 == key.0 && r.1 == key.1)
            && let Some(h) = answer
        {
            if off_tree && h.covers(key.2) {
                self.media.access.assisting.insert(id.0, p);
            } else if off_tree {
                self.media
                    .access
                    .cooldown
                    .insert(id.0, Instant::now() + LEASE);
            }
            self.media
                .access
                .hints
                .insert(id.0, (Instant::now(), peer, key.1, h));
        }
        true
    }
    pub(in crate::backend) fn media_identified(
        &mut self,
        peer: PeerId,
        info: &libp2p::identify::Info,
    ) {
        let a = &mut self.media.access;
        if info
            .protocols
            .iter()
            .any(|p| p.as_ref() == "/light-ear/media/2")
        {
            a.legacy.remove(&peer);
        } else {
            a.legacy.insert(peer);
        }
        a.direct.insert(
            peer,
            info.listen_addrs
                .iter()
                .filter(|m| !is_relay_address(m))
                .filter_map(|m| normalize_peer_address(peer, m.clone()))
                .take(8)
                .collect(),
        );
    }
    pub(in crate::backend) fn forget_media_peer(&mut self, peer: PeerId) {
        self.media.access.direct.remove(&peer);
        self.media.access.legacy.remove(&peer);
    }
    pub(in crate::backend) fn path_connected(&mut self, id: ConnectionId, addr: &Multiaddr) {
        self.media.access.endpoints.insert(id, addr.clone());
    }
    pub(in crate::backend) fn path_closed(&mut self, id: ConnectionId) -> bool {
        let a = &mut self.media.access;
        a.endpoints.remove(&id);
        a.hints.remove(&id);
        a.grants.remove(&id);
        a.assisting.remove(&id);
        a.cooldown.remove(&id);
        a.last_query.remove(&id);
        a.queries.retain(|(c, _), _| *c != id);
        a.extra.remove(&id).is_some()
    }
    pub(in crate::backend) fn release_assistance(&mut self) {
        self.media.access.assisting.clear();
        self.media.access.queries.clear();
        self.media.access.grants.clear();
        self.media.access.hints.clear();
        for (id, e) in std::mem::take(&mut self.media.access.extra) {
            if e.media_only
                || self.routes.get(&e.peer).is_some_and(|links| {
                    links
                        .keys()
                        .any(|&other| other != id && self.balance.proven(other))
                })
            {
                self.close_connection(id);
            }
        }
    }
    pub(in crate::backend) fn media_only(&self, p: PeerId) -> bool {
        self.routes.get(&p).is_some_and(|r| {
            !r.is_empty()
                && r.keys().all(|id| {
                    self.media
                        .access
                        .extra
                        .get(id)
                        .is_some_and(|e| e.media_only)
                })
        })
    }
    pub(in crate::backend) fn has_parallel(&self, p: PeerId) -> bool {
        self.media.access.extra.values().any(|e| e.peer == p)
    }
    pub(in crate::backend) fn hold_circuit(&self, p: PeerId) -> bool {
        self.media.access.extra.values().any(|e| e.peer == p)
            || self.routes.get(&p).is_some_and(|links| {
                links.iter().any(|(&id, (direct, _))| {
                    !direct
                        && (self.media.pressure(id) > 0
                            || self.balance.carrying(id)
                                && (self.media.delivery.assist || self.balance.recent_upload(id)))
                })
            })
    }
    pub(in crate::backend) fn supplementary_slots_full(&self) -> bool {
        self.media.access.extra.len() >= 2
    }
    pub(in crate::backend) fn keep_parallel(&mut self, id: ConnectionId, peer: PeerId) {
        self.media.access.extra.insert(
            id,
            Extra {
                peer,
                opened: Instant::now(),
                media_only: false,
            },
        );
    }
    pub(super) fn maintain_assistance(&mut self, now: Instant, needed: Option<u64>) {
        let descriptor = self.media.delivery.descriptor.as_ref();
        let urgent = self.media.delivery.assist;
        let spare = self
            .media
            .delivery
            .spare_since
            .is_some_and(|t| now - t >= Duration::from_secs(30));
        let a = &mut self.media.access;
        a.grants.retain(|_, (_, t)| now - *t < LEASE);
        a.tried.retain(|_, at| now - *at < Duration::from_secs(30));
        a.hints.retain(|_, (at, _, root, _)| {
            now.saturating_duration_since(*at) < LEASE
                && descriptor.as_ref().is_some_and(|d| d.info.root == *root)
        });
        a.assisting.retain(|id, _| a.hints.contains_key(id));
        let routes = &self.routes;
        a.extra.retain(|id, e| {
            e.media_only
                || routes
                    .get(&e.peer)
                    .is_none_or(|links| links.len() != 1 || !links.contains_key(id))
        });
        // An ordinary direct promotion can arrive while the circuit is still
        // needed. Keep striping after recovery until a single path proves ample.
        if urgent && !self.balance.trial_active() {
            for (&peer, links) in routes {
                if a.extra.len() >= 2 {
                    break;
                }
                if links.len() == 2
                    && !a.extra.values().any(|e| e.peer == peer)
                    && links.keys().any(|&id| self.media.delivery.rate_for(id) > 0)
                    && let Some((&id, _)) = links.iter().find(|(_, v)| !v.0)
                {
                    a.extra.insert(
                        id,
                        Extra {
                            peer,
                            opened: now,
                            media_only: false,
                        },
                    );
                }
            }
        }
        let a = &self.media.access;
        let mut close = Vec::new();
        for (&id, e) in &self.media.access.extra {
            let age = now - e.opened;
            let available = self
                .routes
                .get(&e.peer)
                .is_some_and(|links| links.contains_key(&id));
            let still_eligible = descriptor
                .as_ref()
                .is_some_and(|d| self.assist_allowed(e.peer, d))
                && !a.legacy.contains(&e.peer);
            if !available && age < Duration::from_secs(15) {
                continue;
            }
            let replacement = self.routes.get(&e.peer).is_some_and(|links| {
                links.keys().any(|&other| {
                    other != id
                        && self.balance.proven(other)
                        && (!self.balance.carrying(id)
                            || self.balance.sufficient(other, self.media.delivery.demand))
                })
            });
            if !available
                || (e.media_only && !still_eligible)
                || (age >= LEASE
                    && (e.media_only || replacement)
                    && (spare || (!self.balance.carrying(id) && age >= Duration::from_secs(30))))
            {
                close.push((id, available));
            }
        }
        for (id, available) in close {
            self.media.access.extra.remove(&id);
            self.media.access.assisting.remove(&id);
            if available {
                self.close_connection(id);
            }
        }
        let Some(d) = self.media.delivery.descriptor.as_ref() else {
            self.media.access.assisting.clear();
            return;
        };
        let Some(i) = needed else { return };
        let d = d.clone();
        let mut queries = Vec::new();
        for (&peer, links) in &self.routes {
            if self.media.access.legacy.contains(&peer) {
                continue;
            }
            let lane = (0..2).find(|&l| self.media_admits(&d.info.room, l, &peer));
            let off_tree = lane.is_none();
            if off_tree
                && (!(urgent || self.media.access.assisting.values().any(|p| *p == peer))
                    || !self.assist_allowed(peer, &d))
            {
                continue;
            }
            for &id in links.keys() {
                let a = &self.media.access;
                if a.cooldown.get(&id).is_some_and(|t| *t > now)
                    || a.queries.keys().any(|k| k.0 == id)
                {
                    continue;
                }
                if off_tree
                    && !a.assisting.contains_key(&id)
                    && a.assisting.len()
                        + a.queries.values().filter(|e| e.2).count()
                        + queries
                            .iter()
                            .filter(|q: &&(PeerId, ConnectionId, usize, bool)| q.3)
                            .count()
                        >= 2
                {
                    continue;
                }
                queries.push((peer, id, lane.unwrap_or(0), off_tree));
            }
        }
        queries.sort_by_key(|q| q.3);
        for (peer, id, lane, assist) in queries.into_iter().take(8) {
            let req = Request {
                d: d.clone(),
                i,
                lane,
                trail: vec![self.local_peer_id().to_string()],
                speculative: false,
                have: vec![],
                probe: true,
                assist,
            };
            if let Some(out) = self.inner.behaviour_mut().media.send_request(peer, id, req) {
                self.media
                    .access
                    .queries
                    .insert(out, (peer, d.key(i), assist));
                self.media
                    .access
                    .cooldown
                    .insert(id, now + Duration::from_secs(2));
            }
        }
        let a = &self.media.access;
        if !urgent
            || a.extra.len() >= 2
            || a.next_dial.is_some_and(|t| now < t)
            || self.balance.trial_active()
            || a.extra
                .iter()
                .any(|(id, e)| self.routes.get(&e.peer).is_none_or(|l| !l.contains_key(id)))
        {
            return;
        }
        let mut peers = self
            .members()
            .into_iter()
            .filter_map(|name| name.parse::<PeerId>().ok())
            .filter(|p| p != self.local_peer_id())
            .collect::<Vec<_>>();
        peers.sort_by_key(|p| {
            (
                p.to_string() != d.info.owner,
                !self.routes.contains_key(p),
                *p,
            )
        });
        for peer in peers {
            let links = self.routes.get(&peer);
            if links.is_some_and(|l| l.len() != 1)
                || self.media.access.extra.values().any(|e| e.peer == peer)
            {
                continue;
            }
            let tree = (0..2).any(|l| self.media_admits(&d.info.room, l, &peer));
            if links.is_some()
                && (!tree
                    || links.is_some_and(|l| l.keys().any(|&id| self.media.access.limited(id))))
            {
                continue;
            }
            if !tree
                && (!self.assist_allowed(peer, &d)
                    || self.media.access.assisting.len()
                        + self.media.access.queries.values().filter(|q| q.2).count()
                        >= 2)
            {
                continue;
            }
            let mut addresses = self
                .addresses(&peer.to_string())
                .into_iter()
                .chain(
                    self.media
                        .access
                        .direct
                        .get(&peer)
                        .into_iter()
                        .flatten()
                        .cloned(),
                )
                .filter(|a| !is_relay_address(a))
                .filter_map(|a| normalize_peer_address(peer, a))
                .collect::<Vec<_>>();
            addresses.extend(self.circuit_addresses(peer));
            let Some(address) = addresses.into_iter().find(|a| {
                if self.media.access.tried.contains_key(&(peer, a.clone())) {
                    return false;
                }
                let relay = circuit_relay_endpoint(a).and_then(|m| peer_id_from_multiaddr(&m));
                !links.is_some_and(|ls| {
                    ls.keys().any(|id| {
                        if relay.is_some() {
                            return self.balance.relay(*id) == relay;
                        }
                        self.media
                            .access
                            .endpoints
                            .get(id)
                            .and_then(|m| normalize_peer_address(peer, m.clone()))
                            .as_ref()
                            == Some(a)
                    })
                })
            }) else {
                continue;
            };
            self.media.access.tried.insert((peer, address.clone()), now);
            self.media.access.next_dial = Some(now + Duration::from_secs(3));
            let dial = DialOpts::peer_id(peer)
                .condition(PeerCondition::Always)
                .addresses(vec![address])
                .build();
            let id = dial.connection_id();
            if self.dial(dial).is_ok() {
                self.media.access.extra.insert(
                    id,
                    Extra {
                        peer,
                        opened: now,
                        media_only: !tree,
                    },
                );
                self.media.notices.push_back(
                    Event::detail("media.supplement", "Testing another audio delivery path.")
                        .reference("peer", peer)
                        .field("off_tree", !tree),
                );
            }
            break;
        }
    }
}
