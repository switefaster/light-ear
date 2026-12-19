//! Signed control stays on the two gossip trees. Media travels over the same
//! reciprocal edges, without filling the chat queues or the music cache.
use super::{
    voice_keys::{Announcement, Frame, Keys},
    voice_stream::Arrival,
    *,
};
use crate::voice::Voice;
use libp2p::swarm::ConnectionId;
use std::sync::Arc;
use zeroize::Zeroizing;

pub(super) const PREFIX: &str = "light-ear.voice.v1/";
pub(super) fn topic(room: &str) -> gossipsub::IdentTopic {
    gossipsub::IdentTopic::new(format!("{PREFIX}{room}"))
}
const LEASE: Duration = Duration::from_secs(15);
const ACTIVE: Duration = Duration::from_secs(4);

#[derive(Default)]
struct Delivery {
    started: Option<Instant>,
    last: Option<Instant>,
    sequence: u64,
    confirmed: Option<Instant>,
}
impl Delivery {
    fn sent(&mut self, now: Instant) {
        if self.last.is_none_or(|at| now - at > ACTIVE) {
            self.started = Some(now);
            self.confirmed = None;
        }
        self.last = Some(now);
    }
    fn overdue(&self, now: Instant) -> bool {
        self.last.is_some_and(|t| now - t < ACTIVE)
            && self
                .confirmed
                .or(self.started)
                .is_some_and(|t| now - t > Duration::from_secs(3))
    }
}
struct Circuit {
    at: Instant,
    // Hold a carrying circuit until a later frame is heard on the new path.
    waiting: Option<(u64, u64)>,
}

struct Remote {
    room: String,
    public: [u8; 32],
    era: u64,
    serial: u64,
    last: u64,
    received: Option<Instant>,
    delivery: Delivery,
    sent: i64,
    heard: Instant,
    lanes: [Option<(Instant, PeerId)>; 2],
    secret: Option<Zeroizing<[u8; 32]>>,
    limited: bool,
    author: identity::PublicKey,
}
impl Remote {
    // Anchor freshness to a recent signed announcement from this same
    // sender so a steady clock offset is not mistaken for network delay.
    fn admit(&mut self, f: &Frame<'_>) -> bool {
        let expected = self
            .sent
            .saturating_add(self.heard.elapsed().as_micros() as i64);
        if self.room != f.room
            || self.public != f.public
            || self.era != f.era
            || self.heard.elapsed() > LEASE
            || f.sequence <= self.last
            || expected.saturating_sub(f.sent) > 400_000
            || f.sent.saturating_sub(expected) > 2_000_000
            || !f.verify(&self.author)
        {
            return false;
        }
        self.last = f.sequence;
        true
    }
}
#[derive(Default)]
pub(super) struct RoomVoice {
    endpoint: Option<Voice>,
    keys: Keys,
    peers: BTreeMap<String, Remote>,
    members: BTreeSet<String>,
    next_control: Option<Instant>,
    next_refresh: Option<Instant>,
    playing: Option<Instant>,
    limited: Option<Instant>,
    circuits: HashMap<PeerId, Circuit>,
    last_sent: Option<Instant>,
    advertised_low: bool,
    next_branch: usize,
    next_grant: usize,
    limited_tx: Option<Instant>,
    // Voice packets are small. Do not let the music bucket's 64 KiB burst
    // allowance overwhelm a narrow link with a sustained call.
    tokens: f64,
    refill: Option<Instant>,
}
impl Drop for RoomVoice {
    fn drop(&mut self) {
        if let Some(v) = &self.endpoint {
            v.change_room(None)
        }
    }
}
impl RoomVoice {
    pub(super) fn announce_soon(&mut self, now: Instant) {
        self.next_control = Some(
            self.next_control
                .unwrap_or(now)
                .min(now + Duration::from_millis(160)),
        );
    }
    fn rotate(&mut self, now: Instant) {
        self.keys.rotate();
        for remote in self.peers.values_mut() {
            remote.delivery = Delivery::default();
        }
        self.next_grant = 0;
        self.announce_soon(now);
    }
}

impl Network {
    pub(in crate::backend) fn attach_voice(&mut self, v: Voice) {
        self.voice.endpoint = Some(v);
        self.reset_voice(self.room.clone());
    }
    pub(super) fn reset_voice(&mut self, room: Option<String>) {
        let endpoint = self.voice.endpoint.take();
        if let Some(v) = &endpoint {
            v.change_room(room)
        }
        self.voice = RoomVoice::default();
        self.voice.endpoint = endpoint;
    }
    pub(in crate::backend) fn voice_enabled(&self) -> bool {
        self.voice.endpoint.is_some() && self.room.is_some()
    }
    pub(in crate::backend) fn voice_playing(&self) -> bool {
        self.voice
            .playing
            .is_some_and(|t| t.elapsed() < Duration::from_secs(3))
    }
    pub(super) fn voice_circuit_busy(&self, peer: PeerId) -> bool {
        self.voice.circuits.get(&peer).is_some_and(|c| {
            c.at.elapsed() < ACTIVE
                || c.waiting.is_some() && self.voice.last_sent.is_some_and(|t| t.elapsed() < ACTIVE)
        })
    }
    fn voice_member(&self, room: &str, peer: &str) -> bool {
        self.directory.records.get(peer).is_some_and(|r| {
            r.record.room.as_deref() == Some(room) && r.record.issued + 90 > clock()
        })
    }
    // Expire outbound grants before routing anything after a signed leave.
    fn refresh_voice_members(&mut self, room: &str, now: Instant) {
        let mut members = self.directory.members(room);
        members.remove(&self.local_peer_id().to_string());
        members.retain(|id| self.voice_member(room, id));
        let v = &mut self.voice;
        let mut removed = false;
        v.peers.retain(|id, p| {
            let active = now - p.heard < LEASE;
            if p.room != room {
                return active;
            }
            let keep = members.contains(id) && active;
            removed |= !keep;
            keep
        });
        if members != v.members || removed {
            v.members = members;
            v.rotate(now);
        }
    }
    pub(in crate::backend) fn voice_tick(&mut self, player: Option<&crate::player::AudioPlayer>) {
        let Some(room) = self.room.clone() else {
            return;
        };
        let Some(endpoint) = self.voice.endpoint.clone() else {
            return;
        };
        let now = Instant::now();
        if self.voice.next_refresh.is_none_or(|t| now >= t) {
            self.voice.next_refresh = Some(now + Duration::from_millis(100));
            self.refresh_voice_members(&room, now);
            let active = self.voice.last_sent.is_some_and(|t| now - t < ACTIVE);
            self.voice
                .circuits
                .retain(|_, c| now - c.at < ACTIVE || active && c.waiting.is_some());
            let d = &self.media.delivery;
            if d.assist || d.falling && d.rate < d.demand {
                self.voice.limited = Some(now);
            }
            let limited = self
                .voice
                .limited
                .is_some_and(|t| now - t < Duration::from_secs(3));
            if limited != self.voice.advertised_low {
                self.voice.announce_soon(now);
            }
            let low = limited
                || self
                    .voice
                    .peers
                    .values()
                    .any(|p| p.room == room && p.limited)
                || self
                    .voice
                    .limited_tx
                    .is_some_and(|t| now - t < Duration::from_secs(3));
            let members = self
                .voice
                .members
                .iter()
                .map(|id| {
                    (
                        id.clone(),
                        self.voice.peers.get(id).is_some_and(|p| {
                            p.secret.is_some()
                                && !p.delivery.overdue(now)
                                && p.lanes.iter().enumerate().any(|(lane, path)| {
                                    path.is_some_and(|(at, peer)| {
                                        now - at < LEASE && self.media_admits(&room, lane, &peer)
                                    })
                                })
                        }),
                    )
                })
                .collect();
            endpoint.route(&members, player.map(|p| p.mix.clone()), low);
            if !self.voice.members.is_empty() && self.voice.next_control.is_none_or(|t| now >= t) {
                self.speak_control(&room, limited, now);
            }
        }
        while let Some(packet) = endpoint.take() {
            self.refresh_voice_members(&room, now);
            if self.voice.keys.serial == 0 || !self.voice.peers.values().any(|p| p.room == room) {
                continue;
            }
            let owner = self.local_peer_id().to_string();
            let Some(bytes) = self.voice.keys.seal(
                &room,
                &owner,
                &self.key,
                &packet,
                current_timestamp_micros(),
            ) else {
                continue;
            };
            self.fan_voice(
                &room,
                &owner,
                None,
                bytes.into(),
                Some((endpoint.clone(), packet.generation)),
            );
        }
    }
    fn speak_control(&mut self, room: &str, limited: bool, now: Instant) {
        let owner = self.local_peer_id().to_string();
        let v = &mut self.voice;
        let mut grants = Vec::new();
        // Stay below the existing 64 KiB gossip RPC limit even for large
        // rooms. Cycle through recipient grants without blocking a swarm tick.
        let recipients: Vec<_> = v
            .peers
            .iter()
            .filter(|(id, p)| p.room == room && v.members.contains(*id))
            .collect();
        let count = recipients.len();
        let start = v.next_grant % count.max(1);
        let mut heard = BTreeMap::new();
        for &(id, p) in recipients.iter().cycle().skip(start).take(count.min(80)) {
            if p.received.is_some_and(|t| now - t < ACTIVE) {
                heard.insert(id.clone(), (p.era, p.last));
            }
            if let Some(g) = v.keys.grant(room, &owner, id, &p.public) {
                grants.push(g);
            }
        }
        v.next_grant = (start + 80) % count.max(1);
        v.advertised_low = limited;
        let acknowledging = !heard.is_empty();
        v.keys.serial += 1;
        let a = Announcement {
            public: v.keys.public,
            serial: v.keys.serial,
            era: v.keys.era,
            grants,
            limited,
            heard,
            sent: current_timestamp_micros(),
        };
        let data = serde_json::to_vec(&a).unwrap();
        let retry = v
            .members
            .iter()
            .any(|id| v.peers.get(id).is_none_or(|p| p.secret.is_none()));
        let mut published = false;
        for lane in 0..2 {
            if self.plan.rooms[lane].contains(room)
                && self.lane(lane).publish(topic(room), data.clone()).is_ok()
            {
                published = true;
            }
        }
        self.voice.next_control = Some(
            now + if !published {
                Duration::from_millis(800)
            } else if count > 80 {
                Duration::from_millis(500)
            } else if acknowledging {
                Duration::from_secs(1)
            } else if retry {
                Duration::from_secs(2)
            } else {
                Duration::from_secs(4)
            },
        );
    }
    // Both helpers and members remember the signed sender identity. Helpers
    // never receive a usable grant and never decode or retain audio.
    pub(super) fn receive_voice_control(
        &mut self,
        room: &str,
        lane: usize,
        via: PeerId,
        id: gossipsub::MessageId,
        msg: &gossipsub::Message,
    ) {
        use gossipsub::MessageAcceptance::{Accept, Ignore};
        self.lane(lane).connection(&id);
        let accepted = self.check_control(room, lane, via, msg).is_some();
        self.lane(lane).report_message_validation_result(
            &id,
            &via,
            if accepted { Accept } else { Ignore },
        );
    }
    fn check_control(
        &mut self,
        room: &str,
        lane: usize,
        via: PeerId,
        msg: &gossipsub::Message,
    ) -> Option<()> {
        let owner = msg.source?.to_string();
        let local = self.local_peer_id().to_string();
        if owner == local
            || !self.voice_member(room, &owner)
            || !self.media_admits(room, lane, &via)
            || msg.data.len() > 60 * 1024
        {
            return None;
        }
        let a: Announcement = serde_json::from_slice(&msg.data).ok()?;
        if a.sent.abs_diff(current_timestamp_micros()) > 10_000_000
            || a.grants.len() > 80
            || a.heard.len() > 80
            || a.grants.iter().any(|g| g.target.len() > 128)
        {
            return None;
        }
        let now = Instant::now();
        let joined = self.room.as_deref() == Some(room) && self.voice.endpoint.is_some();
        if !joined {
            let router = if lane == 0 {
                &self.inner.behaviour().gossipsub
            } else {
                &self.inner.behaviour().alternate
            };
            let count = router
                .all_peers()
                .filter(|(id, topics)| {
                    **id != via
                        && Some(**id) != msg.source
                        && self.plan.neighbors[lane].contains(&id.to_string())
                        && topics.contains(&&msg.topic)
                })
                .count();
            if !self.voice_transit(room, msg.data.len().saturating_mul(count), now) {
                return None;
            }
        }
        let author = self.directory.records.get(&owner)?.public_key()?;
        if let Some(current) = self.room.clone() {
            self.refresh_voice_members(&current, now);
        }
        let v = &mut self.voice;
        v.peers.retain(|_, p| now - p.heard < LEASE);
        let existing = v.peers.get_mut(&owner);
        if let Some(p) = existing {
            if p.room == room && p.public == a.public && p.serial == a.serial {
                p.lanes[lane] = Some((now, via));
                return Some(());
            }
            if a.sent < p.sent || p.public == a.public && (a.serial <= p.serial || a.era < p.era) {
                return None;
            }
            if now - p.heard < Duration::from_millis(90) {
                return None;
            }
        }
        let mut previous = v.peers.remove(&owner);
        let new_identity = previous
            .as_ref()
            .is_none_or(|p| p.public != a.public || p.room != room);
        let delivery = previous
            .as_mut()
            .map(|p| std::mem::take(&mut p.delivery))
            .unwrap_or_default();
        let same = previous.filter(|p| !new_identity && p.era == a.era);
        let mut p = Remote {
            room: room.into(),
            public: a.public,
            era: a.era,
            serial: a.serial,
            sent: a.sent,
            heard: now,
            author,
            received: same.as_ref().and_then(|p| p.received),
            delivery,
            last: same.as_ref().map_or(0, |p| p.last),
            lanes: same.as_ref().map_or([None; 2], |p| p.lanes),
            limited: a.limited,
            secret: same.and_then(|p| p.secret),
        };
        p.lanes[lane] = Some((now, via));
        if joined {
            if new_identity {
                v.rotate(now);
                p.delivery = Delivery::default();
            } else if let Some(&(era, seq)) = a.heard.get(&local)
                && era == v.keys.era
                && seq > p.delivery.sequence
                && seq <= v.keys.sequence
            {
                p.delivery.sequence = seq;
                p.delivery.confirmed = Some(now);
                if let Some(c) = v.circuits.get_mut(&msg.source?)
                    && c.waiting
                        .is_some_and(|(epoch, last)| epoch != era || seq > last)
                {
                    c.waiting = None;
                }
            }
            if p.secret.is_none()
                && let Some(g) = a.grants.iter().find(|g| g.target == local)
            {
                p.secret = v.keys.open(room, &owner, g, a.era);
            }
        }
        v.peers.insert(owner, p);
        Some(())
    }
    fn voice_transit(&mut self, room: &str, n: usize, now: Instant) -> bool {
        if self.room.as_deref() == Some(room) {
            return true;
        }
        let helpers = self.plan.rooms[0]
            .union(&self.plan.rooms[1])
            .filter(|r| Some(*r) != self.room.as_ref())
            .count()
            .max(1);
        let rate = self.transit_rate / helpers;
        let (last, used) = self.credits.entry(room.to_owned()).or_insert((now, 0));
        let drain = ((now - *last).as_secs_f64() * rate as f64) as usize;
        if drain > 0 {
            *last = now;
            *used = used.saturating_sub(drain);
        }
        if rate == 0 || *used + n > rate * 9 / 10 {
            return false;
        }
        *used += n;
        self.interval_charge += n;
        true
    }
    fn charge_link(&mut self, peer: PeerId, link: ConnectionId, source: bool) {
        if self
            .routes
            .get(&peer)
            .and_then(|links| links.get(&link))
            .is_some_and(|(direct, _)| !*direct)
        {
            let c = self.voice.circuits.entry(peer).or_insert(Circuit {
                at: Instant::now(),
                waiting: None,
            });
            c.at = Instant::now();
            if source && self.voice.members.contains(&peer.to_string()) {
                c.waiting = Some((self.voice.keys.era, self.voice.keys.sequence));
            }
        }
    }
    fn fan_voice(
        &mut self,
        room: &str,
        owner: &str,
        via: Option<PeerId>,
        bytes: Arc<[u8]>,
        origin: Option<(Voice, u64)>,
    ) {
        // For each destination use the neighbor that carried its signed
        // announcement. A branch carries just one copy even with many listeners.
        let now = Instant::now();
        let mut routes = BTreeSet::new();
        let mut destinations = Vec::new();
        let mut recovering = false;
        for (id, remote) in &self.voice.peers {
            if id == owner
                || remote.room != room
                || !self.voice_member(room, id)
                || now - remote.heard > LEASE
            {
                continue;
            }
            recovering |= remote.limited;
            let alternate = usize::from(origin.is_some() && remote.delivery.overdue(now));
            for lane in [alternate, 1 - alternate] {
                if let Some((at, peer)) = remote.lanes[lane]
                    && now - at < LEASE
                    && self.media_admits(room, lane, &peer)
                {
                    if Some(peer) != via {
                        routes.insert(peer);
                        if origin.is_some() {
                            destinations.push(id.clone());
                        }
                    }
                    break;
                }
            }
        }
        if origin.is_some() {
            self.voice.last_sent = Some(now);
            for id in destinations {
                self.voice.peers.get_mut(&id).unwrap().delivery.sent(now);
            }
        }
        let elapsed = self
            .voice
            .refill
            .replace(now)
            .map_or(0.1, |t| (now - t).as_secs_f64());
        let limit = self.media.voice_rate(recovering) as f64;
        self.voice.tokens = (self.voice.tokens + elapsed * limit).min((limit * 0.2).max(1024.));
        let mut routes: Vec<_> = routes.into_iter().collect();
        let count = routes.len().max(1);
        routes.rotate_left(self.voice.next_branch % count);
        self.voice.next_branch = (self.voice.next_branch + 1) % count;
        for peer in routes {
            let Some(link) = self.media_connection(peer, None, None) else {
                continue;
            };
            let cost = bytes.len() + 2;
            if self.voice.tokens < cost as f64
                || !self.media.voice_budget(cost, now)
                || !self.voice_transit(room, cost, now)
            {
                self.voice.limited_tx = Some(now);
                continue;
            }
            if self
                .inner
                .behaviour_mut()
                .voice
                .send(link, bytes.clone(), origin.clone())
            {
                self.voice.tokens -= cost as f64;
                self.media.charge_voice(cost);
                self.charge_link(peer, link, origin.is_some());
            } else {
                self.voice.limited_tx = Some(now);
            }
        }
    }
    pub(in crate::backend) fn receive_voice(&mut self, event: Arrival) {
        if event.at.elapsed() > Duration::from_millis(120) {
            return;
        }
        let Some(f) = Frame::parse(&event.data) else {
            return;
        };
        if !self
            .routes
            .get(&event.from)
            .is_some_and(|r| r.contains_key(&event.link))
            || !self.voice_member(f.room, f.owner)
            || !(0..2).any(|i| self.media_admits(f.room, i, &event.from))
        {
            return;
        }
        let Some(remote) = self.voice.peers.get_mut(f.owner) else {
            return;
        };
        if !remote.admit(&f) {
            return;
        }
        if self.room.as_deref() == Some(f.room)
            && let Some(v) = &self.voice.endpoint
            && let Some(secret) = &remote.secret
            && let Some((speech, audio)) = f.decrypt(secret)
        {
            let now = Instant::now();
            v.receive(f.owner.into(), speech, audio);
            self.voice.playing = Some(now);
            let first = remote
                .received
                .replace(now)
                .is_none_or(|t| now - t >= ACTIVE);
            if first {
                self.voice.announce_soon(now);
            }
        }
        let room = f.room.to_owned();
        let owner = f.owner.to_owned();
        self.charge_link(event.from, event.link, false);
        self.fan_voice(&room, &owner, Some(event.from), event.data.into(), None);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn voice_rejects_replay_old_frames_and_wrong_rooms() {
        let signer = identity::Keypair::generate_ed25519();
        let mut keys = Keys::default();
        let mut remote = Remote {
            room: "music".into(),
            public: keys.public,
            era: keys.era,
            serial: 1,
            last: 0,
            received: None,
            delivery: Delivery::default(),
            sent: 1_000_000,
            heard: Instant::now(),
            lanes: [None; 2],
            secret: None,
            limited: false,
            author: signer.public(),
        };
        let audio = crate::voice::Encoded {
            generation: 1,
            created: std::time::Instant::now(),
            speech: false,
            data: vec![1, 2, 3],
        };
        let mut packet = |room: &str, time| keys.seal(room, "a", &signer, &audio, time).unwrap();
        let current = packet("music", 1_000_000);
        let frame = Frame::parse(&current).unwrap();
        assert!(remote.admit(&frame));
        assert!(!remote.admit(&frame));
        for invalid in [
            packet("other", 1_000_000),
            packet("music", 200_000),
            packet("music", 5_000_000),
        ] {
            assert!(!remote.admit(&Frame::parse(&invalid).unwrap()));
        }
        assert_eq!(remote.last, 1);
        let next = packet("music", 1_020_000);
        assert!(remote.admit(&Frame::parse(&next).unwrap()));
    }
}
