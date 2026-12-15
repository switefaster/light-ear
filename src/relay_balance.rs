//! Local, connection-specific relay scoring and make-before-break trials.
use super::*;
use libp2p::swarm::ConnectionId;
use sha2::{Digest, Sha256};

const FRESH: Duration = Duration::from_secs(90);
const GRACE: Duration = Duration::from_secs(10);
const PCM_RATE: f64 = crate::buffered_audio::BYTES_PER_MS as f64 * 1000.;
const TRIAL_TIMEOUT: Duration = Duration::from_secs(25);
const RETRY: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct Balance {
    circuits: HashMap<ConnectionId, Circuit>,
    control: HashMap<PeerId, (Instant, f64)>,
    hints: HashMap<PeerId, (Instant, crate::relay_capacity::Report)>,
    refresh: HashMap<PeerId, Instant>,
    recent: HashMap<PeerId, (Instant, f64)>,
    failures: HashMap<(PeerId, PeerId), Instant>,
    cooldown: HashMap<PeerId, Instant>,
    trial: Option<Trial>,
    pending: HashMap<ConnectionId, PendingDial>,
    discovered: HashMap<PeerId, Vec<(Instant, Multiaddr)>>,
    loads: HashMap<PeerId, f64>,
    verified: HashMap<PeerId, u64>,
    sequence: u64,
    notices: VecDeque<Event>,
}

struct PendingDial {
    peer: PeerId,
    relay: PeerId,
    remaining: Vec<Multiaddr>,
    condition: PeerCondition,
}

struct Trial {
    peer: PeerId,
    relay: PeerId,
    old: ConnectionId,
    new: ConnectionId,
}

struct Circuit {
    peer: PeerId,
    relay: Option<PeerId>,
    opened: Instant,
    rtt: Option<f64>,
    baseline: Option<f64>,
    scheduled: u64,
    requested: Option<Instant>,
    flush_ms: Option<f64>,
    outstanding: usize,
    waiting_for_piece: bool,
    backlog: bool,
    stalled: bool,
    delivery: Option<Instant>,
    media: Option<Instant>,
    sent: Option<Instant>,
    // Average verified payload over busy intervals, including overlapping reads once.
    window: (Duration, usize, usize),
    rate: Option<f64>,
    slow_windows: u8,
    failures: u8,
}

fn smooth(previous: Option<f64>, value: f64) -> f64 {
    previous.map_or(value, |prev| prev * 0.65 + value * 0.35)
}

fn relay_id(address: &Multiaddr) -> Option<PeerId> {
    circuit_relay_endpoint(address).and_then(|base| peer_id_from_multiaddr(&base))
}

pub(super) fn endpoint_relay(point: &libp2p::core::ConnectedPoint) -> Option<PeerId> {
    use libp2p::core::ConnectedPoint::*;
    relay_id(match point {
        Dialer { address, .. } => address,
        Listener { local_addr, .. } => local_addr,
    })
}

impl Circuit {
    fn active(&self, now: Instant) -> bool {
        self.outstanding > 0
            || self
                .media
                .max(self.sent)
                .is_some_and(|t| now.saturating_duration_since(t) < GRACE)
    }
    fn queued(&self) -> bool {
        self.stalled || self.backlog || self.flush_ms.is_some_and(|v| v > 500.)
    }
    fn inflated(&self) -> bool {
        matches!((self.rtt, self.baseline), (Some(ms), Some(base)) if ms > base * 1.5 + 30.)
    }
}

impl Balance {
    fn opened(&mut self, id: ConnectionId, peer: PeerId, relay: PeerId, now: Instant) {
        self.circuits.insert(
            id,
            Circuit {
                peer,
                relay: Some(relay),
                opened: now,
                rtt: None,
                baseline: None,
                scheduled: 0,
                requested: None,
                flush_ms: None,
                outstanding: 0,
                waiting_for_piece: false,
                backlog: false,
                stalled: false,
                delivery: None,
                media: None,
                sent: None,
                window: Default::default(),
                rate: None,
                slow_windows: 0,
                failures: 0,
            },
        );
    }

    pub(super) fn closed(&mut self, id: ConnectionId) {
        self.circuits.remove(&id);
        if self
            .trial
            .as_ref()
            .is_some_and(|t| id == t.old || id == t.new)
        {
            let t = self.trial.take().unwrap();
            if id == t.new {
                self.rejected(&t, Instant::now(), "closed");
            }
        }
    }

    pub(super) fn ping(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        relay: bool,
        rtt: Option<Duration>,
    ) {
        let Some(d) = rtt else {
            self.failed(id);
            return;
        };
        let ms = (d.as_secs_f64() * 1000.).max(1.);
        if let Some(c) = self.circuits.get_mut(&id) {
            c.rtt = Some(smooth(c.rtt, ms));
            c.baseline = Some(c.baseline.map_or(ms, |base| base.min(ms)));
        } else if relay {
            let value = smooth(self.control.get(&peer).map(|s| s.1), ms);
            self.control.insert(peer, (Instant::now(), value));
        }
    }

    pub(super) fn failed(&mut self, id: ConnectionId) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.failures = c.failures.saturating_add(1);
            if let Some(relay) = c.relay {
                self.failures.insert((c.peer, relay), Instant::now());
            }
        }
    }

    pub(super) fn delivered(&mut self, id: ConnectionId, now: Instant) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.delivery = Some(now);
        }
    }

    pub(super) fn requested(&mut self, id: ConnectionId, now: Instant) {
        if let Some(c) = self.circuits.get_mut(&id) {
            // An admitted request following a completed response proves
            // continued two-way use of this socket by the remote listener.
            if c.sent.is_some() {
                c.delivery = Some(now);
            }
            c.requested = Some(now);
        }
    }

    pub(super) fn sent(&mut self, id: ConnectionId, started: Instant, now: Instant) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.sent = Some(now);
            c.flush_ms = Some(smooth(
                c.flush_ms,
                now.saturating_duration_since(started).as_secs_f64() * 1000.,
            ));
        }
    }

    pub(super) fn media(&mut self, id: ConnectionId, start: Instant, bytes: usize, now: Instant) {
        let Some(c) = self.circuits.get_mut(&id) else {
            return;
        };
        if c.media
            .is_none_or(|last| now.saturating_duration_since(last) >= FRESH)
        {
            c.rate = None;
            c.slow_windows = 0;
            c.window = Default::default();
        }
        // Do not charge idle gaps, or count concurrent requests' time twice.
        let since = c.media.map_or(start, |last| last.max(start));
        c.window.0 += now.saturating_duration_since(since);
        c.window.1 += bytes;
        c.window.2 += 1;
        c.delivery = Some(now);
        c.media = Some(now);
        if let Some(relay) = c.relay {
            *self.verified.entry(relay).or_default() += bytes as u64;
        }
        c.failures = 0;
        let (busy, total, pieces) = c.window;
        if busy >= Duration::from_secs(1) || (pieces >= 4 && busy >= Duration::from_millis(50)) {
            let rate = smooth(c.rate, total as f64 / busy.as_secs_f64());
            c.rate = Some(rate);
            c.slow_windows = if rate < PCM_RATE {
                c.slow_windows.saturating_add(1)
            } else {
                0
            };
            c.window = Default::default();
            // A busy window gives a lower bound. Sparse playback cannot erase
            // a previously demonstrated high rate, or punish an unused relay.
            if let Some(relay) = c.relay {
                self.learn(relay, now, rate);
            }
        }
    }

    fn learn(&mut self, relay: PeerId, now: Instant, rate: f64) {
        if rate > self.capacity(relay, now) {
            self.recent.insert(relay, (now, rate));
        }
    }

    // Multiple concurrent listeners can demonstrate more aggregate capacity
    // than any individual transfer. Never feed unverified socket bytes here.
    pub(super) fn sample_verified(&mut self, now: Instant, elapsed: Duration) {
        for (relay, bytes) in std::mem::take(&mut self.verified) {
            self.learn(relay, now, bytes as f64 / elapsed.as_secs_f64());
        }
    }

    pub(super) fn advertised(
        &self,
        peer: PeerId,
        now: Instant,
    ) -> Option<crate::relay_capacity::Report> {
        let (at, h) = self.hints.get(&peer)?;
        let age = now.saturating_duration_since(*at);
        (age < Duration::from_secs(30)
            && (h.configured || h.age_secs.saturating_add(age.as_secs()) < 600))
            .then_some(*h)
    }
    fn capacity(&self, relay: PeerId, now: Instant) -> f64 {
        let Some(&(at, rate)) = self.recent.get(&relay) else {
            return PCM_RATE;
        };
        let age = now.saturating_duration_since(at).as_secs_f64() / FRESH.as_secs_f64();
        PCM_RATE + (rate - PCM_RATE).max(0.) * (1. - age).max(0.)
    }

    pub(super) fn relay(&self, id: ConnectionId) -> Option<PeerId> {
        self.circuits.get(&id).and_then(|c| c.relay)
    }

    pub(super) fn direct(&mut self, id: ConnectionId, peer: PeerId) {
        self.opened(id, peer, peer, Instant::now());
        self.circuits.get_mut(&id).unwrap().relay = None;
    }
    pub(super) fn latency(&self, id: ConnectionId) -> Option<u64> {
        self.circuits.get(&id)?.rtt.map(|v| v.round() as u64)
    }
    pub(super) fn paths(
        &self,
        peer: PeerId,
        relay: Option<PeerId>,
        media: &transfer::Media,
    ) -> Vec<crate::core::MediaPath> {
        self.circuits
            .iter()
            .filter(|(_, c)| c.peer == peer && c.relay == relay)
            .map(|(&id, c)| crate::core::MediaPath {
                connection: id.to_string(),
                rtt_ms: self.latency(id),
                verified_bps: if c.media.is_some_and(|t| t.elapsed() < GRACE) {
                    c.rate.unwrap_or_default() as u64
                } else {
                    0
                },
                foreground_bps: media.delivery.rate_for(id),
                queued_bytes: media.pressure(id),
                flush_ms: c.flush_ms.map(|v| v as u64),
                failures: c.failures,
            })
            .collect()
    }
    // Completion cost in milliseconds, with a small preference for a direct route.
    pub(super) fn estimate(&self, id: ConnectionId, queued: u64, bytes: u64) -> u64 {
        let Some(c) = self.circuits.get(&id) else {
            return 500;
        };
        let rate = if c.media.is_some_and(|t| t.elapsed() < FRESH) {
            c.rate
        } else {
            None
        };
        let transfer = (queued + bytes) as f64 * 1000. / rate.unwrap_or(PCM_RATE * 2.).max(1024.);
        transfer as u64
            + c.rtt.unwrap_or(80.) as u64
            + if c.relay.is_some() { 50 } else { 0 }
            + u64::from(c.stalled) * 3000
            + u64::from(c.failures) * 500
    }
    pub(super) fn sufficient(&self, id: ConnectionId, demand: u64) -> bool {
        self.circuits
            .get(&id)
            .and_then(|c| c.rate)
            .is_some_and(|rate| rate > demand as f64 * 1.2)
    }
    pub(super) fn trial_active(&self) -> bool {
        self.trial.is_some()
    }
    pub(super) fn proven(&self, id: ConnectionId) -> bool {
        self.circuits.get(&id).is_some_and(|c| {
            c.rtt.is_some()
                && !c.stalled
                && c.failures == 0
                && c.delivery
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(30))
        })
    }
    pub(super) fn recent_upload(&self, id: ConnectionId) -> bool {
        self.circuits
            .get(&id)
            .is_some_and(|c| c.sent.is_some_and(|t| t.elapsed() < GRACE))
    }
    pub(super) fn carrying(&self, id: ConnectionId) -> bool {
        self.circuits
            .get(&id)
            .is_some_and(|c| c.active(Instant::now()))
    }
    pub(super) fn load(&mut self, relay: PeerId, rates: &crate::core::TrafficRates) {
        self.loads.insert(relay, (rates.rx + rates.tx) as f64);
    }

    pub(super) fn summary(
        &self,
        relay: PeerId,
        now: Instant,
        connected: bool,
    ) -> (usize, Option<u32>, &'static str) {
        let links = self.circuits.values().filter(|c| c.relay == Some(relay));
        let count = links.clone().count();
        let status = if !connected {
            "Offline"
        } else if self.trial.as_ref().is_some_and(|t| t.relay == relay) {
            "Testing"
        } else if links
            .clone()
            .any(|c| c.active(now) && (c.queued() || c.slow_windows >= 2 || c.inflated()))
        {
            "Congested"
        } else if links.clone().any(|c| c.active(now)) {
            "Active"
        } else if count > 0 {
            "Connected"
        } else {
            "Standby"
        };
        (
            count,
            self.control.get(&relay).map(|(_, d)| d.round() as u32),
            status,
        )
    }

    fn active(&self, relay: PeerId, now: Instant) -> usize {
        self.circuits
            .values()
            .filter(|c| c.relay == Some(relay) && c.active(now))
            .count()
    }

    // Project one more audio stream. Tie-break close scores by the ordered
    // peer pair, without letting the hash outweigh real load differences.
    fn score(&self, local: PeerId, peer: PeerId, relay: PeerId, now: Instant) -> f64 {
        let hash = Sha256::new()
            .chain_update(local.min(peer).to_bytes())
            .chain_update(local.max(peer).to_bytes())
            .chain_update(relay.to_bytes())
            .finalize();
        let jitter = u32::from_be_bytes(hash[..4].try_into().unwrap()) as f64 / u32::MAX as f64;
        let mut projected = 0.;
        let mut pressure = 0.;
        let mut rtt = self.control.get(&relay).map_or(120., |s| s.1 * 2.);
        for c in self.circuits.values().filter(|c| c.relay == Some(relay)) {
            if c.peer == peer {
                rtt = c.rtt.unwrap_or(rtt);
            } else {
                projected += if c.active(now) { 0.5 } else { 0.15 };
            }
            if c.active(now) && (c.queued() || c.inflated() || c.slow_windows >= 2) {
                pressure += 1.;
            }
        }
        let load = self
            .loads
            .get(&relay)
            .copied()
            .unwrap_or_default()
            .max(projected * PCM_RATE);
        let pending = self.pending.values().filter(|p| p.relay == relay).count();
        let observed = self.capacity(relay, now);
        let hint = self.advertised(relay, now);
        let advertised = hint
            .and_then(|h| h.capacity_bps)
            .map_or(observed, |n| n as f64);
        // A remote ceiling is only a bounded prior. Verified local rate and
        // current stalls dominate an optimistic advertisement.
        let capacity = if self.recent.contains_key(&relay) {
            observed.max(advertised.min(observed * 2.))
        } else {
            advertised.clamp(PCM_RATE / 8., PCM_RATE * 8.)
        };
        let load = load.max(hint.map_or(0., |h| h.used_bps as f64));
        let demand = load + (1 + pending) as f64 * PCM_RATE;
        let latency = 1. + (rtt / 220.).powi(2);
        // A previously fast link can be congested now. Queueing takes
        // precedence over historical capacity.
        (1. + 0.1 * jitter) * latency * (demand / capacity + pressure)
    }

    pub(super) fn rank(
        &self,
        local: PeerId,
        peer: PeerId,
        addresses: &mut [Multiaddr],
        now: Instant,
    ) {
        // Try each relay once before spending another dial timeout on a
        // different interface of the same server. Preserve endpoint order.
        let mut endpoints = HashMap::new();
        let mut ranked = addresses
            .iter()
            .map(|address| {
                let Some(relay) = relay_id(address) else {
                    return ((false, false, 0, 0), address.clone());
                };
                let failed = self.failures.contains_key(&(peer, relay));
                let index = endpoints.entry(relay).or_insert(0usize);
                let key = (
                    true,
                    failed,
                    *index,
                    self.score(local, peer, relay, now).to_bits(),
                );
                *index += 1;
                (key, address.clone())
            })
            .collect::<Vec<_>>();
        ranked.sort_by_key(|(key, _)| *key);
        for (slot, (_, address)) in addresses.iter_mut().zip(ranked) {
            *slot = address;
        }
    }

    fn expire(&mut self, now: Instant) {
        self.discovered.retain(|_, addresses| {
            addresses.retain(|(at, _)| now.saturating_duration_since(*at) < FRESH);
            !addresses.is_empty()
        });
        self.recent.retain(|_, s| now.duration_since(s.0) < FRESH);
        self.control.retain(|_, s| now.duration_since(s.0) < FRESH);
        self.failures.retain(|_, t| now.duration_since(*t) < RETRY);
        for c in self.circuits.values_mut() {
            if c.relay.map_or(!c.active(now), |relay| {
                !self.failures.contains_key(&(c.peer, relay))
            }) {
                c.failures = 0;
            }
        }
        self.cooldown.retain(|_, t| now < *t);
    }

    fn rejected(&mut self, trial: &Trial, now: Instant, reason: &'static str) {
        self.failures.insert((trial.peer, trial.relay), now);
        self.notices.push_back(
            Event::detail(
                "network.relay_trial_failed",
                "Keeping the existing relay route.",
            )
            .reference("peer", trial.peer)
            .reference("relay", trial.relay)
            .field("reason", reason),
        );
    }

    fn result(&self, trial: &Trial, now: Instant) -> Option<ConnectionId> {
        let old = self.circuits.get(&trial.old)?;
        let new = self.circuits.get(&trial.new)?;
        let age = now.saturating_duration_since(new.opened);
        let fresh = |t: Instant| now.saturating_duration_since(t) <= GRACE;
        let carrying = |t: Instant| new.opened.saturating_duration_since(t) <= GRACE;
        let receiving = old.waiting_for_piece || old.media.is_some_and(carrying);
        let uploading = old.sent.is_some_and(carrying);
        let proven = new.delivery.is_some_and(fresh)
            && (!receiving || (new.media.is_some_and(fresh) && new.rate.is_some()))
            && (!uploading || (new.sent.is_some_and(fresh) && new.requested.is_some_and(fresh)));
        if age >= GRACE
            && proven
            && new.failures == 0
            && !new.stalled
            && let Some(ms) = new.rtt
            && ms <= old.rtt.unwrap_or(350.).max(350.)
        {
            let faster = matches!((old.rate, new.rate), (Some(a), Some(b)) if b > a * 1.25);
            let comparable = (!receiving
                || new
                    .rate
                    .is_some_and(|r| r >= old.rate.unwrap_or(PCM_RATE).min(PCM_RATE) * 0.9))
                && (!uploading
                    || new.flush_ms.unwrap_or(f64::MAX) <= old.flush_ms.unwrap_or(0.) * 1.25 + 30.);
            let less_loaded = old
                .relay
                .is_some_and(|r| self.active(r, now) > self.active(trial.relay, now))
                || ((old.queued() || old.inflated()) && !new.queued() && !new.inflated());
            let latency = old.rtt.is_some_and(|old_ms| ms < old_ms * 0.75);
            if faster
                || (comparable && (less_loaded || latency))
                || old.failures >= 2
                || old.stalled
            {
                return Some(trial.old);
            }
        }
        (age >= TRIAL_TIMEOUT).then_some(trial.new)
    }
}

impl Network {
    pub(in crate::backend) fn capacity_event(
        &mut self,
        event: rr::Event<(), crate::relay_capacity::Report>,
    ) {
        if let rr::Event::Message {
            peer,
            message: rr::Message::Response { response, .. },
            ..
        } = event
            && self.reservations.contains_key(&peer)
            && response.capacity_bps != Some(0)
        {
            self.balance.hints.insert(peer, (Instant::now(), response));
        }
    }
    pub(in crate::backend) fn remember_circuits(&mut self, peer: PeerId, addresses: &[Multiaddr]) {
        // Registration replies can arrive after the first dial has started.
        // Retain only bounded, short-lived circuit options for later trials.
        if self.balance.discovered.len() >= directory::MAX_PEERS
            && !self.balance.discovered.contains_key(&peer)
        {
            return;
        }
        for address in addresses.iter().filter(|a| is_relay_address(a)) {
            let candidates = self.balance.discovered.entry(peer).or_default();
            if let Some((at, _)) = candidates.iter_mut().find(|(_, a)| a == address) {
                *at = Instant::now();
            } else if candidates.len() < 8 {
                candidates.push((Instant::now(), address.clone()));
            }
        }
    }

    pub(super) fn discovered_circuits(&self, peer: PeerId) -> impl Iterator<Item = Multiaddr> + '_ {
        self.balance
            .discovered
            .get(&peer)
            .into_iter()
            .flatten()
            .map(|(_, addr)| addr.clone())
    }

    pub(in crate::backend) fn observe_endpoint(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        endpoint: &libp2p::core::ConnectedPoint,
    ) -> Option<PeerId> {
        self.balance.pending.remove(&id);
        let relay = endpoint_relay(endpoint)?;
        self.balance.opened(id, peer, relay, Instant::now());
        Some(relay)
    }

    pub(in crate::backend) fn circuit_failed(&mut self, id: ConnectionId) {
        self.balance.failed(id);
    }

    // Outgoing media is scheduled per peer, independently of other peers'
    // request IDs. "Have" advertisements must not consume trial turns.
    pub(super) fn media_connection(
        &mut self,
        peer: PeerId,
        avoid: Option<ConnectionId>,
        piece_bytes: Option<u64>,
    ) -> Option<ConnectionId> {
        let direct = !self.degraded(&peer);
        let split = self.media.delivery.assist
            || self.has_parallel(peer)
            || self.balance.trial.as_ref().is_some_and(|t| t.peer == peer);
        let id = self
            .routes
            .get(&peer)?
            .iter()
            .filter(|(id, _)| Some(**id) != avoid)
            .min_by_key(|(id, (is_direct, _))| {
                let trial = self.balance.trial.as_ref().is_some_and(|t| t.peer == peer);
                let cost = self.balance.estimate(
                    **id,
                    self.media.pressure(**id),
                    piece_bytes.unwrap_or(0),
                );
                let last = self.balance.circuits.get(id).map_or(0, |c| c.scheduled);
                (
                    !split && *is_direct != direct,
                    if trial { 0 } else { cost },
                    last,
                    **id,
                )
            })
            .map(|(&id, _)| id)?;
        if piece_bytes.is_some()
            && let Some(c) = self.balance.circuits.get_mut(&id)
        {
            self.balance.sequence += 1;
            c.scheduled = self.balance.sequence;
        }
        Some(id)
    }

    pub(in crate::backend) fn dial_ranked(
        &mut self,
        peer: PeerId,
        mut addresses: Vec<Multiaddr>,
        condition: PeerCondition,
    ) -> Result<(), libp2p::swarm::DialError> {
        if addresses.iter().any(is_relay_address) {
            addresses.extend(self.circuit_options(peer));
        }
        let mut seen = HashSet::new();
        addresses.retain(|a| seen.insert(a.clone()));
        self.balance
            .rank(*self.local_peer_id(), peer, &mut addresses, Instant::now());
        self.dial_next(peer, addresses, condition)
    }

    pub(super) fn dial_next(
        &mut self,
        peer: PeerId,
        mut addresses: Vec<Multiaddr>,
        condition: PeerCondition,
    ) -> Result<(), libp2p::swarm::DialError> {
        // Keep the original ranking on retries. Never reintroduce a failed
        // address, or open multiple competing circuits for the same peer.
        let pending = addresses
            .iter()
            .position(is_relay_address)
            .and_then(|index| {
                let relay = relay_id(&addresses[index])?;
                Some(PendingDial {
                    peer,
                    relay,
                    remaining: addresses.split_off(index + 1),
                    condition,
                })
            });
        let dial = DialOpts::peer_id(peer)
            .condition(condition)
            .addresses(addresses)
            .build();
        let id = dial.connection_id();
        self.dial(dial)?;
        if let Some(p) = pending {
            self.balance.notices.push_back(
                Event::detail(
                    "network.relay_selected",
                    "Selected a relay for a peer dial.",
                )
                .reference("peer", peer)
                .reference("relay", p.relay),
            );
            self.balance.pending.insert(id, p);
        }
        Ok(())
    }

    pub(in crate::backend) fn retry_relay(&mut self, id: ConnectionId) -> bool {
        if let Some(p) = self.balance.pending.remove(&id) {
            self.balance
                .failures
                .insert((p.peer, p.relay), Instant::now());
            return !p.remaining.is_empty()
                && self.dial_next(p.peer, p.remaining, p.condition).is_ok();
        }
        if self.balance.trial.as_ref().is_some_and(|t| t.new == id) {
            let t = self.balance.trial.take().unwrap();
            self.balance.rejected(&t, Instant::now(), "dial");
            return true;
        }
        false
    }

    pub(super) async fn balance_relays(&mut self, now: Instant, ui: &mpsc::Sender<UiEvent>) {
        self.balance.expire(now);
        self.balance.hints.retain(|p, (at, _)| {
            self.reservations.contains_key(p)
                && self.inner.is_connected(p)
                && now - *at < Duration::from_secs(30)
        });
        self.balance
            .refresh
            .retain(|p, _| self.reservations.contains_key(p) && self.inner.is_connected(p));
        for peer in self.reservations.keys() {
            if self.inner.is_connected(peer)
                && self.balance.refresh.get(peer).is_none_or(|t| now >= *t)
            {
                self.balance
                    .refresh
                    .insert(*peer, now + Duration::from_secs(10));
                self.inner.behaviour_mut().capacity.send_request(peer, ());
            }
        }
        while let Some(event) = self.balance.notices.pop_front() {
            send_status(ui, event).await;
        }
        for (&id, c) in &mut self.balance.circuits {
            let (count, oldest, receiving) = self.media.outstanding(id);
            c.waiting_for_piece = receiving;
            c.outstanding = count;
            let age = oldest
                .map(|t| now.saturating_duration_since(t))
                .unwrap_or_default();
            // Application credit delays and a filled playback window cannot
            // establish path congestion. Keep non-player bulk transfers measurable.
            let meaningful = !self.media.supplier_limited(id)
                && (!receiving
                    || self.media.delivery.session.is_none()
                    || self.media.delivery.assist);
            c.backlog = meaningful && count >= 4 && age >= Duration::from_millis(300);
            c.stalled = meaningful && age >= Duration::from_secs(2);
            if !meaningful {
                c.slow_windows = 0;
            }
        }
        if let Some(t) = &self.balance.trial {
            let close = if self
                .routes
                .get(&t.peer)
                .is_some_and(|links| links.len() > 2)
            {
                t.new
            } else if let Some(close) = self.balance.result(t, now) {
                close
            } else {
                return;
            };
            let t = self.balance.trial.take().unwrap();
            if !self.supplementary_slots_full()
                && (self.media.delivery.assist
                    || (self.media.delivery.demand > 0
                        && !self.balance.sufficient(t.old, self.media.delivery.demand)
                        && !self.balance.sufficient(t.new, self.media.delivery.demand)))
                && self.balance.carrying(t.old)
                && self.balance.carrying(t.new)
                && self
                    .balance
                    .circuits
                    .get(&t.new)
                    .is_some_and(|c| c.media.is_some() && c.rtt.is_some() && !c.stalled)
            {
                self.keep_parallel(t.new, t.peer);
                return;
            }
            if self.close_connection(close) && close == t.old {
                self.balance
                    .cooldown
                    .insert(t.peer, now + Duration::from_secs(120));
                send_status(
                    ui,
                    Event::info(
                        "network.relay_switched",
                        "Switched to a better relay after verifying delivery.",
                    )
                    .reference("peer", t.peer)
                    .reference("relay", t.relay),
                )
                .await;
            } else {
                self.balance.rejected(&t, now, "inconclusive");
            }
            return;
        }
        if self.supplementary_slots_full() {
            return;
        }
        let mut candidates = self
            .balance
            .circuits
            .iter()
            .filter_map(|(&id, c)| {
                let relay = c.relay?;
                if !c.active(now)
                    || self.has_parallel(c.peer)
                    || self.media.supplier_limited(id)
                    || (c.waiting_for_piece
                        && self.media.delivery.session.is_some()
                        && !self.media.delivery.assist)
                    || now.saturating_duration_since(c.opened) < GRACE
                    || self.balance.cooldown.contains_key(&c.peer)
                    || self.balance.pending.values().any(|p| p.peer == c.peer)
                    || !self
                        .routes
                        .get(&c.peer)
                        .is_some_and(|r| r.len() == 1 && r.contains_key(&id))
                {
                    return None;
                }
                let reason = if c.failures >= 2 {
                    "failures"
                } else if c.stalled {
                    "stalled"
                } else if c.active(now) && c.slow_windows >= 2 && self.media.delivery.assist {
                    "slow"
                } else if c.active(now) && c.queued() {
                    "queue"
                } else if c.active(now) && c.inflated() && self.media.delivery.assist {
                    "latency"
                } else if c.active(now) && self.balance.active(relay, now) > 1 {
                    "concentrated"
                } else {
                    return None;
                };
                Some((
                    reason == "concentrated",
                    !c.stalled,
                    id,
                    c.peer,
                    relay,
                    reason,
                ))
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable();
        for (spread, _, old, peer, current, reason) in candidates {
            let Some((address, relay)) = self.circuit_addresses(peer).into_iter().find_map(|a| {
                let relay = relay_id(&a)?;
                (relay != current
                    && !self.balance.failures.contains_key(&(peer, relay))
                    && (!spread
                        || self.balance.active(relay, now) + 1 < self.balance.active(current, now)))
                .then_some((a, relay))
            }) else {
                continue;
            };
            let dial = DialOpts::peer_id(peer)
                .condition(PeerCondition::Always)
                .addresses(vec![address])
                .build();
            let trial = Trial {
                peer,
                relay,
                old,
                new: dial.connection_id(),
            };
            self.balance.notices.push_back(
                Event::detail(
                    "network.relay_trial",
                    "Checking another relay for a busy or unhealthy route.",
                )
                .reference("peer", peer)
                .reference("relay", relay)
                .reference("previous", current)
                .field("reason", reason),
            );
            if self.dial(dial).is_ok() {
                self.balance.trial = Some(trial);
            } else {
                self.balance.rejected(&trial, now, "dial");
            }
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> PeerId {
        identity::Keypair::ed25519_from_bytes([n; 32])
            .unwrap()
            .public()
            .to_peer_id()
    }

    fn circuit(relay: PeerId, peer: PeerId) -> Multiaddr {
        format!("/ip4/127.0.0.1/tcp/1234/p2p/{relay}/p2p-circuit/p2p/{peer}")
            .parse()
            .unwrap()
    }

    #[test]
    fn capacity_hints_expire_and_cannot_override_local_congestion() {
        let now = Instant::now();
        let (me, peer, a) = (id(1), id(2), id(3));
        let mut b = Balance::default();
        let cold = b.score(me, peer, a, now);
        let mut report = crate::relay_capacity::Report {
            capacity_bps: Some(25000000),
            configured: true,
            ..Default::default()
        };
        b.hints.insert(a, (now, report));
        assert!(b.score(me, peer, a, now) < cold);
        assert_eq!(b.score(me, peer, a, now + Duration::from_secs(30)), cold);
        report.used_bps = 24900000;
        b.hints.insert(a, (now, report));
        assert!(b.score(me, peer, a, now) > cold);
        b.hints.clear();
        assert_eq!(b.score(me, peer, a, now), cold);
    }

    #[test]
    fn stable_distribution_weights_audio_capacity_and_latency() {
        let now = Instant::now();
        let (local, a, b) = (id(1), id(2), id(3));
        let mut balance = Balance::default();
        let peers: Vec<_> = (4..104).map(id).collect();
        let winners = |balance: &Balance| {
            peers
                .iter()
                .filter(|&&peer| {
                    let score = balance.score(local, peer, a, now);
                    assert_eq!(score, balance.score(peer, local, a, now));
                    score < balance.score(local, peer, b, now)
                })
                .count()
        };
        let cold = winners(&balance);
        assert!((25..75).contains(&cold));
        balance.recent.insert(a, (now, PCM_RATE * 5.));
        assert!(winners(&balance) > cold);
        balance.recent.clear();
        balance.control.insert(a, (now, 400.));
        assert!(winners(&balance) < cold);
        balance.expire(now + FRESH);
        assert_eq!(winners(&balance), cold);
    }

    #[test]
    fn simultaneous_cold_dials_spread_across_similar_latency_relays() {
        let mut balance = Balance::default();
        let now = Instant::now();
        let local = id(1);
        let relays = [id(2), id(3), id(4)];
        let mut chosen = HashSet::new();
        for (i, relay) in relays.iter().enumerate() {
            balance.control.insert(*relay, (now, 45. + i as f64));
        }
        for i in 5..8 {
            let peer = id(i);
            let mut addresses = relays.map(|r| circuit(r, peer));
            balance.rank(local, peer, &mut addresses, now);
            let relay = relay_id(&addresses[0]).unwrap();
            assert!(chosen.insert(relay));
            balance.pending.insert(
                ConnectionId::new_unchecked(i as usize),
                PendingDial {
                    peer,
                    relay,
                    remaining: vec![],
                    condition: PeerCondition::DisconnectedAndNotDialing,
                },
            );
        }
    }

    #[test]
    fn verified_rates_distinguish_three_twelve_and_two_hundred_mbps() {
        let mut b = Balance::default();
        let start = Instant::now();
        let now = start + Duration::from_secs(1);
        let relays = [id(1), id(2), id(3)];
        for (i, mbps) in [3, 12, 200].into_iter().enumerate() {
            let connection = ConnectionId::new_unchecked(i);
            b.opened(connection, id(10 + i as u8), relays[i], start);
            b.control.insert(relays[i], (now, 50. + i as f64));
            b.media(connection, start, mbps * 125000, now);
            assert_eq!(b.capacity(relays[i], now), (mbps * 125000) as f64);
        }
        let rank = |b: &Balance| {
            let mut addrs = relays.map(|r| circuit(r, id(8)));
            b.rank(id(7), id(8), &mut addrs, now);
            addrs.map(|a| relay_id(&a).unwrap())
        };
        assert_eq!(rank(&b), [relays[2], relays[1], relays[0]]);
        b.load(
            relays[2],
            &crate::core::TrafficRates {
                tx: 25_000_000,
                ..Default::default()
            },
        );
        assert_eq!(rank(&b)[0], relays[1]);
        b.load(relays[2], &Default::default());
        assert_eq!(rank(&b)[0], relays[2]);
        let late = now + Duration::from_secs(20);
        b.media(
            ConnectionId::new_unchecked(2),
            late,
            8192,
            late + Duration::from_secs(1),
        );
        assert!(b.capacity(relays[2], late + Duration::from_secs(1)) > 10_000_000.);
        b.expire(now + FRESH);
        assert_eq!(b.capacity(relays[2], now + FRESH), PCM_RATE);
    }

    #[test]
    fn learns_aggregate_capacity_only_from_verified_pieces() {
        let mut b = Balance::default();
        let start = Instant::now();
        let at = start + Duration::from_secs(1);
        let relay = id(4);
        for i in 1..=2 {
            let connection = ConnectionId::new_unchecked(i);
            b.opened(connection, id(i as u8), relay, start);
            b.media(connection, start, 150000, at);
        }
        b.load(
            relay,
            &crate::core::TrafficRates {
                rx: 9_000_000,
                ..Default::default()
            },
        );
        b.sample_verified(at, at - start);
        assert_eq!(b.capacity(relay, at), 300000.);
        assert!(b.verified.is_empty());
    }

    #[test]
    fn upload_concentration_needs_bidirectional_proof_and_a_healthy_candidate() {
        let mut b = Balance::default();
        let start = Instant::now();
        let (a, other, candidate) = (
            ConnectionId::new_unchecked(1),
            ConnectionId::new_unchecked(2),
            ConnectionId::new_unchecked(3),
        );
        let t = Trial {
            peer: id(1),
            relay: id(4),
            old: a,
            new: candidate,
        };
        b.opened(a, t.peer, id(3), start);
        b.opened(other, id(2), id(3), start);
        b.opened(candidate, t.peer, t.relay, start);
        let at = start + GRACE;
        for c in [a, other, candidate] {
            b.ping(
                c,
                b.circuits[&c].peer,
                false,
                Some(Duration::from_millis(75)),
            );
            b.requested(c, at - Duration::from_secs(1));
            b.sent(c, at - Duration::from_millis(200), at);
        }
        assert!(b.recent.is_empty(), "uploads cannot prove receive capacity");
        assert_eq!(b.result(&t, at), None);
        b.requested(candidate, at);
        b.circuits.get_mut(&candidate).unwrap().stalled = true;
        assert_eq!(b.result(&t, at), None);
        b.circuits.get_mut(&candidate).unwrap().stalled = false;
        assert_eq!(b.result(&t, at), Some(a));
        b.closed(other);
        assert_eq!(b.result(&t, at), None);
        b.circuits.get_mut(&a).unwrap().stalled = true;
        assert_eq!(b.result(&t, at), Some(a));
        b.rejected(&t, at, "inconclusive");
        assert!(!b.cooldown.contains_key(&t.peer));
        assert!(b.failures.contains_key(&(t.peer, t.relay)));
        b.expire(at + RETRY);
        assert!(b.failures.is_empty());
    }

    #[test]
    fn callers_try_both_relays_before_repeating_an_endpoint_group() {
        let (local, peer, a, b) = (id(1), id(2), id(3), id(4));
        let mut routes = [
            circuit(a, peer),
            circuit(a, peer),
            circuit(b, peer),
            circuit(b, peer),
        ];
        Balance::default().rank(local, peer, &mut routes, Instant::now());
        assert_ne!(relay_id(&routes[0]), relay_id(&routes[1]));
        assert_eq!(routes[0], routes[2]);
        assert_eq!(routes[1], routes[3]);
    }

    #[test]
    fn direct_precedes_ranked_circuits_and_a_failed_route_remains_available() {
        let (local, peer, a, b) = (id(1), id(2), id(3), id(4));
        let mut balance = Balance::default();
        let now = Instant::now();
        let direct: Multiaddr = "/ip4/127.0.0.1/tcp/42".parse().unwrap();
        let mut routes = [circuit(a, peer), direct.clone(), circuit(b, peer)];
        balance.failures.insert((peer, a), now);
        balance.rank(local, peer, &mut routes, now);
        assert_eq!(routes, [direct, circuit(b, peer), circuit(a, peer)]);
    }

    #[test]
    fn relay_trial_needs_actual_delivery_and_time_to_compare_audio() {
        let mut balance = Balance::default();
        let start = Instant::now();
        let (peer, a, b) = (id(1), id(2), id(3));
        let old = ConnectionId::new_unchecked(1);
        let new = ConnectionId::new_unchecked(2);
        let trial = Trial {
            peer,
            relay: b,
            old,
            new,
        };
        balance.opened(old, peer, a, start);
        balance.opened(new, peer, b, start);
        let tick = Duration::from_secs(1);
        for i in 0..2 {
            balance.media(old, start + i * tick, 48_000, start + (i + 1) * tick);
        }
        assert_eq!(balance.circuits[&old].slow_windows, 2);
        balance.ping(old, peer, false, Some(Duration::from_millis(450)));
        balance.ping(new, peer, false, Some(Duration::from_millis(60)));
        assert_eq!(balance.result(&trial, start + GRACE), None);
        assert_eq!(balance.result(&trial, start + 25 * tick), Some(new));
        balance.delivered(new, start + 4 * tick);
        assert_eq!(balance.result(&trial, start + GRACE), None);
        balance.media(new, start + 6 * tick, 320_000, start + 7 * tick);
        assert_eq!(balance.result(&trial, start + 8 * tick), None);
        assert_eq!(balance.result(&trial, start + GRACE), Some(old));
        balance.trial = Some(trial);
        balance.closed(old);
        assert!(balance.trial.is_none());
        assert!(balance.circuits.contains_key(&new));
    }
}
