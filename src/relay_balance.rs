//! Local, connection-specific observations. No speed tests or directory changes.
use super::*;
use libp2p::swarm::ConnectionId;
use sha2::{Digest, Sha256};

const FRESH: Duration = Duration::from_secs(90);
const GRACE: Duration = Duration::from_secs(10);
const PCM_RATE: f64 = crate::buffered_audio::BYTES_PER_MS as f64 * 1000.;

#[derive(Default)]
pub(super) struct Balance {
    circuits: HashMap<ConnectionId, Circuit>,
    control: HashMap<PeerId, (Instant, f64)>,
    recent: HashMap<PeerId, (Instant, f64)>,
    failures: HashMap<(PeerId, PeerId), Instant>,
    cooldown: HashMap<PeerId, Instant>,
    trial: Option<Trial>,
    fallback: HashMap<ConnectionId, (PeerId, Vec<Multiaddr>)>,
}

struct Trial {
    peer: PeerId,
    relay: PeerId,
    old: ConnectionId,
    new: ConnectionId,
}

struct Circuit {
    peer: PeerId,
    relay: PeerId,
    opened: Instant,
    rtt: Option<f64>,
    delivery: Option<Instant>,
    media: Option<Instant>,
    sent: Option<Instant>,
    // Average verified payload over busy intervals, including overlapping reads once.
    window: Option<(Instant, usize)>,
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

impl Balance {
    fn opened(&mut self, id: ConnectionId, peer: PeerId, relay: PeerId, now: Instant) {
        self.circuits.insert(
            id,
            Circuit {
                peer,
                relay,
                opened: now,
                rtt: None,
                delivery: None,
                media: None,
                sent: None,
                window: None,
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
            self.trial = None;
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
        } else if relay {
            let value = smooth(self.control.get(&peer).map(|s| s.1), ms);
            self.control.insert(peer, (Instant::now(), value));
        }
    }

    pub(super) fn failed(&mut self, id: ConnectionId) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.failures = c.failures.saturating_add(1);
            self.failures.insert((c.peer, c.relay), Instant::now());
        }
    }

    pub(super) fn delivered(&mut self, id: ConnectionId, now: Instant) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.delivery = Some(now);
        }
    }

    pub(super) fn sent(&mut self, id: ConnectionId, now: Instant) {
        if let Some(c) = self.circuits.get_mut(&id) {
            c.sent = Some(now);
        }
    }

    pub(super) fn media(&mut self, id: ConnectionId, start: Instant, bytes: usize, now: Instant) {
        let Some(c) = self.circuits.get_mut(&id) else {
            return;
        };
        if c.media
            .is_some_and(|last| now.duration_since(last) >= FRESH)
        {
            c.rate = None;
            c.slow_windows = 0;
        }
        if c.media
            .is_none_or(|last| start.saturating_duration_since(last) > Duration::from_millis(500))
        {
            c.window = Some((start, 0));
        }
        c.delivery = Some(now);
        c.media = Some(now);
        c.failures = 0;
        let (since, total) = c.window.get_or_insert((start, 0));
        *total += bytes;
        let elapsed = now.duration_since(*since);
        if elapsed >= Duration::from_secs(1) {
            let rate = smooth(c.rate, *total as f64 / elapsed.as_secs_f64());
            c.rate = Some(rate);
            c.slow_windows = if rate < PCM_RATE {
                c.slow_windows.saturating_add(1)
            } else {
                0
            };
            c.window = Some((now, 0));
            let observed = smooth(self.recent.get(&c.relay).map(|s| s.1), rate);
            self.recent.insert(c.relay, (now, observed));
        }
    }

    // Weighted rendezvous hashing gives both ends the same stable distribution
    // on cold start. Multiple IP addresses do not give a relay extra votes.
    fn score(&self, local: PeerId, peer: PeerId, relay: PeerId, now: Instant) -> f64 {
        let hash = Sha256::new()
            .chain_update(local.min(peer).to_bytes())
            .chain_update(local.max(peer).to_bytes())
            .chain_update(relay.to_bytes())
            .finalize();
        let bucket = u32::from_be_bytes(hash[..4].try_into().unwrap());
        let random = (bucket as f64 + 1.) / (u32::MAX as f64 + 2.);
        let mut load = 0.;
        let mut rtt = self.control.get(&relay).map_or(120., |s| s.1 * 2.);
        for c in self.circuits.values().filter(|c| c.relay == relay) {
            if c.peer == peer {
                rtt = c.rtt.unwrap_or(rtt);
            } else {
                load += if c
                    .media
                    .max(c.sent)
                    .is_some_and(|t| now.duration_since(t) < GRACE)
                {
                    1.
                } else {
                    0.15
                };
            }
        }
        let capacity = self
            .recent
            .get(&relay)
            .map_or(1., |s| (s.1 / PCM_RATE).clamp(0.1, 3.));
        let latency = 1. + (rtt / 220.).powi(2);
        -random.ln() * latency * (1. + load) / capacity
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
        self.recent.retain(|_, s| now.duration_since(s.0) < FRESH);
        self.control.retain(|_, s| now.duration_since(s.0) < FRESH);
        self.failures.retain(|_, t| now.duration_since(*t) < FRESH);
        for c in self.circuits.values_mut() {
            if !self.failures.contains_key(&(c.peer, c.relay)) {
                c.failures = 0;
            }
        }
        self.cooldown.retain(|_, t| now < *t);
    }

    fn result(&self, trial: &Trial, now: Instant) -> Option<ConnectionId> {
        let old = self.circuits.get(&trial.old)?;
        let new = self.circuits.get(&trial.new)?;
        let age = now.duration_since(new.opened);
        let proven = new.delivery.is_some_and(|t| now.duration_since(t) <= GRACE);
        if age >= GRACE
            && proven
            && new.failures == 0
            && let Some(ms) = new.rtt
        {
            let faster = match (old.rate, new.rate) {
                (Some(a), Some(b)) => b > a * 1.25 && ms <= 350.,
                _ => false,
            };
            let lower_latency = old.rtt.is_some_and(|old_ms| ms < old_ms * 0.75)
                && new.rate.is_none_or(|r| r >= PCM_RATE);
            let carrying_audio = old
                .media
                .is_some_and(|t| new.opened.saturating_duration_since(t) <= GRACE);
            if (!carrying_audio
                || (new.rate.is_some() && new.media.is_some_and(|t| now.duration_since(t) < GRACE)))
                && (faster || lower_latency || old.failures >= 2)
            {
                return Some(trial.old);
            }
        }
        (age >= Duration::from_secs(25)).then_some(trial.new)
    }
}

impl Network {
    pub(in crate::backend) fn observe_endpoint(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        endpoint: &libp2p::core::ConnectedPoint,
    ) -> Option<PeerId> {
        self.balance.fallback.remove(&id);
        let address = match endpoint {
            libp2p::core::ConnectedPoint::Dialer { address, .. } => address,
            libp2p::core::ConnectedPoint::Listener { local_addr, .. } => local_addr,
        };
        let relay = relay_id(address)?;
        self.balance.opened(id, peer, relay, Instant::now());
        Some(relay)
    }

    pub(in crate::backend) fn circuit_failed(&mut self, id: ConnectionId) {
        self.balance.failed(id);
    }

    pub(in crate::backend) fn dial_ranked(
        &mut self,
        peer: PeerId,
        mut addresses: Vec<Multiaddr>,
        condition: PeerCondition,
    ) -> Result<(), libp2p::swarm::DialError> {
        self.balance
            .rank(*self.local_peer_id(), peer, &mut addresses, Instant::now());
        let direct = addresses
            .iter()
            .take_while(|a| !is_relay_address(a))
            .count();
        let mut opts = DialOpts::peer_id(peer).condition(condition);
        // Race direct transports normally. Don't race every circuit and undo
        // the weighting. Keep all other relays for an immediate failed-dial retry.
        let fallback = if direct == 0 {
            opts = opts.override_dial_concurrency_factor(std::num::NonZeroU8::MIN);
            Vec::new()
        } else if addresses.len() > direct + 1 {
            addresses.split_off(direct + 1)
        } else {
            Vec::new()
        };
        let dial = opts.addresses(addresses).build();
        let id = dial.connection_id();
        self.dial(dial)?;
        if !fallback.is_empty() {
            self.balance.fallback.insert(id, (peer, fallback));
        }
        Ok(())
    }

    pub(in crate::backend) fn retry_relay(&mut self, id: ConnectionId) -> bool {
        if let Some((peer, addresses)) = self.balance.fallback.remove(&id) {
            return self
                .dial_ranked(peer, addresses, PeerCondition::DisconnectedAndNotDialing)
                .is_ok();
        }
        if self.balance.trial.as_ref().is_some_and(|t| t.new == id) {
            let t = self.balance.trial.take().unwrap();
            self.balance
                .failures
                .insert((t.peer, t.relay), Instant::now());
            return true;
        }
        false
    }

    pub(super) async fn balance_relays(&mut self, now: Instant, ui: &mpsc::Sender<UiEvent>) {
        self.balance.expire(now);
        if let Some(t) = &self.balance.trial {
            let close = if self
                .routes
                .get(&t.peer)
                .is_some_and(|links| links.len() > 2)
            {
                // A direct promotion or a concurrent trial takes precedence.
                t.new
            } else if let Some(close) = self.balance.result(t, now) {
                close
            } else {
                return;
            };
            let t = self.balance.trial.take().unwrap();
            if self.close_connection(close) && close == t.old {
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
            }
            return;
        }
        if self
            .network_info()
            .connection_counters()
            .num_pending_outgoing()
            != 0
        {
            return;
        }
        for (&old, c) in &self.balance.circuits {
            let peer = c.peer;
            if now.duration_since(c.opened) < GRACE
                || self.balance.cooldown.contains_key(&peer)
                || !self
                    .routes
                    .get(&peer)
                    .is_some_and(|r| r.len() == 1 && r.contains_key(&old))
            {
                continue;
            }
            // A receiver can react to slow audio. For RTT alone only one end probes.
            let slow =
                c.slow_windows >= 2 && c.media.is_some_and(|t| now.duration_since(t) < GRACE);
            if !slow
                && c.failures < 2
                && !(*self.local_peer_id() < peer && c.rtt.is_some_and(|ms| ms > 300.))
            {
                continue;
            }
            let Some((address, relay)) = self.circuit_addresses(peer).into_iter().find_map(|a| {
                let relay = relay_id(&a)?;
                (relay != c.relay && !self.balance.failures.contains_key(&(peer, relay)))
                    .then_some((a, relay))
            }) else {
                continue;
            };
            let dial = DialOpts::peer_id(peer)
                .condition(PeerCondition::Always)
                .addresses(vec![address])
                .build();
            let new = dial.connection_id();
            self.balance
                .cooldown
                .insert(peer, now + Duration::from_secs(120));
            if self.dial(dial).is_ok() {
                self.balance.trial = Some(Trial {
                    peer,
                    relay,
                    old,
                    new,
                });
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
        balance.recent.insert(b, (now, PCM_RATE / 5.));
        assert!(winners(&balance) > cold);
        balance.recent.clear();
        balance.control.insert(a, (now, 400.));
        assert!(winners(&balance) < cold);
        balance.expire(now + FRESH);
        assert_eq!(winners(&balance), cold);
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
