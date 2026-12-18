//! Foreground measurements are local to the receiver. None enter room truth.
use crate::local_audio::{Descriptor, Hash};
use libp2p::{PeerId, swarm::ConnectionId};
use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Default, Clone)]
pub(crate) struct Policy {
    pub root: Hash,
    pub concurrency: usize,
    pub extra_ms: u64,
    pub pause_speculation: bool,
    pub opus: Option<Descriptor>,
    pub later_window: Option<[u64; 2]>,
}

#[derive(Default)]
pub(crate) struct Controller {
    pub descriptor: Option<Descriptor>,
    pub session: Option<(String, Option<String>)>,
    pub ahead: u64,
    pub falling: bool,
    drain_ms_per_sec: u64,
    pub rate: u64,
    pub demand: u64,
    pub suppliers: usize,
    pub shortfall: Option<u64>,
    pub assist: bool,
    struggling: Option<Instant>,
    assisting_since: Option<Instant>,
    pub last_progress: Option<Instant>,
    pub last_report: Option<Instant>,
    pub spare_since: Option<Instant>,
    pub duplicates: u64,
    pub verified: u64,
    progress: Option<(Instant, u64)>,
    active: Option<Instant>,
    last_healthy: Option<Instant>,
    samples: VecDeque<(Instant, PeerId, ConnectionId, u64, u64)>,
    recent: VecDeque<u64>,
    pub p95_ms: u64,
    pub rtt_ms: u64,
    pub outstanding: u64,
}

impl Controller {
    pub fn begin(&mut self, d: &Descriptor) {
        if self
            .descriptor
            .as_ref()
            .is_none_or(|old| old.info.root != d.info.root)
        {
            *self = Self {
                session: self.session.take(),
                descriptor: Some(d.clone()),
                demand: ((d.info.length as u128 * 1000).div_ceil(d.info.duration_ms as u128))
                    as u64,
                ..Default::default()
            };
        }
    }
    pub fn record(
        &mut self,
        at: Instant,
        peer: PeerId,
        id: ConnectionId,
        index: u64,
        bytes: u64,
        latency: u64,
    ) {
        if self.recent.contains(&index) {
            self.duplicates += bytes;
            return;
        }
        self.verified += bytes;
        self.recent.push_back(index);
        if self.recent.len() > 256 {
            self.recent.pop_front();
        }
        self.last_progress = Some(at);
        self.samples.push_back((at, peer, id, bytes, latency));
    }
    pub fn coverage(&mut self, now: Instant, ahead: u64, playing: bool) {
        self.ahead = ahead;
        if self
            .progress
            .is_none_or(|(at, _)| now - at >= Duration::from_secs(1))
        {
            self.drain_ms_per_sec = self.progress.filter(|_| playing).map_or(0, |(at, last)| {
                last.saturating_sub(ahead).saturating_mul(1000)
                    / (now - at).as_millis().max(1) as u64
            });
            self.falling = self.drain_ms_per_sec > 200;
            self.progress = Some((now, ahead));
        }
    }
    pub fn rate_for(&self, id: ConnectionId) -> u64 {
        self.samples
            .iter()
            .filter(|s| s.2 == id)
            .map(|s| s.3)
            .sum::<u64>()
            / 3
    }
    // A wall-clock window includes unsuccessful requests and gaps between retries.
    // A full buffer or a cached opening is not evidence of congestion.
    pub fn update(&mut self, now: Instant, pending: bool, rtt: u64, outstanding: u64) {
        self.outstanding = outstanding;
        self.rtt_ms = rtt;
        self.samples.retain(|s| now - s.0 < Duration::from_secs(3));
        self.rate = self.samples.iter().map(|s| s.3).sum::<u64>() / 3;
        self.suppliers = self
            .samples
            .iter()
            .map(|s| s.1)
            .collect::<HashSet<_>>()
            .len();
        let mut delays = self.samples.iter().map(|s| s.4).collect::<Vec<_>>();
        delays.sort_unstable();
        if !delays.is_empty() {
            self.p95_ms = delays[(delays.len() * 95).div_ceil(100) - 1];
        }
        if !pending
            && self
                .last_progress
                .is_none_or(|at| now - at > Duration::from_millis(500))
        {
            self.active = None;
            self.falling = false;
            self.drain_ms_per_sec = 0;
            self.struggling = None;
            self.shortfall = None;
            self.assist = false;
            self.assisting_since = None;
            self.last_healthy = None;
            return;
        }
        if self.demand == 0 {
            return;
        }
        let start = *self.active.get_or_insert(now);
        let age = now - start;
        let stalled = pending
            && now - self.last_progress.unwrap_or(start).max(start) >= Duration::from_secs(2);
        let low = self.rate < self.demand && (self.ahead < 15_000 || self.falling);
        if low || stalled {
            self.spare_since = None;
            let since = *self
                .struggling
                .get_or_insert(start.max(self.last_healthy.unwrap_or(start)));
            self.assist = stalled
                || now - since >= Duration::from_secs(3)
                || (self.falling && age >= Duration::from_secs(1));
            if self.assist {
                // Reserve the full recovery period for trying other suppliers and
                // measuring the combination. Detection time precedes recovery.
                self.assisting_since.get_or_insert(now);
            }
        } else {
            self.last_healthy = Some(now);
            self.struggling = None;
            self.assist = false;
            self.assisting_since = None;
            if self.rate > self.demand * 5 / 4 || self.ahead >= 20_000 {
                self.spare_since.get_or_insert(now);
            } else {
                self.spare_since = None;
            }
        }
        self.shortfall = (self.assist && low && age >= Duration::from_secs(3))
            .then(|| (self.demand - self.rate).div_ceil(1024));
    }
    pub fn needs_opus(&self, now: Instant) -> bool {
        self.assist
            && self.rate < self.demand
            && (self
                .assisting_since
                .is_some_and(|t| now - t >= Duration::from_secs(8))
                || (self
                    .struggling
                    .is_some_and(|t| now - t >= Duration::from_secs(3))
                    && self.falling
                    && self.ahead < self.drain_ms_per_sec * 5))
    }
    pub fn policy(&self) -> Policy {
        let delay = self.rtt_ms.max(self.p95_ms);
        let target = if self.ahead < 12_000 || self.assist {
            2
        } else {
            1
        };
        let size = self
            .descriptor
            .as_ref()
            .and_then(|d| d.piece_len(0))
            .unwrap_or(48000)
            .max(1);
        // Completion time includes serialization behind our own outstanding
        // requests. Feeding the entire queue delay back into the pipeline can
        // pin all 16 slots to one slow circuit as another comes online. Allow
        // one piece of playback time above RTT for processing and jitter.
        // The decoded buffer still accounts for the full observed delay.
        let piece_ms = size.saturating_mul(1000).div_ceil(self.demand.max(1));
        let pipeline_delay = delay.min(self.rtt_ms.saturating_add(piece_ms));
        let bytes = self
            .demand
            .saturating_mul(pipeline_delay)
            .saturating_mul(target)
            / 1000;
        Policy {
            root: self
                .descriptor
                .as_ref()
                .map(|d| d.info.root)
                .unwrap_or_default(),
            concurrency: (bytes.div_ceil(size) + 2).clamp(4, 16) as usize,
            extra_ms: (delay.saturating_mul(2)
                + if self.assist || self.falling { 5000 } else { 0 })
            .min(15000),
            pause_speculation: self.assist
                || self.falling
                || (self.outstanding > 0 && self.rate < self.demand * 5 / 4),
            opus: None,
            later_window: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn latency_scales_the_pipeline_only_with_demand() {
        let now = Instant::now();
        let mut c = Controller {
            demand: 192000,
            ..Default::default()
        };
        c.update(now, true, 1200, 48000);
        assert_eq!(c.policy().concurrency, 12);
        assert!(!c.assist);
        c.update(now + Duration::from_secs(2), true, 1200, 48000);
        assert!(c.assist);
        assert!(!c.needs_opus(now + Duration::from_secs(2)));
        assert!(!c.needs_opus(now + Duration::from_secs(8)));
        assert!(c.needs_opus(now + Duration::from_secs(10)));
        c.update(now + Duration::from_secs(11), false, 1200, 0);
        assert!(!c.assist && c.shortfall.is_none());
    }
    #[test]
    fn a_slow_queue_does_not_consume_the_entire_pipeline() {
        let mut c = Controller {
            demand: 192_000,
            rtt_ms: 60,
            p95_ms: 1_600,
            assist: true,
            ..Default::default()
        };
        let first = c.policy();
        // Even if four 48 kB replies are serialized over a 1 Mbps path,
        // leave room to schedule the next pieces on an additional route.
        assert_eq!(first.concurrency, 5);
        c.p95_ms = 6_000;
        assert_eq!(c.policy().concurrency, first.concurrency);
        assert!(c.policy().extra_ms > first.extra_ms);
        c.rtt_ms = 1_500;
        assert_eq!(c.policy().concurrency, 16);
    }

    #[test]
    fn imminent_exhaustion_shortens_recovery_but_a_full_buffer_is_idle() {
        let t = Instant::now();
        let mut c = Controller {
            demand: 192000,
            ..Default::default()
        };
        c.coverage(t, 6000, true);
        c.update(t, true, 80, 48000);
        c.coverage(t + Duration::from_secs(3), 3000, true);
        c.update(t + Duration::from_secs(3), true, 80, 48000);
        assert!(c.needs_opus(t + Duration::from_secs(3)));
        assert!(c.policy().pause_speculation);
        c.coverage(t + Duration::from_secs(4), 30000, true);
        c.update(t + Duration::from_secs(4), false, 80, 0);
        assert!(!c.policy().pause_speculation && !c.assist);
    }
    #[test]
    fn two_paths_contribute_once_and_idle_does_not_show_deficit() {
        let t = Instant::now();
        let mut c = Controller {
            demand: 192000,
            ..Default::default()
        };
        let p = PeerId::random();
        c.update(t, true, 70, 1);
        for i in 0..15 {
            let id = ConnectionId::new_unchecked(i % 2);
            c.record(
                t + Duration::from_millis(200 * i as u64 + 100),
                p,
                id,
                i as u64,
                48000,
                80,
            );
        }
        c.record(
            t + Duration::from_secs(3),
            p,
            ConnectionId::new_unchecked(2),
            2,
            48000,
            90,
        );
        c.update(t + Duration::from_secs(3), true, 50, 0);
        assert_eq!((c.rate, c.duplicates, c.suppliers), (240000, 48000, 1));
        assert!(!c.assist);
        c.update(t + Duration::from_secs(7), false, 1000, 0);
        assert_eq!((c.rate, c.shortfall), (0, None));
    }
}
