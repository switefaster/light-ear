use std::collections::{HashMap, HashSet};
use std::time::Duration;

use tokio::time::Instant;

use crate::core::{PlaybackBufferStatusKind, PlaybackCacheStatus, PlaybackCacheView};
use crate::media_cache::{LOW_WATERMARK_MS, covers_track_end};
use crate::music_state::majority_threshold;

const LOSS_GRACE: Duration = Duration::from_secs(3);
const STALE_AFTER: Duration = Duration::from_secs(5);
const PUBLISH_MIN_INTERVAL: Duration = Duration::from_secs(1);

impl PlaybackCacheView {
    pub(crate) fn ready_through_track_end(&self, decoder_finished: bool) -> bool {
        self.status == PlaybackCacheStatus::Ready
            && self.buffered_until_ms > self.buffered_from_ms
            && covers_track_end(self.buffered_until_ms, self.duration_ms, decoder_finished)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PlaybackHealthStatus {
    pub(crate) status: PlaybackBufferStatusKind,
    pub(crate) buffered_until_ms: Option<u64>,
    updated_at: Instant,
    sequence: u64,
}

#[derive(Debug, Default)]
pub(crate) struct PlaybackHealth {
    session_id: Option<String>,
    statuses: HashMap<String, PlaybackHealthStatus>,
    published_statuses: HashMap<String, PlaybackHealthStatus>,
    loss_since: Option<Instant>,
    paused_for_loss: bool,
    last_refresh_request: Option<Instant>,
    refresh_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlaybackHealthDecision {
    Stable { healthy: usize, threshold: usize },
    MajorityLost { healthy: usize, threshold: usize },
}

#[derive(Debug, Default)]
pub(crate) struct HealthGaps {
    pub missing: usize,
    pub not_ready: usize,
    pub stale_ready: usize,
    pub short_ready: usize,
}

impl PlaybackHealth {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn reset_session(&mut self, session_id: &str) {
        if self.session_id.as_deref() == Some(session_id) {
            return;
        }
        self.clear();
        self.session_id = Some(session_id.to_string());
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    // A readiness vote can arrive before the first health report. Never let a
    // delayed vote overwrite a newer playback window or a real underrun.
    pub(crate) fn seed_ready(&mut self, session_id: &str, peer_id: &str, end: u64, now: Instant) {
        self.reset_session(session_id);
        if !self.statuses.contains_key(peer_id) {
            self.mark_status(
                session_id,
                peer_id,
                PlaybackBufferStatusKind::Ready,
                Some(end),
                now,
            );
        }
    }

    fn mark_status(
        &mut self,
        session_id: &str,
        peer_id: &str,
        status: PlaybackBufferStatusKind,
        buffered_until_ms: Option<u64>,
        now: Instant,
    ) {
        self.mark_remote_status(
            session_id,
            peer_id,
            status,
            buffered_until_ms,
            now,
            0,
            false,
        );
    }

    pub(crate) fn mark_remote_status(
        &mut self,
        session_id: &str,
        peer_id: &str,
        status: PlaybackBufferStatusKind,
        buffered_until_ms: Option<u64>,
        now: Instant,
        sequence: u64,
        request_refresh: bool,
    ) {
        self.reset_session(session_id);
        // The two gossip trees can deliver consecutive reports in either order.
        // A newer report may legitimately shrink the window after a seek.
        if self
            .statuses
            .get(peer_id)
            .is_some_and(|old| old.sequence != 0 && sequence <= old.sequence)
        {
            return;
        }
        self.refresh_pending |= request_refresh;
        self.statuses.insert(
            peer_id.to_string(),
            PlaybackHealthStatus {
                status,
                buffered_until_ms,
                updated_at: now,
                sequence,
            },
        );
    }

    /// Ask for current windows during the existing grace period. Never extend
    /// the deadline while waiting for a reply or poll a healthy room.
    pub(crate) fn take_refresh_request(
        &mut self,
        local: &str,
        now: Instant,
    ) -> Option<PlaybackHealthStatus> {
        self.loss_since?;
        if self.paused_for_loss
            || self
                .last_refresh_request
                .is_some_and(|at| now.saturating_duration_since(at) < LOSS_GRACE)
        {
            return None;
        }
        let local = self.statuses.get(local)?.clone();
        self.last_refresh_request = Some(now);
        Some(local)
    }

    pub(crate) fn retry_ready(&mut self) {
        self.refresh_pending = true;
    }

    pub(crate) fn mark_local_status_for_publish(
        &mut self,
        session_id: &str,
        peer_id: &str,
        status: PlaybackBufferStatusKind,
        buffered_until_ms: Option<u64>,
        now: Instant,
        ready_through_end: bool,
    ) -> bool {
        self.reset_session(session_id);
        let next = PlaybackHealthStatus {
            status,
            buffered_until_ms,
            updated_at: now,
            sequence: 0,
        };
        let should_publish = self.published_statuses.get(peer_id).is_none_or(|previous| {
            let interval_elapsed =
                now.saturating_duration_since(previous.updated_at) >= PUBLISH_MIN_INTERVAL;
            let buffer_advanced = previous
                .buffered_until_ms
                .zip(next.buffered_until_ms)
                .is_none_or(|(previous, next)| next > previous);
            previous.status != next.status
                || ((interval_elapsed || ready_through_end) && buffer_advanced)
        });

        self.statuses.insert(peer_id.to_string(), next.clone());
        if should_publish {
            self.refresh_pending = false;
            self.published_statuses.insert(peer_id.to_string(), next);
        }
        should_publish
    }

    /// A fast decoder can fill its window and go idle inside one publish
    /// interval. Send the last coalesced advance even if no more packets arrive.
    pub(crate) fn take_pending_ready(
        &mut self,
        session_id: &str,
        peer_id: &str,
        now: Instant,
    ) -> Option<u64> {
        if self.session_id.as_deref() != Some(session_id) {
            return None;
        }
        let latest = self.statuses.get(peer_id)?;
        let sent = self.published_statuses.get_mut(peer_id)?;
        let until = latest.buffered_until_ms?;
        if latest.status != PlaybackBufferStatusKind::Ready
            || (!self.refresh_pending && until <= sent.buffered_until_ms?)
            || now.saturating_duration_since(sent.updated_at) < PUBLISH_MIN_INTERVAL
        {
            return None;
        }
        self.refresh_pending = false;
        sent.buffered_until_ms = Some(until);
        sent.updated_at = now;
        Some(until)
    }

    // Only collected on a pause. Classify each missing vote once without
    // recording individual listener identities or an audio timeline.
    pub(crate) fn gaps(
        &self,
        expected: &HashSet<String>,
        position_ms: u64,
        duration_ms: u64,
        now: Instant,
    ) -> HealthGaps {
        let mut gaps = HealthGaps::default();
        for id in expected {
            match self.statuses.get(id) {
                None => gaps.missing += 1,
                Some(s) if s.status != PlaybackBufferStatusKind::Ready => gaps.not_ready += 1,
                Some(s) if s.is_healthy(position_ms, duration_ms, now) => {}
                Some(s) if now.saturating_duration_since(s.updated_at) > STALE_AFTER => {
                    gaps.stale_ready += 1
                }
                Some(_) => gaps.short_ready += 1,
            }
        }
        gaps
    }

    pub(crate) fn evaluate(
        &mut self,
        session_id: &str,
        expected_peers: &HashSet<String>,
        playback_position_ms: u64,
        track_duration_ms: u64,
        now: Instant,
    ) -> PlaybackHealthDecision {
        self.reset_session(session_id);
        let threshold = majority_threshold(expected_peers.len());
        let healthy = expected_peers
            .iter()
            .filter(|peer_id| {
                self.statuses.get(*peer_id).is_some_and(|status| {
                    status.is_healthy(playback_position_ms, track_duration_ms, now)
                })
            })
            .count();

        if healthy >= threshold {
            self.loss_since = None;
            self.paused_for_loss = false;
            return PlaybackHealthDecision::Stable { healthy, threshold };
        }

        let loss_since = *self.loss_since.get_or_insert(now);
        if self.paused_for_loss || now.saturating_duration_since(loss_since) < LOSS_GRACE {
            return PlaybackHealthDecision::Stable { healthy, threshold };
        }

        self.paused_for_loss = true;
        PlaybackHealthDecision::MajorityLost { healthy, threshold }
    }
}

impl PlaybackHealthStatus {
    fn is_healthy(&self, position_ms: u64, duration_ms: u64, now: Instant) -> bool {
        if self.status != PlaybackBufferStatusKind::Ready {
            return false;
        }
        let Some(buffered_until) = self.buffered_until_ms else {
            return false;
        };
        let mut required_until_ms = position_ms.saturating_add(LOW_WATERMARK_MS);
        if now.saturating_duration_since(self.updated_at) > STALE_AFTER {
            required_until_ms = required_until_ms.saturating_add(STALE_AFTER.as_millis() as u64);
        }
        buffered_until >= required_until_ms.min(duration_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers<const N: usize>(ids: [&str; N]) -> HashSet<String> {
        ids.into_iter().map(str::to_string).collect()
    }

    #[test]
    fn legacy_health_reports_have_no_order_or_refresh_request() {
        use crate::core::WireMessage;
        let report: WireMessage = serde_json::from_str(
            r#"{"type":"playback_buffer_health","session_id":"s","peer_id":"p","status":"ready","buffered_until_ms":12000,"nonce":9}"#
        ).unwrap();
        assert!(matches!(
            report,
            WireMessage::PlaybackBufferHealth {
                sequence: 0,
                request_refresh: false,
                buffered_until_ms: Some(12_000),
                ..
            }
        ));
    }

    #[test]
    fn reports_on_slower_tree_cannot_undo_eof_or_a_newer_underrun() {
        use PlaybackBufferStatusKind::{Buffering, Ready};
        let now = Instant::now();
        let mut health = PlaybackHealth::new();
        let members = peers(["remote"]);
        let end = 120_000;
        health.seed_ready("s", "remote", 12_000, now);
        health.mark_remote_status("s", "remote", Ready, Some(end), now, 10, false);
        health.mark_remote_status("s", "remote", Ready, Some(110_000), now, 9, false);
        health.mark_remote_status("s", "remote", Buffering, None, now, 8, false);
        let tail = now + Duration::from_secs(20);
        assert_eq!(
            health.evaluate("s", &members, 112_000, end, tail),
            PlaybackHealthDecision::Stable {
                healthy: 1,
                threshold: 1
            }
        );
        health.mark_remote_status("s", "remote", Buffering, None, tail, 11, false);
        health.mark_remote_status("s", "remote", Ready, Some(end), tail, 10, false);
        health.seed_ready("s", "remote", end, tail);
        health.evaluate("s", &members, 112_000, end, tail);
        assert_eq!(
            health.evaluate("s", &members, 115_000, end, tail + LOSS_GRACE),
            PlaybackHealthDecision::MajorityLost {
                healthy: 0,
                threshold: 1
            }
        );
    }

    #[test]
    fn missing_final_report_can_be_recovered_inside_the_original_grace() {
        use PlaybackBufferStatusKind::Ready;
        let mut leader = PlaybackHealth::new();
        let mut listener = PlaybackHealth::new();
        let members = peers(["leader", "listener"]);
        let now = Instant::now();
        let end = 120_000;
        leader.mark_local_status_for_publish("s", "leader", Ready, Some(end), now, true);
        leader.seed_ready("s", "listener", 110_000, now);
        // Final progress was sent, but the leader missed the packet.
        assert!(listener.mark_local_status_for_publish(
            "s",
            "listener",
            Ready,
            Some(end),
            now,
            true
        ));
        let tail = now + Duration::from_secs(10);
        assert_eq!(listener.take_pending_ready("s", "listener", tail), None);
        assert!(leader.take_refresh_request("leader", tail).is_none());
        assert_eq!(
            leader.evaluate("s", &members, 108_000, end, tail),
            PlaybackHealthDecision::Stable {
                healthy: 1,
                threshold: 2
            }
        );
        assert_eq!(leader.gaps(&members, 108_000, end, tail).stale_ready, 1);
        let local = leader.take_refresh_request("leader", tail).unwrap();
        assert!(
            leader
                .take_refresh_request("leader", tail + PUBLISH_MIN_INTERVAL)
                .is_none()
        );
        listener.mark_remote_status(
            "s",
            "leader",
            local.status,
            local.buffered_until_ms,
            tail,
            42,
            true,
        );
        let reply = listener.take_pending_ready("s", "listener", tail);
        assert_eq!(reply, Some(end));
        assert_eq!(
            listener.take_pending_ready("s", "listener", tail + PUBLISH_MIN_INTERVAL),
            None
        );
        leader.mark_remote_status("s", "listener", Ready, reply, tail, 2, false);
        assert_eq!(
            leader.evaluate("s", &members, 111_000, end, tail + LOSS_GRACE),
            PlaybackHealthDecision::Stable {
                healthy: 2,
                threshold: 2
            }
        );
    }

    #[test]
    fn unsuccessful_publish_gets_one_rate_limited_retry() {
        use PlaybackBufferStatusKind::Ready;
        let now = Instant::now();
        let mut health = PlaybackHealth::new();
        health.mark_local_status_for_publish("s", "local", Ready, Some(24_000), now, true);
        health.retry_ready();
        assert_eq!(health.take_pending_ready("s", "local", now), None);
        assert_eq!(
            health.take_pending_ready("s", "local", now + PUBLISH_MIN_INTERVAL),
            Some(24_000)
        );
        assert_eq!(
            health.take_pending_ready("s", "local", now + LOSS_GRACE),
            None
        );
    }

    #[test]
    fn majority_loss_requires_grace_window() {
        let now = Instant::now();
        let mut health = PlaybackHealth::new();
        let peers = peers(["local", "remote", "slow"]);
        health.mark_status(
            "session",
            "local",
            PlaybackBufferStatusKind::Ready,
            Some(15_000),
            now,
        );

        assert_eq!(
            health.evaluate("session", &peers, 4_000, 120_000, now),
            PlaybackHealthDecision::Stable {
                healthy: 1,
                threshold: 2
            }
        );
        assert_eq!(
            health.evaluate(
                "session",
                &peers,
                4_000,
                120_000,
                now + Duration::from_secs(3),
            ),
            PlaybackHealthDecision::MajorityLost {
                healthy: 1,
                threshold: 2
            }
        );
    }

    #[test]
    fn majority_recovery_resets_loss_state() {
        let now = Instant::now();
        let mut health = PlaybackHealth::new();
        let peers = peers(["local", "remote", "slow"]);
        health.mark_status(
            "session",
            "local",
            PlaybackBufferStatusKind::Ready,
            Some(15_000),
            now,
        );
        assert!(matches!(
            health.evaluate("session", &peers, 4_000, 120_000, now),
            PlaybackHealthDecision::Stable { .. }
        ));
        assert!(matches!(
            health.evaluate(
                "session",
                &peers,
                4_000,
                120_000,
                now + Duration::from_secs(3),
            ),
            PlaybackHealthDecision::MajorityLost { .. }
        ));

        health.mark_status(
            "session",
            "remote",
            PlaybackBufferStatusKind::Ready,
            Some(17_000),
            now + Duration::from_secs(4),
        );
        assert_eq!(
            health.evaluate(
                "session",
                &peers,
                5_000,
                120_000,
                now + Duration::from_secs(4),
            ),
            PlaybackHealthDecision::Stable {
                healthy: 2,
                threshold: 2
            }
        );

        health.mark_status(
            "session",
            "remote",
            PlaybackBufferStatusKind::Buffering,
            Some(5_000),
            now + Duration::from_secs(5),
        );
        assert!(matches!(
            health.evaluate(
                "session",
                &peers,
                6_000,
                120_000,
                now + Duration::from_secs(5),
            ),
            PlaybackHealthDecision::Stable { .. }
        ));
        assert_eq!(
            health.evaluate(
                "session",
                &peers,
                6_000,
                120_000,
                now + Duration::from_secs(8),
            ),
            PlaybackHealthDecision::MajorityLost {
                healthy: 0,
                threshold: 2
            }
        );
    }

    #[test]
    fn stale_health_needs_extra_buffer_ahead() {
        let now = Instant::now();
        let mut health = PlaybackHealth::new();
        let peers = peers(["local"]);
        health.mark_status(
            "session",
            "local",
            PlaybackBufferStatusKind::Ready,
            Some(15_000),
            now,
        );

        assert_eq!(
            health.evaluate(
                "session",
                &peers,
                6_000,
                120_000,
                now + Duration::from_secs(6),
            ),
            PlaybackHealthDecision::Stable {
                healthy: 0,
                threshold: 1
            }
        );

        assert_eq!(
            health.evaluate(
                "session",
                &peers,
                4_000,
                120_000,
                now + Duration::from_secs(6),
            ),
            PlaybackHealthDecision::Stable {
                healthy: 1,
                threshold: 1
            }
        );
    }

    #[test]
    fn fully_buffered_solo_playback_stays_healthy_to_the_end() {
        let now = Instant::now();
        let members = peers(["local"]);
        for duration_ms in [3_000, 30_000] {
            let mut health = PlaybackHealth::new();
            health.mark_local_status_for_publish(
                "session",
                "local",
                PlaybackBufferStatusKind::Ready,
                Some(duration_ms),
                now,
                true,
            );
            for position_ms in (0..=duration_ms).step_by(500) {
                assert_eq!(
                    health.evaluate(
                        "session",
                        &members,
                        position_ms,
                        duration_ms,
                        now + Duration::from_millis(position_ms)
                    ),
                    PlaybackHealthDecision::Stable {
                        healthy: 1,
                        threshold: 1
                    },
                    "position {position_ms} of {duration_ms}"
                );
            }
        }
    }

    #[test]
    fn complete_remote_report_arrives_once_and_a_real_tail_underrun_still_pauses() {
        use PlaybackBufferStatusKind::{Buffering, Ready};
        let now = Instant::now();
        let mut sender = PlaybackHealth::new();
        let mut leader = PlaybackHealth::new();
        let members = peers(["local", "remote"]);
        let end = 30_000;
        leader.mark_status("s", "local", Ready, Some(end), now);
        for (until, millis, through_end, should_send) in [
            (24_000, 0, false, true),
            (27_000, 100, false, false),
            (end, 200, true, true),
            (end, 300, true, false),
            (end, 2_000, true, false),
        ] {
            let at = now + Duration::from_millis(millis);
            let send = sender.mark_local_status_for_publish(
                "s",
                "remote",
                Ready,
                Some(until),
                at,
                through_end,
            );
            assert_eq!(send, should_send);
            if send {
                leader.mark_status("s", "remote", Ready, Some(until), at);
            }
        }
        let tail = now + Duration::from_secs(24);
        assert_eq!(
            leader.evaluate("s", &members, 24_000, end, tail),
            PlaybackHealthDecision::Stable {
                healthy: 2,
                threshold: 2
            }
        );
        leader.mark_status("s", "remote", Buffering, Some(end), tail);
        assert_eq!(
            leader.evaluate("s", &members, 24_000, end, tail),
            PlaybackHealthDecision::Stable {
                healthy: 1,
                threshold: 2
            }
        );
        assert_eq!(
            leader.evaluate("s", &members, 27_000, end, tail + LOSS_GRACE),
            PlaybackHealthDecision::MajorityLost {
                healthy: 1,
                threshold: 2
            }
        );
    }

    #[test]
    fn only_decoded_eof_can_cover_a_fractional_duration_gap() {
        let mut view = PlaybackCacheView {
            session_id: "s".into(),
            track_id: "t".into(),
            status: PlaybackCacheStatus::Ready,
            buffered_from_ms: 5_000,
            buffered_until_ms: 29_630,
            duration_ms: 30_000,
            error: None,
        };
        assert!(!view.ready_through_track_end(false));
        assert!(view.ready_through_track_end(true));
        view.buffered_until_ms = 29_000;
        assert!(!view.ready_through_track_end(true));
        view.buffered_until_ms = 30_000;
        assert!(view.ready_through_track_end(false));
        view.status = PlaybackCacheStatus::Buffering;
        assert!(!view.ready_through_track_end(true));
        view.status = PlaybackCacheStatus::Ready;
        view.buffered_from_ms = 30_000;
        assert!(!view.ready_through_track_end(true));
    }

    #[test]
    fn fast_refill_reaches_leader_once_even_when_decoder_goes_idle() {
        use PlaybackBufferStatusKind::Ready;
        let now = Instant::now();
        let mut sender = PlaybackHealth::new();
        let mut leader = PlaybackHealth::new();
        let members = peers(["local", "remote"]);
        leader.mark_status("s", "local", Ready, Some(30_000), now);
        for (until, millis) in [(12_000, 0), (18_000, 50), (30_000, 100)] {
            let at = now + Duration::from_millis(millis);
            if sender.mark_local_status_for_publish("s", "remote", Ready, Some(until), at, false) {
                assert_eq!(until, 12_000);
                leader.mark_status("s", "remote", Ready, Some(until), at);
            }
        }
        let due = now + PUBLISH_MIN_INTERVAL;
        assert_eq!(
            sender.take_pending_ready("s", "remote", due - Duration::from_millis(1)),
            None
        );
        assert_eq!(sender.take_pending_ready("other", "remote", due), None);
        let until = sender.take_pending_ready("s", "remote", due);
        assert_eq!(until, Some(30_000));
        leader.mark_status("s", "remote", Ready, until, due);
        assert_eq!(
            sender.take_pending_ready("s", "remote", due + PUBLISH_MIN_INTERVAL),
            None
        );
        for seconds in [6, 10, 18] {
            assert_eq!(
                leader.evaluate(
                    "s",
                    &members,
                    seconds * 1000,
                    120_000,
                    now + Duration::from_secs(seconds)
                ),
                PlaybackHealthDecision::Stable {
                    healthy: 2,
                    threshold: 2
                }
            );
        }
    }

    #[test]
    fn obsolete_ready_progress_is_never_flushed() {
        use PlaybackBufferStatusKind::{Buffering, Failed, Ready};
        let now = Instant::now();
        for change in [Some(Buffering), Some(Failed), None] {
            let mut sender = PlaybackHealth::new();
            assert!(sender.mark_local_status_for_publish(
                "s",
                "local",
                Ready,
                Some(12_000),
                now,
                false
            ));
            assert!(!sender.mark_local_status_for_publish(
                "s",
                "local",
                Ready,
                Some(30_000),
                now,
                false
            ));
            if let Some(status) = change {
                assert!(sender.mark_local_status_for_publish(
                    "s",
                    "local",
                    status,
                    Some(12_000),
                    now,
                    false
                ));
            } else {
                sender.reset_session("next");
            }
            assert_eq!(
                sender.take_pending_ready("s", "local", now + PUBLISH_MIN_INTERVAL),
                None
            );
        }
    }

    #[test]
    fn local_health_publish_is_rate_limited_without_hiding_status_changes() {
        let now = Instant::now();
        let mut health = PlaybackHealth::new();

        assert!(health.mark_local_status_for_publish(
            "session",
            "local",
            PlaybackBufferStatusKind::Ready,
            Some(12_000),
            now,
            false,
        ));
        assert!(!health.mark_local_status_for_publish(
            "session",
            "local",
            PlaybackBufferStatusKind::Ready,
            Some(13_000),
            now + Duration::from_millis(100),
            false,
        ));
        assert!(health.mark_local_status_for_publish(
            "session",
            "local",
            PlaybackBufferStatusKind::Buffering,
            Some(13_000),
            now + Duration::from_millis(200),
            false,
        ));
        assert!(health.mark_local_status_for_publish(
            "session",
            "local",
            PlaybackBufferStatusKind::Buffering,
            Some(14_000),
            now + Duration::from_secs(2),
            false,
        ));
    }
}
