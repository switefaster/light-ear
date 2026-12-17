//! Targeted, signed room gossip for public metadata. Only the requesting
//! listener can turn a reply into an ordered queue operation.
use std::collections::{HashMap, VecDeque};

use futures::{FutureExt, future::BoxFuture, stream::FuturesUnordered};
use tokio::sync::oneshot;

use super::{
    Duration, Instant, LocalMediaResolver, Network, OnlineLookup, PeerId, PlaybackTrack,
    RoomPublishOutcome, WireMessage, bilibili, gossipsub, mpsc, netease, new_nonce, time,
};
use crate::core::{QueueMetadata, QueueQuery, QueueReply};

const MAX_HELPERS: usize = 4;
const MAX_METADATA_BYTES: usize = 48 * 1024;
const MAX_DURATION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

fn valid_bvid(id: &str) -> bool {
    id.len() == 12 && id.starts_with("BV") && id.bytes().all(|c| c.is_ascii_alphanumeric())
}

fn valid_query(query: &QueueQuery) -> bool {
    match query {
        QueueQuery::Bilibili { bvid, part } => valid_bvid(bvid) && *part != Some(0),
        QueueQuery::Netease { .. } => true,
        QueueQuery::Short { host, code, part } => {
            matches!(host.as_str(), "b23.tv" | "bili2233.cn" | "163cn.tv")
                && (1..=96).contains(&code.len())
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                && *part != Some(0)
                && (host != "163cn.tv" || part.is_none())
        }
    }
}

// A failed redirect may leave us without a provider ID. Export only the
// short code and explicit part. Never forward share prose or query strings.
pub(super) fn short_query(input: &str) -> Option<QueueQuery> {
    if input.len() > 8192 {
        return None;
    }
    let url = bilibili::share_urls(input).next()?;
    if !matches!(url.scheme(), "https" | "http")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let query = QueueQuery::Short {
        host: host.into(),
        code: url.path().trim_matches('/').into(),
        part: if host == "163cn.tv" {
            None
        } else {
            bilibili::url_part(&url).ok()?
        },
    };
    valid_query(&query).then_some(query)
}

fn valid_title(title: &str) -> bool {
    !title.trim().is_empty() && title.len() <= 1024 && !title.chars().any(char::is_control)
}

fn matches_video(query: &QueueQuery, bvid: &str, part: Option<usize>) -> bool {
    if !valid_bvid(bvid) || part == Some(0) {
        return false;
    }
    match query {
        QueueQuery::Bilibili {
            bvid: expected,
            part: requested,
        } => bvid == expected && (*requested == part || requested.is_none() && part == Some(1)),
        QueueQuery::Short {
            host,
            part: requested,
            ..
        } => host != "163cn.tv" && (requested.is_none() || *requested == part),
        _ => false,
    }
}

fn checked_result(query: &QueueQuery, result: QueueMetadata) -> Option<OnlineLookup> {
    if !valid_query(query) || serde_json::to_vec(&result).ok()?.len() > MAX_METADATA_BYTES {
        return None;
    }
    match result {
        QueueMetadata::Parts { bvid, title, parts }
            if matches_video(query, &bvid, None)
                && valid_title(&title)
                && (2..=512).contains(&parts.len())
                && parts.iter().enumerate().all(|(i, p)| {
                    p.number == i + 1 && valid_title(&p.title) && p.duration_ms <= MAX_DURATION_MS
                }) =>
        {
            Some(OnlineLookup::Parts(QueueReply::ChoosePart {
                bvid,
                title,
                parts,
            }))
        }
        QueueMetadata::Bilibili {
            bvid,
            part,
            cid,
            title,
            duration_ms,
        } if matches_video(query, &bvid, Some(part))
            && cid > 0
            && valid_title(&title)
            && (1..=MAX_DURATION_MS).contains(&duration_ms) =>
        {
            // Every listener resolves its own rendition at playback, with the
            // existing signed room-audio fallback for blocked listeners.
            Some(OnlineLookup::Track(PlaybackTrack {
                track_id: format!("bilibili:{bvid}:{part}:{cid}"),
                source_kind: "bilibili".into(),
                referer: bilibili::video_referer(&bvid),
                bvid,
                part,
                title,
                duration_ms,
                audio_url: String::new(),
                audio_backups: Vec::new(),
                media_init_range: None,
                media_index_range: None,
                media_is_progressive: false,
                local_audio: None,
            }))
        }
        QueueMetadata::Netease {
            id,
            title,
            duration_ms,
        } if valid_title(&title)
            && (1..=MAX_DURATION_MS).contains(&duration_ms)
            && (matches!(query, QueueQuery::Netease { id: expected } if *expected == id)
                || matches!(query, QueueQuery::Short { host, .. } if host == "163cn.tv")) =>
        {
            Some(OnlineLookup::Track(netease::public_track(
                id,
                title,
                duration_ms,
            )))
        }
        _ => None,
    }
}

async fn metadata(
    resolver: &LocalMediaResolver,
    http: &reqwest::Client,
    query: QueueQuery,
) -> Option<QueueMetadata> {
    if !valid_query(&query) {
        return None;
    }
    let query = match query {
        QueueQuery::Short { host, code, part } => {
            let mut link = format!("https://{host}/{code}");
            if let Some(part) = part {
                link.push_str(&format!("?p={part}"));
            }
            resolver.parse_song(&link).await.ok()?
        }
        other => other,
    };
    match query {
        QueueQuery::Bilibili { bvid, part } => {
            let info = resolver.queue_video_info(http, &bvid).await.ok()?;
            info.queue_metadata(bvid, part)
        }
        QueueQuery::Netease { id } => {
            let song = resolver.song_detail(id).await.ok()?;
            Some(QueueMetadata::Netease {
                id,
                title: song.title,
                duration_ms: song.duration_ms,
            })
        }
        QueueQuery::Short { .. } => None,
    }
}

pub(super) struct Ask {
    peer: String,
    query: QueueQuery,
    reply: oneshot::Sender<Option<OnlineLookup>>,
}

pub(super) struct Helpers {
    peers: Vec<String>,
    tx: mpsc::Sender<Ask>,
}

impl Helpers {
    pub(super) async fn lookup(self, query: QueueQuery) -> Option<OnlineLookup> {
        if !valid_query(&query) {
            return None;
        }
        for peer in self.peers {
            let (reply, rx) = oneshot::channel();
            self.tx
                .try_send(Ask {
                    peer,
                    query: query.clone(),
                    reply,
                })
                .ok()?;
            if let Ok(Ok(Some(result))) = time::timeout(Duration::from_secs(6), rx).await {
                return Some(result);
            }
        }
        None
    }
}

pub(super) struct Answer {
    peer: String,
    nonce: u64,
    result: Option<QueueMetadata>,
}

pub(super) struct Assistance {
    tx: mpsc::Sender<Ask>,
    pub(super) requests: mpsc::Receiver<Ask>,
    pub(super) jobs: FuturesUnordered<BoxFuture<'static, Answer>>,
    pending: HashMap<u64, Ask>,
    recent: VecDeque<(Instant, String, u64)>,
    preferred: Option<String>,
}

impl Default for Assistance {
    fn default() -> Self {
        let (tx, requests) = mpsc::channel(8);
        Self {
            tx,
            requests,
            jobs: Default::default(),
            pending: Default::default(),
            recent: Default::default(),
            preferred: None,
        }
    }
}

impl Assistance {
    pub(super) fn helpers(&self, swarm: &Network) -> Option<Helpers> {
        let mut members = swarm.listeners_in_room();
        members.remove(&swarm.local_peer_id().to_string());
        let mut peers: Vec<_> = members.into_iter().collect();
        if peers.is_empty() {
            return None;
        }
        let offset = new_nonce(*swarm.local_peer_id()) as usize % peers.len();
        peers.rotate_left(offset);
        peers.sort_by_key(|p| self.preferred.as_ref() != Some(p));
        peers.truncate(MAX_HELPERS);
        Some(Helpers {
            peers,
            tx: self.tx.clone(),
        })
    }

    pub(super) fn ask(
        &mut self,
        swarm: &mut Network,
        topic: &gossipsub::IdentTopic,
        ask: Ask,
    ) -> bool {
        self.pending.retain(|_, a| !a.reply.is_closed());
        if ask.reply.is_closed() || self.pending.len() >= 8 || !swarm.members().contains(&ask.peer)
        {
            return false;
        }
        let nonce = new_nonce(*swarm.local_peer_id());
        let wire = WireMessage::QueueLookupRequest {
            target: ask.peer.clone(),
            nonce,
            query: ask.query.clone(),
        };
        if matches!(
            swarm.publish_room(topic, &wire),
            Ok(RoomPublishOutcome::Published)
        ) {
            self.pending.insert(nonce, ask);
            return true;
        }
        false
    }

    pub(super) fn receive(
        &mut self,
        source: PeerId,
        nonce: u64,
        result: Option<QueueMetadata>,
    ) -> bool {
        let peer = source.to_string();
        if !self
            .pending
            .get(&nonce)
            .is_some_and(|a| a.peer == peer && !a.reply.is_closed())
        {
            return false;
        }
        let ask = self.pending.remove(&nonce).unwrap();
        let found = result.and_then(|r| checked_result(&ask.query, r));
        let ok = found.is_some();
        if ask.reply.send(found).is_ok() && ok {
            self.preferred = Some(peer);
            return true;
        }
        false
    }

    pub(super) fn serve(
        &mut self,
        source: PeerId,
        nonce: u64,
        query: QueueQuery,
        resolver: &LocalMediaResolver,
        http: &reqwest::Client,
    ) {
        let peer = source.to_string();
        let now = Instant::now();
        self.recent
            .retain(|(at, _, _)| now - *at < Duration::from_secs(30));
        if !valid_query(&query)
            || self.jobs.len() >= 2
            || self.recent.len() >= 24
            || self.recent.iter().filter(|(_, p, _)| *p == peer).count() >= 8
            || self
                .recent
                .iter()
                .any(|(_, p, n)| *p == peer && *n == nonce)
        {
            return;
        }
        self.recent.push_back((now, peer.clone(), nonce));
        let http = http.clone();
        let resolver = resolver.clone();
        self.jobs.push(
            async move {
                // Helpers never delegate again or fetch audio to satisfy a lookup.
                let result =
                    time::timeout(Duration::from_secs(5), metadata(&resolver, &http, query))
                        .await
                        .ok()
                        .flatten()
                        .filter(|r| {
                            serde_json::to_vec(r).is_ok_and(|b| b.len() <= MAX_METADATA_BYTES)
                        });
                Answer {
                    peer,
                    nonce,
                    result,
                }
            }
            .boxed(),
        );
    }

    pub(super) fn respond(swarm: &mut Network, topic: &gossipsub::IdentTopic, answer: Answer) {
        if swarm.members().contains(&answer.peer) {
            let _ = swarm.publish_room(
                topic,
                &WireMessage::QueueLookupResponse {
                    target: answer.peer,
                    nonce: answer.nonce,
                    result: answer.result,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video(part: usize) -> QueueMetadata {
        QueueMetadata::Bilibili {
            bvid: "BV196Ex61ES1".into(),
            part,
            cid: 12,
            title: "Song".into(),
            duration_ms: 42_000,
        }
    }

    fn query() -> QueueQuery {
        QueueQuery::Bilibili {
            bvid: "BV196Ex61ES1".into(),
            part: Some(2),
        }
    }

    #[test]
    fn queue_input_short_queries_discard_prose_and_tracking_data() {
        for host in ["bili2233.cn", "b23.tv", "163cn.tv"] {
            let expected = QueueQuery::Short {
                host: host.into(),
                code: "a_B-1".into(),
                part: (host != "163cn.tv").then_some(2),
            };
            let share = format!("Share https://{host}/a_B-1?token=private&p=2#private");
            assert_eq!(short_query(&share), Some(expected));
        }
        for bad in [
            "https://evil.test/x",
            "https://b23.tv.evil.test/x",
            "https://secret@b23.tv/x",
            "https://b23.tv:1234/x",
            "https://b23.tv/x/y",
            "https://b23.tv/x%2Fy",
            "https://b23.tv/x?p=0",
            "https://b23.tv/x?p=1&p=2",
            "https://b23.tv/",
        ] {
            assert!(short_query(bad).is_none(), "{bad}");
        }
        assert!(!valid_query(&QueueQuery::Short {
            host: "127.0.0.1".into(),
            code: "x".into(),
            part: None
        }));
    }

    #[test]
    fn queue_input_assistance_checks_identity_part_and_content() {
        assert!(checked_result(&query(), video(1)).is_none());
        let other = QueueQuery::Bilibili {
            bvid: "BV1Aa411N7ab".into(),
            part: Some(2),
        };
        assert!(checked_result(&other, video(2)).is_none());
        let id = std::num::NonZeroU64::new(42).unwrap();
        let song = QueueQuery::Netease { id };
        assert!(checked_result(&song, video(2)).is_none());
        for (number, title, duration_ms) in [
            (43, "Song", 42_000),
            (42, "", 42_000),
            (42, "a\nb", 42_000),
            (42, "Song", 0),
            (42, "Song", u64::MAX),
        ] {
            let metadata = QueueMetadata::Netease {
                id: std::num::NonZeroU64::new(number).unwrap(),
                title: title.into(),
                duration_ms,
            };
            assert!(checked_result(&song, metadata).is_none());
        }
        let mut forged = serde_json::to_value(video(2)).unwrap();
        forged["audio_url"] = "https://example.invalid/media".into();
        assert!(serde_json::from_value::<QueueMetadata>(forged).is_err());
    }

    #[tokio::test]
    async fn queue_input_assistance_retries_other_members_and_ignores_late_replies() {
        let mut state = Assistance::default();
        let first = PeerId::random();
        let second = PeerId::random();
        let client = Helpers {
            peers: vec![first.to_string(), second.to_string()],
            tx: state.tx.clone(),
        };
        let lookup = tokio::spawn(client.lookup(query()));
        let ask = state.requests.recv().await.unwrap();
        assert_eq!(ask.peer, first.to_string());
        state.pending.insert(1, ask);
        assert!(!state.receive(second, 1, Some(video(2))));
        assert!(!state.receive(first, 2, Some(video(2))));
        assert!(!state.receive(first, 1, None));
        let ask = state.requests.recv().await.unwrap();
        assert_eq!(ask.peer, second.to_string());
        state.pending.insert(2, ask);
        assert!(!state.receive(first, 1, Some(video(2))));
        assert!(state.receive(second, 2, Some(video(2))));
        assert!(!state.receive(second, 2, Some(video(2))));
        let Some(OnlineLookup::Track(track)) = lookup.await.unwrap() else {
            panic!("missing result")
        };
        assert_eq!(track.track_id, "bilibili:BV196Ex61ES1:2:12");
        assert!(track.audio_url.is_empty());
        assert_eq!(state.preferred, Some(second.to_string()));
    }

    #[tokio::test]
    async fn queue_input_assistance_cancels_on_room_switch_and_bounds_donor_work() {
        let mut state = Assistance::default();
        let peer = PeerId::random();
        let resolver = LocalMediaResolver::new().unwrap();
        let client = bilibili::client().unwrap();
        for nonce in [1, 1, 2, 3, 4] {
            state.serve(peer, nonce, query(), &resolver, &client);
        }
        assert_eq!(state.jobs.len(), 2);
        let helpers = Helpers {
            peers: vec![peer.to_string()],
            tx: state.tx.clone(),
        };
        let lookup = tokio::spawn(helpers.lookup(query()));
        let ask = state.requests.recv().await.unwrap();
        state.pending.insert(10, ask);
        state = Assistance::default();
        assert!(lookup.await.unwrap().is_none());
        assert!(!state.receive(peer, 10, Some(video(2))));
        assert!(state.jobs.is_empty());
    }
}
