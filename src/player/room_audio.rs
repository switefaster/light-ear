use super::*;
use crate::{
    buffered_audio as audio,
    diagnostics::Event,
    local_audio::{Client, Descriptor, Piece},
};
use libp2p::identity;

type PeerInput = Arc<(Descriptor, Client)>;

#[derive(Clone)]
pub(super) enum Input {
    Resolving,
    Original,
    Peers(PeerInput),
}

impl SharedBytes {
    pub(super) fn use_peers_before_decode(&self, source: (Descriptor, Client)) -> bool {
        let mut state = self.inner.0.lock().unwrap();
        if !matches!(state.input, Input::Resolving) || state.canceled {
            return false;
        }
        state.input = Input::Peers(Arc::new(source));
        self.inner.1.notify_all();
        true
    }
    pub(super) fn set_input(&self, input: Input) {
        self.inner.0.lock().unwrap().input = input;
        self.inner.1.notify_all();
    }

    pub(super) fn peer_stream(&self) -> bool {
        matches!(self.inner.0.lock().unwrap().input, Input::Peers(_))
    }

    pub(super) fn peer_window(&self) -> Option<[u64; 2]> {
        let Input::Peers(source) = self.inner.0.lock().unwrap().input.clone() else {
            return None;
        };
        let policy = source.1.policy.lock().unwrap();
        (policy.root == source.0.info.root)
            .then_some(policy.later_window)
            .flatten()
    }

    pub(super) fn peer_input(&self, token: &DecodeToken) -> Result<Option<PeerInput>> {
        let (lock, cv) = &*self.inner;
        let mut state = lock.lock().unwrap();
        loop {
            if token.is_canceled() || state.canceled {
                bail!("stream canceled");
            }
            if let Some(error) = &state.error {
                bail!("{error}");
            }
            match &state.input {
                Input::Original => return Ok(None),
                Input::Peers(source) => return Ok(Some(source.clone())),
                Input::Resolving => {
                    state = cv
                        .wait_timeout(state, Duration::from_millis(100))
                        .unwrap()
                        .0
                }
            }
        }
    }
}

pub(crate) struct BufferedSource(SharedPcm);

pub(super) struct Opening {
    pub(super) events: mpsc::UnboundedReceiver<AudioPlayerEvent>,
    pub(super) request: Descriptor,
}

pub(super) fn opening_failed(track: &PlaybackTrack, limited: bool) -> Event {
    if track.source_kind == "netease" {
        return Event::warn(
            "media.netease_blocked",
            "This device could not open NetEase Music audio. Looking for buffered audio from room members.",
        );
    }
    Event::warn(
        "media.bilibili_blocked",
        if limited {
            "Bilibili access is limited after HTTP 412. Looking for buffered audio from room members."
        } else {
            "This device could not open Bilibili audio. Looking for buffered audio from room members."
        },
    )
}

impl AudioPlayer {
    pub(super) fn drain_room_opening(&mut self, events: &mut Vec<AudioPlayerEvent>) {
        let Some(session) = &mut self.streaming else {
            return;
        };
        let Some(opening) = &mut session.opening else {
            return;
        };
        while let Ok(event) = opening.events.try_recv() {
            if let AudioPlayerEvent::Failed {
                operation_id,
                session_id,
                track_id,
                error,
                ..
            } = &event
                && session.session_id == *session_id
                && session.track_id == *track_id
                && session.decoder_operation == *operation_id
                && !session.bytes.prepared_once()
                && !session.bytes.peer_stream()
                && let Some(client) = self.pieces.clone()
            {
                // Both workers can report the same opening failure. Drop their
                // channel and partial PCM before reusing this operation and deadline.
                let request = session.opening.take().unwrap().request;
                session.bytes.cancel();
                session.bytes = SharedBytes::new();
                session
                    .bytes
                    .set_input(Input::Peers(Arc::new((request, client))));
                session.restart_decoder(
                    operation_id.clone(),
                    session_id.clone(),
                    session.track.clone(),
                    self.position_ms,
                    self.event_tx.clone(),
                );
                events.push(AudioPlayerEvent::DownloadStatus {
                    operation_id: operation_id.clone(),
                    session_id: session_id.clone(),
                    track_id: track_id.clone(),
                    event: opening_failed(&session.track, false).cause(error),
                });
                break;
            }
            events.push(event);
        }
    }

    pub(crate) fn buffered_source(&self, d: &Descriptor) -> Option<BufferedSource> {
        let s = self.streaming.as_ref()?;
        let format = audio::format_for(&s.track)?;
        ((format == d.info.format || audio::opus_format(format) == Some(d.info.format.as_str()))
            && d.info.buffered_track.as_deref() == Some(s.track_id.as_str())
            && s.duration_ms == d.info.duration_ms)
            .then(|| BufferedSource(s.pcm.clone()))
    }
}

impl BufferedSource {
    pub(crate) fn window(&self) -> Option<[u64; 2]> {
        let s = self.0.inner.0.lock().ok()?;
        if s.canceled || s.error.is_some() || s.lossy {
            return None;
        }
        Some([
            s.base_position_ms,
            s.base_position_ms
                + s.samples.len() as u64 * 1000
                    / (s.channels?.get() as u64 * s.sample_rate?.get() as u64),
        ])
    }
    // Runs on the media worker. Copy a short window under the PCM lock, then convert
    // and sign outside it. A miss must never seek the donor or start a CDN request.
    pub(crate) fn read(&self, d: &Descriptor, at: u64, key: &identity::Keypair) -> Option<Piece> {
        let frames = audio::span(d, at) * audio::FRAMES_PER_MS;
        if frames == 0 {
            return None;
        }
        let (samples, channels, rate, phase) = {
            let state = self.0.inner.0.lock().ok()?;
            if state.canceled || state.error.is_some() || state.lossy {
                return None;
            }
            let rate = u64::from(state.sample_rate?.get());
            let channels = usize::from(state.channels?.get());
            let start = at.checked_sub(state.base_position_ms)?.checked_mul(rate)?;
            let first = usize::try_from(start / 1000).ok()?;
            let phase = (start % 1000) * audio::FRAMES_PER_MS;
            let last = first
                .checked_add(((phase + (frames - 1) * rate) / u64::from(audio::RATE)) as usize)?;
            let available = state.samples.len() / channels;
            if available == 0 {
                return None;
            }
            // The provider reports whole seconds for some videos. Fill only the short
            // rounding gap at a confirmed end, never a missing mid-track range.
            if last >= available
                && !(state.complete
                    && d.info
                        .duration_ms
                        .saturating_sub(state.base_position_ms + available as u64 * 1000 / rate)
                        < 1000)
            {
                return None;
            }
            let begin = first.min(available) * channels;
            let end = last.saturating_add(2).min(available) * channels;
            (
                state.samples.get(begin..end)?.to_vec(),
                channels,
                rate,
                phase,
            )
        };
        let mut bytes = Vec::with_capacity(frames as usize * 4);
        for frame in 0..frames {
            let pos = phase + frame * rate;
            let index = (pos / u64::from(audio::RATE)) as usize * channels;
            let mix = (pos % u64::from(audio::RATE)) as f32 / audio::RATE as f32;
            for channel in [0, usize::from(channels > 1)] {
                let a = samples.get(index + channel).copied().unwrap_or(0.0);
                let b = samples
                    .get(index + channels + channel)
                    .copied()
                    .unwrap_or(a);
                let sample = ((a + (b - a) * mix) * 32768.0).round() as i16;
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
        }
        if audio::is_opus(&d.info.format) {
            bytes = audio::encode_opus(&bytes, audio::span(d, at))?;
        }
        audio::sign(d, at, bytes, key)
    }
}

pub(super) fn receive(
    source: &PeerInput,
    progress: &mut DecodeProgress<'_>,
    token: &DecodeToken,
    position: &AtomicU64,
) -> Result<()> {
    let (d, client) = &**source;
    let duration = d.info.duration_ms;
    progress.pcm.set_spec(
        NonZeroU16::new(2).unwrap(),
        NonZeroU32::new(audio::RATE).unwrap(),
    )?;
    // Fetch concurrently and bound both requests and out-of-order completions.
    // A representation change drops outstanding demand, never the decoded prefix.
    let receive_window = async {
        let mut descriptor = d.clone();
        let mut requests = FuturesUnordered::new();
        let mut arrived = std::collections::BTreeMap::new();
        let mut next = progress.target;
        let mut cursor = next;
        let mut first = true;
        let mut deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        while !token.is_canceled() {
            if next >= duration {
                return progress.finish();
            }
            let policy = client.policy.lock().unwrap().clone();
            let matched = policy.root == descriptor.info.root;
            if matched
                && let Some(opus) = policy.opus
                && !audio::is_opus(&descriptor.info.format)
            {
                descriptor = opus;
                requests.clear();
                arrived.clear();
                cursor = next;
                {
                    let mut state = progress.bytes.inner.0.lock().unwrap();
                    if token.is_canceled() || state.canceled {
                        return Ok(());
                    }
                    state.input = Input::Peers(Arc::new((descriptor.clone(), client.clone())));
                }
                send_download_event(
                    progress.events,
                    progress.operation,
                    progress.session,
                    &progress.track.track_id,
                    Event::info(
                        "media.opus",
                        "Switched this listener to lower-bitrate Opus audio.",
                    )
                    .field("position_ms", next),
                );
            }
            let limit = if matched {
                policy.concurrency.clamp(4, 16)
            } else {
                4
            };
            while requests.len() + arrived.len() < limit && cursor < duration {
                let at = cursor;
                let source = descriptor.clone();
                requests.push(async move { (at, client.fetch(&source, at, false).await) });
                cursor += audio::span(&descriptor, cursor);
            }
            if !arrived.contains_key(&next) {
                tokio::select! {
                    biased;
                    _ = token.wake.notified() => return Ok(()),
                    _ = tokio::time::sleep_until(deadline) => bail!("Waiting for an audio source timed out"),
                    Some((at, piece)) = requests.next() => { arrived.insert(at, piece); },
                    _ = tokio::time::sleep(Duration::from_millis(150)) => {}
                }
                continue;
            }
            let piece = arrived.remove(&next).unwrap()?;
            let ms = audio::span(&descriptor, next);
            if first {
                first = false;
                send_download_event(
                    progress.events,
                    progress.operation,
                    progress.session,
                    &progress.track.track_id,
                    if progress.track.source_kind == "netease" {
                        Event::info(
                            "media.netease_peer_audio",
                            "Receiving buffered NetEase Music audio from room members.",
                        )
                        .recovers("media.netease_blocked")
                    } else {
                        Event::info(
                            "media.bilibili_peer_audio",
                            "Receiving buffered Bilibili audio from room members.",
                        )
                        .recovers("media.bilibili_blocked")
                    },
                );
            }
            let samples = if audio::is_opus(&descriptor.info.format) {
                progress.pcm.inner.0.lock().unwrap().lossy = true;
                audio::decode_opus(&piece.bytes, ms)
                    .ok_or_else(|| anyhow!("invalid Opus segment"))?
            } else {
                piece
                    .bytes
                    .chunks_exact(2)
                    .map(|s| f32::from(i16::from_le_bytes([s[0], s[1]])) / 32768.0)
                    .collect()
            };
            next += ms;
            if token.is_canceled() {
                return Ok(());
            }
            progress.pcm.push_samples(&samples);
            throttle_streaming_decode(progress, position, token);
            deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        }
        Ok(())
    };
    tokio::runtime::Handle::current().block_on(receive_window)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn track() -> PlaybackTrack {
        PlaybackTrack {
            track_id: "bilibili:BV1Aa411N7ab:1:123".into(),
            title: "Example".into(),
            bvid: "BV1Aa411N7ab".into(),
            part: 1,
            source_kind: "bilibili".into(),
            duration_ms: 180_123,
            audio_url: String::new(),
            audio_backups: Vec::new(),
            referer: String::new(),
            media_init_range: None,
            media_index_range: None,
            media_is_progressive: false,
            local_audio: None,
        }
    }

    #[test]
    fn signed_opus_segments_align_on_seek_and_never_feed_pcm_donations() {
        let key = identity::Keypair::generate_ed25519();
        for song in [track(), crate::netease::test_track(180_123)] {
            let original = audio::request("music", &song, &key).unwrap();
            let d = audio::compressed(&original, &key).unwrap();
            assert!(d.valid("music"));
            assert_ne!(d.info.root, original.info.root);
            let pcm = SharedPcm::new();
            pcm.set_base_position(178_123);
            pcm.set_spec(
                NonZeroU16::new(2).unwrap(),
                NonZeroU32::new(48_000).unwrap(),
            )
            .unwrap();
            let samples = (0..96000)
                .flat_map(|n| {
                    let v = (n as f32 * 0.0576).sin() * 0.5;
                    [v, -v]
                })
                .collect::<Vec<_>>();
            pcm.push_samples(&samples);
            let donor = BufferedSource(pcm.clone());
            for (at, ms) in [(178123, 877), (179000, 1000), (180000, 123), (180122, 1)] {
                let mut p = donor.read(&d, at, &key).unwrap();
                assert!(p.valid(&d, at));
                assert!(!p.valid(&original, at));
                let output = audio::decode_opus(&p.bytes, ms).unwrap();
                assert_eq!(output.len(), ms as usize * 96);
                if ms > 100 {
                    let begin = (at - 178123) as usize * 96;
                    let error = output
                        .iter()
                        .zip(&samples[begin..])
                        .map(|(a, b)| (a - b).powi(2))
                        .sum::<f32>()
                        / output.len() as f32;
                    assert!(error < 0.01, "delay error {error}");
                }
                p.bytes[2] ^= 1;
                assert!(!p.valid(&d, at));
            }
            pcm.inner.0.lock().unwrap().lossy = true;
            assert!(donor.read(&d, 179000, &key).is_none());
            assert!(donor.read(&original, 179000, &key).is_none());
        }
    }

    fn drained_player(duration_ms: u64) -> AudioPlayer {
        let mut player = AudioPlayer::test_mixer();
        let mut song = track();
        song.duration_ms = duration_ms;
        player
            .prepare_resolved_stream(
                &reqwest::Client::new(),
                Some("start".into()),
                "tail".into(),
                song,
                244_000,
                None,
                std::future::pending(),
            )
            .unwrap();
        let pcm = player.streaming.as_ref().unwrap().pcm.clone();
        pcm.set_spec(NonZeroU16::new(1).unwrap(), NonZeroU32::new(8_000).unwrap())
            .unwrap();
        pcm.push_samples(&vec![0.; 13_850 * 8]);
        pcm.complete();
        player.seek(251_011, true, 0).unwrap();
        assert!(player.is_playing());
        // Model the output callback having consumed the final sample. The next
        // room clock correction lands after the audio but before the nominal end.
        let session = player.streaming.as_ref().unwrap();
        assert_eq!(pcm.buffered_until_ms(), 257_850);
        session.position_ms.store(257_850, Ordering::Relaxed);
        player
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn clock_correction_after_consumed_eof_keeps_the_decoder() {
        let mut player = drained_player(259_000);
        let pcm = player.streaming.as_ref().unwrap().pcm.clone();
        player.seek(258_711, true, 0).unwrap();
        assert!(Arc::ptr_eq(
            &pcm.inner,
            &player.streaming.as_ref().unwrap().pcm.inner
        ));
        assert_eq!(player.position_ms(0), 257_850);
        assert!(player.is_playing());
        assert!(!player.is_finished(0));
        player.seek(250_000, true, 0).unwrap();
        assert_eq!(player.position_ms(0), 250_000);
        player.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn early_eof_still_rebases_and_records_the_previous_window() {
        let mut player = drained_player(270_000);
        player.seek(258_711, true, 0).unwrap();
        let event = player
            .drain_events()
            .into_iter()
            .find_map(|e| match e {
                AudioPlayerEvent::DownloadStatus { event, .. }
                    if event.code == "media.decoder_rebased" =>
                {
                    Some(event)
                }
                _ => None,
            })
            .unwrap();
        player.stop();
        assert_eq!(event.details["reason"], "past_eof");
        assert_eq!(event.details["input"], "provider");
        assert_eq!(event.details["local_position_ms"], 257_850);
        assert_eq!(event.details["position_ms"], 258_711);
        assert_eq!(event.details["drift_ms"], 861);
        assert_eq!(event.details["buffered_until_ms"], 257_850);
        assert_eq!(event.details["duration_ms"], 270_000);
        assert_eq!(event.details["decoder_finished"], true);
        assert_eq!(event.details["sample_rate_hz"], 8_000);
        assert!(
            !serde_json::to_string(&event)
                .unwrap()
                .contains("BV1Aa411N7ab")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn provider_opening_survives_clock_ticks_and_reports_the_join_window() {
        let mut player = AudioPlayer::test_mixer();
        player
            .prepare_resolved_stream(
                &reqwest::Client::new(),
                None,
                "late-join".into(),
                track(),
                51_000,
                None,
                std::future::pending(),
            )
            .unwrap();
        let pcm = player.streaming.as_ref().unwrap().pcm.clone();
        for tick in 1..=35 {
            player.seek(51_000 + tick * 100, true, 0).unwrap();
            assert!(Arc::ptr_eq(
                &pcm.inner,
                &player.streaming.as_ref().unwrap().pcm.inner
            ));
        }
        assert!(!player.is_playing());
        assert_eq!(
            player.drain_events().iter().filter(|e| matches!(e,
                AudioPlayerEvent::Cache { view, .. } if view.status == PlaybackCacheStatus::Buffering
            )).count(),
            1
        );
        pcm.set_spec(NonZeroU16::new(1).unwrap(), NonZeroU32::new(8_000).unwrap())
            .unwrap();
        pcm.push_samples(&vec![0.; 16 * 8_000]);
        player.seek(55_000, true, 0).unwrap();
        assert!(player.is_playing());
        assert_eq!(player.position_ms(0), 55_000);
        assert!(matches!(player.drain_events().last(),
            Some(AudioPlayerEvent::Cache { view, .. })
            if view.status == PlaybackCacheStatus::Ready && view.buffered_until_ms == 67_000));
        player.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_clock_updates_preserve_incomplete_decoder_and_operation() {
        let song = track();
        let d = audio::request("music", &song, &identity::Keypair::generate_ed25519()).unwrap();
        let (tx, mut rx) = mpsc::channel(16);
        let mut player = AudioPlayer::test_mixer();
        player.pieces = Some(Client {
            tx,
            wake: Default::default(),
            policy: Default::default(),
        });
        player
            .prepare_resolved_stream(
                &reqwest::Client::new(),
                Some("start".into()),
                "test".into(),
                song,
                0,
                Some(d),
                async { Err(anyhow::Error::new(crate::bilibili::ResolutionCooldown)) },
            )
            .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let pcm = player.streaming.as_ref().unwrap().pcm.clone();
        let second = vec![0.; 96_000];
        for i in 1..=15 {
            pcm.push_samples(&second);
            player.seek(i * 1000, true, 0).unwrap();
        }
        assert!(!player.is_playing());
        for _ in 0..13 {
            pcm.push_samples(&second);
        }
        player.seek(16_000, true, 0).unwrap();
        assert!(player.is_playing());
        assert_eq!(player.position_ms(0), 16_000);
        assert!(!request.reply.is_closed());
        assert_eq!(player.decoder_operation(), Some("start"));
        player.stop();
    }

    #[test]
    fn rebase_only_when_the_donor_has_passed_the_opening_and_covers_the_room_clock() {
        let mut c = Catchup::default();
        let now = Instant::now();
        let window = Some([10_000, 30_000]);
        assert!(!c.stranded(9000, 8000, now, window));
        assert!(!c.stranded(9500, 8000, now + Duration::from_secs(2), window));
        assert!(c.stranded(11_000, 8000, now + Duration::from_secs(3), window));
        assert_eq!(c.deadline, Some(now + Duration::from_secs(90)));
    }

    #[test]
    fn stranded_catchup_rebases_only_twice_with_one_deadline() {
        let mut c = Catchup::default();
        let start = Instant::now();
        for second in [0, 5, 6, 11, 12, 17, 91] {
            assert_eq!(
                c.stranded(
                    7000 + second * 1000,
                    0,
                    start + Duration::from_secs(second),
                    None
                ),
                matches!(second, 5 | 11)
            );
        }
        assert_eq!(c.deadline, Some(start + Duration::from_secs(90)));
    }
    #[test]
    fn netease_slices_require_a_canonical_song_and_matching_room_format_and_duration() {
        let key = identity::Keypair::generate_ed25519();
        let mut song = crate::netease::test_track(120_000);
        let d = audio::request("music", &song, &key).unwrap();
        assert!(d.valid("music") && d.buffered());
        assert_eq!(d.info.buffered_track.as_deref(), Some("netease:42"));
        assert_eq!(audio::reference("music", &song), Some(d.info.root));
        assert!(!crate::local_audio::valid_track(&d.track(), "music", None));
        let piece = audio::sign(&d, 0, vec![1; d.piece_len(0).unwrap() as usize], &key).unwrap();
        assert!(piece.valid(&d, 0));
        assert!(!piece.valid(&audio::request("other", &song, &key).unwrap(), 0));
        song.duration_ms += 1;
        assert!(!piece.valid(&audio::request("music", &song, &key).unwrap(), 0));

        let mut wrong_format = d.info.clone();
        wrong_format.format = audio::request("music", &track(), &key).unwrap().info.format;
        assert!(
            !Descriptor::signed(wrong_format, &key)
                .unwrap()
                .valid("music")
        );
        for id in [
            "netease:0",
            "netease:042",
            "netease:42:1",
            "netease:+42",
            "netease:43",
        ] {
            let mut wrong_id = d.info.clone();
            wrong_id.buffered_track = Some(id.into());
            assert!(!Descriptor::signed(wrong_id, &key).unwrap().valid("music"));
            song.track_id = id.into();
            assert!(audio::request("music", &song, &key).is_none());
        }
        song.track_id = "netease:42".into();
        song.audio_url = "https://example.test/temporary.mp3".into();
        assert!(audio::request("music", &song, &key).is_none());
    }

    #[test]
    fn buffered_slices_bind_room_track_time_and_contents() {
        let requester = identity::Keypair::generate_ed25519();
        let donor = identity::Keypair::generate_ed25519();
        let song = track();
        let d = audio::request("music", &song, &requester).unwrap();
        assert!(d.valid("music"));
        assert!(!d.valid("elsewhere"));
        assert!(!crate::local_audio::valid_track(&d.track(), "music", None));
        let pcm = SharedPcm::new();
        pcm.set_base_position(61_123);
        pcm.set_spec(NonZeroU16::new(1).unwrap(), NonZeroU32::new(8_000).unwrap())
            .unwrap();
        // A partially decoded mono source, starting at a non-aligned seek.
        pcm.push_samples(&vec![0.25; 8_000]);
        let source = BufferedSource(pcm);
        assert!(source.read(&d, 61_000, &donor).is_none());
        assert!(source.read(&d, 62_250, &donor).is_none());
        let partial = source.read(&d, 61_123, &donor).unwrap();
        assert_eq!(partial.bytes.len(), 127 * 192);
        assert!(partial.valid(&d, 61_123));
        assert!(
            partial
                .bytes
                .chunks_exact(2)
                .all(|s| s == 8192i16.to_le_bytes())
        );
        let mut piece = source.read(&d, 61_250, &donor).unwrap();
        assert_eq!(audio::signer(&piece).unwrap(), donor.public());
        assert!(!piece.valid(&d, 61_500));
        assert!(!piece.valid(
            &audio::request("elsewhere", &song, &requester).unwrap(),
            61_250
        ));
        let mut changed = song;
        changed.track_id = "bilibili:BV1Aa411N7ab:1:456".into();
        assert!(!piece.valid(
            &audio::request("music", &changed, &requester).unwrap(),
            61_250
        ));
        let mut cache = crate::local_audio::Store::default();
        cache.put(&d, 61_250, &piece).unwrap();
        assert_eq!(cache.read(&d, 61_250).unwrap().bytes, piece.bytes);
        piece.bytes[0] ^= 1;
        assert!(!piece.valid(&d, 61_250));
        assert_eq!(audio::slice_ms(180_000, 180_123), 123);
        source.0.cancel();
        assert!(source.read(&d, 61_250, &donor).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exhausted_opening_range_requests_use_signed_room_audio() {
        let failure = anyhow::Error::new(media_cache::MediaRangeError::UnsupportedRange {
            range: "bytes=0-0".into(),
        })
        .context("failed to probe media range");
        check_early_fallback(track(), failure).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn netease_redirect_failure_uses_signed_room_audio_before_decode() {
        check_early_fallback(
            crate::netease::test_track(120_000),
            anyhow!("no CDN redirect"),
        )
        .await;
    }

    async fn check_early_fallback(song: PlaybackTrack, failure: anyhow::Error) {
        let d = audio::request("music", &song, &identity::Keypair::generate_ed25519()).unwrap();
        let (tx, mut needs) = mpsc::channel(8);
        let mut player = AudioPlayer::test_mixer();
        player.pieces = Some(Client {
            policy: Default::default(),
            tx,
            wake: Default::default(),
        });
        player
            .prepare_resolved_stream(
                &reqwest::Client::new(),
                Some("start".into()),
                "session".into(),
                song,
                0,
                Some(d.clone()),
                async { Err(failure) },
            )
            .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(5), needs.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.index, 0);
        assert_eq!(request.descriptor.info.root, d.info.root);
        player.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_opening_is_replaced_once_without_leaking_worker_failures() {
        check_invalid_opening(track(), "media.bilibili_blocked").await;
        check_invalid_opening(crate::netease::test_track(120_000), "media.netease_blocked").await;
    }

    async fn check_invalid_opening(song: PlaybackTrack, blocked: &str) {
        let request =
            audio::request("music", &song, &identity::Keypair::generate_ed25519()).unwrap();
        let (tx, mut needs) = mpsc::channel(8);
        let mut player = AudioPlayer::test_mixer();
        player.pieces = Some(Client {
            policy: Default::default(),
            tx,
            wake: Default::default(),
        });
        let (finish, wait) = tokio::sync::oneshot::channel();
        player
            .prepare_resolved_stream(
                &reqwest::Client::new(),
                Some("start".into()),
                "session".into(),
                song,
                0,
                Some(request.clone()),
                async move {
                    let _ = wait.await;
                    bail!("late download failure")
                },
            )
            .unwrap();
        // Wake the real decoder with an invalid opening while the downloader
        // remains alive, then let both workers fail on the same operation.
        let old = player.streaming.as_ref().unwrap().bytes.clone();
        old.set_total(Some(4096));
        old.append(&[0; 4096], media_cache::ByteRange::new(0, 4095).unwrap());
        let mut attempts = 0;
        let first = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                for event in player.drain_events() {
                    match event {
                        AudioPlayerEvent::DownloadStatus { event, .. } if event.code == blocked => {
                            attempts += 1
                        }
                        AudioPlayerEvent::Failed { error, .. } => panic!("{error}"),
                        _ => {}
                    }
                }
                if let Ok(need) = needs.try_recv() {
                    break need;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(attempts, 1);
        assert_eq!(first.descriptor.info.root, request.info.root);
        assert_eq!(first.index, 0);
        assert_eq!(player.decoder_operation(), Some("start"));
        assert!(old.is_canceled());
        let _ = finish.send(());
        assert!(player.streaming.as_ref().unwrap().opening.is_none());
        player.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn canceled_seek_releases_pending_peer_requests() {
        let song = track();
        let d = audio::request("music", &song, &identity::Keypair::generate_ed25519()).unwrap();
        let (tx, mut needs) = mpsc::channel(8);
        let bytes = SharedBytes::new();
        bytes.set_input(Input::Resolving);
        assert!(bytes.use_peers_before_decode((
            d,
            Client {
                policy: Default::default(),
                tx,
                wake: Default::default()
            }
        )));
        let cancel = DecodeToken::new();
        let decoder = cancel.clone();
        let (events, mut logs) = mpsc::unbounded_channel();
        let worker = tokio::task::spawn_blocking(move || {
            decode_streaming_audio(
                bytes,
                SharedPcm::new(),
                decoder,
                events,
                Some("seek".into()),
                "session".into(),
                song,
                61_123,
                Arc::new(AtomicU64::new(61_123)),
            );
        });
        let request = needs.recv().await.unwrap();
        assert_eq!(request.index, 61_123);
        assert!(request.demand.upgrade().is_some());
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap();
        assert!(request.reply.is_closed());
        assert!(request.demand.upgrade().is_none());
        assert!(logs.try_recv().is_err());
    }
}
