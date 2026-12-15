//! Online queue lookups run in the same ordered stream as local imports.
use std::sync::{Arc, Mutex};

use super::{Duration, Instant, LocalMediaResolver, PlaybackTrack, Result, bilibili, netease};
use crate::core::{QueueReply, QueueResponder};

pub(super) enum PendingTrack {
    Import(
        Option<String>,
        Result<(PlaybackTrack, Option<crate::local_audio::Source>)>,
    ),
    Online(QueueResponder, Result<OnlineLookup>),
}

pub(super) enum OnlineLookup {
    Track(PlaybackTrack),
    Parts(QueueReply),
}

struct Video {
    bvid: String,
    at: Instant,
    info: Arc<bilibili::BilibiliVideoInfo>,
}

// Share one recent view response between opening the picker and playing a
// selection. Never send CIDs, upstream URLs or other playback data to the form.
#[derive(Default, Clone)]
pub(super) struct VideoCache(Arc<Mutex<Option<Video>>>);

impl VideoCache {
    pub(super) fn get(&self, bvid: &str) -> Option<Arc<bilibili::BilibiliVideoInfo>> {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .filter(|v| v.bvid == bvid && v.at.elapsed() < Duration::from_secs(120))
            .map(|v| v.info.clone())
    }
}

impl LocalMediaResolver {
    async fn queue_video_info(
        &self,
        client: &reqwest::Client,
        bvid: &str,
    ) -> Result<Arc<bilibili::BilibiliVideoInfo>> {
        let mut last_block = self.last_block.lock().await;
        if let Some(info) = self.queue_video.get(bvid) {
            return Ok(info);
        }
        if last_block.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            return Err(bilibili::ResolutionCooldown.into());
        }
        let url = bilibili::VIDEO_INFO_URL;
        #[cfg(test)]
        let url = self.test_media_url.as_deref().unwrap_or(url);
        let result = bilibili::video_info(client, bvid, url).await;
        if result
            .as_ref()
            .is_err_and(bilibili::is_http_precondition_failed)
        {
            *last_block = Some(Instant::now());
        }
        let info = Arc::new(result?);
        *self.queue_video.0.lock().unwrap() = Some(Video {
            bvid: bvid.to_owned(),
            at: Instant::now(),
            info: info.clone(),
        });
        Ok(info)
    }

    pub(super) async fn lookup_song(
        &self,
        client: &reqwest::Client,
        input: &str,
        known: Vec<PlaybackTrack>,
    ) -> Result<OnlineLookup> {
        let track = match bilibili::song_input(&self.no_redirect_http, input).await? {
            bilibili::SongInput::Netease(song) => {
                netease::resolve_track(&self.no_redirect_http, &song).await?
            }
            bilibili::SongInput::Bilibili { bvid, part } => {
                if part.is_none()
                    && let Some(picker) = self.queue_video_info(client, &bvid).await?.picker(&bvid)
                {
                    return Ok(OnlineLookup::Parts(picker));
                }
                let part = part.unwrap_or(1);
                if let Some(track) = known.into_iter().find(|t| t.bvid == bvid && t.part == part) {
                    track
                } else {
                    self.resolve(client, &bvid, part, None).await?
                }
            }
        };
        Ok(OnlineLookup::Track(track))
    }
}

pub(super) fn user_error(error: &anyhow::Error) -> String {
    let reason = format!("{error:#}");
    let message = if reason.contains("invalid song input") {
        "Enter a Bilibili link or BV ID, or a NetEase song link or numeric ID."
    } else if reason.contains("invalid Bilibili part") || reason.contains("does not exist") {
        "That part is unavailable. Try the BV ID without a part number."
    } else if reason.contains("could not resolve Bilibili link") {
        "Could not follow this Bilibili link. Try the full video URL or BV ID."
    } else if bilibili::is_http_precondition_failed(error) {
        "Bilibili temporarily limited requests. Try again in a minute."
    } else {
        crate::diagnostics::Event::cause_label(&reason)
            .unwrap_or("Could not load this song. Check the link and try again.")
    };
    message.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queue_input_reuses_the_selected_part_and_skips_a_single_part_picker() {
        let bvid = "BV196Ex61ES1";
        let resolver = LocalMediaResolver::new().unwrap();
        let http = bilibili::client().unwrap();
        let intro = serde_json::json!({"part":"Intro", "duration":42, "cid":100});
        let finale = serde_json::json!({"part":"Finale", "duration":90, "cid":101});
        let set_pages = |pages| {
            let data = serde_json::json!({"title":"Show", "pages":pages});
            *resolver.queue_video.0.lock().unwrap() = Some(Video {
                bvid: bvid.into(),
                at: Instant::now(),
                info: Arc::new(serde_json::from_value(data).unwrap()),
            });
        };
        let known = || {
            [1, 2]
                .into_iter()
                .map(|part| PlaybackTrack {
                    track_id: format!("bilibili:{bvid}:{part}:{}", 99 + part),
                    title: format!("Part {part}"),
                    source_kind: "bilibili".into(),
                    bvid: bvid.into(),
                    part,
                    duration_ms: 42_000,
                    audio_url: String::new(),
                    audio_backups: vec![],
                    referer: String::new(),
                    media_init_range: None,
                    media_index_range: None,
                    media_is_progressive: false,
                    local_audio: None,
                })
                .collect()
        };
        set_pages(vec![intro.clone(), finale]);
        assert!(matches!(
            resolver.lookup_song(&http, bvid, known()).await.unwrap(),
            OnlineLookup::Parts(_)
        ));
        for part in [1, 2] {
            let link = format!("https://www.bilibili.com/video/{bvid}/?p={part}");
            let OnlineLookup::Track(track) =
                resolver.lookup_song(&http, &link, known()).await.unwrap()
            else {
                panic!("explicit part should skip the picker")
            };
            assert_eq!(track.part, part);
        }
        set_pages(vec![intro]);
        assert!(
            matches!(resolver.lookup_song(&http, bvid, known()).await.unwrap(), OnlineLookup::Track(track) if track.part == 1)
        );
    }
}
