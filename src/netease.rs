use std::{num::NonZeroU64, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use reqwest::{Client, Url, header, redirect};
use serde::Deserialize;

use crate::core::PlaybackTrack;

pub(crate) const ORIGIN: &str = "https://music.163.com";
const HOME: &str = "https://music.163.com/";
const INVALID_SONG: &str = "Enter a NetEase song ID or song link.";
const UNAVAILABLE: &str = "This NetEase song is unavailable for public playback.";

#[derive(Debug)]
pub(crate) struct RestrictedSong;
impl std::fmt::Display for RestrictedSong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(UNAVAILABLE)
    }
}
impl std::error::Error for RestrictedSong {}

pub(crate) fn client() -> Result<Client> {
    // The public media endpoint redirects to an expiring, sometimes HTTP, CDN URL.
    // Inspect that redirect locally and fetch the audio over HTTPS.
    Ok(Client::builder()
        .redirect(redirect::Policy::none())
        .user_agent("Mozilla/5.0")
        .timeout(Duration::from_secs(15))
        .build()?)
}

fn numeric_id(value: &str) -> Option<NonZeroU64> {
    if value.bytes().all(|b| b.is_ascii_digit()) {
        value.parse().ok()
    } else {
        None
    }
}

fn song_link_id(url: &Url) -> Option<NonZeroU64> {
    if !matches!(url.scheme(), "https" | "http")
        || !matches!(url.host_str(), Some("music.163.com" | "y.music.163.com"))
    {
        return None;
    }
    let route = match url.fragment().filter(|f| f.starts_with('/')) {
        Some(fragment) => Url::parse(HOME).ok()?.join(fragment).ok()?,
        None => url.clone(),
    };
    let path = route.path().trim_end_matches('/');
    if matches!(path, "/song" | "/m/song") {
        return route
            .query_pairs()
            .find(|(key, _)| key == "id")
            .and_then(|(_, id)| numeric_id(&id));
    }
    numeric_id(path.strip_prefix("/song/")?)
}

pub(crate) async fn input_id(client: &Client, input: &str) -> Result<NonZeroU64> {
    let input = input.trim();
    if let Some(id) = numeric_id(input) {
        return Ok(id);
    }
    // Mobile shares can include an artist, title and attribution around the link.
    for word in input.split_whitespace() {
        let Some(start) = word.find("https://").or_else(|| word.find("http://")) else {
            continue;
        };
        let Ok(url) = Url::parse(&word[start..]) else {
            continue;
        };
        if let Some(id) = song_link_id(&url) {
            return Ok(id);
        }
        if url.host_str() == Some("163cn.tv")
            && matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && url.port().is_none()
        {
            let mut url = url;
            url.set_scheme("https").map_err(|_| anyhow!(INVALID_SONG))?;
            let response = client.get(url).send().await?.error_for_status()?;
            let id = response
                .headers()
                .get(header::LOCATION)
                .and_then(|h| h.to_str().ok())
                .and_then(|location| Url::parse(location).ok())
                .and_then(|url| song_link_id(&url));
            return id.context(INVALID_SONG);
        }
    }
    anyhow::bail!(INVALID_SONG)
}

pub(crate) fn track_song_id(track: &PlaybackTrack) -> Option<NonZeroU64> {
    if track.source_kind != "netease" {
        return None;
    }
    song_id_from_track_id(&track.track_id)
}

pub(crate) fn song_id_from_track_id(track_id: &str) -> Option<NonZeroU64> {
    let value = track_id.strip_prefix("netease:")?;
    numeric_id(value).filter(|_| !value.starts_with('0'))
}

fn media_url(id: NonZeroU64) -> String {
    format!("{ORIGIN}/song/media/outer/url?id={id}.mp3")
}

pub(crate) fn valid_shared_track(track: &PlaybackTrack) -> bool {
    track_song_id(track).is_some_and(|id| track.audio_url == media_url(id))
        && track.referer == HOME
        && track.duration_ms > 0
        && track.bvid.is_empty()
        && track.part == 0
        && !track.media_is_progressive
        && track.media_init_range.is_none()
        && track.media_index_range.is_none()
}

#[derive(Deserialize)]
struct SongDetail {
    code: i64,
    #[serde(default)]
    songs: Vec<Song>,
}

#[derive(Deserialize)]
struct Song {
    id: u64,
    name: String,
    duration: u64,
    fee: Option<u32>,
    #[serde(default)]
    artists: Vec<Artist>,
}

#[derive(Deserialize)]
struct Artist {
    name: String,
}

impl SongDetail {
    fn into_track(self, id: NonZeroU64) -> Result<PlaybackTrack> {
        ensure!(
            self.code == 200,
            "NetEase song lookup failed (code {})",
            self.code
        );
        let song = self
            .songs
            .into_iter()
            .find(|s| s.id == id.get())
            .context(UNAVAILABLE)?;
        if matches!(song.fee, Some(1 | 4)) {
            return Err(RestrictedSong.into());
        }
        ensure!(
            song.duration > 0 && !song.name.trim().is_empty(),
            "{UNAVAILABLE}"
        );
        let artists = song
            .artists
            .iter()
            .map(|a| a.name.trim())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(", ");
        let title = if artists.is_empty() {
            song.name
        } else {
            format!("{} — {artists}", song.name)
        };
        Ok(public_track(id, title, song.duration))
    }
}

pub(crate) fn public_track(id: NonZeroU64, title: String, duration_ms: u64) -> PlaybackTrack {
    PlaybackTrack {
        track_id: format!("netease:{id}"),
        title,
        source_kind: "netease".into(),
        bvid: String::new(),
        part: 0,
        duration_ms,
        audio_url: media_url(id),
        audio_backups: Vec::new(),
        referer: HOME.into(),
        media_init_range: None,
        media_index_range: None,
        media_is_progressive: false,
        local_audio: None,
    }
}

pub(crate) async fn resolve_track(client: &Client, input: &str) -> Result<PlaybackTrack> {
    let id = input_id(client, input).await?;
    song_detail(client, id, &format!("{ORIGIN}/api/song/detail/")).await
}

pub(crate) async fn song_detail(
    client: &Client,
    id: NonZeroU64,
    endpoint: &str,
) -> Result<PlaybackTrack> {
    client
        .get(endpoint)
        .query(&[("id", id.to_string()), ("ids", format!("[{id}]"))])
        .header(header::REFERER, HOME)
        .send()
        .await?
        .error_for_status()?
        .json::<SongDetail>()
        .await?
        .into_track(id)
}

fn cdn_url(location: &str) -> Result<Url> {
    let mut url = Url::parse(HOME)?.join(location)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url
                .host_str()
                .is_some_and(|host| host.ends_with(".music.126.net"))
            && url.username().is_empty()
            && url.password().is_none()
            && url.port().is_none(),
        "{UNAVAILABLE}"
    );
    url.set_scheme("https").map_err(|_| anyhow!(UNAVAILABLE))?;
    Ok(url)
}

pub(crate) async fn playable_track(
    client: &Client,
    track: &PlaybackTrack,
) -> Result<PlaybackTrack> {
    let id = track_song_id(track).context(INVALID_SONG)?;
    let response = client
        .get(media_url(id))
        .header(header::REFERER, HOME)
        .send()
        .await?;
    ensure!(response.status().is_redirection(), "{UNAVAILABLE}");
    let location = response
        .headers()
        .get(header::LOCATION)
        .context(UNAVAILABLE)?
        .to_str()?;
    let mut playable = track.clone();
    playable.audio_url = cdn_url(location)?.to_string();
    playable.referer = HOME.into();
    Ok(playable)
}

#[cfg(test)]
pub(crate) fn test_track(duration_ms: u64) -> PlaybackTrack {
    SongDetail {
        code: 200,
        songs: vec![Song {
            id: 42,
            name: "Example".into(),
            duration: duration_ms,
            fee: Some(0),
            artists: vec![],
        }],
    }
    .into_track(NonZeroU64::new(42).unwrap())
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn accepts_song_ids_and_song_links_only() {
        let client = client().unwrap();
        for input in [
            " 00420664 ",
            "https://music.163.com/song?id=420664",
            "https://music.163.com/#/song?id=420664&userid=123",
            "分享歌曲《歌》https://y.music.163.com/m/song?id=420664 (@网易云音乐)",
            "http://music.163.com/song/420664/",
        ] {
            assert_eq!(input_id(&client, input).await.unwrap().get(), 420664);
        }
        for input in [
            "",
            "0",
            "+420664",
            "-1",
            "18446744073709551616",
            "not a link",
            "https://music.163.com/playlist?id=420664",
            "https://music.163.com.evil.test/song?id=420664",
            "https://music.163.com/song?id=no",
        ] {
            assert!(input_id(&client, input).await.is_err(), "{input}");
        }
    }

    #[test]
    fn metadata_binds_public_track_to_song_id() {
        let id = NonZeroU64::new(42).unwrap();
        let song = json!({"id":42, "name":"Song", "duration":123456, "fee":8, "artists":[{"name":"A"},{"name":"B"}]});
        let make_track = |code, songs| {
            serde_json::from_value::<SongDetail>(json!({"code":code, "songs":songs}))
                .unwrap()
                .into_track(id)
        };
        let mut track = make_track(200, vec![song.clone()]).unwrap();
        assert_eq!(track.title, "Song — A, B");
        assert_eq!(track.duration_ms, 123456);
        assert_eq!(track.track_id, "netease:42");
        assert!(valid_shared_track(&track));
        track.audio_url = "https://example.test/clip".into();
        assert!(!valid_shared_track(&track));
        assert!(make_track(500, vec![song.clone()]).is_err());
        assert!(make_track(200, vec![]).is_err());
        for (key, value) in [("id", 43), ("duration", 0), ("fee", 1), ("fee", 4)] {
            let mut bad = song.clone();
            bad[key] = json!(value);
            assert!(make_track(200, vec![bad]).is_err());
        }
    }

    #[test]
    fn follows_only_public_music_cdn_locations_over_https() {
        assert_eq!(
            cdn_url("http://m10.music.126.net/path/song.mp3?q=a+b")
                .unwrap()
                .as_str(),
            "https://m10.music.126.net/path/song.mp3?q=a+b"
        );
        for url in [
            "/404",
            "https://music.163.com/login",
            "https://music.126.net.evil.test/a",
            "file:///x.mp3",
        ] {
            assert!(cdn_url(url).is_err(), "{url}");
        }
    }
}
