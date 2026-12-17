//! Local desktop diagnostics. Never serialize wire messages, addresses, paths or raw errors here.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Info,
    Warn,
    Error,
}

// A display title can contain text intentionally excluded from diagnostics.
#[derive(Clone, PartialEq, Eq)]
struct LiveMessage(String);

impl std::fmt::Debug for LiveMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[display only]")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Event {
    pub code: String,
    pub category: String,
    pub level: Level,
    pub message: String,
    #[serde(skip)]
    live_message: Option<LiveMessage>,
    pub diagnostic: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub details: BTreeMap<String, Value>,
    #[serde(skip)]
    pub recovery_only: bool,
    #[serde(skip)]
    pub resolves: Option<&'static str>,
}

impl Event {
    fn new(code: &'static str, message: impl Into<String>, level: Level, diagnostic: bool) -> Self {
        Self {
            code: code.into(),
            category: code.split('.').next().unwrap_or("system").into(),
            level,
            message: message.into(),
            live_message: None,
            diagnostic,
            details: BTreeMap::new(),
            resolves: None,
            recovery_only: false,
        }
    }
    pub fn info(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, message, Level::Info, false)
    }
    pub fn detail(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, message, Level::Info, true)
    }
    pub fn warn(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, message, Level::Warn, false)
    }
    pub fn error(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, message, Level::Error, false)
    }
    pub fn field(mut self, key: &'static str, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }
    pub fn reference(mut self, key: &'static str, id: impl std::fmt::Display) -> Self {
        self.details.insert(key.into(), short_ref(id).into());
        self
    }
    pub fn label(mut self, key: &'static str, value: &str) -> Self {
        let label = if key == "track" {
            track_label(value)
        } else {
            safe_label(value)
        };
        self.details.insert(key.into(), label.into());
        self
    }
    pub(crate) fn track_message(
        code: &'static str,
        level: Level,
        title: &str,
        render: impl Fn(&str) -> String,
    ) -> Self {
        let label = track_label(title);
        let mut event = Self::new(code, render(&label), level, false);
        if label != title {
            event.live_message = Some(LiveMessage(render(title)));
        }
        event
    }
    /// Live feedback can use the full title even if the journal shortened it.
    pub fn live_feedback(&self) -> Option<Self> {
        let visible_info = matches!(self.code.as_str(), "queue.added" | "playback.skipped");
        if self.diagnostic || (self.level == Level::Info && !visible_info) {
            return None;
        }
        let mut feedback = self.clone();
        if let Some(LiveMessage(message)) = feedback.live_message.take() {
            feedback.message = message;
        }
        Some(feedback)
    }
    pub(crate) fn into_log(mut self) -> Self {
        self.live_message = None;
        self
    }
    pub fn queued(title: &str, item_id: &str, position: usize) -> Self {
        Self::track_message("queue.added", Level::Info, title, |title| {
            format!("Added “{title}” at queue position {position}.")
        })
        .label("track", title)
        .field("position", position)
        .reference("item", item_id)
    }
    // Only labels from this list may be sent on the wire or shown to
    // listeners. A remote peer's error string is untrusted even on a cancel.
    pub(crate) fn cause_label(error: &str) -> Option<&'static str> {
        let raw = error.to_lowercase();
        [
            (
                "already failed for this session",
                "Audio previously failed on this device",
            ),
            (
                "track is not available locally",
                "The track is missing from the local queue",
            ),
            (
                "enter a netease song id",
                "Enter a NetEase song ID or song link",
            ),
            (
                "unavailable for public playback",
                "This NetEase song is unavailable for public playback",
            ),
            (
                "waiting for an audio source",
                "No peer supplied the required audio",
            ),
            (
                "audio ended before the requested playback window",
                "Audio ended before the requested position was ready",
            ),
            ("failed to seek streaming audio", "Audio seek failed"),
            (
                "failed to probe streaming audio format",
                "Audio format probe failed",
            ),
            (
                "failed to read streaming audio packet",
                "Audio packet read failed",
            ),
            (
                "streaming audio reset required",
                "Audio stream requires a decoder reset",
            ),
            (
                "audio format changed while streaming",
                "Audio format changed during playback",
            ),
            (
                "does not contain a supported track",
                "No supported audio stream was found",
            ),
            (
                "failed to create streaming audio decoder",
                "Could not initialize audio decoder",
            ),
            ("cache is full", "Local audio cache is full"),
            ("no audio track", "No audio track was found"),
            ("permission", "Permission denied"),
            ("access is denied", "Permission denied"),
            (
                "unsupported audio format",
                "Choose MP3, FLAC, PCM WAV, or AAC in M4A",
            ),
            ("unsupported", "Unsupported format or operation"),
            ("adts", "Raw AAC requires an M4A container"),
            ("default output", "System default output unavailable"),
            ("no output", "No audio output available"),
            ("decode", "Audio decoding failed"),
            ("codec", "Audio codec unavailable"),
            ("timeout", "Request timed out"),
            ("timed out", "Request timed out"),
            ("suspended", "Remote peer suspended the connection"),
            ("reset", "Connection reset"),
            ("refused", "Connection refused"),
            ("no subscribers", "No room subscribers"),
            ("http 403", "Access refused by media service"),
            (
                "http 412",
                "Bilibili temporarily limited this device's requests",
            ),
            ("http 429", "Too many requests to the media service"),
            (
                "bilibili video info",
                "Check the BV ID and video availability",
            ),
            (
                "supported audio does not exist",
                "No supported audio stream was found",
            ),
            (
                "does not exist",
                "The requested item or part does not exist",
            ),
            ("range", "Media range request failed"),
            ("not found", "Resource unavailable"),
            ("network", "Network unavailable"),
        ]
        .iter()
        .find(|(pattern, label)| error == *label || raw.contains(pattern))
        .map(|(_, label)| *label)
    }
    pub fn cause(mut self, error: impl std::fmt::Display) -> Self {
        let error = error.to_string();
        if let Some(cause) = Self::cause_label(&error) {
            self.details.insert("cause".into(), cause.into());
        }
        let raw = error.to_lowercase();
        if let Some(host) = ["wasapi", "alsa", "coreaudio", "jack", "pulseaudio"]
            .into_iter()
            .find(|h| raw.contains(&format!("host={h}")))
        {
            self.details.insert("audio_host".into(), host.into());
        }
        if raw.contains("default_device=") {
            self.details.insert(
                "has_default_device".into(),
                (!raw.contains("default_device=none")).into(),
            );
        }
        self
    }
    pub fn only_on_recovery(mut self, code: &'static str) -> Self {
        self.recovery_only = true;
        self.recovers(code)
    }
    pub fn recovers(mut self, code: &'static str) -> Self {
        self.resolves = Some(code);
        self
    }
}

pub fn short_ref(id: impl std::fmt::Display) -> String {
    let digest = Sha256::digest(id.to_string().as_bytes());
    format!("{:x}", digest)[..12].to_owned()
}

fn contains_address_or_peer(value: &str) -> bool {
    value
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|word| word.len() >= 40 && (word.starts_with("12D3") || word.starts_with("Qm")))
        || value
            .split(|c: char| !c.is_ascii_digit() && c != '.')
            .any(|s| s.trim_matches('.').parse::<std::net::Ipv4Addr>().is_ok())
        || value
            .split(|c: char| !c.is_ascii_hexdigit() && c != ':')
            .any(|s| s.contains(':') && s.parse::<std::net::Ipv6Addr>().is_ok())
}

/// Song titles routinely contain punctuation such as AC/DC, #2 or A & B.
/// Keep the readable title, stopping before private data that can span words.
pub(crate) fn track_label(value: &str) -> String {
    let title: String = value
        .trim()
        .chars()
        .take(1024)
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let mut kept = String::new();
    let mut parts = title.split_inclusive(char::is_whitespace).peekable();
    while let Some(part) = parts.next() {
        let word = part.trim().trim_start_matches(['(', '[', '{', '"', '\'']);
        let lower = word.to_ascii_lowercase();
        let path = word.contains('\\')
            || word
                .strip_prefix('/')
                .is_some_and(|rest| rest.contains(['/', '.']))
            || ["~/", "./", "../"]
                .iter()
                .any(|prefix| word.starts_with(prefix))
            || word.as_bytes().get(1..3) == Some(b":/");
        if path
            || credential_prefix(&lower, parts.peek().map_or("", |s| s.trim()))
            || lower.contains("://")
            || lower.contains("www.")
            || word
                .split_once('@')
                .is_some_and(|(name, host)| !name.is_empty() && host.contains('.'))
            || contains_address_or_peer(word)
        {
            kept.push_str("[redacted]");
            break;
        }
        kept.push_str(part);
    }
    kept
}

fn credential_prefix(word: &str, next: &str) -> bool {
    use base64::prelude::{BASE64_STANDARD, Engine as _};
    match word {
        "bearer" => !next.is_empty(),
        "basic" => BASE64_STANDARD
            .decode(next)
            .is_ok_and(|bytes| bytes.contains(&b':')),
        _ => {
            let keys = [
                "authorization",
                "password",
                "token",
                "access_token",
                "secret",
                "api_key",
                "api-key",
            ];
            match word.split_once(['=', ':']) {
                Some((key, _)) => keys.contains(&key),
                None => keys.contains(&word) && next.starts_with(['=', ':']),
            }
        }
    }
}

/// Non-track labels use the stricter filter for free-form metadata.
pub fn safe_label(value: &str) -> String {
    let lower = value.to_lowercase();
    let sensitive = value
        .chars()
        .any(|c| c.is_control() || "/\\:=@?&#%".contains(c))
        || [
            "bearer ",
            "basic ",
            "password",
            "token ",
            "secret ",
            "api_key",
            "authorization",
            "www.",
        ]
        .iter()
        .any(|s| lower.contains(s))
        || contains_address_or_peer(value);
    if sensitive {
        return "[private label]".into();
    }
    value.trim().chars().take(160).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn track_titles_keep_punctuation_without_relaxing_room_labels() {
        for title in [
            "AC/DC - Rock & Roll (Live @ Home) #1",
            "歌手 A & B / 100%: Encore? #2",
            "Basic Instinct /Encore",
            "Secret Garden - Song = Music",
            &"长".repeat(300),
        ] {
            assert_eq!(track_label(title), title);
            let event = Event::detail("playback.streaming", "Opened").label("track", title);
            assert_eq!(event.details["track"], title);
        }
        assert_eq!(safe_label("A & B / Live"), "[private label]");
        assert_eq!(track_label("Live\nEncore"), "Live Encore");
    }

    #[test]
    fn private_data_in_titles_stays_out_of_track_messages_and_details() {
        for private in [
            r"C:\Users\Private Name\music.mp3",
            "/home/Private Name/music.mp3",
            "https://example.org/song?token=private",
            "Bearer PrivateToken",
            "Basic dXNlcjpwYXNz",
            "token = private",
            "password=private",
            "12D3KooWSensitivePeer012345678901234567890123456789",
            "name@example.org",
            "[2001:db8::1]:4444",
            "192.0.2.142",
        ] {
            let title = format!("Live & Acoustic {private}");
            let event = Event::queued(&title, "item", 1);
            assert_eq!(event.details["track"], "Live & Acoustic [redacted]");
            assert_eq!(
                event.message,
                "Added “Live & Acoustic [redacted]” at queue position 1."
            );
            assert!(event.live_feedback().unwrap().message.contains(&title));
            assert!(!serde_json::to_string(&event).unwrap().contains(private));
        }
    }

    #[test]
    fn playback_causes_classify_stream_failures_without_recording_raw_errors() {
        for (error, label) in [
            (
                "failed to seek streaming audio to 258711ms",
                "Audio seek failed",
            ),
            (
                "audio ended before the requested playback window",
                "Audio ended before the requested position was ready",
            ),
            (
                "failed to read streaming audio packet",
                "Audio packet read failed",
            ),
            (
                "streaming audio reset required",
                "Audio stream requires a decoder reset",
            ),
        ] {
            let event = Event::error("playback.stream_failed", "Failed")
                .cause(format!("{error}: https://private.example/?token=secret"));
            assert_eq!(event.details["cause"], label);
            assert!(
                !serde_json::to_string(&event)
                    .unwrap()
                    .contains("private.example")
            );
        }
    }

    #[test]
    fn vote_activity_stays_in_the_journal_while_completed_skips_reach_chat() {
        for code in [
            "vote.opened",
            "vote.ballot",
            "vote.passed",
            "vote.rejected",
            "vote.expired",
            "vote.invalidated",
        ] {
            assert!(Event::info(code, "Vote").live_feedback().is_none());
        }
        assert!(
            Event::info("playback.skipped", "Skipped")
                .live_feedback()
                .is_some()
        );
    }
}
