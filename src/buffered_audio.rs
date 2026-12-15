//! Audio that room members have already decoded. The index is a playback timestamp
//! in milliseconds. After a seek, the first slice ends at the next shared boundary.
use crate::core::PlaybackTrack;
use crate::local_audio::{AudioInfo, Descriptor, Hash, Piece};
use libp2p::identity;
use sha2::{Digest, Sha256};

const BILIBILI: &str = "bilibili-pcm-v1";
const NETEASE: &str = "netease-pcm-v1";
pub(crate) const RATE: u32 = 48_000;
pub(crate) const SLICE_MS: u64 = 250;
pub(crate) const FRAMES_PER_MS: u64 = RATE as u64 / 1000;
pub(crate) const BYTES_PER_MS: u64 = FRAMES_PER_MS * 4; // Stereo PCM16.

pub(crate) fn is_buffered_format(format: &str) -> bool {
    matches!(format, BILIBILI | NETEASE)
}

// Only the shared identity is eligible. A listener's resolved CDN URL stays local.
pub(crate) fn format_for(track: &PlaybackTrack) -> Option<&'static str> {
    if track.local_audio.is_some() || track.duration_ms == 0 {
        return None;
    }
    match track.source_kind.as_str() {
        "bilibili" if valid_bilibili_id(&track.track_id) => Some(BILIBILI),
        "netease" if crate::netease::valid_shared_track(track) => Some(NETEASE),
        _ => None,
    }
}

fn root(format: &str, room: &str, id: &str, duration: u64) -> Option<Hash> {
    // Preserve the original Bilibili hash domain for mixed-version rooms.
    let domain: &[u8] = match format {
        BILIBILI if valid_bilibili_id(id) => b"light-ear/bilibili-pcm/1\0",
        NETEASE if crate::netease::song_id_from_track_id(id).is_some() => {
            b"light-ear/netease-pcm/1\0"
        }
        _ => return None,
    };
    Some(
        Sha256::new()
            .chain_update(domain)
            .chain_update((room.len() as u64).to_be_bytes())
            .chain_update(room)
            .chain_update(duration.to_be_bytes())
            .chain_update(id)
            .finalize()
            .into(),
    )
}

pub(crate) fn reference(room: &str, track: &PlaybackTrack) -> Option<Hash> {
    if let Some(d) = &track.local_audio {
        return (d.info.room == room).then_some(d.info.root);
    }
    root(format_for(track)?, room, &track.track_id, track.duration_ms)
}

fn valid_bilibili_id(id: &str) -> bool {
    let mut parts = id.split(':');
    parts.next() == Some("bilibili")
        && parts.next().is_some_and(|s| {
            s.len() == 12 && s.starts_with("BV") && s.bytes().all(|b| b.is_ascii_alphanumeric())
        })
        && (0..2).all(|_| {
            parts
                .next()
                .is_some_and(|v| v.parse::<u64>().is_ok_and(|n| n > 0))
        })
        && parts.next().is_none()
}

pub(crate) fn request(
    room: &str,
    track: &PlaybackTrack,
    key: &identity::Keypair,
) -> Option<Descriptor> {
    let format = format_for(track)?;
    let info = AudioInfo {
        root: root(format, room, &track.track_id, track.duration_ms)?,
        room: room.into(),
        owner: key.public().to_peer_id().to_string(),
        title: track.title.clone(),
        buffered_track: Some(track.track_id.clone()),
        format: format.into(),
        duration_ms: track.duration_ms,
        sample_rate: RATE,
        length: track.duration_ms.checked_mul(BYTES_PER_MS)?,
        seek_points: vec![],
    };
    Descriptor::signed(info, key).ok()
}

pub(crate) fn valid_info(i: &AudioInfo) -> bool {
    let Some(id) = i.buffered_track.as_deref() else {
        return false;
    };
    root(&i.format, &i.room, id, i.duration_ms) == Some(i.root)
        && i.sample_rate == RATE
        && i.seek_points.is_empty()
        && i.duration_ms.checked_mul(BYTES_PER_MS) == Some(i.length)
}

pub(crate) fn slice_ms(at: u64, duration: u64) -> u64 {
    (SLICE_MS - at % SLICE_MS).min(duration.saturating_sub(at))
}

fn digest(d: &Descriptor, at: u64, bytes: &[u8]) -> Hash {
    Sha256::new()
        .chain_update(b"light-ear/buffered-piece/1\0")
        .chain_update(d.info.root)
        .chain_update(at.to_be_bytes())
        .chain_update(bytes)
        .finalize()
        .into()
}

pub(crate) fn sign(
    d: &Descriptor,
    at: u64,
    bytes: Vec<u8>,
    key: &identity::Keypair,
) -> Option<Piece> {
    let signature = key.sign(&digest(d, at, &bytes)).ok()?;
    let public = key.public().try_into_ed25519().ok()?.to_bytes();
    Some(Piece {
        proof: vec![
            public,
            signature.get(..32)?.try_into().ok()?,
            signature.get(32..)?.try_into().ok()?,
        ],
        bytes,
    })
}

pub(crate) fn signer(p: &Piece) -> Option<identity::PublicKey> {
    let [public, _, _] = p.proof.as_slice() else {
        return None;
    };
    Some(
        identity::ed25519::PublicKey::try_from_bytes(public)
            .ok()?
            .into(),
    )
}

pub(crate) fn verify(d: &Descriptor, at: u64, p: &Piece) -> bool {
    signer(p).is_some_and(|key| key.verify(&digest(d, at, &p.bytes), &p.proof[1..].concat()))
}
