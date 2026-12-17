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

const OPUS_BILIBILI: &str = "bilibili-opus-v1";
const OPUS_NETEASE: &str = "netease-opus-v1";
pub(crate) fn is_opus(format: &str) -> bool {
    matches!(format, OPUS_BILIBILI | OPUS_NETEASE)
}
pub(crate) fn span(d: &Descriptor, at: u64) -> u64 {
    if is_opus(&d.info.format) {
        (1000 - at % 1000).min(d.info.duration_ms.saturating_sub(at))
    } else {
        slice_ms(at, d.info.duration_ms)
    }
}

pub(crate) fn is_buffered_format(format: &str) -> bool {
    matches!(format, BILIBILI | NETEASE) || is_opus(format)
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
        OPUS_BILIBILI if valid_bilibili_id(id) => b"light-ear/bilibili-opus/1\0",
        OPUS_NETEASE if crate::netease::song_id_from_track_id(id).is_some() => {
            b"light-ear/netease-opus/1\0"
        }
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

pub(crate) fn opus_format(format: &str) -> Option<&'static str> {
    match format {
        BILIBILI => Some(OPUS_BILIBILI),
        NETEASE => Some(OPUS_NETEASE),
        _ => None,
    }
}
pub(crate) fn references(room: &str, t: &PlaybackTrack) -> impl Iterator<Item = Hash> {
    let alternate = format_for(t)
        .and_then(opus_format)
        .and_then(|fmt| root(fmt, room, &t.track_id, t.duration_ms));
    reference(room, t).into_iter().chain(alternate)
}
pub(crate) fn compressed(d: &Descriptor, key: &identity::Keypair) -> Option<Descriptor> {
    let mut i = d.info.clone();
    let fmt = opus_format(&i.format)?;
    i.format = fmt.into();
    i.length = opus_length(i.duration_ms)?;
    i.root = root(fmt, &i.room, i.buffered_track.as_ref()?, i.duration_ms)?;
    Descriptor::signed(i, key).ok()
}
fn opus_length(duration: u64) -> Option<u64> {
    (duration / 1000)
        .checked_mul(opus_size(1000))?
        .checked_add(opus_size(duration % 1000))
}
// Independent segments have a two-byte lookahead and fixed 20 ms packets.
// Reserve one trailing packet to flush codec delay, including on partial seeks.
const FRAME: usize = 960;
const PACKET: usize = 320;
fn opus_size(ms: u64) -> u64 {
    if ms == 0 {
        0
    } else {
        2 + (ms.div_ceil(20) + 1) * PACKET as u64
    }
}
pub(crate) fn piece_size(d: &Descriptor, at: u64) -> u64 {
    let ms = span(d, at);
    if is_opus(&d.info.format) {
        opus_size(ms)
    } else {
        ms * BYTES_PER_MS
    }
}
pub(crate) fn encode_opus(pcm: &[u8], ms: u64) -> Option<Vec<u8>> {
    if !(1..=1000).contains(&ms) || pcm.len() as u64 != ms * BYTES_PER_MS {
        return None;
    }
    let mut encoder =
        opus2::Encoder::new(RATE, opus2::Channels::Stereo, opus2::Application::Audio).ok()?;
    encoder.set_bitrate(opus2::Bitrate::Bits(128000)).ok()?;
    encoder.set_vbr(false).ok()?;
    let delay = u16::try_from(encoder.get_lookahead().ok()?).ok()?;
    if delay as usize > FRAME {
        return None;
    }
    let mut bytes = vec![0; opus_size(ms) as usize];
    bytes[..2].copy_from_slice(&delay.to_be_bytes());
    let mut samples = pcm
        .chunks_exact(2)
        .map(|p| i16::from_le_bytes([p[0], p[1]]));
    for packet in bytes[2..].chunks_exact_mut(PACKET) {
        let input: [i16; FRAME * 2] = std::array::from_fn(|_| samples.next().unwrap_or_default());
        if encoder.encode(&input, packet).ok()? != PACKET {
            return None;
        }
    }
    Some(bytes)
}
pub(crate) fn decode_opus(bytes: &[u8], ms: u64) -> Option<Vec<f32>> {
    if !(1..=1000).contains(&ms) || bytes.len() != opus_size(ms) as usize {
        return None;
    }
    let skip = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
    if skip > FRAME {
        return None;
    }
    let mut decoder = opus2::Decoder::new(RATE, opus2::Channels::Stereo).ok()?;
    let mut out = Vec::with_capacity((ms as usize + 40) * 96);
    for packet in bytes[2..].chunks_exact(PACKET) {
        let mut samples = [0i16; FRAME * 2];
        if decoder.decode(packet, &mut samples, false).ok()? != FRAME {
            return None;
        }
        out.extend(samples.iter().map(|s| *s as f32 / 32768.0));
    }
    let first = skip * 2;
    Some(out.get(first..first + ms as usize * 96)?.to_vec())
}

pub(crate) fn valid_bilibili_id(id: &str) -> bool {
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
        && (if is_opus(&i.format) {
            opus_length(i.duration_ms)
        } else {
            i.duration_ms.checked_mul(BYTES_PER_MS)
        }) == Some(i.length)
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
