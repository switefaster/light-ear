//! Voice keys are independent of playback and of transport neighbors.
//! Only the two signed gossip trees carry public keys and recipient envelopes.
use crate::voice::Encoded;
use chacha20poly1305::{
    ChaCha20Poly1305, KeyInit,
    aead::{Aead, Payload},
};
use hpke::{
    Deserializable, Kem as KemTrait, OpModeR, OpModeS, Serializable,
    aead::ChaCha20Poly1305 as Wrap, kdf::HkdfSha256, kem::X25519HkdfSha256 as Kem,
};
use libp2p::identity;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use zeroize::Zeroizing;

const DOMAIN: &[u8] = b"light-ear/voice/1\0";
type Secret = Zeroizing<[u8; 32]>;
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Grant {
    pub target: String,
    enc: [u8; 32],
    sealed: Vec<u8>,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Announcement {
    pub public: [u8; 32],
    pub era: u64,
    pub serial: u64,
    pub sent: i64,
    pub grants: Vec<Grant>,
    pub limited: bool,
    // Encrypted frame delivery evidence, keyed by the original speaker.
    pub heard: BTreeMap<String, (u64, u64)>,
}
pub(super) struct Keys {
    private: <Kem as KemTrait>::PrivateKey,
    pub public: [u8; 32],
    sender: Secret,
    pub era: u64,
    pub serial: u64,
    pub sequence: u64,
    grants: BTreeMap<String, Grant>,
}
fn context(room: &str, owner: &str, target: &str, era: u64) -> Vec<u8> {
    serde_json::to_vec(&(room, owner, target, era)).unwrap()
}
impl Default for Keys {
    fn default() -> Self {
        let (private, pk) = Kem::gen_keypair(&mut rand09::rng());
        Self {
            private,
            public: pk.to_bytes().into(),
            sender: Zeroizing::new(rand::random()),
            era: 1,
            serial: 0,
            sequence: 0,
            grants: BTreeMap::new(),
        }
    }
}
impl Keys {
    pub fn rotate(&mut self) {
        self.sender = Zeroizing::new(rand::random());
        self.grants.clear();
        self.era += 1;
        self.sequence = 0;
    }
    pub fn grant(
        &mut self,
        room: &str,
        owner: &str,
        target: &str,
        public: &[u8; 32],
    ) -> Option<Grant> {
        if let Some(g) = self.grants.get(target) {
            return Some(g.clone());
        }
        let pk = <Kem as KemTrait>::PublicKey::from_bytes(public).ok()?;
        let (enc, sealed) = hpke::single_shot_seal::<Wrap, HkdfSha256, Kem, _>(
            &OpModeS::Base,
            &pk,
            DOMAIN,
            self.sender.as_ref(),
            &context(room, owner, target, self.era),
            &mut rand09::rng(),
        )
        .ok()?;
        let g = Grant {
            target: target.to_owned(),
            enc: enc.to_bytes().into(),
            sealed,
        };
        self.grants.insert(target.into(), g.clone());
        Some(g)
    }
    pub fn open(&self, room: &str, owner: &str, g: &Grant, era: u64) -> Option<Secret> {
        let enc = <Kem as KemTrait>::EncappedKey::from_bytes(&g.enc).ok()?;
        let bytes = Zeroizing::new(
            hpke::single_shot_open::<Wrap, HkdfSha256, Kem>(
                &OpModeR::Base,
                &self.private,
                &enc,
                DOMAIN,
                &g.sealed,
                &context(room, owner, &g.target, era),
            )
            .ok()?,
        );
        Some(Zeroizing::new(bytes.as_slice().try_into().ok()?))
    }
    pub fn seal(
        &mut self,
        room: &str,
        owner: &str,
        signer: &identity::Keypair,
        audio: &Encoded,
        now: i64,
    ) -> Option<Vec<u8>> {
        self.sequence = self.sequence.checked_add(1)?;
        let mut packet = Vec::with_capacity(320);
        packet.extend_from_slice(DOMAIN);
        for item in [room, owner] {
            packet.push(item.len().try_into().ok()?);
            packet.extend_from_slice(item.as_bytes());
        }
        packet.extend_from_slice(&self.public);
        packet.extend_from_slice(&self.era.to_be_bytes());
        packet.extend_from_slice(&self.sequence.to_be_bytes());
        packet.extend_from_slice(&now.to_be_bytes());
        let mut body = vec![u8::from(audio.speech)];
        body.extend_from_slice(&audio.data);
        let cipher = ChaCha20Poly1305::new((&*self.sender).into());
        let encrypted = cipher
            .encrypt(
                &nonce(self.sequence).into(),
                Payload {
                    msg: &body,
                    aad: &packet,
                },
            )
            .ok()?;
        packet.extend_from_slice(&encrypted);
        packet.extend_from_slice(&signer.sign(&packet).ok()?);
        Some(packet)
    }
}
// Each era has a fresh random sender key and a single monotonic sequence.
fn nonce(seq: u64) -> [u8; 12] {
    let mut bytes = [0; 12];
    bytes[4..].copy_from_slice(&seq.to_be_bytes());
    bytes
}

pub(super) struct Frame<'a> {
    pub room: &'a str,
    pub owner: &'a str,
    pub public: [u8; 32],
    pub era: u64,
    pub sequence: u64,
    pub sent: i64,
    header: &'a [u8],
    body: &'a [u8],
    signed: &'a [u8],
    signature: &'a [u8],
}
impl<'a> Frame<'a> {
    pub fn parse(packet: &'a [u8]) -> Option<Self> {
        let (signed, signature) = packet.split_at_checked(packet.len().checked_sub(64)?)?;
        let mut bytes = signed.strip_prefix(DOMAIN)?;
        fn label<'b>(data: &mut &'b [u8]) -> Option<&'b str> {
            let (&n, rest) = data.split_first()?;
            let (name, tail) = rest.split_at_checked(n as usize)?;
            *data = tail;
            std::str::from_utf8(name).ok()
        }
        let room = label(&mut bytes)?;
        let owner = label(&mut bytes)?;
        let (fixed, body) = bytes.split_at_checked(56)?;
        if !(18..=417).contains(&body.len()) {
            return None;
        }
        Some(Self {
            room,
            owner,
            public: fixed[..32].try_into().ok()?,
            era: u64::from_be_bytes(fixed[32..40].try_into().ok()?),
            sequence: u64::from_be_bytes(fixed[40..48].try_into().ok()?),
            sent: i64::from_be_bytes(fixed[48..].try_into().ok()?),
            header: &signed[..signed.len() - body.len()],
            body,
            signed,
            signature,
        })
    }
    pub fn verify(&self, key: &identity::PublicKey) -> bool {
        key.verify(self.signed, self.signature)
    }
    pub fn decrypt(&self, key: &Secret) -> Option<(bool, Vec<u8>)> {
        let cipher = ChaCha20Poly1305::new((&**key).into());
        let body = cipher
            .decrypt(
                &nonce(self.sequence).into(),
                Payload {
                    msg: self.body,
                    aad: self.header,
                },
            )
            .ok()?;
        Some((*body.first()? == 1, body[1..].to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn voice_grants_are_room_and_recipient_bound() {
        let mut source = Keys::default();
        let listener = Keys::default();
        let bridge = Keys::default();
        let signer = identity::Keypair::generate_ed25519();
        let grant = source
            .grant("room", "owner", "sam", &listener.public)
            .unwrap();
        assert!(bridge.open("room", "owner", &grant, 1).is_none());
        assert!(listener.open("other", "owner", &grant, 1).is_none());
        let key = listener.open("room", "owner", &grant, 1).unwrap();
        let audio = Encoded {
            generation: 0,
            created: std::time::Instant::now(),
            speech: true,
            data: vec![1, 2, 3],
        };
        let mut bytes = source.seal("room", "owner", &signer, &audio, 10).unwrap();
        let f = Frame::parse(&bytes).unwrap();
        assert!(f.verify(&signer.public()));
        assert_eq!(f.decrypt(&key), Some((true, audio.data.clone())));
        for i in 0..bytes.len() {
            assert!(!Frame::parse(&bytes[..i]).is_some_and(|frame| frame.verify(&signer.public())));
        }
        let index = bytes.len() - 65;
        bytes[index] ^= 1;
        let altered = Frame::parse(&bytes).unwrap();
        assert!(!altered.verify(&signer.public()));
        assert!(altered.decrypt(&key).is_none());
        source.rotate();
        let new = source.seal("room", "owner", &signer, &audio, 11).unwrap();
        assert!(Frame::parse(&new).unwrap().decrypt(&key).is_none());
    }
}
