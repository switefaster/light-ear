//! Native voice endpoint. Only controls and a metered snapshot cross the WebView
//! boundary. The swarm exchanges bounded, already encoded frames with the worker.
mod dsp;
mod input;
use crossbeam_queue::ArrayQueue;
pub(crate) use dsp::Mix;
use dsp::{Effects, FRAME, RATE};
pub use input::list_input_devices;
use rodio::{Player, buffer::SamplesBuffer};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Settings {
    device: Option<String>,
    output: Option<String>,
    push: bool,
    reverb: bool,
    echo: bool,
    duck: bool,
    reduction: u8,
    volume: u8,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    #[default]
    Off,
    Live,
    Recording,
    Playback,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    Configure {
        settings: Settings,
    },
    Activate {
        room: String,
        push: bool,
    },
    Stop,
    CancelTest,
    Test,
    Speaker {
        peer: String,
        volume: u8,
        muted: bool,
    },
}
#[derive(Clone, Serialize, Debug)]
pub struct Speaker {
    pub peer: String,
    pub ready: bool,
    pub talking: bool,
    pub volume: u8,
    pub muted: bool,
}
#[derive(Default, Clone, Serialize)]
pub struct View {
    pub room: Option<String>,
    mode: Mode,
    level: u8,
    talking: bool,
    error: Option<&'static str>,
    pub speakers: Vec<Speaker>,
}
#[derive(Default)]
struct State {
    config: Settings,
    view: View,
    generation: u64,
    membership: u64,
    mix: Option<Arc<Mix>>,
    low_rate: bool,
    spoke: Option<Instant>,
}
impl State {
    fn set(&mut self, mode: Mode, error: Option<&'static str>) {
        self.generation = self.generation.wrapping_add(1);
        self.view.mode = mode;
        self.view.error = error;
        self.spoke = None;
        self.view.talking = false;
        self.view.level = 0;
    }
}

pub(crate) struct Encoded {
    pub generation: u64,
    pub created: Instant,
    pub speech: bool,
    pub data: Vec<u8>,
}
pub(crate) struct Incoming {
    pub peer: String,
    pub membership: u64,
    pub audio: Encoded,
}
struct Shared {
    state: Mutex<State>,
    tx: ArrayQueue<Encoded>,
    rx: ArrayQueue<Incoming>,
}
#[derive(Clone)]
pub struct Voice(Arc<Shared>);
impl std::fmt::Debug for Voice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Voice")
    }
}
impl Default for Voice {
    fn default() -> Self {
        let voice = Self::detached();
        let shared = Arc::downgrade(&voice.0);
        std::thread::Builder::new()
            .name("room-voice".into())
            .spawn(move || {
                let mut worker = Worker::default();
                while let Some(s) = shared.upgrade() {
                    worker.tick(&s);
                    drop(s);
                    std::thread::sleep(Duration::from_millis(if worker.idle() { 20 } else { 4 }));
                }
            })
            .expect("voice worker");
        // Opening a device may wait on a system permission dialog. Keep
        // incoming audio and its controls responsive during that wait.
        let shared = Arc::downgrade(&voice.0);
        std::thread::Builder::new()
            .name("voice-listen".into())
            .spawn(move || {
                let mut listener = Listener::default();
                while let Some(s) = shared.upgrade() {
                    listener.play(&s);
                    drop(s);
                    std::thread::sleep(Duration::from_millis(if listener.receivers.is_empty() {
                        12
                    } else {
                        4
                    }));
                }
            })
            .expect("voice listener");
        voice
    }
}
impl Voice {
    pub(crate) fn detached() -> Self {
        let mut state = State::default();
        state.config.volume = 100;
        Self(Arc::new(Shared {
            state: Mutex::new(state),
            tx: ArrayQueue::new(4),
            rx: ArrayQueue::new(64),
        }))
    }
    pub fn view(&self) -> View {
        self.0.state.lock().unwrap().view.clone()
    }
    pub fn control(&self, command: Command) -> Result<View, String> {
        let mut s = self.0.state.lock().unwrap();
        match command {
            Command::Configure { settings } => {
                if s.config.device != settings.device
                    || s.config.push != settings.push
                    || (s.config.output != settings.output
                        && matches!(s.view.mode, Mode::Recording | Mode::Playback))
                {
                    s.set(Mode::Off, None);
                }
                s.config = settings;
            }
            Command::Activate { room, push } => {
                if s.view.room.as_ref() != Some(&room)
                    || s.config.push != push
                    || s.view.mode != Mode::Off
                {
                    return Err("Microphone action expired.".into());
                }
                s.set(Mode::Live, None);
            }
            Command::Stop => s.set(Mode::Off, None),
            Command::CancelTest => {
                if matches!(s.view.mode, Mode::Recording | Mode::Playback) {
                    s.set(Mode::Off, None);
                }
            }
            Command::Test => s.set(Mode::Recording, None),
            Command::Speaker {
                peer,
                volume,
                muted,
            } => {
                if let Some(p) = s.view.speakers.iter_mut().find(|p| p.peer == peer) {
                    p.volume = volume.min(150);
                    p.muted = muted;
                }
            }
        }
        Ok(s.view.clone())
    }
    pub fn blur(&self) {
        let mut s = self.0.state.lock().unwrap();
        if s.config.push && s.view.mode == Mode::Live {
            s.set(Mode::Off, None);
        }
    }
    pub fn change_room(&self, room: Option<String>) {
        let mut s = self.0.state.lock().unwrap();
        s.set(Mode::Off, None);
        s.membership += 1;
        s.view.room = room;
        s.view.speakers.clear();
        s.mix = None;
        while self.0.rx.pop().is_some() {}
        while self.0.tx.pop().is_some() {}
    }
    pub(crate) fn route(&self, peers: &BTreeMap<String, bool>, mix: Option<Arc<Mix>>, low: bool) {
        let mut s = self.0.state.lock().unwrap();
        if matches!(s.view.mode, Mode::Recording | Mode::Playback)
            && s.mix.as_ref().map(Arc::as_ptr) != mix.as_ref().map(Arc::as_ptr)
        {
            s.set(
                Mode::Off,
                Some("Output changed. Start a new microphone test."),
            );
        }
        s.mix = mix;
        s.low_rate = low;
        s.view.speakers.retain(|p| peers.contains_key(&p.peer));
        for (peer, &ready) in peers {
            if let Some(p) = s.view.speakers.iter_mut().find(|p| &p.peer == peer) {
                p.ready = ready
            } else {
                s.view.speakers.push(Speaker {
                    peer: peer.clone(),
                    ready,
                    volume: 100,
                    muted: false,
                    talking: false,
                });
            }
        }
    }
    pub(crate) fn live(&self) -> Option<u64> {
        let s = self.0.state.lock().unwrap();
        (s.view.mode == Mode::Live).then_some(s.generation)
    }
    pub(crate) fn take(&self) -> Option<Encoded> {
        while let Some(packet) = self.0.tx.pop() {
            if self.live() == Some(packet.generation)
                && packet.created.elapsed() < Duration::from_millis(100)
            {
                return Some(packet);
            }
        }
        None
    }
    pub(crate) fn receive(&self, peer: String, speech: bool, data: Vec<u8>) {
        let s = self.0.state.lock().unwrap();
        self.0.rx.force_push(Incoming {
            membership: s.membership,
            peer,
            audio: Encoded {
                generation: 0,
                created: Instant::now(),
                speech,
                data,
            },
        });
    }
    #[cfg(test)]
    pub(crate) fn inject(&self, data: Vec<u8>) {
        self.0.tx.force_push(Encoded {
            generation: self.live().unwrap(),
            created: Instant::now(),
            speech: true,
            data,
        });
    }
    #[cfg(test)]
    pub(crate) fn received(&self) -> Option<Incoming> {
        self.0.rx.pop()
    }
    #[cfg(test)]
    pub(crate) fn limited(&self) -> bool {
        self.0.state.lock().unwrap().low_rate
    }
}

struct Receiver {
    decoder: opus2::Decoder,
    sink: Arc<dsp::Playout>,
    last: Instant,
    talking: Option<Instant>,
}
impl Drop for Receiver {
    fn drop(&mut self) {
        self.sink.stop();
    }
}
impl Receiver {
    fn new(m: &Mix) -> Option<Self> {
        Some(Self {
            decoder: opus2::Decoder::new(RATE, opus2::Channels::Mono).ok()?,
            sink: dsp::Playout::new(m),
            last: Instant::now(),
            talking: None,
        })
    }
    fn receive(&mut self, audio: Encoded) {
        if audio.created.elapsed() > Duration::from_millis(100) {
            return;
        }
        let mut pcm = [0.; FRAME];
        if self.decoder.decode_float(&audio.data, &mut pcm, false).ok() != Some(FRAME) {
            return;
        }
        self.last = Instant::now();
        if audio.speech {
            self.talking = Some(self.last)
        }
        self.sink.push(audio.created, pcm);
    }
}
fn samples(pcm: Vec<f32>) -> SamplesBuffer {
    SamplesBuffer::new(1.try_into().unwrap(), RATE.try_into().unwrap(), pcm)
}

struct Capture {
    input: input::Input,
    effects: Effects,
    flags: (bool, bool),
    encoder: opus2::Encoder,
    bitrate: i32,
    clip: Vec<f32>,
}
impl Capture {
    fn new(c: &Settings, input: input::Input) -> anyhow::Result<Self> {
        let mut encoder =
            opus2::Encoder::new(RATE, opus2::Channels::Mono, opus2::Application::Voip)?;
        encoder.set_dtx(true)?;
        Ok(Self {
            input,
            effects: Effects::new(c.echo, c.reverb),
            flags: (c.echo, c.reverb),
            encoder,
            bitrate: 32000,
            clip: Vec::new(),
        })
    }
}
struct Preview {
    player: Player,
    _output: Option<rodio::MixerDeviceSink>,
    started: Instant,
}
impl Preview {
    fn open(mix: Option<&Mix>, device: Option<&str>) -> anyhow::Result<Self> {
        let mix = match mix {
            Some(m) if crate::player::output_matches(device, m.device_id.as_deref())? => Some(m),
            _ => None,
        };
        let output = if mix.is_none() {
            let (events, _) = tokio::sync::mpsc::unbounded_channel();
            Some(crate::player::open_output(device, false, events)?.0)
        } else {
            None
        };
        let player = Player::connect_new(match mix {
            Some(m) => &m.voices,
            None => output.as_ref().unwrap().mixer(),
        });
        Ok(Self {
            player,
            _output: output,
            started: Instant::now(),
        })
    }
}
#[derive(Default)]
struct Worker {
    generation: u64,
    mix: Option<Arc<Mix>>,
    capture: Option<Capture>,
    preview: Option<Preview>,
}
impl Worker {
    fn idle(&self) -> bool {
        self.capture.is_none() && self.preview.is_none()
    }
    fn tick(&mut self, shared: &Shared) {
        let (generation, mode, c, mix, low) = {
            let s = shared.state.lock().unwrap();
            (
                s.generation,
                s.view.mode,
                s.config.clone(),
                s.mix.clone(),
                s.low_rate,
            )
        };
        if self.generation != generation {
            self.generation = generation;
            self.capture = None;
            self.preview = None;
        }
        if self.mix.as_ref().map(Arc::as_ptr) != mix.as_ref().map(Arc::as_ptr) {
            if let Some(m) = self.mix.take() {
                m.echo(false);
            }
            self.mix = mix;
            if let Some(cap) = self.capture.as_mut() {
                cap.effects = Effects::new(c.echo, c.reverb);
            }
        }
        if let Some(m) = self.mix.as_ref() {
            m.echo(c.echo && matches!(mode, Mode::Recording | Mode::Live));
        }
        if let Err(msg) = self.process_input(shared, &c, mode, low, Preview::open) {
            self.capture = None;
            self.preview = None;
            let mut s = shared.state.lock().unwrap();
            if s.generation == generation {
                s.set(Mode::Off, Some(msg));
            }
        }
    }
    fn process_input(
        &mut self,
        shared: &Shared,
        c: &Settings,
        mode: Mode,
        low: bool,
        open_preview: impl FnOnce(Option<&Mix>, Option<&str>) -> anyhow::Result<Preview>,
    ) -> Result<(), &'static str> {
        if mode == Mode::Playback {
            if let Some(p) = self.preview.as_ref() {
                if p.started.elapsed() > Duration::from_secs(5) {
                    return Err("Microphone preview output disconnected.");
                }
                if p.player.empty() {
                    let mut s = shared.state.lock().unwrap();
                    if s.generation == self.generation {
                        s.set(Mode::Off, None);
                    }
                }
            }
            return Ok(());
        }
        if !matches!(mode, Mode::Recording | Mode::Live) {
            return Ok(());
        }
        if self.capture.is_none() {
            let input = input::Input::open(c.device.as_deref(), || {
                shared.state.lock().unwrap().generation == self.generation
            })
            .map_err(|_| "Cannot open the microphone. Check permissions and the selected input.")?;
            // Permission prompts can outlive a key press, a dialog or a room.
            if shared.state.lock().unwrap().generation != self.generation {
                return Ok(());
            }
            self.capture =
                Some(Capture::new(c, input).map_err(|_| "Cannot start the voice encoder.")?);
        }
        let cap = self.capture.as_mut().unwrap();
        let Some(mut pcm) = cap
            .input
            .read(c.device.as_deref())
            .map_err(|_| "Microphone disconnected. Select an input and try again.")?
        else {
            return Ok(());
        };
        if cap.flags != (c.echo, c.reverb) {
            cap.flags = (c.echo, c.reverb);
            cap.effects = Effects::new(c.echo, c.reverb);
        }
        let level = (pcm.iter().map(|v| v.abs()).fold(0f32, f32::max).sqrt() * 100.) as u8;
        let speech = cap.effects.apply(&mut pcm, self.mix.as_deref());
        {
            let mut s = shared.state.lock().unwrap();
            if s.generation != self.generation {
                return Ok(());
            }
            s.view.level = level.min(100);
            if mode == Mode::Live && speech {
                s.spoke = Some(Instant::now());
            }
        }
        if mode == Mode::Recording {
            cap.clip.extend_from_slice(&pcm);
            if cap.clip.len() >= RATE as usize * 3 {
                let clip = std::mem::take(&mut cap.clip);
                self.capture = None;
                if shared.state.lock().unwrap().generation != self.generation {
                    return Ok(());
                }
                let preview = open_preview(self.mix.as_deref(), c.output.as_deref())
                    .map_err(|_| "Cannot open the preview output.")?;
                let mut s = shared.state.lock().unwrap();
                if s.generation == self.generation {
                    preview.player.append(samples(clip));
                    self.preview = Some(preview);
                    s.view.mode = Mode::Playback;
                    s.view.level = 0;
                }
            }
        } else {
            if shared.state.lock().unwrap().generation != self.generation {
                return Ok(());
            }
            let mut data = vec![0; 400];
            // Cut back immediately, then ramp up over three seconds of audio.
            cap.bitrate = if low {
                14000
            } else {
                (cap.bitrate + 120).min(32000)
            };
            let _ = cap.encoder.set_bitrate(opus2::Bitrate::Bits(cap.bitrate));
            let n = cap
                .encoder
                .encode_float(&pcm, &mut data)
                .map_err(|_| "Voice encoder failed.")?;
            if n > 2 {
                data.truncate(n);
                shared.tx.force_push(Encoded {
                    generation: self.generation,
                    created: Instant::now(),
                    speech,
                    data,
                });
            }
        }
        Ok(())
    }
}
#[derive(Default)]
struct Listener {
    membership: u64,
    mix: Option<Arc<Mix>>,
    receivers: BTreeMap<String, Receiver>,
}
impl Listener {
    fn play(&mut self, shared: &Shared) {
        {
            let s = shared.state.lock().unwrap();
            if self.membership != s.membership
                || self.mix.as_ref().map(Arc::as_ptr) != s.mix.as_ref().map(Arc::as_ptr)
            {
                if let Some(m) = self.mix.take() {
                    m.duck(0);
                }
                self.mix = s.mix.clone();
                self.membership = s.membership;
                self.receivers.clear();
            }
        }
        let Some(mix) = self.mix.as_ref() else { return };
        for _ in 0..shared.rx.capacity() {
            let Some(packet) = shared.rx.pop() else { break };
            if packet.membership != self.membership
                || packet.audio.created.elapsed() > Duration::from_millis(100)
            {
                continue;
            }
            let volume = {
                let s = shared.state.lock().unwrap();
                if s.membership != self.membership {
                    return;
                }
                let Some(p) = s
                    .view
                    .speakers
                    .iter()
                    .find(|p| p.peer == packet.peer && !p.muted)
                else {
                    continue;
                };
                gain(&s.config, p)
            };
            if !self.receivers.contains_key(&packet.peer)
                && let Some(r) = Receiver::new(mix)
            {
                self.receivers.insert(packet.peer.clone(), r);
            }
            if let Some(r) = self.receivers.get_mut(&packet.peer) {
                r.sink.volume(volume);
                r.receive(packet.audio);
            }
        }
        let mut s = shared.state.lock().unwrap();
        if s.membership != self.membership {
            return;
        }
        self.receivers.retain(|id, r| {
            r.last.elapsed() < Duration::from_secs(2)
                && s.view.speakers.iter().any(|p| &p.peer == id && !p.muted)
        });
        let active =
            |last: Option<Instant>| last.is_some_and(|t| t.elapsed() < Duration::from_millis(180));
        s.view.talking = s.view.mode == Mode::Live && active(s.spoke);
        let mut speaking = s.view.talking;
        let State { view, config, .. } = &mut *s;
        for p in &mut view.speakers {
            p.talking = false;
            if let Some(r) = self.receivers.get(&p.peer) {
                let volume = gain(config, p);
                r.sink.volume(volume);
                p.talking = active(r.talking);
                speaking |= volume > 0. && p.talking;
            }
        }
        mix.duck(if config.duck && speaking {
            config.reduction
        } else {
            0
        });
    }
}
fn gain(c: &Settings, p: &Speaker) -> f32 {
    c.volume.min(100) as f32 * p.volume as f32 / 10000.
}

#[cfg(test)]
pub(crate) async fn simulate_playout(talk: &Voice, hear: &Voice, id: &str) {
    // Isolated talk spurts, each measured from its first generated sample.
    // Drive the real mixer at 48 kHz in 5 ms callbacks with no system devices.
    let rate = RATE.try_into().unwrap();
    let channels = 1.try_into().unwrap();
    let (device, mut output) = rodio::mixer::mixer(channels, rate);
    let mix = Mix::attach(&device, channels, rate, None);
    let mut encoder =
        opus2::Encoder::new(RATE, opus2::Channels::Mono, opus2::Application::Voip).unwrap();
    let tone: [f32; FRAME] = std::array::from_fn(|i| (i as f32 * 0.064).sin() * 0.25);
    let mut latency = Vec::new();
    for _ in 0..24 {
        let start = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut data = vec![0; 400];
        let n = encoder.encode_float(&tone, &mut data).unwrap();
        data.truncate(n);
        talk.inject(data);
        let mut receiver = Receiver::new(&mix).unwrap();
        receiver.sink.volume(1.);
        let mut callback = tokio::time::interval(Duration::from_millis(5));
        loop {
            callback.tick().await;
            if let Some(packet) = hear.received() {
                assert_eq!(packet.peer, id);
                receiver.receive(packet.audio);
            }
            if output.by_ref().take(240).any(|x| x.abs() > 0.001) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(3),
                "no audio rendered"
            );
        }
        latency.push(start.elapsed());
    }
    latency.sort();
    eprintln!(
        "Voice simulated capture to playout (24 spurts) median {:?}, p95 {:?}",
        latency[12], latency[22]
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_preview_plays_three_seconds_locally_and_stays_muted() {
        let v = Voice::detached();
        v.change_room(Some("music".into()));
        v.control(Command::Activate {
            room: "music".into(),
            push: false,
        })
        .unwrap();
        v.control(Command::Test).unwrap();
        let c = Settings {
            reverb: true,
            output: Some("headphones".into()),
            ..Default::default()
        };
        let (device, mut output) =
            rodio::mixer::mixer(1.try_into().unwrap(), RATE.try_into().unwrap());
        let mut clip = vec![0.; RATE as usize * 3];
        clip[100] = 0.6;
        let mut worker = Worker {
            generation: v.0.state.lock().unwrap().generation,
            capture: Some(Capture::new(&c, input::Input::simulated(&clip)).unwrap()),
            ..Default::default()
        };
        for frame in 0..clip.len() / FRAME {
            worker
                .process_input(&v.0, &c, Mode::Recording, false, |_, id| {
                    assert_eq!(id, Some("headphones"));
                    Ok(Preview {
                        player: Player::connect_new(&device),
                        _output: None,
                        started: Instant::now(),
                    })
                })
                .unwrap();
            if frame == 0 {
                assert!(v.view().level > 0);
            }
            assert!(v.live().is_none() && v.0.tx.is_empty());
        }
        assert!(worker.capture.is_none());
        assert_eq!(v.view().mode, Mode::Playback);
        let played: Vec<_> = output.by_ref().take(clip.len()).collect();
        assert_eq!(played.len(), clip.len());
        assert!(played[100] > 0.4);
        assert!(played[FRAME..].iter().any(|sample| sample.abs() > 0.01));
        output.next();
        worker.tick(&v.0);
        worker.tick(&v.0);
        assert!(worker.idle() && v.0.tx.is_empty());
        assert_eq!(v.view().mode, Mode::Off);
    }
    #[test]
    fn push_to_talk_requires_a_fresh_press_after_blur_and_mute() {
        let v = Voice::detached();
        let press = || Command::Activate {
            room: "a".into(),
            push: true,
        };
        assert!(v.control(press()).is_err());
        v.change_room(Some("a".into()));
        assert!(v.live().is_none());
        v.control(Command::Configure {
            settings: Settings {
                push: true,
                ..Default::default()
            },
        })
        .unwrap();
        v.control(press()).unwrap();
        let opening = v.live().unwrap();
        v.inject(vec![1]);
        v.blur();
        assert_eq!(v.live(), None);
        v.control(press()).unwrap();
        assert_ne!(v.live(), Some(opening));
        assert!(v.take().is_none());
        v.inject(vec![1]);
        v.control(Command::Test).unwrap();
        assert!(v.live().is_none() && v.take().is_none());
        assert!(v.control(press()).is_err());
        v.control(Command::CancelTest).unwrap();
        assert_eq!(v.view().mode, Mode::Off);
        v.control(press()).unwrap();
        v.control(Command::Configure {
            settings: Settings {
                push: true,
                device: Some("changed".into()),
                ..Default::default()
            },
        })
        .unwrap();
        assert_eq!(v.live(), None);
        v.control(press()).unwrap();
        v.change_room(Some("b".into()));
        assert!(v.live().is_none() && v.control(press()).is_err());
    }
    #[test]
    fn overlapping_speakers_duck_once_and_mute_is_per_peer() {
        let v = Voice::detached();
        v.change_room(Some("room".into()));
        let settings = Settings {
            duck: true,
            reduction: 25,
            volume: 50,
            ..Default::default()
        };
        v.control(Command::Configure { settings }).unwrap();
        let mut listener = Listener::default();
        let rate = RATE.try_into().unwrap();
        let channels = 1.try_into().unwrap();
        let (device, mut output) = rodio::mixer::mixer(channels, rate);
        let mix = Mix::attach(&device, channels, rate, None);
        mix.music.add(samples(vec![0.4; RATE as usize * 6]));
        v.route(
            &BTreeMap::from([("a".into(), true), ("b".into(), true)]),
            Some(mix),
            false,
        );
        let mut encoder =
            opus2::Encoder::new(RATE, opus2::Channels::Mono, opus2::Application::Voip).unwrap();
        let mut data = vec![0; 400];
        let n = encoder.encode_float(&[0.2; FRAME], &mut data).unwrap();
        data.truncate(n);
        for id in ["a", "b"] {
            v.receive(id.into(), true, data.clone());
        }
        listener.play(&v.0);
        assert_eq!(listener.receivers.len(), 2);
        assert!((output.nth(16000).unwrap() - 0.3).abs() < 0.001);
        let mute = |id: &str| {
            v.control(Command::Speaker {
                peer: id.into(),
                muted: true,
                volume: 100,
            })
            .unwrap()
        };
        mute("a");
        listener.play(&v.0);
        assert_eq!(listener.receivers.len(), 1);
        assert!(listener.receivers.contains_key("b"));
        assert!((output.nth(1000).unwrap() - 0.3).abs() < 0.001);
        mute("b");
        v.receive("a".into(), true, data);
        listener.play(&v.0);
        assert!(listener.receivers.is_empty());
        assert!((output.nth(50000).unwrap() - 0.4).abs() < 0.001);
        v.control(Command::Activate {
            room: "room".into(),
            push: false,
        })
        .unwrap();
        v.blur();
        v.0.state.lock().unwrap().spoke = Some(Instant::now());
        listener.play(&v.0);
        assert!((output.nth(16000).unwrap() - 0.3).abs() < 0.001);
        v.control(Command::Test).unwrap();
        listener.play(&v.0);
        assert!((output.nth(50000).unwrap() - 0.4).abs() < 0.001);
    }
}
