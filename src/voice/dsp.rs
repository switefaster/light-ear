//! Keep music and voice separate until the device consumes the final mix.
//! The render callback never waits for capture, a codec, or the network.
use crossbeam_queue::ArrayQueue;
use rodio::{
    Source,
    mixer::{self, Mixer, MixerSource},
};
use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering::Relaxed},
    },
    time::Duration,
};

pub(super) const RATE: u32 = 48000;
pub(super) const FRAME: usize = 960;

pub(crate) struct Mix {
    pub(super) device_id: Option<String>,
    pub(crate) music: Mixer,
    pub(super) voices: Mixer,
    reference: ArrayQueue<f32>,
    listening: AtomicBool,
    gain: AtomicU32,
}

impl Mix {
    pub(crate) fn attach(
        device: &Mixer,
        channels: NonZeroU16,
        rate: NonZeroU32,
        device_id: Option<String>,
    ) -> Arc<Self> {
        let (music, songs) = mixer::mixer(channels, rate);
        let (voices, speech) = mixer::mixer(channels, rate);
        let mix = Arc::new(Self {
            device_id,
            music,
            voices,
            reference: ArrayQueue::new(FRAME * 5),
            listening: AtomicBool::new(false),
            gain: AtomicU32::new(1f32.to_bits()),
        });
        device.add(Render {
            songs,
            speech,
            mix: mix.clone(),
            gain: 1.,
            chan: 0,
            sum: 0.,
            converter: Resampler::new(rate.get()),
            attack: 1.0 / (0.025 * rate.get() as f32),
            release: 1.0 / (0.14 * rate.get() as f32),
        });
        mix
    }
    pub(super) fn duck(&self, reduction: u8) {
        self.gain
            .store((1.0 - reduction.min(100) as f32 / 100.).to_bits(), Relaxed);
    }
    pub(super) fn echo(&self, active: bool) {
        if self.listening.swap(active, Relaxed) && !active {
            while self.reference.pop().is_some() {}
        }
    }
}

/// Bounded playout queue. Start with one frame of slack, drop the oldest
/// frame on overflow and re-prime after a gap. No codec work on the device.
pub(super) struct Playout {
    frames: ArrayQueue<(std::time::Instant, [f32; FRAME])>,
    gain: AtomicU32,
    stopped: AtomicBool,
}
impl Playout {
    pub(super) fn new(mix: &Mix) -> Arc<Self> {
        let queue = Arc::new(Self {
            frames: ArrayQueue::new(4),
            gain: AtomicU32::new(0),
            stopped: AtomicBool::new(false),
        });
        mix.voices.add(Speech {
            queue: queue.clone(),
            current: [0.; FRAME],
            index: FRAME,
            preroll: FRAME,
        });
        queue
    }
    pub(super) fn push(&self, at: std::time::Instant, samples: [f32; FRAME]) {
        self.frames.force_push((at, samples));
    }
    pub(super) fn volume(&self, gain: f32) {
        self.gain.store(gain.to_bits(), Relaxed);
    }
    pub(super) fn stop(&self) {
        self.stopped.store(true, Relaxed);
    }
}
struct Speech {
    queue: Arc<Playout>,
    current: [f32; FRAME],
    index: usize,
    preroll: usize,
}
impl Iterator for Speech {
    type Item = f32;
    fn next(&mut self) -> Option<f32> {
        if self.queue.stopped.load(Relaxed) {
            return None;
        }
        if self.index == FRAME {
            if self.queue.frames.is_empty() {
                self.preroll = FRAME;
                return Some(0.);
            }
            if self.preroll > 0 && self.queue.frames.len() < 2 {
                self.preroll -= 1;
                return Some(0.);
            }
            self.preroll = 0;
            while let Some((at, frame)) = self.queue.frames.pop() {
                if at.elapsed() <= Duration::from_millis(100) {
                    self.current = frame;
                    self.index = 0;
                    break;
                }
            }
            if self.index == FRAME {
                return Some(0.);
            }
        }
        let sample = self.current[self.index];
        self.index += 1;
        Some(sample * f32::from_bits(self.queue.gain.load(Relaxed)))
    }
}
impl Source for Speech {
    fn channels(&self) -> NonZeroU16 {
        NonZeroU16::MIN
    }
    fn sample_rate(&self) -> NonZeroU32 {
        NonZeroU32::new(RATE).unwrap()
    }
    fn current_span_len(&self) -> Option<usize> {
        None
    }
    fn total_duration(&self) -> Option<Duration> {
        None
    }
}

struct Render {
    songs: MixerSource,
    speech: MixerSource,
    mix: Arc<Mix>,
    gain: f32,
    chan: u16,
    sum: f32,
    converter: Resampler,
    attack: f32,
    release: f32,
}
impl Iterator for Render {
    type Item = f32;
    fn next(&mut self) -> Option<f32> {
        if self.chan == 0 {
            let target = f32::from_bits(self.mix.gain.load(Relaxed));
            let delta = target - self.gain;
            self.gain = if delta.abs() < 0.00001 {
                target
            } else {
                self.gain
                    + delta
                        * if delta < 0. {
                            self.attack
                        } else {
                            self.release
                        }
            };
        }
        let song = self.songs.next().unwrap_or(0.);
        let voice = self.speech.next().unwrap_or(0.);
        let output = (song * self.gain + voice).clamp(-1., 1.);
        self.sum += output;
        self.chan += 1;
        if self.chan == self.channels().get() {
            if self.mix.listening.load(Relaxed) {
                self.converter
                    .push(self.sum / self.chan as f32, &self.mix.reference);
            }
            self.sum = 0.;
            self.chan = 0;
        }
        Some(output)
    }
}
impl Source for Render {
    fn channels(&self) -> NonZeroU16 {
        self.songs.channels()
    }
    fn sample_rate(&self) -> NonZeroU32 {
        self.songs.sample_rate()
    }
    fn current_span_len(&self) -> Option<usize> {
        None
    }
    fn total_duration(&self) -> Option<Duration> {
        None
    }
}

// Retain fractional phase across arbitrary device callback sizes.
pub(super) struct Resampler {
    rate: u32,
    phase: u32,
    prev: f32,
}
impl Resampler {
    pub(super) fn new(rate: u32) -> Self {
        Self {
            rate: rate.max(1),
            phase: 0,
            prev: 0.,
        }
    }
    pub(super) fn push(&mut self, sample: f32, out: &ArrayQueue<f32>) {
        self.phase += RATE;
        while self.phase >= self.rate {
            self.phase -= self.rate;
            out.force_push(sample + (self.prev - sample) * self.phase as f32 / RATE as f32);
        }
        self.prev = sample;
    }
}

pub(super) struct Effects {
    echo: Option<sonora::AudioProcessing>,
    detector: earshot::VoiceActivityDetector,
    delays: [Delay; 4],
    reverb: bool,
}
struct Delay {
    line: Vec<f32>,
    idx: usize,
    low: f32,
}
impl Delay {
    fn new(n: usize) -> Self {
        Self {
            line: vec![0.; n],
            idx: 0,
            low: 0.,
        }
    }
    fn tick(&mut self, input: f32) -> f32 {
        let delayed = self.line[self.idx];
        self.low += 0.58 * (delayed - self.low);
        self.line[self.idx] = input + 0.68 * self.low;
        self.idx = (self.idx + 1) % self.line.len();
        delayed
    }
}
impl Effects {
    pub(super) fn new(echo: bool, reverb: bool) -> Self {
        let echo = echo.then(|| {
            sonora::AudioProcessing::builder()
                .config(sonora::Config {
                    echo_canceller: Some(Default::default()),
                    ..Default::default()
                })
                .capture_config(sonora::StreamConfig::new(RATE, 1))
                .render_config(sonora::StreamConfig::new(RATE, 1))
                .build()
        });
        Self {
            echo,
            detector: earshot::VoiceActivityDetector::new(
                earshot::VoiceActivityProfile::AGGRESSIVE,
            ),
            delays: [1423, 1613, 1789, 1999].map(Delay::new),
            reverb,
        }
    }
    pub(super) fn apply(&mut self, pcm: &mut [f32; FRAME], mix: Option<&Mix>) -> bool {
        if let (Some(ap), Some(mix)) = (&mut self.echo, mix) {
            // AEC3 consumes aligned 10 ms render and capture blocks. Bound drift if
            // the output clock runs faster than the input clock.
            while mix.reference.len() > FRAME * 2 {
                mix.reference.pop();
            }
            for frame in pcm.as_chunks_mut::<480>().0 {
                let reference: [f32; 480] =
                    std::array::from_fn(|_| mix.reference.pop().unwrap_or_default());
                let mut tmp = [0.; 480];
                if ap
                    .process_render_f32(&[&reference], &mut [&mut tmp])
                    .is_ok()
                    && ap.process_capture_f32(&[frame], &mut [&mut tmp]).is_ok()
                {
                    frame.copy_from_slice(&tmp);
                }
            }
        }
        // Feed exactly 20 ms to the detector. The 48 kHz convenience path
        // in earshot 0.1 zero-pads its 8 kHz work buffer to 30 ms.
        let dry: [i16; 160] = std::array::from_fn(|i| {
            (pcm[i * 6..i * 6 + 6].iter().sum::<f32>() * (32767. / 6.)) as i16
        });
        let speech = self.detector.predict_8khz(&dry).unwrap_or(false);
        if self.reverb {
            for s in pcm {
                let wet = self
                    .delays
                    .iter_mut()
                    .map(|line| line.tick(*s))
                    .sum::<f32>();
                *s = (*s * 0.84 + wet * 0.12).clamp(-1., 1.);
            }
        }
        speech
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn echo_canceller_processes_render_and_mic_in_ten_ms_blocks() {
        let rate = NonZeroU32::new(RATE).unwrap();
        let (device, mut output) = mixer::mixer(NonZeroU16::MIN, rate);
        let mix = Mix::attach(&device, NonZeroU16::MIN, rate, None);
        mix.echo(true);
        let mut effects = Effects::new(true, false);
        let tone = |i: usize| (i as f32 * 0.042).sin() * 0.22;
        mix.music.add(rodio::buffer::SamplesBuffer::new(
            NonZeroU16::MIN,
            rate,
            (0..FRAME * 32).map(tone).collect::<Vec<_>>(),
        ));
        let mut detected = false;
        for f in 0..32 {
            let mut pcm =
                std::array::from_fn(|i| output.next().unwrap() * 0.3 + tone((i + f * FRAME) * 3));
            detected |= effects.apply(&mut pcm, Some(&mix));
            assert_eq!(mix.reference.len(), 0);
            assert!(pcm.iter().all(|s| s.is_finite()));
        }
        assert!(detected);
    }
    #[test]
    fn playout_is_bounded_drops_stale_frames_and_stops_on_mute() {
        let rate = NonZeroU32::new(RATE).unwrap();
        let (device, mut output) = mixer::mixer(NonZeroU16::MIN, rate);
        let mix = Mix::attach(&device, NonZeroU16::MIN, rate, None);
        let q = Playout::new(&mix);
        q.volume(0.5);
        let now = std::time::Instant::now();
        for _ in 0..10 {
            q.push(now - Duration::from_millis(110), [1.; FRAME]);
        }
        q.push(now, [0.4; FRAME]);
        assert_eq!(q.frames.len(), 4);
        assert_eq!(output.next(), Some(0.2));
        q.stop();
        assert_eq!(output.next(), Some(0.));
    }
    #[test]
    fn conversion_keeps_fractional_phase() {
        for rate in [8000, 44100, 48000, 96000] {
            let mut resampler = Resampler::new(rate);
            let samples = ArrayQueue::new(48001);
            for _ in 0..rate {
                resampler.push(0.25, &samples);
            }
            assert_eq!(samples.len(), 48000);
        }
    }
    #[test]
    fn ducking_is_local_and_voice_survives_empty_music() {
        let channels = NonZeroU16::new(2).unwrap();
        let rate = NonZeroU32::new(RATE).unwrap();
        let (device, mut output) = mixer::mixer(channels, rate);
        let mix = Mix::attach(&device, channels, rate, None);
        let tone = |x, n| rodio::buffer::SamplesBuffer::new(channels, rate, vec![x; n]);
        mix.music.add(tone(0.4, 40000));
        mix.voices.add(tone(0.1, 60000));
        assert!((output.next().unwrap() - 0.5).abs() < 0.001);
        mix.duck(50);
        assert!((output.nth(30000).unwrap() - 0.3).abs() < 0.001);
        assert!((output.nth(12000).unwrap() - 0.1).abs() < 0.001);
    }
    #[test]
    fn reverb_has_a_tail_and_detector_uses_dry_voice() {
        let mut wet = Effects::new(false, true);
        let mut dry = Effects::new(false, false);
        let mut input = [0.; FRAME];
        input[200] = 0.7;
        let mut check = input;
        assert_eq!(dry.apply(&mut check, None), wet.apply(&mut input, None));
        let mut tail = [0.; FRAME];
        assert_eq!(
            wet.apply(&mut tail, None),
            dry.apply(&mut [0.; FRAME], None)
        );
        assert!(tail.iter().any(|x| *x > 0.01));
    }
}
