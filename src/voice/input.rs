use super::{dsp::*, *};
use crate::player::{self, OutputDevice};
use anyhow::{Result, anyhow};
use cpal::{
    Device, SampleFormat,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};
use std::sync::atomic::{AtomicBool, Ordering};

pub fn list_input_devices() -> Result<Vec<OutputDevice>> {
    let host = cpal::default_host();
    let default = host.default_input_device().and_then(|d| d.id().ok());
    let mut devices = host
        .input_devices()?
        .filter_map(|d| {
            let id = d.id().ok()?;
            let name = d
                .description()
                .map(|s| player::output_device_label(&s))
                .unwrap_or_else(|_| "Microphone".into());
            Some(OutputDevice {
                is_default: default.as_ref() == Some(&id),
                id: id.to_string(),
                name,
            })
        })
        .collect::<Vec<_>>();
    player::distinguish_output_devices(&mut devices);
    Ok(devices)
}

// An output endpoint can support loopback capture. Accept an explicit id
// only after matching it against the input enumeration.
fn selected(id: Option<&str>) -> Result<Device> {
    let host = cpal::default_host();
    match id {
        Some(id) => host
            .input_devices()?
            .find(|d| d.id().is_ok_and(|i| i.to_string() == id)),
        None => host.default_input_device(),
    }
    .ok_or_else(|| anyhow!("Microphone unavailable"))
}

pub(super) struct Input {
    stream: Option<cpal::Stream>,
    samples: Arc<ArrayQueue<f32>>,
    lost: Arc<AtomicBool>,
    last: Instant,
    device: String,
    checked: Instant,
}
fn stream<T: cpal::SizedSample>(
    d: &Device,
    config: &cpal::StreamConfig,
    samples: Arc<ArrayQueue<f32>>,
    lost: Arc<AtomicBool>,
) -> Result<cpal::Stream>
where
    f32: cpal::FromSample<T>,
{
    let mut converter = Resampler::new(config.sample_rate);
    let channels = config.channels as usize;
    Ok(d.build_input_stream(
        config,
        move |input: &[T], _| {
            for frame in input.chunks_exact(channels) {
                let sample = frame
                    .iter()
                    .copied()
                    .map(|s| s.to_sample::<f32>())
                    .sum::<f32>()
                    / channels as f32;
                converter.push(sample.clamp(-1., 1.), &samples);
            }
        },
        move |_| lost.store(true, Ordering::Release),
        None,
    )?)
}
impl Input {
    #[cfg(test)]
    pub(super) fn simulated(pcm: &[f32]) -> Self {
        let samples = Arc::new(ArrayQueue::new(pcm.len()));
        for sample in pcm {
            samples.push(*sample).unwrap();
        }
        Self {
            stream: None,
            samples,
            lost: Arc::new(AtomicBool::new(false)),
            last: Instant::now(),
            device: String::new(),
            checked: Instant::now(),
        }
    }
    pub(super) fn open(id: Option<&str>, current: impl Fn() -> bool) -> Result<Self> {
        let d = selected(id)?;
        let device = d.id()?.to_string();
        let config = d.default_input_config()?;
        anyhow::ensure!(current(), "Capture canceled");
        let samples = Arc::new(ArrayQueue::new(FRAME * 5));
        let lost = Arc::new(AtomicBool::new(false));
        macro_rules! build {
            ($t:ty) => {
                stream::<$t>(&d, &config.config(), samples.clone(), lost.clone())?
            };
        }
        let stream = match config.sample_format() {
            SampleFormat::I8 => build!(i8),
            SampleFormat::I16 => build!(i16),
            SampleFormat::I24 => build!(cpal::I24),
            SampleFormat::I32 => build!(i32),
            SampleFormat::I64 => build!(i64),
            SampleFormat::U8 => build!(u8),
            SampleFormat::U16 => build!(u16),
            SampleFormat::U32 => build!(u32),
            SampleFormat::U64 => build!(u64),
            SampleFormat::F32 => build!(f32),
            SampleFormat::F64 => build!(f64),
            _ => return Err(anyhow!("Unsupported microphone format")),
        };
        anyhow::ensure!(current(), "Capture canceled");
        stream.play()?;
        Ok(Self {
            stream: Some(stream),
            samples,
            lost,
            last: Instant::now(),
            device,
            checked: Instant::now(),
        })
    }
    pub(super) fn read(&mut self, id: Option<&str>) -> Result<Option<[f32; FRAME]>> {
        if self.stream.is_some() && self.checked.elapsed() > Duration::from_secs(1) {
            self.checked = Instant::now();
            anyhow::ensure!(
                selected(id)?.id()?.to_string() == self.device,
                "Microphone changed"
            );
        }
        anyhow::ensure!(
            !self.lost.load(Ordering::Acquire) && self.last.elapsed() < Duration::from_secs(2),
            "Microphone disconnected"
        );
        if self.samples.len() < FRAME {
            return Ok(None);
        }
        self.last = Instant::now();
        Ok(Some(std::array::from_fn(|_| {
            self.samples.pop().unwrap_or_default()
        })))
    }
}
