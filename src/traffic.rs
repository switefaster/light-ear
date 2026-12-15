//! Local libp2p stream accounting. A relay socket includes all its tunnels.
//! Inner (peer, relay) counters are a breakdown, never added to the socket total.
use super::*;
use crate::core::{PeerTraffic, RelayTraffic, TrafficRates};
use futures::{AsyncRead, AsyncWrite};
use libp2p::{
    Transport,
    core::{
        muxing::{StreamMuxer, StreamMuxerBox, StreamMuxerEvent, SubstreamBox},
        transport::{Boxed, timeout::TransportTimeout},
        upgrade::Version,
    },
    dns, quic,
    swarm::ConnectionId,
};
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

type Route = (PeerId, Option<PeerId>);
type Counters = Arc<[AtomicU64; 2]>;
type Registry = Arc<Mutex<BTreeMap<Route, Counters>>>;

struct Counted<S>(S, Counters);

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_read(cx, buf).map_ok(|n| {
            self.1[0].fetch_add(n as u64, Ordering::Relaxed);
            n
        })
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf).map_ok(|n| {
            self.1[1].fetch_add(n as u64, Ordering::Relaxed);
            n
        })
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
}

impl StreamMuxer for Counted<StreamMuxerBox> {
    type Substream = Counted<SubstreamBox>;
    type Error = io::Error;

    fn poll_inbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Self::Substream>> {
        Pin::new(&mut self.0)
            .poll_inbound(cx)
            .map_ok(|stream| Counted(stream, self.1.clone()))
    }
    fn poll_outbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Self::Substream>> {
        Pin::new(&mut self.0)
            .poll_outbound(cx)
            .map_ok(|stream| Counted(stream, self.1.clone()))
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<StreamMuxerEvent>> {
        Pin::new(&mut self.0).poll(cx)
    }
}

pub(in crate::backend) struct Meter {
    // Process totals for occasional diagnostic comparisons. The first pair is
    // physical stream traffic, the second is completed logical media payload.
    pub(super) totals: [u64; 4],
    streams: Registry,
    audio: BTreeMap<Route, [u64; 2]>,
    last: Instant,
    next: Instant,
    windows: BTreeMap<Route, VecDeque<(Duration, [u64; 4])>>,
}

impl Meter {
    pub(in crate::backend) fn new() -> Self {
        let now = Instant::now();
        Self {
            totals: [0; 4],
            streams: Default::default(),
            audio: Default::default(),
            last: now,
            next: now + Duration::from_secs(1),
            windows: Default::default(),
        }
    }

    // Match SwarmBuilder's TCP/QUIC/DNS/relay stack, intercepting both
    // layers after authentication and multiplexing, before protocol negotiation.
    pub(in crate::backend) fn transport(
        &self,
        key: &identity::Keypair,
    ) -> Result<(Boxed<(PeerId, StreamMuxerBox)>, relay::client::Behaviour)> {
        let direct = tcp::tokio::Transport::new(tcp::Config::default())
            .upgrade(Version::V1Lazy)
            .authenticate(noise::Config::new(key)?)
            .multiplex(yamux::Config::default())
            .map(|(p, mux), _| (p, StreamMuxerBox::new(mux)))
            .or_transport(
                quic::tokio::Transport::new(quic::Config::new(key))
                    .map(|(p, mux), _| (p, StreamMuxerBox::new(mux))),
            )
            .map(|either, _| either.into_inner());
        let direct = dns::tokio::Transport::system(direct)?;
        let (circuit, behaviour) = relay::client::new(key.public().to_peer_id());
        let streams = self.streams.clone();
        let combined = circuit
            .upgrade(Version::V1Lazy)
            .authenticate(noise::Config::new(key)?)
            .multiplex(yamux::Config::default())
            .map(|(p, mux), _| (p, StreamMuxerBox::new(mux)))
            .or_transport(direct)
            .map(move |either, point| {
                let (peer, mux) = either.into_inner();
                let route = (peer, relay_balance::endpoint_relay(&point));
                let counts = streams.lock().unwrap().entry(route).or_default().clone();
                (peer, StreamMuxerBox::new(Counted(mux, counts)))
            });
        Ok((
            TransportTimeout::new(combined, Duration::from_secs(10)).boxed(),
            behaviour,
        ))
    }

    fn sample(&mut self, now: Instant) -> Option<BTreeMap<Route, TrafficRates>> {
        let elapsed = now.saturating_duration_since(self.last);
        if now < self.next {
            return None;
        }
        self.next += Duration::from_secs(1);
        if self.next <= now {
            self.next = now + Duration::from_secs(1);
        }
        self.last = now;
        let mut rates = BTreeMap::new();
        let mut streams = self.streams.lock().unwrap();
        streams.retain(|route, c| {
            if Arc::strong_count(c) > 1 {
                return true;
            }
            // Preserve the tail of a closed socket in the journal totals.
            if route.1.is_none() {
                self.totals[0] += c[0].load(Ordering::Relaxed);
                self.totals[1] += c[1].load(Ordering::Relaxed);
            }
            false
        });
        self.windows.retain(|r, _| streams.contains_key(r));
        for (&route, counts) in streams.iter() {
            let [audio_rx, audio_tx] = self.audio.get(&route).copied().unwrap_or_default();
            let bytes = [
                counts[0].swap(0, Ordering::Relaxed),
                counts[1].swap(0, Ordering::Relaxed),
                audio_rx,
                audio_tx,
            ];
            if route.1.is_none() {
                self.totals[0] += bytes[0];
                self.totals[1] += bytes[1];
            }
            let window = self.windows.entry(route).or_default();
            window.push_back((elapsed, bytes));
            while window.len() > 3 {
                window.pop_front();
            }
            let secs = window.iter().map(|(d, _)| d.as_secs_f64()).sum::<f64>();
            let rate = |i: usize| {
                (window.iter().map(|(_, v)| v[i]).sum::<u64>() as f64 / secs).round() as u64
            };
            rates.insert(
                route,
                TrafficRates {
                    rx: rate(0),
                    tx: rate(1),
                    audio_rx: rate(2),
                    audio_tx: rate(3),
                },
            );
        }
        for [rx, tx] in self.audio.values() {
            self.totals[2] += rx;
            self.totals[3] += tx;
        }
        self.audio.clear();
        Some(rates)
    }
}

impl Network {
    pub(super) fn count_audio(&mut self, peer: PeerId, id: ConnectionId, rx: usize, tx: usize) {
        let route = (peer, self.balance.relay(id));
        let entry = self.traffic.audio.entry(route).or_default();
        entry[0] += rx as u64;
        entry[1] += tx as u64;
    }

    pub(super) fn sample_traffic(&mut self, now: Instant, ui: &mpsc::Sender<UiEvent>) {
        let elapsed = now.saturating_duration_since(self.traffic.last);
        let Some(mut routes) = self.traffic.sample(now) else {
            return;
        };
        self.balance.sample_verified(now, elapsed);
        let mut relays = Vec::new();
        for (&peer, reservation) in &self.reservations {
            let mut rates = routes.remove(&(peer, None)).unwrap_or_default();
            for ((_, via), child) in &routes {
                if *via == Some(peer) {
                    rates.audio_rx += child.audio_rx;
                    rates.audio_tx += child.audio_tx;
                }
            }
            self.balance.load(peer, &rates);
            let (circuits, rtt_ms, status) =
                self.balance
                    .summary(peer, now, self.inner.is_connected(&peer));
            let mut address = reservation.endpoints[reservation.next_endpoint].clone();
            address.pop(); // The relay ID is already exposed separately.
            relays.push(RelayTraffic {
                capacity: self.balance.advertised(peer, now),
                peer: peer.to_string(),
                reference: crate::diagnostics::short_ref(peer),
                endpoint: address.to_string(),
                circuits,
                rtt_ms,
                status: status.into(),
                rates,
            });
        }
        let peers = routes
            .into_iter()
            .map(|((peer, relay), rates)| PeerTraffic {
                peer: peer.to_string(),
                paths: self.balance.paths(peer, relay, &self.media),
                relay: relay.map(|r| r.to_string()),
                rates,
            })
            .collect();
        let _ = ui.try_send(UiEvent::LocalTraffic { relays, peers });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::io::{AsyncReadExt, AsyncWriteExt, Cursor};

    #[tokio::test]
    async fn stream_rates_separate_tunnels_and_sockets_and_decay_on_idle() {
        let mut meter = Meter::new();
        let start = meter.last;
        let peer = identity::Keypair::generate_ed25519().public().to_peer_id();
        let relay = identity::Keypair::generate_ed25519().public().to_peer_id();
        let direct = (peer, None);
        let tunnel = (peer, Some(relay));
        let socket = (relay, None);
        let stream = |route| {
            let counts = meter
                .streams
                .lock()
                .unwrap()
                .entry(route)
                .or_default()
                .clone();
            Counted(Cursor::new(vec![7u8; 500]), counts)
        };
        let mut a = stream(direct);
        let mut b = stream(tunnel);
        let mut c = stream(socket);
        let mut buf = [0; 1024];
        assert_eq!(a.read(&mut buf).await.unwrap(), 500);
        b.write_all(&buf[..320]).await.unwrap();
        c.write_all(&buf[..380]).await.unwrap();
        meter.audio.insert(tunnel, [0, 300]);
        let sec = Duration::from_secs(1);
        assert!(meter.sample(start + sec / 2).is_none());
        let rates = meter.sample(start + sec).unwrap();
        assert_eq!(rates[&direct].rx, 500);
        assert_eq!(rates[&tunnel].tx, 320);
        assert_eq!(rates[&tunnel].audio_tx, 300);
        assert_eq!(rates[&socket].tx, 380);
        assert_eq!(meter.totals, [500, 380, 0, 300]);
        drop(b);
        let rates = meter.sample(start + sec * 2).unwrap();
        assert!(!rates.contains_key(&tunnel));
        assert_eq!(rates[&direct].rx, 250);
        meter.sample(start + sec * 3);
        let rates = meter.sample(start + sec * 4).unwrap();
        assert_eq!(rates[&direct], TrafficRates::default());
        assert_eq!(rates[&socket], TrafficRates::default());
        c.write_all(&buf[..20]).await.unwrap();
        drop((a, c));
        assert!(meter.sample(start + sec * 5).unwrap().is_empty());
        assert_eq!(meter.totals, [500, 400, 0, 300]);
    }
}
