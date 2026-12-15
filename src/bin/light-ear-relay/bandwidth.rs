//! Count only successful writes after a relay substream's initial control
//! message. HOP carries egress to the source, STOP egress to the destination.
//! Neither reservations nor failed requests have a forwarding phase.
use super::*;
use futures::{AsyncRead, AsyncWrite};
use libp2p::{
    Transport,
    core::{
        muxing::{StreamMuxer, StreamMuxerBox, StreamMuxerEvent, SubstreamBox},
        transport::{Boxed, timeout::TransportTimeout},
        upgrade::Version,
    },
    quic,
};
use std::{
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
    time::Instant,
};
type Counter = Arc<AtomicU64>;
pub fn transport(
    key: &libp2p::identity::Keypair,
    counter: Counter,
) -> Result<Boxed<(PeerId, StreamMuxerBox)>, Box<dyn Error>> {
    let tcp = tcp::tokio::Transport::new(tcp::Config::default())
        .upgrade(Version::V1Lazy)
        .authenticate(noise::Config::new(key)?)
        .multiplex(yamux::Config::default())
        .map(|(p, m), _| (p, StreamMuxerBox::new(m)));
    let quic = quic::tokio::Transport::new(quic::Config::new(key))
        .map(|(p, m), _| (p, StreamMuxerBox::new(m)));
    Ok(TransportTimeout::new(
        tcp.or_transport(quic).map(move |either, _| {
            let (peer, mux) = either.into_inner();
            (peer, StreamMuxerBox::new(Meter(mux, counter.clone())))
        }),
        Duration::from_secs(20),
    )
    .boxed())
}
struct Meter(StreamMuxerBox, Counter);
impl StreamMuxer for Meter {
    type Substream = Egress;
    type Error = io::Error;
    fn poll_inbound(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<Egress>> {
        Pin::new(&mut self.0)
            .poll_inbound(cx)
            .map_ok(|s| Egress(s, self.1.clone(), Default::default()))
    }
    fn poll_outbound(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<Egress>> {
        Pin::new(&mut self.0)
            .poll_outbound(cx)
            .map_ok(|s| Egress(s, self.1.clone(), Default::default()))
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<StreamMuxerEvent>> {
        Pin::new(&mut self.0).poll(cx)
    }
}
struct Egress(SubstreamBox, Counter, Prefix);
impl AsyncRead for Egress {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}
impl AsyncWrite for Egress {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf).map_ok(|n| {
            let bytes = self.2.consume(&buf[..n]);
            if bytes > 0 {
                self.1.fetch_add(bytes as u64, Ordering::Relaxed);
            }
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
#[derive(Default)]
enum Prefix {
    #[default]
    Start,
    Protocol(Vec<u8>, usize),
    Size(usize, u32),
    Skip(usize),
    Forward,
    Ignore,
}
impl Prefix {
    // Parse only the locally written multistream names and length prefix.
    // Never buffer control bodies or inspect relayed data.
    fn consume(&mut self, mut data: &[u8]) -> usize {
        while let Some((&b, rest)) = data.split_first() {
            match self {
                Self::Start if (1..=96).contains(&b) => {
                    *self = Self::Protocol(Vec::with_capacity(b as usize), b as usize)
                }
                Self::Protocol(v, n) => {
                    v.push(b);
                    if v.len() == *n {
                        let name = v.strip_suffix(b"\n").unwrap_or(v);
                        *self = if name == b"/multistream/1.0.0" || name == b"na" {
                            Self::Start
                        } else if name == relay::HOP_PROTOCOL_NAME.as_ref().as_bytes()
                            || name == relay::STOP_PROTOCOL_NAME.as_ref().as_bytes()
                        {
                            Self::Size(0, 0)
                        } else {
                            Self::Ignore
                        };
                    }
                }
                Self::Size(n, shift) => {
                    *n |= usize::from(b & 127) << *shift;
                    if b < 128 {
                        *self = Self::Skip(*n);
                    } else if *shift >= 14 {
                        *self = Self::Ignore;
                    } else {
                        *shift += 7;
                    }
                }
                Self::Skip(n) => {
                    if data.len() < *n {
                        *n -= data.len();
                        return 0;
                    }
                    data = &data[*n..];
                    *self = Self::Forward;
                    continue;
                }
                Self::Forward => return data.len(),
                _ => {
                    *self = Self::Ignore;
                    return 0;
                }
            }
            data = rest;
        }
        0
    }
}

pub fn parse_mbps(value: &str) -> Result<u64, String> {
    let rate = value.parse::<f64>().unwrap_or_default() * 125000.;
    if !rate.is_finite() || rate < 1. || rate >= u64::MAX as f64 {
        return Err("expected a positive bandwidth in Mbps".into());
    }
    Ok(rate.round() as u64)
}

pub struct Window {
    pub counter: Counter,
    configured: Option<u64>,
    last: Instant,
    samples: VecDeque<(Duration, u64)>,
    peaks: VecDeque<(Instant, u64)>,
}
impl Window {
    pub fn new(configured: Option<u64>) -> Self {
        Self {
            counter: Default::default(),
            configured,
            last: Instant::now(),
            samples: Default::default(),
            peaks: Default::default(),
        }
    }
    pub fn tick(&mut self, now: Instant) -> relay_capacity::Report {
        let n = self.counter.swap(0, Ordering::Relaxed);
        self.samples.push_back((now - self.last, n));
        self.last = now;
        let mut elapsed = self.samples.iter().map(|s| s.0).sum::<Duration>();
        while elapsed - self.samples[0].0 >= Duration::from_secs(5) {
            elapsed -= self.samples.pop_front().unwrap().0;
        }
        let used = (self.samples.iter().map(|s| s.1).sum::<u64>() as f64
            / elapsed.as_secs_f64().max(0.001)) as u64;
        self.peaks
            .retain(|(t, _)| now - *t < Duration::from_secs(600));
        if elapsed >= Duration::from_secs(5) && used > 0 {
            while self.peaks.back().is_some_and(|p| p.1 <= used) {
                self.peaks.pop_back();
            }
            self.peaks.push_back((now, used));
        }
        relay_capacity::Report {
            configured: self.configured.is_some(),
            capacity_bps: self.configured.or_else(|| self.peaks.front().map(|p| p.1)),
            age_secs: if self.configured.is_some() {
                0
            } else {
                self.peaks.front().map_or(0, |p| (now - p.0).as_secs())
            },
            used_bps: used,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::{StreamProtocol, Swarm, multiaddr::Protocol, request_response as rr};
    #[derive(NetworkBehaviour)]
    struct Client {
        relay: relay::client::Behaviour,
        capacity: relay_capacity::Exchange,
        payload: rr::json::Behaviour<(), String>,
    }
    fn client() -> Swarm<Client> {
        libp2p::SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .unwrap()
            .with_relay_client(noise::Config::new, yamux::Config::default)
            .unwrap()
            .with_behaviour(|_, relay| Client {
                relay,
                capacity: relay_capacity::exchange(rr::ProtocolSupport::Outbound),
                payload: rr::json::Behaviour::new(
                    [(
                        StreamProtocol::new("/meter-test/1"),
                        rr::ProtocolSupport::Full,
                    )],
                    Default::default(),
                ),
            })
            .unwrap()
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(20)))
            .build()
    }
    #[tokio::test]
    async fn reservation_and_report_are_free_and_circuit_payload_counts_once() {
        tokio::time::timeout(Duration::from_secs(15),async{
            let key=libp2p::identity::Keypair::generate_ed25519();
            let id=key.public().to_peer_id();
            let mut meter=Window::new(Some(125000));
            let transport=transport(&key,meter.counter.clone()).unwrap();
            let mut server=Swarm::new(transport,RelayBehaviour{
                relay:relay::Behaviour::new(id,Default::default()),
                capacity:relay_capacity::exchange(rr::ProtocolSupport::Inbound),
                identify:identify::Behaviour::new(identify::Config::new("/test/1".into(),key.public())),
                ping:Default::default(),
                rendezvous:rendezvous::server::Behaviour::new(Default::default()),
            },id,libp2p::swarm::Config::with_tokio_executor().with_idle_connection_timeout(Duration::from_secs(20)));
            server.listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap()).unwrap();
            let mut donor=client();
            let mut listener=client();
            let peer=*donor.local_peer_id();
            let mut circuit=None;
            loop{
                tokio::select!{
                    event=server.select_next_some()=> match event{
                        SwarmEvent::NewListenAddr{address,..}=>{
                            server.add_external_address(address.clone());
                            donor.listen_on(address.with(Protocol::P2p(id)).with(Protocol::P2pCircuit)).unwrap();
                        },
                        SwarmEvent::Behaviour(RelayBehaviourEvent::Capacity(rr::Event::Message{message:rr::Message::Request{channel,..},..}))=>{
                            let report=meter.tick(Instant::now());
                            assert_eq!(report.used_bps,0);
                            server.behaviour_mut().capacity.send_response(channel,report).unwrap();
                        },
                        _=>{}
                    },
                    event=donor.select_next_some()=>match event{
                        SwarmEvent::NewListenAddr{address,..}=>{
                            circuit=Some(address);
                            donor.behaviour_mut().capacity.send_request(&id,());
                        },
                        SwarmEvent::Behaviour(ClientEvent::Capacity(rr::Event::Message{message:rr::Message::Response{response,..},..}))=>{
                            assert_eq!(response.capacity_bps,Some(125000));
                            assert_eq!(meter.counter.load(Ordering::Relaxed),0);
                            listener.dial(circuit.take().unwrap()).unwrap();
                        },
                        SwarmEvent::Behaviour(ClientEvent::Payload(rr::Event::Message{message:rr::Message::Request{channel,..},..}))=>{
                            donor.behaviour_mut().payload.send_response(channel,"x".repeat(32768)).unwrap();
                        },
                        _=>{}
                    },
                    event=listener.select_next_some()=>match event{
                        SwarmEvent::ConnectionEstablished{peer_id,..} if peer_id==peer=>{
                            listener.behaviour_mut().payload.send_request(&peer,());
                        },
                        SwarmEvent::Behaviour(ClientEvent::Payload(rr::Event::Message{message:rr::Message::Response{response,..},..}))=>{
                            assert_eq!(response.len(),32768);
                            let bytes=meter.counter.load(Ordering::Relaxed);
                            assert!((32768..40000).contains(&bytes),"forwarded {bytes} bytes");
                            break;
                        },
                        _=>{}
                    }
                }
            }
        }).await.expect("circuit round trip");
    }
    #[test]
    fn fragmented_control_excludes_handshakes_and_non_circuit_traffic() {
        for (name, expected) in [
            (relay::HOP_PROTOCOL_NAME.as_ref(), 5),
            (relay::STOP_PROTOCOL_NAME.as_ref(), 5),
            ("/light-ear/relay-capacity/1", 0),
        ] {
            let mut bytes = Vec::new();
            for s in ["/multistream/1.0.0", name] {
                bytes.push((s.len() + 1) as u8);
                bytes.extend(s.as_bytes());
                bytes.push(b'\n');
            }
            bytes.extend([130, 1]);
            bytes.extend([7; 130]);
            let mut control = Prefix::default();
            assert_eq!(control.consume(&bytes), 0);
            bytes.extend(b"audio");
            for size in [1, 3, 50, 500] {
                let mut p = Prefix::default();
                assert_eq!(
                    bytes.chunks(size).map(|b| p.consume(b)).sum::<usize>(),
                    expected
                );
            }
        }
    }
    #[test]
    fn aggregate_peak_expires_and_configuration_is_advisory() {
        for invalid in ["0", "NaN", "inf", "-1"] {
            assert!(parse_mbps(invalid).is_err());
        }
        let mut w = Window::new(None);
        let start = w.last;
        for i in 1..=5 {
            w.counter.fetch_add(250000, Ordering::Relaxed);
            assert_eq!(
                w.tick(start + Duration::from_secs(i)).capacity_bps,
                (i == 5).then_some(250000)
            );
        }
        for i in 6..=610 {
            w.tick(start + Duration::from_secs(i));
        }
        assert!(w.peaks.is_empty());
        let mut w = Window::new(Some(parse_mbps("1.5").unwrap()));
        w.counter.store(300000, Ordering::Relaxed);
        let r = w.tick(w.last + Duration::from_secs(1));
        assert_eq!((r.capacity_bps, r.used_bps), (Some(187500), 300000));
    }
}
