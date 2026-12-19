//! One persistent, length-delimited voice stream per direction and connection.
//! Never wait behind a stalled writer or open a new stream per syllable.
use futures::{AsyncReadExt, AsyncWriteExt};
use libp2p::{
    Multiaddr, PeerId, StreamProtocol,
    core::{Endpoint, transport::PortUse, upgrade::ReadyUpgrade},
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, Stream, SubstreamProtocol, ToSwarm, handler::ConnectionEvent,
    },
};
use std::{
    collections::HashMap,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinHandle, time::timeout};

pub(super) const MAX: usize = 1024;
const WAIT: Duration = Duration::from_millis(120);
type Protocol = ReadyUpgrade<StreamProtocol>;
fn protocol() -> SubstreamProtocol<Protocol, ()> {
    SubstreamProtocol::new(
        ReadyUpgrade::new(StreamProtocol::new("/light-ear/voice/1")),
        (),
    )
    .with_timeout(Duration::from_secs(3))
}
#[derive(Debug)]
pub(in crate::backend) struct Arrival {
    pub(super) from: PeerId,
    pub(super) link: ConnectionId,
    pub(super) data: Vec<u8>,
    pub(super) at: Instant,
}
struct Pending {
    at: Instant,
    bytes: Arc<[u8]>,
    origin: Option<(crate::voice::Voice, u64)>,
}
impl Pending {
    fn current(&self) -> bool {
        self.at.elapsed() < WAIT
            && self
                .origin
                .as_ref()
                .is_none_or(|(v, g)| v.live() == Some(*g))
    }
}
async fn read(mut stream: Stream, from: PeerId, link: ConnectionId, inbox: mpsc::Sender<Arrival>) {
    loop {
        let mut len = [0u8; 2];
        if stream.read_exact(&mut len).await.is_err() {
            break;
        }
        let n = u16::from_be_bytes(len) as usize;
        if !(1..=MAX).contains(&n) {
            break;
        }
        let mut data = vec![0; n];
        if !matches!(
            timeout(Duration::from_secs(1), stream.read_exact(&mut data)).await,
            Ok(Ok(_))
        ) {
            break;
        }
        if inbox
            .try_send(Arrival {
                from,
                link,
                data,
                at: Instant::now(),
            })
            .is_err()
        {
            break;
        }
    }
}
async fn write(mut stream: Stream, mut frames: mpsc::Receiver<Pending>) {
    while let Some(p) = frames.recv().await {
        if !p.current() {
            continue;
        }
        let result = timeout(WAIT, async {
            stream
                .write_all(&(p.bytes.len() as u16).to_be_bytes())
                .await?;
            stream.write_all(&p.bytes).await?;
            stream.flush().await
        })
        .await;
        if !matches!(result, Ok(Ok(()))) {
            break;
        }
    }
}
pub(in crate::backend) struct Streams {
    writers: HashMap<ConnectionId, mpsc::Sender<Pending>>,
    sender: mpsc::Sender<Arrival>,
    receiver: mpsc::Receiver<Arrival>,
}
impl Default for Streams {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(128);
        Self {
            writers: HashMap::new(),
            sender,
            receiver,
        }
    }
}
impl Streams {
    pub(super) fn send(
        &mut self,
        link: ConnectionId,
        bytes: Arc<[u8]>,
        origin: Option<(crate::voice::Voice, u64)>,
    ) -> bool {
        self.writers.get(&link).is_some_and(|tx| {
            tx.try_send(Pending {
                at: Instant::now(),
                bytes,
                origin,
            })
            .is_ok()
        })
    }
    fn handler(&mut self, link: ConnectionId, from: PeerId) -> Handler {
        let (tx, queue) = mpsc::channel(12);
        self.writers.insert(link, tx);
        Handler {
            from,
            link,
            inbox: self.sender.clone(),
            queue,
            reader: None,
            writer: None,
            pending: None,
            opening: false,
            retry: Instant::now(),
        }
    }
}
impl NetworkBehaviour for Streams {
    type ConnectionHandler = Handler;
    type ToSwarm = Arrival;
    fn handle_established_inbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<Handler, ConnectionDenied> {
        Ok(self.handler(id, peer))
    }
    fn handle_established_outbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<Handler, ConnectionDenied> {
        Ok(self.handler(id, peer))
    }
    fn on_swarm_event(&mut self, e: FromSwarm) {
        if let FromSwarm::ConnectionClosed(c) = e {
            self.writers.remove(&c.connection_id);
        }
    }
    fn on_connection_handler_event(&mut self, _: PeerId, _: ConnectionId, _: ()) {}
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarm<Arrival, ()>> {
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(a)) => Poll::Ready(ToSwarm::GenerateEvent(a)),
            _ => Poll::Pending,
        }
    }
}
pub(in crate::backend) struct Handler {
    from: PeerId,
    link: ConnectionId,
    inbox: mpsc::Sender<Arrival>,
    queue: mpsc::Receiver<Pending>,
    reader: Option<JoinHandle<()>>,
    writer: Option<mpsc::Sender<Pending>>,
    pending: Option<mpsc::Receiver<Pending>>,
    opening: bool,
    retry: Instant,
}
impl Drop for Handler {
    fn drop(&mut self) {
        if let Some(r) = &self.reader {
            r.abort();
        }
    }
}
impl ConnectionHandler for Handler {
    type FromBehaviour = ();
    type ToBehaviour = ();
    type InboundProtocol = Protocol;
    type OutboundProtocol = Protocol;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = ();
    fn listen_protocol(&self) -> SubstreamProtocol<Protocol, ()> {
        protocol()
    }
    fn on_behaviour_event(&mut self, _: ()) {}
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ConnectionHandlerEvent<Protocol, (), ()>> {
        if self.opening {
            return Poll::Pending;
        }
        while let Poll::Ready(Some(p)) = self.queue.poll_recv(cx) {
            if !p.current() || Instant::now() < self.retry {
                continue;
            }
            if let Some(writer) = &self.writer
                && !writer.is_closed()
            {
                let _ = writer.try_send(p);
                continue;
            }
            let (sender, receiver) = mpsc::channel(8);
            let _ = sender.try_send(p);
            self.writer = Some(sender);
            self.opening = true;
            self.pending = Some(receiver);
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: protocol(),
            });
        }
        Poll::Pending
    }
    fn on_connection_event(&mut self, event: ConnectionEvent<Protocol, Protocol>) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(e) => {
                if let Some(r) = self.reader.take() {
                    r.abort();
                }
                self.reader = Some(tokio::spawn(read(
                    e.protocol,
                    self.from,
                    self.link,
                    self.inbox.clone(),
                )));
            }
            ConnectionEvent::FullyNegotiatedOutbound(e) => {
                self.opening = false;
                if let Some(rx) = self.pending.take() {
                    tokio::spawn(write(e.protocol, rx));
                }
            }
            ConnectionEvent::DialUpgradeError(_) => {
                self.opening = false;
                self.pending = None;
                self.writer = None;
                self.retry = Instant::now() + Duration::from_secs(3);
            }
            _ => {}
        }
    }
}
