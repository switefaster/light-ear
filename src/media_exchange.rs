//! One standard media request/response behaviour per connection. Upstream
//! round-robins by global request ID, so other peers can starve a trial.
//! Keeping the entire exchange scoped also preserves its failure bookkeeping.
use super::{Channel, Codec, Request};
use crate::local_audio::Piece;
use libp2p::{
    Multiaddr, PeerId, StreamProtocol,
    core::{Endpoint, transport::PortUse},
    request_response as rr,
    swarm::{
        ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent,
        THandlerOutEvent, ToSwarm,
    },
};
use std::{
    collections::{HashMap, VecDeque},
    task::{Context, Poll, Waker},
    time::Duration,
};

type Inner = rr::Behaviour<Codec>;
type Action = ToSwarm<rr::Event<Request, Option<Piece>>, THandlerInEvent<Inner>>;
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(in crate::backend) struct Exchange {
    links: HashMap<ConnectionId, (PeerId, Inner)>,
    actions: VecDeque<Action>,
}

fn exchange() -> Inner {
    rr::Behaviour::new(
        [
            (
                StreamProtocol::new("/light-ear/media/2"),
                rr::ProtocolSupport::Full,
            ),
            (
                StreamProtocol::new("/light-ear/media/1"),
                rr::ProtocolSupport::Full,
            ),
        ],
        rr::Config::default()
            .with_request_timeout(REQUEST_TIMEOUT)
            .with_max_concurrent_streams(96),
    )
}

impl Exchange {
    // rr::Behaviour queues its actions synchronously. Streams, timers and
    // response channels continue to be driven by libp2p's connection handlers.
    fn drain(actions: &mut VecDeque<Action>, inner: &mut Inner) {
        let mut cx = Context::from_waker(Waker::noop());
        while let Poll::Ready(action) = inner.poll(&mut cx) {
            actions.push_back(action);
        }
    }

    pub(super) fn send_request(
        &mut self,
        peer: PeerId,
        id: ConnectionId,
        request: Request,
    ) -> Option<(ConnectionId, rr::OutboundRequestId)> {
        let (owner, inner) = self.links.get_mut(&id)?;
        if *owner != peer {
            return None;
        }
        let request_id = inner.send_request(&peer, request);
        Self::drain(&mut self.actions, inner);
        Some((id, request_id))
    }

    pub(super) fn send_response(
        &mut self,
        id: ConnectionId,
        channel: Channel,
        response: Option<Piece>,
    ) -> Result<(), Option<Piece>> {
        match self.links.get_mut(&id) {
            Some((_, inner)) => inner.send_response(channel, response),
            None => Err(response),
        }
    }
}

impl NetworkBehaviour for Exchange {
    type ConnectionHandler = THandler<Inner>;
    type ToSwarm = rr::Event<Request, Option<Piece>>;

    fn handle_established_inbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        local: &Multiaddr,
        remote: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        let mut inner = exchange();
        let handler = inner.handle_established_inbound_connection(id, peer, local, remote)?;
        self.links.insert(id, (peer, inner));
        Ok(handler)
    }
    fn handle_established_outbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        role: Endpoint,
        port: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        let mut inner = exchange();
        let handler = inner.handle_established_outbound_connection(id, peer, addr, role, port)?;
        self.links.insert(id, (peer, inner));
        Ok(handler)
    }
    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionClosed(mut closed) => {
                if let Some((_, mut inner)) = self.links.remove(&closed.connection_id) {
                    // This instance only knows its own socket.
                    closed.remaining_established = 0;
                    inner.on_swarm_event(FromSwarm::ConnectionClosed(closed));
                    Self::drain(&mut self.actions, &mut inner);
                }
            }
            FromSwarm::AddressChange(e) => {
                if let Some((_, inner)) = self.links.get_mut(&e.connection_id) {
                    inner.on_swarm_event(event);
                }
            }
            FromSwarm::DialFailure(e) => {
                self.links.remove(&e.connection_id);
            }
            FromSwarm::ListenFailure(e) => {
                self.links.remove(&e.connection_id);
            }
            _ => {}
        }
    }

    fn on_connection_handler_event(
        &mut self,
        peer: PeerId,
        id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        if let Some((_, inner)) = self.links.get_mut(&id) {
            inner.on_connection_handler_event(peer, id, event);
            Self::drain(&mut self.actions, inner);
        }
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<Action> {
        self.actions.pop_front().map_or(Poll::Pending, Poll::Ready)
    }
}
