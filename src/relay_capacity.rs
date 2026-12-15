//! Aggregate egress hints exchanged directly with the authenticated relay.
use libp2p::{StreamProtocol, request_response as rr};
use serde::{Deserialize, Serialize};

#[derive(Default, Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Report {
    pub capacity_bps: Option<u64>,
    pub configured: bool,
    pub used_bps: u64,
    pub age_secs: u64,
}
pub type Exchange = rr::json::Behaviour<(), Report>;
pub fn exchange(direction: rr::ProtocolSupport) -> Exchange {
    Exchange::with_codec(
        rr::json::codec::Codec::default()
            .set_request_size_maximum(16)
            .set_response_size_maximum(512),
        [(
            StreamProtocol::new("/light-ear/relay-capacity/1"),
            direction,
        )],
        rr::Config::default()
            .with_request_timeout(std::time::Duration::from_secs(5))
            .with_max_concurrent_streams(4),
    )
}
