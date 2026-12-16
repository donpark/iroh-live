//! MoQ sessions over iroh connections.
//!
//! [`Transport`] implements moq-net's poll transport on an iroh connection:
//! [`Transport::connect`] dials a peer and [`Transport::new`] wraps an open
//! connection, and both check that it negotiated [`ALPN`], moq-lite-07, the only
//! MoQ version the transport speaks. Streams, send groups and the ALPN are
//! those of `moq-transport-noq`, since iroh runs on noq.
//!
//! [`StreamPaths`] says which network paths the media streams may use:
//! [`StreamPaths::DirectOnly`] keeps them off the relay (iroh's stream
//! affinity). Set it for every new transport with [`set_default_stream_paths`],
//! or per transport with [`Transport::with_stream_paths`].
//!
//! Raw QUIC has no request URI, so the request path and any token travel in
//! the MoQ SETUP.
//!
//! ```no_run
//! use iroh::EndpointId;
//! use moq_transport_iroh::Transport;
//!
//! # async fn run(endpoint: iroh::Endpoint, peer: EndpointId) -> Result<(), Box<dyn std::error::Error>> {
//! let transport = Transport::connect(&endpoint, peer).await?;
//! let (session, driver) = moq_net::Client::new()
//!     .connect(moq_net::clock::Instant::now(), transport)
//!     .await?;
//! # drop((session, driver));
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod error;
mod paths;
mod transport;

pub use moq_transport_noq::{
    ACCEPTED_ALPNS, ALPN, HANDSHAKE_TIMEOUT, PREVIOUS_ALPN, RecvStream, SendGroup, SendStream,
    TransportError, versions,
};

pub use self::{
    error::Error,
    paths::{StreamPaths, default_stream_paths, set_default_stream_paths},
    transport::Transport,
};
