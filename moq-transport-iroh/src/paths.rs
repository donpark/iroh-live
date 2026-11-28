//! Which network paths a transport's media streams may use.
//!
//! iroh 1.5 lets the sender stick a stream to one network path
//! (`SendStream::set_affinity`). A [`Transport`](crate::Transport) under
//! [`StreamPaths::DirectOnly`] sticks every unidirectional stream (one per
//! moq group) to a direct path, and keeps media off the relay: a group opened
//! while no direct path exists is reset at once, which moq-net counts as a
//! dropped group, and a group whose path closes moves to another direct path
//! or is reset. Bidirectional streams (setup, announces, subscriptions) keep
//! iroh's own scheduling, so the session survives on the relay while media
//! waits for a direct path.

use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicU8, Ordering},
};

use iroh::endpoint::{self, Connection, Path, PathId, VarInt};
use n0_future::{StreamExt, task::AbortOnDropHandle};
use tracing::debug;

/// The reset code of a group stream refused for want of a direct path:
/// moq-lite's stream `Cancel`, a routine end the subscriber does not report.
pub(crate) const REFUSED: VarInt = VarInt::from_u32(0x1);

/// Which network paths a transport's unidirectional (media) streams may use.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StreamPaths {
    /// iroh's own path scheduling: the relay carries media when no direct
    /// path works.
    #[default]
    Any,
    /// Direct (IP) paths only. Media stops while only the relay is open.
    DirectOnly,
}

static DEFAULT: AtomicU8 = AtomicU8::new(0);

/// Sets the paths every transport created from now on uses, unless it is
/// given its own with [`Transport::with_stream_paths`](crate::Transport::with_stream_paths).
pub fn set_default_stream_paths(paths: StreamPaths) {
    DEFAULT.store(paths as u8, Ordering::Relaxed);
}

/// The paths new transports use (see [`set_default_stream_paths`]).
#[must_use]
pub fn default_stream_paths() -> StreamPaths {
    match DEFAULT.load(Ordering::Relaxed) {
        1 => StreamPaths::DirectOnly,
        _ => StreamPaths::Any,
    }
}

type Shared = Arc<Mutex<endpoint::SendStream>>;

/// Locks `stream`, recovering it from a panic in another holder, as its send
/// group does: every holder leaves the stream valid.
fn lock(stream: &Shared) -> std::sync::MutexGuard<'_, endpoint::SendStream> {
    stream
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Keeps one connection's unidirectional streams on direct paths.
#[derive(Debug)]
pub(crate) struct DirectPin {
    connection: Connection,
    state: Arc<Mutex<State>>,
    _watch: AbortOnDropHandle<()>,
}

#[derive(Debug, Default)]
struct State {
    /// The direct path the streams are stuck to.
    current: Option<PathId>,
    /// The streams, weakly: a dropped stream wrapper has ended its stream.
    streams: Vec<Weak<Mutex<endpoint::SendStream>>>,
}

impl State {
    /// Sticks every live stream to `current`, or resets them all if it is gone.
    fn apply(&mut self) {
        let current = self.current;
        self.streams.retain(|weak| {
            let Some(stream) = weak.upgrade() else {
                return false;
            };
            let mut stream = lock(&stream);
            match current {
                Some(id) => stream
                    .set_affinity(noq_proto::StreamAffinity::Sticky(id))
                    .is_ok(),
                None => {
                    stream.reset(REFUSED).ok();
                    false
                }
            }
        });
    }
}

/// The best direct path: the selected one, else the lowest RTT.
fn best<'a>(paths: impl Iterator<Item = Path<'a>>) -> Option<PathId> {
    paths
        .filter(|path| path.is_ip())
        .min_by_key(|path| (!path.is_selected(), path.rtt()))
        .map(|path| path.id())
}

impl DirectPin {
    /// Starts watching `connection`'s paths.
    pub(crate) fn new(connection: Connection) -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        let watch = n0_future::task::spawn(watch(connection.clone(), Arc::downgrade(&state)));
        Self {
            connection,
            state,
            _watch: AbortOnDropHandle::new(watch),
        }
    }

    /// Sticks a just-opened stream to a direct path. Returns `false` when
    /// there is none; the caller then refuses the stream.
    pub(crate) fn attach(&self, stream: &Shared) -> bool {
        let Some(id) = best(self.connection.paths().iter()) else {
            return false;
        };
        let stuck = lock(stream)
            .set_affinity(noq_proto::StreamAffinity::Sticky(id))
            .is_ok();
        if stuck {
            let mut state = self.state.lock().expect("direct pin poisoned");
            state.streams.retain(|weak| weak.strong_count() > 0);
            state.streams.push(Arc::downgrade(stream));
            if state.current != Some(id) {
                state.current = Some(id);
                state.apply();
            }
        }
        stuck
    }
}

/// Follows the path list until the connection closes or the pin is gone.
async fn watch(connection: Connection, state: Weak<Mutex<State>>) {
    let mut paths = connection.paths_stream();
    while let Some(list) = paths.next().await {
        let next = best(list.iter());
        let Some(state) = state.upgrade() else {
            break;
        };
        let mut state = state.lock().expect("direct pin poisoned");
        if next != state.current {
            debug!(from = ?state.current, to = ?next, streams = state.streams.len(), "direct path changed");
            state.current = next;
            state.apply();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use iroh::{Endpoint, RelayMap, RelayMode, tls::CaTlsConfig};
    use moq_net::transport::poll::{RecvStream as _, SendOptions, SendStream as _, Session as _};

    use super::*;
    use crate::{Transport, transport::tests::builder};

    const TIMEOUT: Duration = Duration::from_secs(10);

    /// A dialed and an accepted transport over endpoints built by `builder`.
    async fn pair(
        builder: impl Fn() -> iroh::endpoint::Builder,
        relay: bool,
    ) -> (Transport, Transport, [Endpoint; 2]) {
        let client = builder().bind().await.expect("bind client");
        let server = builder()
            .alpns(vec![crate::ALPN.to_vec()])
            .bind()
            .await
            .expect("bind server");
        if relay {
            tokio::time::timeout(TIMEOUT, server.online())
                .await
                .expect("relay online");
        }
        let incoming = async {
            let connection = server
                .accept()
                .await
                .expect("incoming")
                .await
                .expect("handshake");
            Transport::new(connection).expect("a MoQ ALPN")
        };
        let (dialed, accepted) = tokio::time::timeout(TIMEOUT, async {
            tokio::join!(Transport::connect(&client, server.addr()), incoming)
        })
        .await
        .expect("connect in time");
        (dialed.expect("dial"), accepted, [client, server])
    }

    /// Endpoints that reach each other only through the local relay.
    async fn relay_pair(map: &RelayMap) -> (Transport, Transport, [Endpoint; 2]) {
        let map = map.clone();
        pair(
            move || {
                builder()
                    .relay_mode(RelayMode::Custom(map.clone()))
                    .ca_tls_config(CaTlsConfig::insecure_skip_verify())
                    .clear_ip_transports()
            },
            true,
        )
        .await
    }

    /// Endpoints on loopback with no relay: only direct paths.
    async fn direct_pair() -> (Transport, Transport, [Endpoint; 2]) {
        pair(builder, false).await
    }

    #[tokio::test]
    async fn direct_only_carries_media_on_a_direct_path() {
        let (client, server, _endpoints) = direct_pair().await;
        let client = client.with_stream_paths(StreamPaths::DirectOnly);
        let mut send = client.open_uni(SendOptions::default()).await.expect("open");
        send.write_chunk(Bytes::from_static(b"frame"))
            .await
            .expect("write");
        send.finish().expect("finish");
        let mut recv = tokio::time::timeout(TIMEOUT, server.accept_uni())
            .await
            .expect("accept in time")
            .expect("accept");
        let chunk = recv.read_chunk(usize::MAX).await.expect("read");
        assert_eq!(chunk.as_deref(), Some(&b"frame"[..]));
    }

    #[tokio::test]
    async fn direct_only_refuses_media_on_the_relay() {
        let (map, _url, _relay) = iroh::test_utils::run_relay_server().await.expect("relay");
        let (client, server, _endpoints) = relay_pair(&map).await;
        let client = client.with_stream_paths(StreamPaths::DirectOnly);
        let mut send = client.open_uni(SendOptions::default()).await.expect("open");
        assert!(
            send.write_chunk(Bytes::from_static(b"frame"))
                .await
                .is_err(),
            "a refused group stream fails its first write"
        );
        // Nothing of it reaches the subscriber: at most a reset stream.
        if let Ok(Ok(mut recv)) =
            tokio::time::timeout(Duration::from_millis(500), server.accept_uni()).await
        {
            assert!(
                recv.read_chunk(usize::MAX).await.is_err(),
                "the stream arrives reset, empty"
            );
        }
    }

    #[tokio::test]
    async fn direct_only_leaves_control_streams_on_the_relay() {
        let (map, _url, _relay) = iroh::test_utils::run_relay_server().await.expect("relay");
        let (client, server, _endpoints) = relay_pair(&map).await;
        let client = client.with_stream_paths(StreamPaths::DirectOnly);
        let (mut send, _recv) = client
            .open_bi(SendOptions::default())
            .await
            .expect("open bi");
        send.write_chunk(Bytes::from_static(b"subscribe"))
            .await
            .expect("write");
        send.finish().expect("finish");
        let (_reply, mut request) = tokio::time::timeout(TIMEOUT, server.accept_bi())
            .await
            .expect("accept in time")
            .expect("accept");
        let chunk = request.read_chunk(usize::MAX).await.expect("read");
        assert_eq!(chunk.as_deref(), Some(&b"subscribe"[..]));
    }

    #[tokio::test]
    async fn any_carries_media_on_the_relay() {
        let (map, _url, _relay) = iroh::test_utils::run_relay_server().await.expect("relay");
        let (client, server, _endpoints) = relay_pair(&map).await;
        // Explicit: `new_transports_take_the_default` flips the process
        // default while other tests run.
        let client = client.with_stream_paths(StreamPaths::Any);
        assert_eq!(client.stream_paths(), StreamPaths::Any);
        let mut send = client.open_uni(SendOptions::default()).await.expect("open");
        send.write_chunk(Bytes::from_static(b"frame"))
            .await
            .expect("write");
        send.finish().expect("finish");
        let mut recv = tokio::time::timeout(TIMEOUT, server.accept_uni())
            .await
            .expect("accept in time")
            .expect("accept");
        assert_eq!(
            recv.read_chunk(usize::MAX).await.expect("read").as_deref(),
            Some(&b"frame"[..])
        );
    }

    #[tokio::test]
    async fn new_transports_take_the_default() {
        set_default_stream_paths(StreamPaths::DirectOnly);
        let (client, server, _endpoints) = direct_pair().await;
        set_default_stream_paths(StreamPaths::Any);
        assert_eq!(client.stream_paths(), StreamPaths::DirectOnly);
        assert_eq!(server.stream_paths(), StreamPaths::DirectOnly);
        assert_eq!(default_stream_paths(), StreamPaths::Any);
    }
}
