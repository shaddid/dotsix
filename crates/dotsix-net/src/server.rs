//! The server side: endpoints, paced admission, and the connection registry.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use dotsix_protocol::ids::ConnectionId;
use quinn::{Endpoint, Incoming};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

use crate::config::{self, SERVER_NAME};
use crate::link::{self, Link};
use crate::{Channel, Counters, Error, Event, NetStats, Sink};

/// How long a client has, after the handshake, to open its stream and say hello.
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// Server parameters.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Address of the first endpoint; with port 0 every endpoint takes a free
    /// port, otherwise endpoint `i` uses port + `i`.
    pub bind: SocketAddr,
    /// Endpoints, one UDP socket each. Clients spread over them by connection
    /// id (`conn % endpoints`).
    pub endpoints: usize,
    /// Runtime worker threads.
    pub threads: usize,
    /// Connection ids `0..capacity` may connect.
    pub capacity: usize,
    /// Handshakes in progress at once; the rest wait (paced admission).
    pub max_handshakes: usize,
    /// Control message sent to every client right after its hello.
    pub welcome: Vec<u8>,
}

struct Shared {
    links: RwLock<Vec<Option<Link>>>,
    connected: AtomicUsize,
    refused: AtomicUsize,
    failed: AtomicUsize,
    counters: Arc<Counters>,
    sink: Sink,
    welcome: Vec<u8>,
    admission: Arc<Semaphore>,
}

/// Sends to connections by id. Cheap to clone; usable from any thread.
#[derive(Clone)]
pub struct Sender(Arc<Shared>);

impl Sender {
    /// Sends `bytes` to `conn` on `channel`. Returns false if `conn` is not
    /// connected or the message was refused.
    pub fn send(&self, conn: ConnectionId, channel: Channel, bytes: Vec<u8>) -> bool {
        let links = self.0.links.read().unwrap_or_else(PoisonError::into_inner);
        match links.get(conn.0 as usize) {
            Some(Some(link)) => link.send(channel, bytes),
            _ => false,
        }
    }

    /// Sends a control message to every connected client.
    pub fn broadcast(&self, bytes: &[u8]) {
        let links = self.0.links.read().unwrap_or_else(PoisonError::into_inner);
        for link in links.iter().flatten() {
            link.send(Channel::Control, bytes.to_vec());
        }
    }
}

/// A listening server.
pub struct Server {
    runtime: Runtime,
    endpoints: Vec<Endpoint>,
    addresses: Vec<SocketAddr>,
    certificate: Vec<u8>,
    receive_buffer: usize,
    shared: Arc<Shared>,
}

impl Server {
    /// Generates a self-signed certificate for [`SERVER_NAME`], opens the
    /// endpoints, and starts accepting. Events go to `sink`.
    pub fn listen(options: ServerOptions, sink: Sink) -> Result<Self, Error> {
        config::install_crypto();
        let key = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_owned()])?;
        let certificate = key.cert.der().to_vec();
        let mut tls = quinn::ServerConfig::with_single_cert(
            vec![CertificateDer::from(certificate.clone())],
            PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
        )?;
        tls.transport_config(config::transport());

        let runtime = config::runtime(options.threads, "dotsix-net")?;
        let shared = Arc::new(Shared {
            links: RwLock::new(vec![None; options.capacity]),
            connected: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
            failed: AtomicUsize::new(0),
            counters: Arc::new(Counters::default()),
            sink,
            welcome: options.welcome,
            admission: Arc::new(Semaphore::new(options.max_handshakes.max(1))),
        });
        let mut endpoints = Vec::new();
        let mut addresses = Vec::new();
        let mut receive_buffer = usize::MAX;
        {
            let _guard = runtime.enter();
            for index in 0..options.endpoints.max(1) {
                let mut bind = options.bind;
                if bind.port() != 0 {
                    bind.set_port(bind.port() + index as u16);
                }
                let (endpoint, granted) = config::endpoint(bind, Some(tls.clone()))?;
                receive_buffer = receive_buffer.min(granted);
                addresses.push(endpoint.local_addr()?);
                runtime.spawn(accept(endpoint.clone(), Arc::clone(&shared)));
                endpoints.push(endpoint);
            }
        }
        Ok(Self {
            runtime,
            endpoints,
            addresses,
            certificate,
            receive_buffer,
            shared,
        })
    }

    /// The endpoints' local addresses, in the order clients index them.
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// The server certificate (DER) clients must trust.
    pub fn certificate(&self) -> &[u8] {
        &self.certificate
    }

    /// The smallest socket receive buffer the system granted, in bytes. Below
    /// [`crate::SOCKET_BUFFER`], bursts may be dropped before quinn sees them.
    pub fn receive_buffer(&self) -> usize {
        self.receive_buffer
    }

    /// Connections that completed their hello so far.
    pub fn connected(&self) -> usize {
        self.shared.connected.load(Ordering::Acquire)
    }

    /// Hellos refused (unknown or taken id) and handshakes that failed.
    pub fn refused(&self) -> (usize, usize) {
        (
            self.shared.refused.load(Ordering::Acquire),
            self.shared.failed.load(Ordering::Acquire),
        )
    }

    /// A handle for sending.
    pub fn sender(&self) -> Sender {
        Sender(Arc::clone(&self.shared))
    }

    /// Traffic so far.
    pub fn stats(&self) -> NetStats {
        self.shared.counters.snapshot()
    }

    /// Closes every connection, waits up to `grace` for them to finish, and
    /// returns the final counts.
    pub fn close(self, grace: Duration) -> NetStats {
        for endpoint in &self.endpoints {
            endpoint.close(0u32.into(), b"server closing");
        }
        let endpoints = self.endpoints.clone();
        self.runtime.block_on(async move {
            let _ = tokio::time::timeout(grace, async {
                for endpoint in &endpoints {
                    endpoint.wait_idle().await;
                }
            })
            .await;
        });
        // Let receive tasks record the closed connections' packet counts.
        std::thread::sleep(Duration::from_millis(100));
        let stats = self.shared.counters.snapshot();
        self.runtime.shutdown_timeout(Duration::from_secs(1));
        stats
    }
}

async fn accept(endpoint: Endpoint, shared: Arc<Shared>) {
    while let Some(incoming) = endpoint.accept().await {
        let Ok(permit) = Arc::clone(&shared.admission).acquire_owned().await else {
            return;
        };
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            if let Some((link, recv)) = admit(incoming, &shared).await {
                drop(permit);
                let conn = link.conn();
                link.receive(recv, Arc::clone(&shared.sink)).await;
                let mut links = shared.links.write().unwrap_or_else(PoisonError::into_inner);
                links[conn.0 as usize] = None;
            }
        });
    }
}

async fn admit(incoming: Incoming, shared: &Arc<Shared>) -> Option<(Link, quinn::RecvStream)> {
    let fail = || {
        shared.failed.fetch_add(1, Ordering::AcqRel);
        None
    };
    let Ok(connection) = incoming.await else {
        return fail();
    };
    let Ok(Ok((send, mut recv))) =
        tokio::time::timeout(HELLO_TIMEOUT, connection.accept_bi()).await
    else {
        connection.close(2u32.into(), b"no stream");
        return fail();
    };
    let frame = tokio::time::timeout(HELLO_TIMEOUT, link::read_frame(&mut recv)).await;
    let Some(conn) = frame.ok().flatten().as_ref().and_then(link::hello) else {
        connection.close(3u32.into(), b"no hello");
        return fail();
    };
    let link = Link::new(conn, connection.clone(), send, Arc::clone(&shared.counters));
    {
        let mut links = shared.links.write().unwrap_or_else(PoisonError::into_inner);
        match links.get_mut(conn.0 as usize) {
            Some(slot @ None) => *slot = Some(link.clone()),
            _ => {
                drop(links);
                shared.refused.fetch_add(1, Ordering::AcqRel);
                connection.close(4u32.into(), b"connection id refused");
                return None;
            }
        }
    }
    link.send(Channel::Control, shared.welcome.clone());
    shared.connected.fetch_add(1, Ordering::AcqRel);
    (shared.sink)(Event::Connected(conn));
    Some((link, recv))
}
