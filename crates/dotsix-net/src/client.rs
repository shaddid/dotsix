//! The client side: many connections from one process, as bots need.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dotsix_protocol::ids::ConnectionId;
use quinn::crypto::rustls::QuicClientConfig;
use quinn::{ClientConfig, Endpoint};
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

use crate::config::{self, SERVER_NAME};
use crate::link::Link;
use crate::{Counters, Error, NetStats, Sink};

/// Client parameters.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// The server's endpoints; connection `c` uses `servers[c % len]`.
    pub servers: Vec<SocketAddr>,
    /// The server certificate (DER) to trust.
    pub certificate: Vec<u8>,
    /// Runtime worker threads.
    pub threads: usize,
    /// Connections sharing one local UDP socket.
    pub per_endpoint: usize,
    /// Handshakes in progress at once.
    pub max_connecting: usize,
    /// Local address to bind sockets to.
    pub bind: IpAddr,
    /// How long one connection attempt may take.
    pub timeout: Duration,
}

/// One process's client connections.
pub struct Client {
    runtime: Runtime,
    options: ClientOptions,
    config: ClientConfig,
    endpoints: Vec<Endpoint>,
    receive_buffer: usize,
    counters: Arc<Counters>,
}

/// One connection attempt's result.
pub type Connected = Result<(Link, Duration), String>;

impl Client {
    /// Creates the runtime and TLS configuration.
    pub fn new(options: ClientOptions) -> Result<Self, Error> {
        config::install_crypto();
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(options.certificate.clone()))?;
        let tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut config = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
        config.transport_config(config::transport());
        Ok(Self {
            runtime: config::runtime(options.threads, "dotsix-net-client")?,
            options,
            config,
            endpoints: Vec::new(),
            receive_buffer: usize::MAX,
            counters: Arc::new(Counters::default()),
        })
    }

    /// Connects every id in `conns`, a bounded number at a time, and says
    /// hello on each. Blocks until all attempts finish. Events for every
    /// connection go to `sink`.
    pub fn connect(&mut self, conns: &[ConnectionId], sink: Sink) -> Vec<Connected> {
        let per_endpoint = self.options.per_endpoint.max(1);
        {
            let _guard = self.runtime.enter();
            let needed = conns.len().div_ceil(per_endpoint);
            while self.endpoints.len() < needed {
                match config::endpoint(SocketAddr::new(self.options.bind, 0), None) {
                    Ok((mut endpoint, granted)) => {
                        self.receive_buffer = self.receive_buffer.min(granted);
                        endpoint.set_default_client_config(self.config.clone());
                        self.endpoints.push(endpoint);
                    }
                    Err(error) => {
                        let message = format!("cannot open a client socket: {error}");
                        return conns.iter().map(|_| Err(message.clone())).collect();
                    }
                }
            }
        }
        let admission = Arc::new(Semaphore::new(self.options.max_connecting.max(1)));
        let timeout = self.options.timeout;
        let tasks: Vec<_> = conns
            .iter()
            .enumerate()
            .map(|(index, &conn)| {
                let endpoint = self.endpoints[index / per_endpoint].clone();
                let server = self.options.servers[conn.0 as usize % self.options.servers.len()];
                let admission = Arc::clone(&admission);
                let counters = Arc::clone(&self.counters);
                let sink = Arc::clone(&sink);
                self.runtime.spawn(async move {
                    let _permit = admission.acquire().await.map_err(|e| e.to_string())?;
                    let started = Instant::now();
                    let attempt = async {
                        let connection = endpoint
                            .connect(server, SERVER_NAME)
                            .map_err(|e| e.to_string())?
                            .await
                            .map_err(|e| e.to_string())?;
                        let (send, recv) = connection.open_bi().await.map_err(|e| e.to_string())?;
                        Ok::<_, String>((connection, send, recv))
                    };
                    let (connection, send, recv) = tokio::time::timeout(timeout, attempt)
                        .await
                        .map_err(|_| "timed out".to_owned())??;
                    let link = Link::new(conn, connection, send, counters);
                    if !link.send_hello() {
                        return Err("connection closed before hello".to_owned());
                    }
                    tokio::spawn(link.clone().receive(recv, sink));
                    Ok((link, started.elapsed()))
                })
            })
            .collect();
        self.runtime.block_on(async {
            let mut results = Vec::with_capacity(tasks.len());
            for task in tasks {
                results.push(task.await.unwrap_or_else(|e| Err(e.to_string())));
            }
            results
        })
    }

    /// Traffic so far.
    pub fn stats(&self) -> NetStats {
        self.counters.snapshot()
    }

    /// The smallest socket receive buffer the system granted, in bytes.
    pub fn receive_buffer(&self) -> usize {
        self.receive_buffer
    }

    /// Waits up to `grace` for the server to close every connection, then
    /// closes what is left and returns the final counts.
    pub fn close(self, grace: Duration) -> NetStats {
        let endpoints = self.endpoints.clone();
        self.runtime.block_on(async move {
            let _ = tokio::time::timeout(grace, async {
                for endpoint in &endpoints {
                    endpoint.wait_idle().await;
                }
            })
            .await;
            for endpoint in &endpoints {
                endpoint.close(0u32.into(), b"client closing");
            }
        });
        std::thread::sleep(Duration::from_millis(100));
        let stats = self.counters.snapshot();
        self.runtime.shutdown_timeout(Duration::from_secs(1));
        stats
    }
}
