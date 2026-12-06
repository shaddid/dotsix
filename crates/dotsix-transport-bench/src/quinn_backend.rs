//! quinn backend: QUIC with RFC 9221 unreliable datagrams for state and one
//! bidirectional stream per connection for reliable messages.
//!
//! Written the way quinn is normally used: a `tokio` runtime and a few tasks
//! per connection. Sessions are authenticated with a self-signed certificate
//! that the clients trust explicitly, so the TLS handshake is the real one.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dotsix_server::metrics::Histogram;
use quinn::crypto::rustls::QuicClientConfig;
use quinn::{ClientConfig, Connection, Endpoint, IdleTimeout, ServerConfig, TransportConfig};
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio::time::MissedTickBehavior;

use crate::workload::{
    ClientReport, Counters, KIND_ECHO, KIND_END, KIND_HELLO, KIND_LIFECYCLE, KIND_STATE,
    ServerReport, Summary, Workload, age_micros, emit, fill, now_micros, parse, process_cpu,
    resident_bytes,
};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

fn transport() -> Arc<TransportConfig> {
    let mut transport = TransportConfig::default();
    transport
        .max_idle_timeout(Some(IdleTimeout::from(quinn::VarInt::from_u32(30_000))))
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .datagram_receive_buffer_size(Some(256 * 1024))
        .datagram_send_buffer_size(256 * 1024);
    Arc::new(transport)
}

/// Socket buffer size: Windows defaults to 64 KiB, which one second of a
/// 2,048-client server's traffic overflows many times.
pub const SOCKET_BUFFER: usize = 8 << 20;

fn endpoint(bind: SocketAddr, server: Option<ServerConfig>) -> std::io::Result<Endpoint> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(bind),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_recv_buffer_size(SOCKET_BUFFER)?;
    socket.set_send_buffer_size(SOCKET_BUFFER)?;
    socket.bind(&bind.into())?;
    let runtime =
        quinn::default_runtime().ok_or_else(|| std::io::Error::other("no async runtime"))?;
    Endpoint::new(
        quinn::EndpointConfig::default(),
        server,
        socket.into(),
        runtime,
    )
}

fn merge(into: &Mutex<Histogram>, from: &Histogram) {
    into.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .merge(from);
}

fn summary(histogram: &Mutex<Histogram>) -> Summary {
    Summary::of(&histogram.lock().unwrap_or_else(PoisonError::into_inner))
}

struct ServerShared {
    workload: Workload,
    counters: Counters,
    connected: AtomicUsize,
    live_tasks: AtomicUsize,
    first_connect: AtomicU64,
    last_connect: AtomicU64,
    quiet: AtomicBool,
    ending: AtomicBool,
    rtt: Mutex<Histogram>,
    up_latency: Mutex<Histogram>,
}

/// Runs the server: listens on `endpoints` sockets at `bind`, prints
/// `LISTENING <addr,...>` and `CERT <path>`, serves the workload, then prints
/// `SERVER <json>`.
pub fn server(
    workload: Workload,
    bind: SocketAddr,
    endpoints: usize,
    threads: usize,
) -> Result<(), BoxError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let rss_idle = resident_bytes();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
        let cert: CertificateDer<'static> = certified.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let cert_path =
            std::env::temp_dir().join(format!("dotsix-transport-bench-{}.der", std::process::id()));
        std::fs::write(&cert_path, cert.as_ref())?;
        let mut config = ServerConfig::with_single_cert(vec![cert], key.into())?;
        config.transport_config(transport());

        let shared = Arc::new(ServerShared {
            workload,
            counters: Counters::default(),
            connected: AtomicUsize::new(0),
            live_tasks: AtomicUsize::new(0),
            first_connect: AtomicU64::new(0),
            last_connect: AtomicU64::new(0),
            quiet: AtomicBool::new(false),
            ending: AtomicBool::new(false),
            rtt: Mutex::new(Histogram::new()),
            up_latency: Mutex::new(Histogram::new()),
        });
        let mut addresses = Vec::new();
        let mut listeners = Vec::new();
        for _ in 0..endpoints.max(1) {
            let endpoint = endpoint(bind, Some(config.clone()))?;
            addresses.push(endpoint.local_addr()?.to_string());
            listeners.push(endpoint);
        }
        println!("LISTENING {}", addresses.join(","));
        println!("CERT {}", cert_path.display());
        let listen_cpu = process_cpu();
        for endpoint in &listeners {
            let endpoint = endpoint.clone();
            let shared = Arc::clone(&shared);
            tokio::spawn(async move {
                while let Some(incoming) = endpoint.accept().await {
                    let shared = Arc::clone(&shared);
                    tokio::spawn(async move {
                        if let Ok(connection) = incoming.await {
                            serve(connection, shared).await;
                        }
                    });
                }
            });
        }

        let join_deadline = Instant::now() + Duration::from_secs_f64(workload.join_timeout_seconds);
        while shared.connected.load(Ordering::Acquire) < workload.clients
            && Instant::now() < join_deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let join_cpu = process_cpu() - listen_cpu;
        tokio::time::sleep(Duration::from_secs_f64(workload.warmup_seconds)).await;
        let rss_connected = resident_bytes();
        let start = (Instant::now(), process_cpu(), shared.counters.snapshot());
        tokio::time::sleep(Duration::from_secs_f64(workload.seconds)).await;
        let end = (Instant::now(), process_cpu(), shared.counters.snapshot());

        // Stop state first so datagrams in flight land before the end message.
        shared.quiet.store(true, Ordering::Release);
        tokio::time::sleep(Duration::from_secs(1)).await;
        shared.ending.store(true, Ordering::Release);
        let drain_deadline = Instant::now() + Duration::from_secs(10);
        while shared.live_tasks.load(Ordering::Acquire) > 0 && Instant::now() < drain_deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = std::fs::remove_file(&cert_path);

        emit(
            "SERVER",
            &ServerReport {
                backend: "quinn".to_owned(),
                connected: shared.connected.load(Ordering::Acquire),
                join_seconds: shared
                    .last_connect
                    .load(Ordering::Acquire)
                    .saturating_sub(shared.first_connect.load(Ordering::Acquire))
                    as f64
                    / 1e6,
                join_cpu_seconds: join_cpu.as_secs_f64(),
                window_seconds: (end.0 - start.0).as_secs_f64(),
                cpu_seconds: (end.1 - start.1).as_secs_f64(),
                rss_idle,
                rss_connected,
                window: end.2.since(&start.2),
                total: shared.counters.snapshot(),
                reliable_rtt_us: summary(&shared.rtt),
                up_latency_us: summary(&shared.up_latency),
                threads: format!("tokio {} workers, {} endpoints", threads.max(1), endpoints),
            },
        );
        for endpoint in &listeners {
            endpoint.close(0u32.into(), b"done");
        }
        Ok::<(), BoxError>(())
    })
}

async fn serve(connection: Connection, shared: Arc<ServerShared>) {
    let now = now_micros();
    let _ = shared
        .first_connect
        .compare_exchange(0, now, Ordering::AcqRel, Ordering::Acquire);
    shared.last_connect.fetch_max(now, Ordering::AcqRel);
    let index = shared.connected.fetch_add(1, Ordering::AcqRel) as u64;
    let Ok((mut send, mut recv)) = connection.accept_bi().await else {
        return;
    };
    shared.live_tasks.fetch_add(3, Ordering::AcqRel);
    let workload = shared.workload;

    // Client state datagrams.
    {
        let connection = connection.clone();
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let mut latency = Histogram::new();
            while let Ok(datagram) = connection.read_datagram().await {
                shared.counters.datagram_received(datagram.len());
                if let Some((KIND_STATE, _, sent)) = parse(&datagram) {
                    latency.record(age_micros(sent));
                }
            }
            merge(&shared.up_latency, &latency);
            shared.live_tasks.fetch_sub(1, Ordering::AcqRel);
        });
    }

    // Echoes of lifecycle messages.
    {
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let mut rtt = Histogram::new();
            let mut frame = vec![0u8; workload.reliable_bytes.max(17)];
            while recv.read_exact(&mut frame).await.is_ok() {
                shared.counters.reliable_received(frame.len());
                if let Some((KIND_ECHO, _, sent)) = parse(&frame) {
                    rtt.record(age_micros(sent));
                }
            }
            merge(&shared.rtt, &rtt);
            shared.live_tasks.fetch_sub(1, Ordering::AcqRel);
        });
    }

    // State each tick and a lifecycle message every `lifecycle_every` ticks.
    let mut interval = tokio::time::interval(workload.tick());
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut buffer = Vec::with_capacity(workload.down_bytes.max(workload.reliable_bytes));
    let mut lifecycle_id = 0;
    for tick in 0u64.. {
        interval.tick().await;
        if shared.ending.load(Ordering::Acquire) {
            fill(&mut buffer, workload.reliable_bytes, KIND_END, lifecycle_id);
            if send.write_all(&buffer).await.is_ok() {
                shared.counters.reliable_sent(buffer.len());
            }
            let _ = send.finish();
            break;
        }
        if shared.quiet.load(Ordering::Acquire) {
            continue;
        }
        fill(&mut buffer, workload.down_bytes, KIND_STATE, tick);
        match connection.send_datagram(Bytes::copy_from_slice(&buffer)) {
            Ok(()) => shared.counters.datagram_sent(buffer.len()),
            Err(_) => shared.counters.send_error(),
        }
        if (tick + index).is_multiple_of(workload.lifecycle_every) {
            fill(
                &mut buffer,
                workload.reliable_bytes,
                KIND_LIFECYCLE,
                lifecycle_id,
            );
            lifecycle_id += 1;
            if send.write_all(&buffer).await.is_err() {
                shared.counters.send_error();
                break;
            }
            shared.counters.reliable_sent(buffer.len());
        }
    }
    // Let the client close; it does so after reading the end message.
    let _ = tokio::time::timeout(Duration::from_secs(5), connection.closed()).await;
    shared.live_tasks.fetch_sub(1, Ordering::AcqRel);
}

struct ClientShared {
    workload: Workload,
    counters: Counters,
    connected: AtomicUsize,
    failed: AtomicUsize,
    ended: AtomicUsize,
    disorder: AtomicU64,
    connect: Mutex<Histogram>,
    down_latency: Mutex<Histogram>,
    reliable_latency: Mutex<Histogram>,
}

/// Runs `workload.clients` connections against `servers` (round robin),
/// trusting the certificate at `cert`, then prints `CLIENTS <json>`.
pub fn clients(
    workload: Workload,
    servers: &[SocketAddr],
    cert: &Path,
    threads: usize,
    per_endpoint: usize,
) -> Result<(), BoxError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(std::fs::read(cert)?))?;
    let tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut config = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
    config.transport_config(transport());

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()?;
    let servers = servers.to_vec();
    runtime.block_on(async move {
        let shared = Arc::new(ClientShared {
            workload,
            counters: Counters::default(),
            connected: AtomicUsize::new(0),
            failed: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            disorder: AtomicU64::new(0),
            connect: Mutex::new(Histogram::new()),
            down_latency: Mutex::new(Histogram::new()),
            reliable_latency: Mutex::new(Histogram::new()),
        });
        let mut endpoints = Vec::new();
        let mut tasks = Vec::with_capacity(workload.clients);
        for index in 0..workload.clients {
            if index % per_endpoint.max(1) == 0 {
                let mut endpoint = endpoint("127.0.0.1:0".parse()?, None)?;
                endpoint.set_default_client_config(config.clone());
                endpoints.push(endpoint);
            }
            let endpoint = endpoints[endpoints.len() - 1].clone();
            let server = servers[index % servers.len()];
            let shared = Arc::clone(&shared);
            tasks.push(tokio::spawn(async move {
                run_client(endpoint, server, shared).await;
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
        for endpoint in &endpoints {
            endpoint.wait_idle().await;
        }
        emit(
            "CLIENTS",
            &ClientReport {
                backend: "quinn".to_owned(),
                connected: shared.connected.load(Ordering::Acquire),
                failed: shared.failed.load(Ordering::Acquire),
                ended: shared.ended.load(Ordering::Acquire),
                connect_us: summary(&shared.connect),
                down_latency_us: summary(&shared.down_latency),
                reliable_latency_us: summary(&shared.reliable_latency),
                reliable_disorder: shared.disorder.load(Ordering::Acquire),
                total: shared.counters.snapshot(),
                cpu_seconds: process_cpu().as_secs_f64(),
            },
        );
        Ok::<(), BoxError>(())
    })
}

async fn run_client(endpoint: Endpoint, server: SocketAddr, shared: Arc<ClientShared>) {
    let workload = shared.workload;
    let started = Instant::now();
    let connection = match endpoint.connect(server, "localhost") {
        Ok(connecting) => connecting.await,
        Err(_) => {
            shared.failed.fetch_add(1, Ordering::AcqRel);
            return;
        }
    };
    let Ok(connection) = connection else {
        shared.failed.fetch_add(1, Ordering::AcqRel);
        return;
    };
    shared
        .connect
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .record(started.elapsed().as_micros() as u64);
    shared.connected.fetch_add(1, Ordering::AcqRel);
    let Ok((mut send, mut recv)) = connection.open_bi().await else {
        shared.failed.fetch_add(1, Ordering::AcqRel);
        return;
    };
    let mut buffer = Vec::new();
    fill(&mut buffer, workload.reliable_bytes, KIND_HELLO, 0);
    if send.write_all(&buffer).await.is_err() {
        return;
    }
    shared.counters.reliable_sent(buffer.len());
    let done = Arc::new(AtomicBool::new(false));

    let receiver = {
        let connection = connection.clone();
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let mut latency = Histogram::new();
            while let Ok(datagram) = connection.read_datagram().await {
                shared.counters.datagram_received(datagram.len());
                if let Some((KIND_STATE, _, sent)) = parse(&datagram) {
                    latency.record(age_micros(sent));
                }
            }
            merge(&shared.down_latency, &latency);
        })
    };
    let ticker = {
        let connection = connection.clone();
        let shared = Arc::clone(&shared);
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(workload.tick());
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut buffer = Vec::with_capacity(workload.up_bytes);
            for tick in 0u64.. {
                interval.tick().await;
                if done.load(Ordering::Acquire) {
                    break;
                }
                fill(&mut buffer, workload.up_bytes, KIND_STATE, tick);
                match connection.send_datagram(Bytes::copy_from_slice(&buffer)) {
                    Ok(()) => shared.counters.datagram_sent(buffer.len()),
                    Err(_) => shared.counters.send_error(),
                }
            }
        })
    };

    let mut latency = Histogram::new();
    let mut frame = vec![0u8; workload.reliable_bytes.max(17)];
    let mut expected = 0;
    while recv.read_exact(&mut frame).await.is_ok() {
        shared.counters.reliable_received(frame.len());
        match parse(&frame) {
            Some((KIND_LIFECYCLE, id, sent)) => {
                latency.record(age_micros(sent));
                if id != expected {
                    shared.disorder.fetch_add(1, Ordering::Relaxed);
                }
                expected = id + 1;
                frame[0] = KIND_ECHO;
                if send.write_all(&frame).await.is_err() {
                    break;
                }
                shared.counters.reliable_sent(frame.len());
            }
            Some((KIND_END, _, _)) => {
                shared.ended.fetch_add(1, Ordering::AcqRel);
                break;
            }
            _ => {}
        }
    }
    merge(&shared.reliable_latency, &latency);
    done.store(true, Ordering::Release);
    let _ = send.finish();
    let _ = ticker.await;
    connection.close(0u32.into(), b"done");
    let _ = receiver.await;
}
