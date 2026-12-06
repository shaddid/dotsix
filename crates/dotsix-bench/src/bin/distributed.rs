//! Distributed scale-track run (section 19.2, DR-004): the server and its
//! bots in separate processes, on one machine or several, over quinn.
//!
//! ```text
//! distributed server --clients N [options]
//!   --bind ADDR          first endpoint address (default 0.0.0.0:47100)
//!   --endpoints K        UDP endpoints, consecutive ports (default 4)
//!   --seconds S          movement time (default 20)
//!   --threads N          size the server as if the machine had N hardware threads
//!   --hotspot            add the hot spot (default: dispersed)
//!   --join-timeout S     how long to wait for every bot (default 120)
//!   --max-handshakes H   handshakes admitted at once (default 128)
//!   --cert PATH          where to write the certificate (default: temp dir)
//!   --fixed-map          keep the design map (4 × 4 km) at every count, so
//!                        density rises with players
//!   --driver D           proto (quinn-proto on the I/O threads, default) or async
//!   --pace-ms MS         spread each tick's sends over MS milliseconds (proto
//!                        driver; default 10, a third of a tick; 0 sends them
//!                        at once)
//!   --check              exit with status 1 if a budget fails or a bot is missing
//!   --summary PATH       append the Markdown report to PATH
//!
//! distributed bots --servers A,B,.. --cert PATH --first F --count N [options]
//!   --threads T          bot threads (default 4)
//!   --per-endpoint P     connections per local UDP socket (default 64)
//!
//! distributed run --clients N [--bot-processes P] [--bot-threads T] [server options]
//!   starts the server and P bot processes on this machine
//! ```
//!
//! The server prints `LISTENING <addr,...>` and `CERT <path>` once it
//! listens. Start bots with those addresses (with a reachable IP in place of
//! 0.0.0.0) and the certificate file. Bot ids `first..first + count` must
//! together cover `0..clients` exactly once.

use std::any::Any;
use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use dotsix_bench::budget::Measures;
use dotsix_bench::remote::{Control, Welcome};
use dotsix_bench::{Outcome, Scenario, bot_seed, counting, population, report, wait_ticks};
use dotsix_bots::{Bot, BotStats, Snapshot};
use dotsix_net::driver::{Controller, Driver, Drivers, Status};
use dotsix_net::{Channel, Client, ClientOptions, Event, Link, NetStats, Server, ServerOptions};
use dotsix_protocol::ids::ConnectionId;
use dotsix_server::metrics::Histogram;
use dotsix_server::pipeline::{self, Datagram, IoDriver, Uplink};

#[global_allocator]
static ALLOCATOR: counting::Counting = counting::Counting;

type Error = Box<dyn std::error::Error + Send + Sync>;

const USAGE: &str = "usage: distributed server|bots|run [options] (see the source header)";

/// `--key value` options and bare `--flag`s.
struct Args(HashMap<String, Option<String>>);

impl Args {
    const FLAGS: [&'static str; 3] = ["--check", "--hotspot", "--fixed-map"];

    fn parse(args: impl Iterator<Item = String>) -> Result<Self, Error> {
        let mut map = HashMap::new();
        let mut args = args.peekable();
        while let Some(key) = args.next() {
            if !key.starts_with("--") {
                return Err(format!("unexpected argument {key}").into());
            }
            let value = if Self::FLAGS.contains(&key.as_str()) {
                None
            } else {
                Some(args.next().ok_or(format!("{key} needs a value"))?)
            };
            map.insert(key, value);
        }
        Ok(Self(map))
    }

    fn flag(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

    fn text(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.as_deref())
    }

    fn get<T: std::str::FromStr>(&self, key: &str, default: T) -> Result<T, Error> {
        match self.text(key) {
            Some(text) => text
                .parse()
                .map_err(|_| format!("bad value for {key}").into()),
            None => Ok(default),
        }
    }

    fn required<T: std::str::FromStr>(&self, key: &str) -> Result<T, Error> {
        self.text(key)
            .ok_or(format!("{key} is required"))?
            .parse()
            .map_err(|_| format!("bad value for {key}").into())
    }
}

fn pipeline_channel(channel: Channel) -> pipeline::Channel {
    match channel {
        Channel::State => pipeline::Channel::State,
        _ => pipeline::Channel::Lifecycle,
    }
}

fn net_channel(channel: pipeline::Channel) -> Channel {
    match channel {
        pipeline::Channel::State => Channel::State,
        pipeline::Channel::Lifecycle => Channel::Lifecycle,
    }
}

fn print_net(side: &str, stats: &NetStats) {
    println!(
        "  {side} transport: sent {} datagrams + {} frames, received {} + {}; refused datagrams {}; UDP packets {} sent, {} lost ({:.3}%)",
        stats.datagrams_sent,
        stats.frames_sent,
        stats.datagrams_received,
        stats.frames_received,
        stats.datagram_failures,
        stats.sent_packets,
        stats.lost_packets,
        stats.lost_packets as f64 * 100.0 / stats.sent_packets.max(1) as f64
    );
}

/// The quinn-proto driver as a pipeline I/O driver.
struct ProtoIo(Driver);

impl IoDriver for ProtoIo {
    fn send(&mut self, conn: ConnectionId, channel: pipeline::Channel, bytes: &[u8]) {
        self.0.send(conn, net_channel(channel), bytes);
    }

    fn flush(&mut self) {
        self.0.flush();
    }

    fn wait(
        &mut self,
        timeout: Duration,
        receive: &mut dyn FnMut(ConnectionId, pipeline::Channel, &[u8]),
    ) {
        self.0.wait(timeout, &mut |conn, channel, bytes| {
            receive(conn, pipeline_channel(channel), bytes);
        });
    }

    fn waker(&self) -> pipeline::Waker {
        let waker = self.0.waker();
        Arc::new(move || {
            let _ = waker.wake();
        })
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

/// Drives `drivers` on their own threads until `stop` is set, counting any
/// lifecycle or state message as arriving early (before the pipeline runs).
fn drive_in_background(
    drivers: Vec<Driver>,
    stop: &Arc<AtomicBool>,
    early: &Arc<AtomicU64>,
) -> Vec<(Arc<mio::Waker>, thread::JoinHandle<Driver>)> {
    drivers
        .into_iter()
        .map(|mut driver| {
            let waker = driver.waker();
            let stop = Arc::clone(stop);
            let early = Arc::clone(early);
            let handle = thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    driver.wait(Duration::from_millis(5), &mut |_, _, _| {
                        early.fetch_add(1, Ordering::Relaxed);
                    });
                }
                driver
            });
            (waker, handle)
        })
        .collect()
}

fn stop_background(
    running: Vec<(Arc<mio::Waker>, thread::JoinHandle<Driver>)>,
    stop: &AtomicBool,
) -> Vec<Driver> {
    stop.store(true, Ordering::Release);
    running
        .into_iter()
        .map(|(waker, handle)| {
            let _ = waker.wake();
            handle.join().expect("driver thread panicked")
        })
        .collect()
}

/// The server's transport: quinn's async server with bridge threads, or
/// quinn-proto drivers on the pipeline's I/O threads.
enum Net {
    Async {
        server: Server,
    },
    Proto {
        running: Vec<(Arc<mio::Waker>, thread::JoinHandle<Driver>)>,
        stop: Arc<AtomicBool>,
        controller: Controller,
        status: Status,
    },
}

impl Net {
    fn connected(&self) -> usize {
        match self {
            Self::Async { server, .. } => server.connected(),
            Self::Proto { status, .. } => status.connected(),
        }
    }

    fn broadcast(&self, bytes: &[u8]) {
        match self {
            Self::Async { server, .. } => server.sender().broadcast(bytes),
            Self::Proto { controller, .. } => controller.broadcast(bytes),
        }
    }
}

fn server(args: &Args) -> Result<bool, Error> {
    let clients: usize = args.required("--clients")?;
    let seconds: u64 = args.get("--seconds", 20)?;
    let threads: usize = args.get(
        "--threads",
        thread::available_parallelism().map_or(8, usize::from),
    )?;
    let hotspot = args.flag("--hotspot");
    let endpoints: usize = args.get("--endpoints", 4)?;
    let bind: SocketAddr = args.get("--bind", "0.0.0.0:47100".parse()?)?;
    let join_timeout = Duration::from_secs(args.get("--join-timeout", 120)?);
    let proto = match args.text("--driver").unwrap_or("proto") {
        "proto" => true,
        "async" => false,
        other => return Err(format!("unknown --driver {other}: use proto or async").into()),
    };

    let fixed_map = args.flag("--fixed-map");
    let mut scenario = Scenario::fixed_density(clients, hotspot, seconds, threads);
    if fixed_map {
        scenario = scenario.on_design_map();
    }
    scenario.server.alloc_counter = Some(counting::count);
    let wire = scenario.server.replication.wire;
    let welcome = Welcome {
        session: wire.session,
        ghost_capacity: wire.ghost_capacity,
        half_extent: scenario.half_extent,
        tick_us: scenario.server.tick_interval.as_micros() as u32,
        seed: scenario.seed,
    };
    assert_eq!(
        welcome.wire(),
        wire,
        "bots rebuild the server's wire configuration"
    );
    assert!(
        scenario.server.replication.packet_budget_bits <= dotsix_net::STATE_BUDGET * 8,
        "state packets must fit one datagram on every path"
    );

    // Messages reach the pipeline once it starts; bots send nothing before
    // their first lifecycle message, so earlier ones are counted, not queued.
    let uplink: Arc<OnceLock<Uplink>> = Arc::new(OnceLock::new());
    let early = Arc::new(AtomicU64::new(0));
    let (control_tx, control_rx) = mpsc::channel::<(ConnectionId, Vec<u8>)>();
    let sink: dotsix_net::Sink = {
        let uplink = Arc::clone(&uplink);
        let early = Arc::clone(&early);
        Arc::new(move |event| {
            let Event::Message {
                conn,
                channel,
                bytes,
            } = event
            else {
                return;
            };
            if channel == Channel::Control {
                let _ = control_tx.send((conn, bytes));
                return;
            }
            let Some(uplink) = uplink.get() else {
                early.fetch_add(1, Ordering::Relaxed);
                return;
            };
            // Async server only. Blocks only while the I/O thread's queue is
            // full (DR-003 backpressure); the transport worker waits with it.
            uplink.send(Datagram {
                conn,
                channel: pipeline_channel(channel),
                bytes,
            });
        })
    };
    let options = ServerOptions {
        bind,
        endpoints,
        threads: endpoints,
        capacity: clients,
        max_handshakes: args.get("--max-handshakes", 128)?,
        welcome: Control::Welcome(welcome).to_bytes(),
    };
    let (mut net, addresses, certificate, receive_buffer) = if proto {
        let mut bound = Drivers::bind(options, sink)?;
        let pace = Duration::from_secs_f64(args.get::<f64>("--pace-ms", 10.0)? / 1_000.0);
        for driver in &mut bound.drivers {
            driver.set_pacing(Some(pace));
        }
        let status = bound.status();
        let stop = Arc::new(AtomicBool::new(false));
        let running = drive_in_background(bound.drivers, &stop, &early);
        (
            Net::Proto {
                running,
                stop,
                controller: bound.controller,
                status,
            },
            bound.addresses,
            bound.certificate,
            bound.receive_buffer,
        )
    } else {
        let server = Server::listen(options, sink)?;
        let addresses = server.addresses().to_vec();
        let certificate = server.certificate().to_vec();
        let receive_buffer = server.receive_buffer();
        (
            Net::Async { server },
            addresses,
            certificate,
            receive_buffer,
        )
    };
    let cert_path = match args.text("--cert") {
        Some(path) => path.into(),
        None => std::env::temp_dir().join(format!("dotsix-cert-{}.der", std::process::id())),
    };
    std::fs::write(&cert_path, &certificate)?;
    let listed: Vec<String> = addresses.iter().map(ToString::to_string).collect();
    println!("LISTENING {}", listed.join(","));
    println!("CERT {}", cert_path.display());
    std::io::stdout().flush()?;

    let join_start = Instant::now();
    let mut first_connect = None;
    while net.connected() < clients && join_start.elapsed() < join_timeout {
        if first_connect.is_none() && net.connected() > 0 {
            first_connect = Some(Instant::now());
        }
        thread::sleep(Duration::from_millis(20));
    }
    let connected = net.connected();
    let join = first_connect.map_or(Duration::ZERO, |first| first.elapsed());
    eprintln!(
        "server: {connected} of {clients} bots connected; join wave took {:.2} s",
        join.as_secs_f64()
    );

    let mut bridges = Vec::new();
    let transport = match &mut net {
        Net::Async { server, .. } => {
            // Pipeline downlinks drain into the transport on bridge threads.
            let mut downlinks = Vec::new();
            for index in 0..scenario.server.io_threads.max(1) {
                let (tx, rx) = mpsc::channel::<Datagram>();
                downlinks.push(tx);
                let sender = server.sender();
                bridges.push(
                    thread::Builder::new()
                        .name(format!("dotsix-bridge-{index}"))
                        .spawn(move || {
                            let mut refused = 0u64;
                            for datagram in rx {
                                if !sender.send(
                                    datagram.conn,
                                    net_channel(datagram.channel),
                                    datagram.bytes,
                                ) {
                                    refused += 1;
                                }
                            }
                            refused
                        })?,
                );
            }
            pipeline::Transport::Channels(downlinks)
        }
        Net::Proto { running, stop, .. } => {
            let drivers = stop_background(std::mem::take(running), stop);
            pipeline::Transport::Drivers(
                drivers
                    .into_iter()
                    .map(|driver| Box::new(ProtoIo(driver)) as Box<dyn IoDriver>)
                    .collect(),
            )
        }
    };
    let cpu_start = cpu_time::ProcessTime::now();
    let handle = pipeline::start(scenario.server, population(&scenario), transport)?;
    let _ = uplink.set(handle.uplink());
    wait_ticks(&handle, scenario.run_ticks);
    net.broadcast(&Control::Settle.to_bytes());
    handle.set_scripts_active(false);
    wait_ticks(&handle, scenario.settle_ticks);
    let (server_report, io_drivers) = handle.shutdown_with_drivers();
    let process_cpu = cpu_start.elapsed();
    let refused_downlink: u64 = bridges
        .into_iter()
        .map(|bridge| bridge.join().unwrap_or(0))
        .sum();
    if let Net::Proto { running, stop, .. } = &mut net {
        // Keep the connections served while bots answer End.
        stop.store(false, Ordering::Release);
        let drivers = io_drivers
            .into_iter()
            .map(|driver| match driver.into_any().downcast::<ProtoIo>() {
                Ok(proto) => proto.0,
                Err(_) => unreachable!("the pipeline returns the drivers it was given"),
            })
            .collect();
        // Bots keep sending state until they see End; those are not early.
        *running = drive_in_background(drivers, stop, &Arc::new(AtomicU64::new(0)));
    }

    // Every lifecycle message is queued ahead of End on each stream.
    net.broadcast(&Control::End.to_bytes());
    let mut snapshots: Vec<Option<Snapshot>> = vec![None; clients];
    let mut received = 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    while received < connected {
        let Some(wait) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let Ok((conn, bytes)) = control_rx.recv_timeout(wait) else {
            break;
        };
        if let (Some(slot), Some(Control::Snapshot(snapshot))) = (
            snapshots.get_mut(conn.0 as usize),
            Control::from_bytes(&bytes),
        ) && slot.is_none()
        {
            *slot = Some(snapshot);
            received += 1;
        }
    }
    let mut bot_stats = BotStats::default();
    let mut busy_us = 0;
    for snapshot in snapshots.iter().flatten() {
        bot_stats.add(&snapshot.stats);
        busy_us += snapshot.busy_us;
    }
    let outcome = Outcome {
        report: server_report,
        bots: snapshots
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect(),
        bot_stats,
        bot_busy: Duration::from_micros(busy_us),
    };

    let label = format!(
        "{}, {clients} clients, distributed ({})",
        match (hotspot, fixed_map) {
            (true, _) => "hot spot",
            (false, true) => "design map",
            (false, false) => "dispersed",
        },
        if proto {
            "quinn-proto driver"
        } else {
            "async quinn"
        }
    );
    report::print(&label, &scenario, &outcome);
    let (refused, failed) = match &net {
        Net::Async { server, .. } => server.refused(),
        Net::Proto { status, .. } => (status.refused(), 0),
    };
    println!(
        "  join: {connected} of {clients} connected in {:.2} s ({refused} refused ids, {failed} failed handshakes); {received} snapshots; {} messages before start, {refused_downlink} downlink messages refused",
        join.as_secs_f64(),
        early.load(Ordering::Relaxed),
    );
    let elapsed = outcome.report.elapsed.as_secs_f64();
    let mut measures = Measures::new(&label, !hotspot, &scenario, &outcome);
    let ticks = outcome.report.writer.ticks.max(1) as f64;
    let framework_us = measures.cpu_us;
    // Section 10.1 budgets framework CPU across all phases, excluding
    // scripts. With a real transport, phases 1 and 7 include quinn (and the
    // bridges, with the async server), so the check uses the whole process
    // less the script worker.
    let script_us = outcome.report.script.run.sum() as f64;
    measures.cpu_us =
        (process_cpu.as_secs_f64() * 1e6 - script_us).max(0.0) / ticks / clients.max(1) as f64;
    println!(
        "  server process: {:.2} cores over the run; {:.1} µs per player per tick excluding scripts, checked against the budget (pipeline phases alone {framework_us:.1}, so the rest of the transport {:.1})",
        process_cpu.as_secs_f64() / elapsed,
        measures.cpu_us,
        measures.cpu_us - framework_us
    );
    if receive_buffer < dotsix_net::SOCKET_BUFFER {
        println!(
            "  warning: socket receive buffers are {} KiB, not {} KiB; raise net.core.rmem_max on Linux",
            receive_buffer / 1024,
            dotsix_net::SOCKET_BUFFER / 1024
        );
    }
    let budget_failed = report::finish(&[measures], args.text("--summary"));
    let stats = match net {
        Net::Async { server, .. } => server.close(Duration::from_secs(5)),
        Net::Proto {
            running,
            stop,
            status,
            ..
        } => {
            let drivers = stop_background(running, &stop);
            let closers: Vec<_> = drivers
                .into_iter()
                .map(|mut driver| thread::spawn(move || driver.close(Duration::from_secs(5))))
                .collect();
            for closer in closers {
                let _ = closer.join();
            }
            status.stats()
        }
    };
    print_net("server", &stats);
    let _ = std::fs::remove_file(&cert_path);
    Ok(budget_failed || connected < clients || received < clients)
}

struct Slot {
    conn: ConnectionId,
    link: Option<Link>,
    bot: Option<Bot>,
    done: bool,
}

fn bots(args: &Args) -> Result<bool, Error> {
    let servers: Vec<SocketAddr> = args
        .text("--servers")
        .ok_or("--servers is required")?
        .split(',')
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let certificate = std::fs::read(args.text("--cert").ok_or("--cert is required")?)?;
    let first: u32 = args.get("--first", 0)?;
    let count: u32 = args.required("--count")?;
    let threads: usize = args.get::<usize>("--threads", 4)?.max(1);
    let local_ip = if servers.iter().all(|server| server.ip().is_loopback()) {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    };

    let mut queues = Vec::new();
    let mut receivers = Vec::new();
    for _ in 0..threads {
        let (tx, rx) = mpsc::channel::<Event>();
        queues.push(tx);
        receivers.push(rx);
    }
    let route = move |conn: ConnectionId| (conn.0 - first) as usize % threads;
    let sink = Arc::new(move |event: Event| {
        let conn = match &event {
            Event::Message { conn, .. } | Event::Connected(conn) | Event::Closed(conn) => *conn,
        };
        let _ = queues[route(conn)].send(event);
    });
    let mut client = Client::new(ClientOptions {
        servers,
        certificate,
        threads: args.get("--net-threads", threads)?,
        per_endpoint: args.get("--per-endpoint", 64)?,
        max_connecting: args.get("--max-connecting", 128)?,
        bind: local_ip,
        timeout: Duration::from_secs(60),
    })?;
    let conns: Vec<ConnectionId> = (first..first + count).map(ConnectionId).collect();
    let results = client.connect(&conns, sink);
    let mut connect_us = Histogram::new();
    let mut failures: HashMap<String, usize> = HashMap::new();
    let mut slots: Vec<Vec<Slot>> = (0..threads).map(|_| Vec::new()).collect();
    for (&conn, result) in conns.iter().zip(results) {
        let link = match result {
            Ok((link, took)) => {
                connect_us.record(took.as_micros() as u64);
                Some(link)
            }
            Err(error) => {
                *failures.entry(error).or_default() += 1;
                None
            }
        };
        slots[route(conn)].push(Slot {
            conn,
            done: link.is_none(),
            link,
            bot: None,
        });
    }
    eprintln!(
        "bots {first}..{}: {} connected, connect p50/p99 {}/{} ms; failures {failures:?}",
        first + count,
        connect_us.count(),
        connect_us.quantile(0.5) / 1_000,
        connect_us.quantile(0.99) / 1_000
    );

    let started = Instant::now();
    let cpu_start = cpu_time::ProcessTime::now();
    let handles: Vec<_> = slots
        .into_iter()
        .zip(receivers)
        .enumerate()
        .map(|(index, (slots, events))| {
            thread::Builder::new()
                .name(format!("bots-{index}"))
                .spawn(move || run_bots(slots, &events))
        })
        .collect::<Result<_, _>>()?;
    let mut stats = BotStats::default();
    let mut busy = Duration::ZERO;
    let mut snapshots = 0;
    for handle in handles {
        let (thread_stats, thread_busy, sent) = handle.join().expect("bot thread panicked");
        stats.add(&thread_stats);
        busy += thread_busy;
        snapshots += sent;
    }
    let process_cpu = cpu_start.elapsed();
    let receive_buffer = client.receive_buffer();
    let net = client.close(Duration::from_secs(30));
    if receive_buffer < dotsix_net::SOCKET_BUFFER {
        println!(
            "  warning: bot socket receive buffers are {} KiB, not {} KiB; raise net.core.rmem_max on Linux",
            receive_buffer / 1024,
            dotsix_net::SOCKET_BUFFER / 1024
        );
    }
    let wall = started.elapsed().as_secs_f64();
    println!(
        "BOTS {first}..{}: {} connected, {snapshots} snapshots sent; {:.2} cores for the process ({:.2} in bot threads) over {wall:.1} s; decode errors {}, protocol errors {}",
        first + count,
        connect_us.count(),
        process_cpu.as_secs_f64() / wall,
        busy.as_secs_f64() / wall,
        stats.decode_errors,
        stats.protocol_errors
    );
    print_net("bots", &net);
    Ok(snapshots < count as usize)
}

/// Each bot thread's tick is split into this many phases. Each bot keeps
/// one phase, so it still sends once per tick at a steady interval, but the
/// thread's bots do not all send at the same instant. Real clients' send
/// times are spread across the tick; a burst of every bot at once overflows
/// shallow queues on the bot machine's path (a tunnel, a home router).
const BOT_PHASES: usize = 8;

/// Runs one thread's bots until each has answered End or lost its connection.
fn run_bots(mut slots: Vec<Slot>, events: &mpsc::Receiver<Event>) -> (BotStats, Duration, usize) {
    let index_of: HashMap<ConnectionId, usize> = slots
        .iter()
        .enumerate()
        .map(|(index, slot)| (slot.conn, index))
        .collect();
    let mut interval = Duration::from_micros(33_333);
    let mut deadline = Instant::now();
    let mut phase = 0;
    let mut busy = Duration::ZERO;
    let mut snapshots = 0;
    let mut stats = BotStats::default();
    let thread_bots = slots.len().max(1) as u64;
    let hard_stop = Instant::now() + Duration::from_secs(3_600);
    while slots.iter().any(|slot| !slot.done) && Instant::now() < hard_stop {
        let work_start = Instant::now();
        while let Ok(event) = events.try_recv() {
            let (conn, channel, bytes) = match event {
                Event::Message {
                    conn,
                    channel,
                    bytes,
                } => (conn, channel, bytes),
                Event::Closed(conn) => {
                    if let Some(&index) = index_of.get(&conn) {
                        slots[index].done = true;
                    }
                    continue;
                }
                Event::Connected(_) => continue,
            };
            let Some(&index) = index_of.get(&conn) else {
                continue;
            };
            let slot = &mut slots[index];
            let (Some(link), false) = (&slot.link, slot.done) else {
                continue;
            };
            match (channel, &mut slot.bot) {
                (Channel::Control, bot) => match Control::from_bytes(&bytes) {
                    Some(Control::Welcome(welcome)) => {
                        interval = Duration::from_micros(u64::from(welcome.tick_us));
                        *bot = Some(Bot::new(
                            welcome.wire(),
                            welcome.half_extent,
                            bot_seed(welcome.seed, u64::from(conn.0)),
                        ));
                    }
                    Some(Control::Settle) => {
                        if let Some(bot) = bot {
                            bot.set_moving(false);
                        }
                    }
                    Some(Control::End) => {
                        if let Some(bot) = bot {
                            let share =
                                (busy + work_start.elapsed()).as_micros() as u64 / thread_bots;
                            let snapshot = Snapshot::of(bot, share);
                            stats.add(&snapshot.stats);
                            if link.send(Channel::Control, Control::Snapshot(snapshot).to_bytes()) {
                                snapshots += 1;
                            }
                        }
                        slot.done = true;
                    }
                    _ => {}
                },
                (Channel::Lifecycle, Some(bot)) => {
                    if let Some(reply) = bot.on_lifecycle(&bytes) {
                        link.send(Channel::Lifecycle, reply);
                    }
                }
                (Channel::State, Some(bot)) => bot.on_state(&bytes),
                _ => {}
            }
        }
        let dt = interval.as_secs_f32();
        for slot in slots.iter_mut().skip(phase).step_by(BOT_PHASES) {
            if let (Some(bot), Some(link), false) = (&mut slot.bot, &slot.link, slot.done)
                && let Some(bytes) = bot.tick(dt)
            {
                link.send(Channel::State, bytes);
            }
        }
        phase = (phase + 1) % BOT_PHASES;
        deadline += interval / BOT_PHASES as u32;
        let now = Instant::now();
        busy += now - work_start;
        if deadline > now {
            thread::sleep(deadline - now);
        } else {
            deadline = now;
        }
    }
    (stats, busy, snapshots)
}

/// Runs the server and `--bot-processes` bot processes on this machine.
fn run_local(args: &Args, raw: &[String]) -> Result<bool, Error> {
    let clients: u32 = args.required("--clients")?;
    let processes: u32 = args
        .get::<u32>("--bot-processes", 2)?
        .clamp(1, clients.max(1));
    let bot_threads: usize = args.get("--bot-threads", 2)?;
    let exe = std::env::current_exe()?;

    // Forward the server's options; listen on loopback, any free ports.
    let mut server_args = vec!["server".to_owned()];
    let mut skip = false;
    for arg in raw {
        if skip {
            skip = false;
            continue;
        }
        if ["--bot-processes", "--bot-threads", "--bind"].contains(&arg.as_str()) {
            skip = true;
            continue;
        }
        server_args.push(arg.clone());
    }
    server_args.extend(["--bind".to_owned(), "127.0.0.1:0".to_owned()]);
    let mut server = Command::new(&exe)
        .args(&server_args)
        .stdout(Stdio::piped())
        .spawn()?;
    let mut lines = BufReader::new(server.stdout.take().ok_or("no server stdout")?).lines();
    let (mut listening, mut cert) = (None, None);
    while listening.is_none() || cert.is_none() {
        let line = lines.next().ok_or("server exited before listening")??;
        if let Some(rest) = line.strip_prefix("LISTENING ") {
            listening = Some(rest.to_owned());
        } else if let Some(rest) = line.strip_prefix("CERT ") {
            cert = Some(rest.to_owned());
        } else {
            println!("{line}");
        }
    }
    let (listening, cert) = (listening.unwrap_or_default(), cert.unwrap_or_default());
    let mut children = Vec::new();
    let per = clients.div_ceil(processes);
    let mut first = 0;
    while first < clients {
        let count = per.min(clients - first);
        children.push(
            Command::new(&exe)
                .args(["bots", "--servers", &listening, "--cert", &cert])
                .args(["--first", &first.to_string(), "--count", &count.to_string()])
                .args(["--threads", &bot_threads.to_string()])
                .spawn()?,
        );
        first += count;
    }
    for line in lines {
        println!("{}", line?);
    }
    let server_ok = server.wait()?.success();
    let mut bots_ok = true;
    for mut child in children {
        bots_ok &= child.wait()?.success();
    }
    Ok(!(server_ok && bots_ok))
}

fn main() {
    if !dotsix_bench::opt_out_of_power_throttling() {
        eprintln!("warning: could not opt out of Windows power throttling");
    }
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let Some((command, rest)) = raw.split_first() else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };
    let args = match Args::parse(rest.iter().cloned()) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            std::process::exit(2);
        }
    };
    let result = match command.as_str() {
        "server" => server(&args),
        "bots" => bots(&args),
        "run" => run_local(&args, rest),
        _ => Err(USAGE.into()),
    };
    match result {
        Ok(false) => {}
        Ok(true) => {
            // Bots that could not finish always fail; budgets only with --check.
            let enforce = command == "bots" || args.flag("--check");
            if enforce {
                std::process::exit(1);
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(2);
        }
    }
}
