//! Transport benchmark (plan section 9.1): quinn vs GameNetworkingSockets on
//! the pipeline skeleton's traffic pattern.
//!
//! `run` starts the server, an optional lossy relay, and the clients as
//! separate processes, so the server's CPU time and memory belong to it
//! alone, then prints derived figures.
//!
//! ```text
//! transport-bench run --backend quinn|gns --clients N [--seconds S]
//!     [--loss P] [--delay-ms D] [--jitter-ms J] [--endpoints K]
//!     [--server-threads T] [--client-threads T] [--out FILE]
//! ```
//!
//! The `gns` backend needs the `gns` feature and the native library from
//! `tools/gns` (see its README).

mod quinn_backend;
mod relay;
mod workload;

#[cfg(feature = "gns")]
mod gns_backend;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write as _};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use serde::Serialize;

use crate::relay::Impairment;
use crate::workload::{ClientReport, ServerReport, Workload};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Parsed `--key value` arguments.
struct Args(HashMap<String, String>);

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, BoxError> {
        let mut map = HashMap::new();
        let mut args = args.peekable();
        while let Some(key) = args.next() {
            let key = key
                .strip_prefix("--")
                .ok_or_else(|| format!("expected --option, got {key}"))?
                .to_owned();
            let value = args
                .next()
                .ok_or_else(|| format!("--{key} needs a value"))?;
            map.insert(key, value);
        }
        Ok(Self(map))
    }

    fn get<T: std::str::FromStr>(&self, key: &str, default: T) -> Result<T, BoxError> {
        match self.0.get(key) {
            Some(value) => value
                .parse()
                .map_err(|_| format!("bad value for --{key}: {value}").into()),
            None => Ok(default),
        }
    }

    fn text(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
}

fn workload(args: &Args) -> Result<Workload, BoxError> {
    Ok(Workload::new(
        args.get("clients", 256)?,
        args.get("seconds", 10.0)?,
    ))
}

fn addresses(list: &str) -> Result<Vec<SocketAddr>, BoxError> {
    list.split(',')
        .map(|address| Ok(address.trim().parse()?))
        .collect()
}

fn main() -> Result<(), BoxError> {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    let options = Args::parse(args)?;
    let backend = options.text("backend").unwrap_or("quinn").to_owned();
    match command.as_str() {
        "server" => {
            let workload = workload(&options)?;
            let bind: SocketAddr = options.get("bind", "127.0.0.1:0".parse()?)?;
            let threads = options.get("threads", 4)?;
            match backend.as_str() {
                "quinn" => {
                    quinn_backend::server(workload, bind, options.get("endpoints", 1)?, threads)
                }
                #[cfg(feature = "gns")]
                "gns" => gns_backend::server(workload, bind),
                other => Err(format!("unknown or disabled backend {other}").into()),
            }
        }
        "clients" => {
            let workload = workload(&options)?;
            let servers = addresses(options.text("servers").ok_or("--servers is required")?)?;
            let threads = options.get("threads", 4)?;
            match backend.as_str() {
                "quinn" => quinn_backend::clients(
                    workload,
                    &servers,
                    &PathBuf::from(options.text("cert").ok_or("--cert is required")?),
                    threads,
                    options.get("per-endpoint", 64)?,
                ),
                #[cfg(feature = "gns")]
                "gns" => gns_backend::clients(workload, &servers),
                other => Err(format!("unknown or disabled backend {other}").into()),
            }
        }
        "relay" => Ok(relay::run(
            options
                .text("target")
                .ok_or("--target is required")?
                .parse()?,
            impairment(&options)?,
            options.get("threads", 2)?,
        )?),
        "run" => orchestrate(&backend, &options),
        _ => Err("usage: transport-bench run|server|clients|relay [--option value]...".into()),
    }
}

fn impairment(options: &Args) -> Result<Impairment, BoxError> {
    Ok(Impairment {
        loss: options.get("loss", 0.0)?,
        delay: Duration::from_secs_f64(options.get::<f64>("delay-ms", 0.0)? / 1_000.0),
        jitter: Duration::from_secs_f64(options.get::<f64>("jitter-ms", 0.0)? / 1_000.0),
    })
}

/// A child process whose tagged stdout lines arrive on a channel.
struct Process {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Process {
    fn start(arguments: &[String]) -> Result<Self, BoxError> {
        let mut child = Command::new(std::env::current_exe()?)
            .args(arguments)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let stdout = child.stdout.take().ok_or("no stdout")?;
        let (sender, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self { child, lines })
    }

    /// Waits for a line starting with `tag` and returns the rest.
    fn expect(&self, tag: &str, timeout: Duration) -> Result<String, BoxError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .map_err(|_| format!("no {tag} line from child"))?;
            if let Some(rest) = line.strip_prefix(tag) {
                return Ok(rest.trim().to_owned());
            }
            println!("  child: {line}");
        }
    }
}

/// Everything one run produced, as written to `--out`.
#[derive(Serialize)]
struct RunRecord<'a> {
    label: String,
    clients: usize,
    loss: f64,
    delay_ms: f64,
    jitter_ms: f64,
    server: &'a ServerReport,
    client: &'a ClientReport,
}

fn orchestrate(backend: &str, options: &Args) -> Result<(), BoxError> {
    let workload = workload(options)?;
    let impairment = impairment(options)?;
    let impaired = impairment.loss > 0.0 || !impairment.delay.is_zero();
    let common = |role: &str| {
        vec![
            role.to_owned(),
            "--backend".to_owned(),
            backend.to_owned(),
            "--clients".to_owned(),
            workload.clients.to_string(),
            "--seconds".to_owned(),
            workload.seconds.to_string(),
        ]
    };

    let mut server_args = common("server");
    server_args.extend([
        "--endpoints".to_owned(),
        options.get("endpoints", 1usize)?.to_string(),
        "--threads".to_owned(),
        options.get("server-threads", 4usize)?.to_string(),
    ]);
    let mut server = Process::start(&server_args)?;
    let listening = server.expect("LISTENING", Duration::from_secs(30))?;
    let cert = if backend == "quinn" {
        Some(server.expect("CERT", Duration::from_secs(5))?)
    } else {
        None
    };

    let mut relay = None;
    let mut targets = listening.clone();
    if impaired {
        let first = listening.split(',').next().unwrap_or_default().to_owned();
        let process = Process::start(&[
            "relay".to_owned(),
            "--target".to_owned(),
            first,
            "--loss".to_owned(),
            impairment.loss.to_string(),
            "--delay-ms".to_owned(),
            (impairment.delay.as_secs_f64() * 1_000.0).to_string(),
            "--jitter-ms".to_owned(),
            (impairment.jitter.as_secs_f64() * 1_000.0).to_string(),
        ])?;
        targets = process.expect("RELAY", Duration::from_secs(10))?;
        relay = Some(process);
    }

    let mut client_args = common("clients");
    client_args.extend([
        "--servers".to_owned(),
        targets,
        "--threads".to_owned(),
        options.get("client-threads", 4usize)?.to_string(),
        "--per-endpoint".to_owned(),
        options.get("per-endpoint", 64usize)?.to_string(),
    ]);
    if let Some(cert) = cert {
        client_args.extend(["--cert".to_owned(), cert]);
    }
    let mut clients = Process::start(&client_args)?;

    let limit = Duration::from_secs_f64(
        workload.join_timeout_seconds + workload.warmup_seconds + workload.seconds + 60.0,
    );
    let server_report: ServerReport = serde_json::from_str(&server.expect("SERVER", limit)?)?;
    let client_report: ClientReport =
        serde_json::from_str(&clients.expect("CLIENTS", Duration::from_secs(180))?)?;
    let _ = server.child.wait();
    let _ = clients.child.wait();
    if let Some(mut relay) = relay {
        let _ = relay.child.kill();
        let _ = relay.child.wait();
    }

    let label = if impaired {
        format!(
            "{backend}, {} clients, {:.0}% loss, {:.0}±{:.0} ms",
            workload.clients,
            impairment.loss * 100.0,
            impairment.delay.as_secs_f64() * 1_000.0,
            impairment.jitter.as_secs_f64() * 1_000.0
        )
    } else {
        format!("{backend}, {} clients", workload.clients)
    };
    print_summary(&label, &workload, &server_report, &client_report);
    if let Some(path) = options.text("out") {
        let record = RunRecord {
            label,
            clients: workload.clients,
            loss: impairment.loss,
            delay_ms: impairment.delay.as_secs_f64() * 1_000.0,
            jitter_ms: impairment.jitter.as_secs_f64() * 1_000.0,
            server: &server_report,
            client: &client_report,
        };
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        writeln!(file, "{}", serde_json::to_string(&record)?)?;
    }
    Ok(())
}

fn ratio(numerator: u64, denominator: u64) -> f64 {
    numerator as f64 / denominator.max(1) as f64
}

fn print_summary(label: &str, workload: &Workload, server: &ServerReport, client: &ClientReport) {
    let window = &server.window;
    let messages = window.messages();
    let per_second = messages as f64 / server.window_seconds.max(f64::EPSILON);
    let connected = server.connected.max(1) as f64;
    println!("\n== {label} ==");
    println!(
        "  connections: {} of {} (client failures {}, ended {}); join {:.2} s, {:.2} CPU-s; connect p50/p99 {}/{} ms",
        server.connected,
        workload.clients,
        client.failed,
        client.ended,
        server.join_seconds,
        server.join_cpu_seconds,
        client.connect_us.p50 / 1_000,
        client.connect_us.p99 / 1_000
    );
    println!(
        "  server: {:.0} messages/s, {:.2} cores, {:.2} µs CPU per message, {:.0} messages/s per core ({})",
        per_second,
        server.cpu_seconds / server.window_seconds.max(f64::EPSILON),
        server.cpu_seconds * 1e6 / messages.max(1) as f64,
        messages as f64 / server.cpu_seconds.max(f64::EPSILON),
        server.threads
    );
    println!(
        "  load generator: {:.1} CPU-s over the run",
        client.cpu_seconds
    );
    println!(
        "  memory: {:.1} KiB per connection ({:.0} MiB idle, {:.0} MiB connected)",
        (server.rss_connected.saturating_sub(server.rss_idle)) as f64 / connected / 1024.0,
        server.rss_idle as f64 / 1_048_576.0,
        server.rss_connected as f64 / 1_048_576.0
    );
    println!(
        "  delivery: down {:.4}, up {:.4}, reliable down {}/{} (disorder {}), echoes {}/{}; send errors server {} clients {}",
        ratio(client.total.datagrams_received, server.total.datagrams_sent),
        ratio(server.total.datagrams_received, client.total.datagrams_sent),
        client.total.reliable_received,
        server.total.reliable_sent,
        client.reliable_disorder,
        server.total.reliable_received,
        client.total.reliable_sent,
        server.total.send_errors,
        client.total.send_errors
    );
    println!(
        "  latency µs p50/p99/max: state down {}/{}/{}, state up {}/{}/{}, reliable down {}/{}/{}, reliable RTT {}/{}/{}",
        client.down_latency_us.p50,
        client.down_latency_us.p99,
        client.down_latency_us.max,
        server.up_latency_us.p50,
        server.up_latency_us.p99,
        server.up_latency_us.max,
        client.reliable_latency_us.p50,
        client.reliable_latency_us.p99,
        client.reliable_latency_us.max,
        server.reliable_rtt_us.p50,
        server.reliable_rtt_us.p99,
        server.reliable_rtt_us.max
    );
}
