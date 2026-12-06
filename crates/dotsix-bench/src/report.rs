//! Printing a run's measurements and checking them against the budgets.

use std::io::Write as _;

use dotsix_server::metrics::Histogram;

use crate::budget::{self, Budgets, Measures, cache_cpu_us};
use crate::{Outcome, Scenario, verify};

fn row(name: &str, histogram: &Histogram) {
    println!(
        "  {name:<28} {:>8} {:>8} {:>8} {:>8} {:>8}",
        histogram.count(),
        histogram.quantile(0.5),
        histogram.quantile(0.95),
        histogram.quantile(0.99),
        histogram.max()
    );
}

/// Prints a run's per-phase timings, CPU, bandwidth, allocations, memory,
/// and consistency.
pub fn print(title: &str, scenario: &Scenario, outcome: &Outcome) {
    let report = &outcome.report;
    let writer = &report.writer;
    let stage = &report.stage;
    let tick_us = scenario.server.tick_interval.as_micros() as f64;
    let ticks = writer.ticks.max(1) as f64;
    let clients = scenario.clients as f64;

    let mut ingest = Histogram::new();
    let mut send = Histogram::new();
    let mut io_allocations = 0;
    let mut transport_allocations = 0;
    let mut dropped = 0;
    for io in &report.io {
        ingest.merge(&io.ingest);
        send.merge(&io.send);
        io_allocations += io.allocations;
        transport_allocations += io.transport_allocations;
        dropped += io.dropped_proposals + io.dropped_inbound;
    }
    let bound: usize = report.clients.iter().map(|c| c.bindings.len()).sum();
    let mut client_stats = dotsix_server::replication::ClientStats::default();
    for client in &report.clients {
        client_stats.add(&client.stats);
    }

    println!("\n== {title} ==");
    println!(
        "  {} clients, {} NPCs (+{} in the hot spot), {} ticks at {:.0} Hz, {} I/O + {} compute threads",
        scenario.clients,
        scenario.npcs,
        scenario.hotspot_npcs,
        writer.ticks,
        1e6 / tick_us,
        scenario.server.io_threads,
        scenario.server.compute_threads
    );
    println!(
        "  {:<28} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "phase (µs)", "samples", "p50", "p95", "p99", "max"
    );
    row("2 apply", &writer.apply);
    row("3 seal", &writer.seal);
    row("2+3 serial", &writer.serial);
    row("4 scripts", &report.script.run);
    row("5 relevance (wall)", &stage.relevance);
    row("6a encode cache (wall)", &stage.cache);
    row("6b encode (wall)", &stage.encode);
    row("dispatch and routing", &stage.dispatch);
    row("1 ingest (per I/O thread)", &ingest);
    row("7 send (per I/O thread)", &send);

    // The cache pass runs on the whole pool; its wall time understates its CPU
    // by at most the pool width, so count it at full width.
    let cache_cpu_us = cache_cpu_us(&stage.cache, scenario.server.compute_threads);
    let framework_us = writer.serial.sum() as f64
        + stage.dispatch.sum() as f64
        + cache_cpu_us
        + (client_stats.relevance_ns + client_stats.encode_ns) as f64 / 1_000.0
        + ingest.sum() as f64
        + send.sum() as f64;
    let per_player = |us: f64| us / ticks / clients;
    let elapsed = report.elapsed.as_secs_f64();
    println!(
        "  serial share of tick: p99 {:.1}%, max {:.1}% (budget 25%)",
        writer.serial.quantile(0.99) as f64 / tick_us * 100.0,
        writer.serial.max() as f64 / tick_us * 100.0
    );
    println!(
        "  framework CPU: {:.1} µs per player per tick (budget 50), {:.2} cores",
        framework_us / ticks / clients,
        framework_us / 1e6 / elapsed
    );
    println!(
        "    per player per tick (µs): relevance {:.2}, encode {:.2}, cache {:.2}, serial {:.2}, dispatch {:.2}, I/O {:.2}",
        per_player(client_stats.relevance_ns as f64 / 1_000.0),
        per_player(client_stats.encode_ns as f64 / 1_000.0),
        per_player(cache_cpu_us),
        per_player(writer.serial.sum() as f64),
        per_player(stage.dispatch.sum() as f64),
        per_player((ingest.sum() + send.sum()) as f64)
    );
    println!(
        "  downstream: {:.1} kbps per player; {:.1} entries per client per tick; {:.0} bound per client at the end; {:.0} encodings cached per tick",
        client_stats.bytes as f64 * 8.0 / elapsed / clients / 1_000.0,
        client_stats.entries as f64 / ticks / clients,
        bound as f64 / clients,
        stage.cache_updates as f64 / stage.views.max(1) as f64
    );
    println!(
        "  bots: {:.2} cores busy",
        outcome.bot_busy.as_secs_f64() / elapsed
    );
    println!(
        "  overruns {}, views skipped {} of {}, coordinator lag p99 {} ticks, extra view buffers {}, full copies {}",
        writer.overruns,
        stage.skipped,
        stage.views + stage.skipped,
        stage.lag.quantile(0.99),
        writer.views.extra_buffers,
        writer.views.full_copies
    );
    let measured = writer.measured_ticks.max(1) as f64;
    println!(
        "  allocations per tick over the last {} ticks: writer {:.2} (seal {:.2}), phases 5-6 {:.2} (relevance {:.2}, encode {:.2}), scripts {:.2}, I/O {:.2}; transport hand-off {:.0}",
        writer.measured_ticks,
        writer.allocations as f64 / measured,
        writer.seal_allocations as f64 / measured,
        stage.allocations as f64 / measured,
        stage.relevance_allocations as f64 / measured,
        stage.encode_allocations as f64 / measured,
        report.script.allocations as f64 / measured,
        io_allocations as f64 / measured,
        transport_allocations as f64 / measured
    );
    let memory = &report.memory;
    let kib = |bytes: usize| bytes as f64 / 1024.0;
    println!(
        "  memory: {:.0} KiB per player; clients {:.1} MiB (largest {:.0} KiB), world {:.1} MiB, views {:.1} MiB, cache {:.1} MiB, spare buffers {:.1} MiB",
        kib(memory.total()) / clients,
        kib(memory.clients) / 1024.0,
        kib(memory.largest_client),
        kib(memory.world) / 1024.0,
        kib(memory.views) / 1024.0,
        kib(memory.encode_cache) / 1024.0,
        kib(memory.spare_buffers) / 1024.0
    );
    let check = verify(outcome);
    println!(
        "  consistency: {} ({} bindings compared; {:?}); bot errors {}; dropped queue items {}",
        if check.consistent() { "ok" } else { "MISMATCH" },
        check.bindings,
        check,
        outcome.bot_stats.decode_errors + outcome.bot_stats.protocol_errors,
        dropped
    );
    let bots = &outcome.bot_stats;
    let share = |count: u64| 100.0 * count as f64 / bots.sampled.max(1) as f64;
    println!(
        "  interpolation of remote players (client-core, as bots would draw them): {} samples; {:.2}% extrapolated past the newest state, {:.3}% stale",
        bots.sampled,
        share(bots.extrapolated),
        share(bots.stale)
    );
}

/// Evaluates `measures` against the section 10.1 budgets, prints the
/// Markdown table, appends it to `summary` if given, emits GitHub Actions
/// annotations, and returns whether any budget failed.
pub fn finish(measures: &[Measures], summary: Option<&str>) -> bool {
    let checks = budget::evaluate(&Budgets::default(), measures);
    let markdown = budget::markdown(measures, &checks);
    println!(
        "
{markdown}"
    );
    if let Some(path) = summary {
        let written = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut file| file.write_all(markdown.as_bytes()));
        if let Err(error) = written {
            eprintln!("cannot write summary to {path}: {error}");
        }
    }
    if std::env::var_os("GITHUB_ACTIONS").is_some() {
        // Workflow commands: failures and flags show up as job annotations.
        for check in checks.iter().filter(|c| c.status != budget::Status::Pass) {
            let level = if check.status == budget::Status::Fail {
                "error"
            } else {
                "warning"
            };
            println!(
                "::{level} title=Scale budget::{}: {} {} (limit {})",
                check.run, check.name, check.measured, check.limit
            );
        }
    }
    budget::failed(&checks)
}
