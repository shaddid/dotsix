//! Budgets as tests (section 19.2): measured runs are compared with the
//! section 10.1 budgets, and a regression beyond budget fails the build.

use std::fmt::Write as _;

use dotsix_server::metrics::Histogram;
use dotsix_server::replication::ClientStats;

use crate::{Outcome, Scenario, verify};

/// Limits a run must stay within. Defaults are the section 10.1 budgets.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Budgets {
    /// Apply plus Seal p99, as a share of the tick.
    pub serial_share: f64,
    /// Framework CPU, µs per player per tick.
    pub cpu_us: f64,
    /// Framework memory, bytes per connected player.
    pub memory_bytes: f64,
    /// Downstream per player, kbps (typical play).
    pub downstream_kbps: f64,
    /// Upstream per player, kbps.
    pub upstream_kbps: f64,
    /// Steady-state heap allocations per player per tick (DR-003 evidence
    /// item 5). Not zero, because a short run still sees buffers grow; one
    /// allocation per message would exceed it many times over.
    pub allocations: f64,
    /// Overrun ticks, as a share of ticks ("no sustained backlog").
    pub overrun_share: f64,
    /// Views the coordinator skipped, as a share of views.
    pub skipped_share: f64,
    /// Per-player CPU at the largest player count over that at the smallest,
    /// at fixed density, above which growth is flagged as faster than linear.
    pub growth_ratio: f64,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            serial_share: 0.25,
            cpu_us: 50.0,
            memory_bytes: 1024.0 * 1024.0,
            downstream_kbps: 128.0,
            upstream_kbps: 64.0,
            allocations: 0.05,
            overrun_share: 0.01,
            skipped_share: 0.01,
            growth_ratio: 1.5,
        }
    }
}

/// What one run measured, reduced to the figures budgets apply to.
#[derive(Debug, Clone, PartialEq)]
pub struct Measures {
    /// Run name.
    pub label: String,
    /// Connected players.
    pub clients: usize,
    /// Whether the run is a fixed-density dispersed run (used for growth).
    pub dispersed: bool,
    /// Apply plus Seal p99 as a share of the tick.
    pub serial_share: f64,
    /// Framework CPU, µs per player per tick.
    pub cpu_us: f64,
    /// Heap bytes per player at shutdown.
    pub memory_bytes: f64,
    /// Downstream kbps per player.
    pub downstream_kbps: f64,
    /// Upstream kbps per player.
    pub upstream_kbps: f64,
    /// Steady-state allocations per player per tick.
    pub allocations: f64,
    /// Overrun ticks as a share of ticks.
    pub overrun_share: f64,
    /// Skipped views as a share of views.
    pub skipped_share: f64,
    /// Bots hold exactly the server's state at the end.
    pub consistent: bool,
    /// Bot decode and protocol errors, plus items dropped from queues.
    pub errors: u64,
    /// Cores the bots kept busy.
    pub bot_cores: f64,
}

impl Measures {
    /// Reduces a run's outcome.
    pub fn new(label: &str, dispersed: bool, scenario: &Scenario, outcome: &Outcome) -> Self {
        let report = &outcome.report;
        let writer = &report.writer;
        let stage = &report.stage;
        let tick_us = scenario.server.tick_interval.as_micros() as f64;
        let ticks = writer.ticks.max(1) as f64;
        let clients = scenario.clients.max(1) as f64;
        let elapsed = report.elapsed.as_secs_f64().max(f64::EPSILON);

        let mut io_us = 0;
        let mut io_allocations = 0;
        let mut received_bytes = 0;
        let mut dropped = 0;
        for io in &report.io {
            io_us += io.ingest.sum() + io.send.sum();
            io_allocations += io.allocations;
            received_bytes += io.received_bytes;
            dropped += io.dropped_proposals + io.dropped_inbound;
        }
        let mut stats = ClientStats::default();
        for client in &report.clients {
            stats.add(&client.stats);
        }
        let framework_us = writer.serial.sum() as f64
            + stage.dispatch.sum() as f64
            + cache_cpu_us(&stage.cache, scenario.server.compute_threads)
            + (stats.relevance_ns + stats.encode_ns) as f64 / 1_000.0
            + io_us as f64;
        let allocations =
            writer.allocations + stage.allocations + report.script.allocations + io_allocations;
        Self {
            label: label.to_owned(),
            clients: scenario.clients,
            dispersed,
            serial_share: writer.serial.quantile(0.99) as f64 / tick_us,
            cpu_us: framework_us / ticks / clients,
            memory_bytes: report.memory.total() as f64 / clients,
            downstream_kbps: stats.bytes as f64 * 8.0 / elapsed / clients / 1_000.0,
            upstream_kbps: received_bytes as f64 * 8.0 / elapsed / clients / 1_000.0,
            allocations: allocations as f64 / writer.measured_ticks.max(1) as f64 / clients,
            overrun_share: writer.overruns as f64 / ticks,
            skipped_share: stage.skipped as f64 / (stage.views + stage.skipped).max(1) as f64,
            consistent: verify(outcome).consistent(),
            errors: outcome.bot_stats.decode_errors + outcome.bot_stats.protocol_errors + dropped,
            bot_cores: outcome.bot_busy.as_secs_f64() / elapsed,
        }
    }
}

/// CPU of the encode-cache pass. It runs on the whole pool, so its wall time
/// is counted at full pool width: an upper bound.
pub fn cache_cpu_us(cache: &Histogram, compute_threads: usize) -> f64 {
    cache.sum() as f64 * compute_threads as f64
}

/// Outcome of one check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Within budget.
    Pass,
    /// Over budget: fails the build.
    Fail,
    /// Worth a look but not a failure, such as faster-than-linear growth.
    Flag,
}

/// One budget compared with one run.
#[derive(Debug, Clone, PartialEq)]
pub struct Check {
    /// The run, or "sweep" for checks across runs.
    pub run: String,
    /// What was checked.
    pub name: &'static str,
    /// The measured value, formatted.
    pub measured: String,
    /// The limit, formatted.
    pub limit: String,
    /// The result.
    pub status: Status,
}

fn check(run: &str, name: &'static str, measured: String, limit: String, ok: bool) -> Check {
    Check {
        run: run.to_owned(),
        name,
        measured,
        limit,
        status: if ok { Status::Pass } else { Status::Fail },
    }
}

/// Compares every run with the budgets, then checks growth across the
/// dispersed runs.
pub fn evaluate(budgets: &Budgets, runs: &[Measures]) -> Vec<Check> {
    let mut checks = Vec::new();
    for run in runs {
        let label = run.label.as_str();
        checks.extend([
            check(
                label,
                "serial share p99",
                format!("{:.1}%", run.serial_share * 100.0),
                format!("{:.0}%", budgets.serial_share * 100.0),
                run.serial_share <= budgets.serial_share,
            ),
            check(
                label,
                "CPU per player per tick",
                format!("{:.1} µs", run.cpu_us),
                format!("{:.0} µs", budgets.cpu_us),
                run.cpu_us <= budgets.cpu_us,
            ),
            check(
                label,
                "memory per player",
                format!("{:.0} KiB", run.memory_bytes / 1024.0),
                format!("{:.0} KiB", budgets.memory_bytes / 1024.0),
                run.memory_bytes <= budgets.memory_bytes,
            ),
            check(
                label,
                "downstream per player",
                format!("{:.1} kbps", run.downstream_kbps),
                format!("{:.0} kbps", budgets.downstream_kbps),
                run.downstream_kbps <= budgets.downstream_kbps,
            ),
            check(
                label,
                "upstream per player",
                format!("{:.1} kbps", run.upstream_kbps),
                format!("{:.0} kbps", budgets.upstream_kbps),
                run.upstream_kbps <= budgets.upstream_kbps,
            ),
            check(
                label,
                "allocations per player per tick",
                format!("{:.4}", run.allocations),
                format!("{}", budgets.allocations),
                run.allocations <= budgets.allocations,
            ),
            check(
                label,
                "overrun ticks",
                format!("{:.2}%", run.overrun_share * 100.0),
                format!("{:.0}%", budgets.overrun_share * 100.0),
                run.overrun_share <= budgets.overrun_share,
            ),
            check(
                label,
                "skipped views",
                format!("{:.2}%", run.skipped_share * 100.0),
                format!("{:.0}%", budgets.skipped_share * 100.0),
                run.skipped_share <= budgets.skipped_share,
            ),
            check(
                label,
                "consistency and errors",
                if run.consistent {
                    format!("consistent, {} errors", run.errors)
                } else {
                    format!("MISMATCH, {} errors", run.errors)
                },
                "consistent, 0 errors".to_owned(),
                run.consistent && run.errors == 0,
            ),
        ]);
    }

    let mut dispersed: Vec<&Measures> = runs.iter().filter(|run| run.dispersed).collect();
    dispersed.sort_by_key(|run| run.clients);
    if let (Some(small), Some(large)) = (dispersed.first(), dispersed.last())
        && large.clients > small.clients
    {
        let ratio = large.cpu_us / small.cpu_us.max(f64::EPSILON);
        let mut growth = check(
            "sweep",
            "per-player CPU growth",
            format!(
                "{ratio:.2}× from {} to {} players",
                small.clients, large.clients
            ),
            format!("{:.2}×", budgets.growth_ratio),
            ratio <= budgets.growth_ratio,
        );
        if growth.status == Status::Fail {
            growth.status = Status::Flag;
        }
        checks.push(growth);
    }
    checks
}

/// Whether any check failed.
pub fn failed(checks: &[Check]) -> bool {
    checks.iter().any(|check| check.status == Status::Fail)
}

/// A Markdown report of the runs and checks, for a CI job summary.
pub fn markdown(runs: &[Measures], checks: &[Check]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "## Scale track budgets\n");
    let _ = writeln!(
        out,
        "| Run | Serial p99 | CPU/player/tick | Memory/player | Down | Up | Allocs/player/tick | Bot cores |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|");
    for run in runs {
        let _ = writeln!(
            out,
            "| {} | {:.1}% | {:.1} µs | {:.0} KiB | {:.1} kbps | {:.1} kbps | {:.4} | {:.2} |",
            run.label,
            run.serial_share * 100.0,
            run.cpu_us,
            run.memory_bytes / 1024.0,
            run.downstream_kbps,
            run.upstream_kbps,
            run.allocations,
            run.bot_cores
        );
    }
    let problems: Vec<&Check> = checks
        .iter()
        .filter(|check| check.status != Status::Pass)
        .collect();
    let _ = writeln!(
        out,
        "\n{} checks: {} passed, {} failed, {} flagged.\n",
        checks.len(),
        checks.iter().filter(|c| c.status == Status::Pass).count(),
        checks.iter().filter(|c| c.status == Status::Fail).count(),
        checks.iter().filter(|c| c.status == Status::Flag).count()
    );
    if !problems.is_empty() {
        let _ = writeln!(out, "| Result | Run | Check | Measured | Limit |");
        let _ = writeln!(out, "|---|---|---|---:|---:|");
        for check in problems {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} |",
                if check.status == Status::Fail {
                    "FAIL"
                } else {
                    "flag"
                },
                check.run,
                check.name,
                check.measured,
                check.limit
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(label: &str, clients: usize, cpu_us: f64) -> Measures {
        Measures {
            label: label.to_owned(),
            clients,
            dispersed: true,
            serial_share: 0.01,
            cpu_us,
            memory_bytes: 100_000.0,
            downstream_kbps: 60.0,
            upstream_kbps: 10.0,
            allocations: 0.001,
            overrun_share: 0.0,
            skipped_share: 0.0,
            consistent: true,
            errors: 0,
            bot_cores: 0.1,
        }
    }

    #[test]
    fn runs_within_budget_pass() {
        let checks = evaluate(
            &Budgets::default(),
            &[run("a", 256, 7.0), run("b", 1024, 8.0)],
        );
        assert!(checks.iter().all(|check| check.status == Status::Pass));
        assert!(!failed(&checks));
    }

    #[test]
    fn regressions_fail_and_growth_is_only_flagged() {
        let mut slow = run("b", 1024, 60.0);
        slow.consistent = false;
        let checks = evaluate(&Budgets::default(), &[run("a", 256, 7.0), slow]);
        let status = |name: &str, run: &str| {
            checks
                .iter()
                .find(|c| c.name == name && c.run == run)
                .unwrap()
                .status
        };
        assert_eq!(status("CPU per player per tick", "b"), Status::Fail);
        assert_eq!(status("consistency and errors", "b"), Status::Fail);
        assert_eq!(status("per-player CPU growth", "sweep"), Status::Flag);
        assert!(failed(&checks));
        let report = markdown(&[run("a", 256, 7.0)], &checks);
        assert!(report.contains("| FAIL | b | CPU per player per tick | 60.0 µs | 50 µs |"));
    }
}
