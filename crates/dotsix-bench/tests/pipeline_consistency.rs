//! End-to-end check of the server skeleton (DR-003): bots connected through
//! the threaded pipeline end up holding exactly the server's final state.

use std::time::Duration;

use dotsix_bench::{Scenario, run, verify};
use dotsix_protocol::ids::WorldSessionEpoch;
use dotsix_server::pipeline::ServerConfig;

#[test]
fn bots_converge_on_the_server_state() {
    let mut server = ServerConfig::provisional(WorldSessionEpoch(7), 8);
    // Fast ticks keep the test short; the pipeline does not depend on the rate.
    server.tick_interval = Duration::from_millis(5);
    server.io_threads = 2;
    server.compute_threads = 2;
    server.workload.moves_per_tick = 75;
    server.workload.churn_per_tick = 0.5;
    server.workload.half_extent = 400.0;
    let scenario = Scenario {
        clients: 48,
        npcs: 1_500,
        hotspot_npcs: 100,
        hotspot_players: 8,
        half_extent: 400.0,
        run_ticks: 200,
        settle_ticks: 80,
        bot_threads: 2,
        server,
        seed: 42,
    };
    let outcome = run(&scenario).expect("server starts");
    let check = verify(&outcome);
    let report = &outcome.report;
    let bots = outcome.bot_stats;

    assert!(check.consistent(), "{check:?}");
    assert_eq!(bots.decode_errors, 0, "{bots:?}");
    assert_eq!(bots.protocol_errors, 0, "{bots:?}");
    for io in &report.io {
        assert_eq!(io.decode_errors, 0, "{io:?}");
        assert_eq!(io.unknown_reports, 0, "{io:?}");
        assert_eq!(io.dropped_proposals + io.dropped_inbound, 0, "{io:?}");
    }
    let writer = &report.writer;
    assert_eq!(
        writer.reports_rejected[..2],
        [0, 0],
        "{:?}",
        writer.reports_rejected
    );

    // The run exercised what it claims to.
    assert!(check.bindings > 48 * 100, "{check:?}");
    assert!(
        writer.reports_accepted > 48 * 100,
        "{}",
        writer.reports_accepted
    );
    assert!(bots.applied > 10_000, "{bots:?}");
    assert!(bots.despawns > 50, "{bots:?}");
    assert!(report.stage.views > 100, "{:?}", report.stage.views);
    // Relevance was capped: some clients see more entities than they may bind.
    assert!(
        report
            .clients
            .iter()
            .any(|client| client.bindings.len() == 256 || client.bindings.len() == 257),
        "no client reached the relevance cap"
    );
}
