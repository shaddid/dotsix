//! Pipeline skeleton benchmark and scale-track budget check (DR-003,
//! sections 10.1 and 19.2).
//!
//! Runs a dispersed workload at several player counts at fixed density, then a
//! hot spot at 2,048, prints per-phase timings, and compares every run with
//! the section 10.1 budgets.
//!
//! ```text
//! cargo run --release -p dotsix-bench --bin skeleton -- [options]
//!   --seconds S        movement time per run (default 10)
//!   --counts A,B,...   dispersed player counts (default 256,512,1024,2048)
//!   --only N           one dispersed run at N players, no hot spot
//!   --no-hotspot       skip the hot-spot run
//!   --fixed-map        keep the design map (4 × 4 km, 10,000 NPCs) at every
//!                      count, so density rises with players, instead of
//!                      growing the map to keep density fixed
//!   --threads N        size the server as if the machine had N hardware threads
//!   --check            exit with status 1 if any budget is exceeded
//!   --summary PATH     append a Markdown report to PATH (such as a CI job summary)
//! ```

use dotsix_bench::budget::Measures;
use dotsix_bench::{Scenario, counting, report, run};

#[global_allocator]
static ALLOCATOR: counting::Counting = counting::Counting;

fn scenario(
    clients: usize,
    hotspot: bool,
    seconds: u64,
    threads: usize,
    fixed_map: bool,
) -> Scenario {
    let mut scenario = Scenario::fixed_density(clients, hotspot, seconds, threads);
    if fixed_map {
        scenario = scenario.on_design_map();
    }
    scenario.server.alloc_counter = Some(counting::count);
    scenario
}

fn main() {
    if !dotsix_bench::opt_out_of_power_throttling() {
        eprintln!("warning: could not opt out of Windows power throttling");
    }
    let mut seconds = 10;
    let mut counts = vec![256, 512, 1_024, 2_048];
    let mut hotspot = true;
    let mut threads = std::thread::available_parallelism().map_or(8, usize::from);
    let mut enforce = false;
    let mut summary = None;
    let mut fixed_map = false;
    let mut args = std::env::args().skip(1);
    let usage = || -> ! {
        eprintln!(
            "usage: skeleton [--seconds S] [--counts A,B,..] [--only N] [--no-hotspot] [--fixed-map] [--threads N] [--check] [--summary PATH]"
        );
        std::process::exit(2);
    };
    while let Some(arg) = args.next() {
        let mut value = || args.next().unwrap_or_else(|| usage());
        match arg.as_str() {
            "--seconds" => seconds = value().parse().unwrap_or_else(|_| usage()),
            "--counts" => {
                counts = value()
                    .split(',')
                    .map(|count| count.trim().parse().unwrap_or_else(|_| usage()))
                    .collect();
            }
            "--only" => {
                counts = vec![value().parse().unwrap_or_else(|_| usage())];
                hotspot = false;
            }
            "--no-hotspot" => hotspot = false,
            "--fixed-map" => fixed_map = true,
            "--threads" => threads = value().parse().unwrap_or_else(|_| usage()),
            "--check" => enforce = true,
            "--summary" => summary = Some(value()),
            _ => usage(),
        }
    }

    let mut measures = Vec::new();
    for &clients in &counts {
        let scenario = scenario(clients, false, seconds, threads, fixed_map);
        let outcome = run(&scenario).expect("server starts");
        let label = if fixed_map {
            format!("design map, {clients} clients")
        } else {
            format!("dispersed, {clients} clients")
        };
        report::print(&label, &scenario, &outcome);
        measures.push(Measures::new(&label, true, &scenario, &outcome));
    }
    if hotspot {
        let scenario = scenario(2_048, true, seconds, threads, false);
        let outcome = run(&scenario).expect("server starts");
        let label = "hot spot, 2048 clients";
        report::print(label, &scenario, &outcome);
        measures.push(Measures::new(label, false, &scenario, &outcome));
    }

    let failed = report::finish(&measures, summary.as_deref());
    if enforce && failed {
        std::process::exit(1);
    }
}
