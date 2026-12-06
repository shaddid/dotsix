# dotsix

Working codebase for the GTA VI multiplayer framework described in
`docs/multiplayer-framework-consolidated-plan.md` (v0.3, with
decision records DR-001 to DR-004 in `docs/decisions/`).

Nothing here touches the game. Per the plan, the engine-independent core is
built first, while the engine adapter waits for a retail PC release.

## Disclaimer

dotsix is an independent, unofficial project made for educational and
research purposes only. It is not affiliated with, endorsed by, sponsored by,
or approved by Rockstar Games, Take-Two Interactive, or any of their
subsidiaries. Grand Theft Auto, GTA, and Rockstar Games are trademarks of
their respective owners and are used here only to describe what the project
is for.

This repository contains no game code, assets, or other copyrighted material
from Rockstar Games or Take-Two Interactive, and does not help anyone obtain
them.

## Layout

| Crate | Purpose | Plan reference |
|---|---|---|
| `crates/dotsix-protocol` | Bit-level encoding, entity references, authority epochs, sequence numbers, ghost indices, quantization, and replication messages (spawn/despawn records, spawn readiness and despawn acknowledgments, state packets with field masks, state acknowledgment ranges). Dependency-free; every decoder rejects bad input with an error instead of panicking. | Sections 6.1, 6.3, 7.3, 9.2, 9.4; DR-001 |
| `crates/dotsix-netsim` | Deterministic network fault simulator: latency, jitter, loss, duplication, reordering. Its tests run the full spawn/state/despawn lifecycle through the message codecs over faulty links. | Section 20.1, backlog items 5 and 8 |
| `crates/dotsix-server` | Tick pipeline skeleton: world writer with dirty tracking, three-buffer immutable tick views, per-client relevance and encoding on a `rayon` pool with a shared encoding cache, recycled buffers between threads, I/O and script threads, per-phase metrics. Transport-independent: datagrams enter and leave through channels, which the harnesses connect to in-process bots or to `dotsix-net`. | Section 4.1; DR-003 |
| `crates/dotsix-client-core` | The engine-independent client a game's engine adapter links: the protocol session (bindings, state, acknowledgments, control, motion reports) with events for the engine, a server clock with an adaptive interpolation delay, and per-entity interpolation (Hermite for vehicles) with bounded extrapolation. No I/O, threads, or clock of its own. | Sections 5, 11.1, 11.2; DR-001 |
| `crates/dotsix-bots` | Headless clients built on `dotsix-client-core`, with a wandering character in place of an engine: they count every protocol violation and sample interpolation of remote players. | Section 19.2 |
| `crates/dotsix-net` | quinn transport for the section 9.1 channels: state in datagrams, lifecycle and control frames on one ordered stream, several server endpoints, paced admission. The server side is a `quinn-proto` driver run on the pipeline's I/O threads (`driver`), with the async server kept for comparison; bots use the async client. | Section 9.1; DR-004 |
| `crates/dotsix-bench` | Loopback harness, end-to-end consistency tests, the `skeleton` benchmark that produced DR-003's results, and the `distributed` harness: server and bots in separate processes or machines over `dotsix-net`. Both check the section 10.1 budgets nightly (`.github/workflows/scale.yml`). | DR-003; sections 10.1, 19.2 |
| `crates/dotsix-transport-bench` | Transport benchmark: quinn vs GameNetworkingSockets (opt-in `gns` feature, native library via `tools/gns`), with server, clients, and a lossy relay as separate processes. | Section 9.1; DR-004 |
| `tools/distributed` | Container image for the distributed harness: the server or the bots, run confined on another machine (over Tailscale or any shared network). | Section 19.2 |

Planned next, in order (section 20.1):

1. Register the reference-class self-hosted runner for the nightly
   2,048-player run, and run bots from separate machines (section 19.2).
   The `quinn-proto` driver on the I/O threads is done (DR-004 follow-up).
2. L2 crowd proxies (section 8.4) on top of `dotsix-client-core`: lightweight
   representations for entities beyond a client's budget.
3. A stand-in client on an open engine (section 20.1), then the GTA VI engine
   side of client-core and proxies once the F1 engine proof allows.
4. Luau script host (DR-002).

Protocol follow-ups: entity dependencies in spawn records (seats,
attachments), prepared authority handoff (section 7.3), and coverage-guided
fuzzing with `cargo-fuzz`.

## Commands

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check

# Pipeline benchmark (DR-003): 256 to 2,048 clients plus a hot spot
cargo run --release -p dotsix-bench --bin skeleton -- --seconds 10
# Add --only 2048 for one size, --threads N to size the server for N cores

# Scale-track budget check, as the nightly workflow runs it
cargo run --release -p dotsix-bench --bin skeleton -- --seconds 20 --counts 256,512,1024 --no-hotspot --check

# Server and bots in separate processes over quinn, on this machine
cargo run --release -p dotsix-bench --bin distributed -- run --clients 2048 --bot-processes 4 --check

# Across machines: start the server, then bots elsewhere with the address
# and certificate it prints (each bot process takes a range of ids)
distributed server --clients 2048 --cert server.der            # prints LISTENING and CERT
distributed bots --servers 10.0.0.5:47100,10.0.0.5:47101,10.0.0.5:47102,10.0.0.5:47103 \
  --cert server.der --first 0 --count 1024                    # and --first 1024 on another
```

The toolchain is pinned in `rust-toolchain.toml`. CI runs the same three
commands on Linux and Windows (`.github/workflows/ci.yml`).

## Rules

- `unsafe` code is forbidden workspace-wide. Modules that need it opt out
  individually, with documented invariants (DR-001). So far: the
  benchmark's counting allocator and the Windows power-throttling opt-out
  in `dotsix-bench`, and the GameNetworkingSockets bindings in
  `dotsix-transport-bench`.
- Decoders handle untrusted input: return errors, never panic.

## License

dotsix is free and open source software, licensed under the
[GNU Affero General Public License v3.0 or later](LICENSE) (AGPL-3.0-or-later),
with a [script and resource exception](LICENSE-SCRIPT-EXCEPTION.md).

In plain words:

- **You can use, study, change, and share dotsix**, including for commercial
  servers.
- **If you improve dotsix, your improvements must stay open.** If you share a
  modified version, you must share its source code under the same license. If
  you run a modified version as a server that players connect to, you must
  offer those players the source code of your modified version. Running it
  unmodified needs nothing extra.
- **Your scripts and assets are yours.** Gamemodes, scripts, maps, models, and
  other content that run on dotsix through its scripting interface are not
  covered by the AGPL. You can keep them private, sell them, or license them
  however you like.
- **The exception does not cover changes to dotsix itself**, such as patches
  to the server, the script host, the protocol, or native plugins loaded into
  its process. Those fall under the AGPL.

This summary is for convenience only; the [LICENSE](LICENSE) and
[LICENSE-SCRIPT-EXCEPTION.md](LICENSE-SCRIPT-EXCEPTION.md) files are the
actual terms.

Contributions are accepted under the same license and exception.
