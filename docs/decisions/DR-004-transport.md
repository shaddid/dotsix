# DR-004: Transport

Part of the [consolidated plan](../multiplayer-framework-consolidated-plan.md); section numbers refer to it.

| Field | Value |
|---|---|
| Status | Accepted (project decision, 2026-12-06): quinn |
| Date | 2026-12-06 |
| Decides | The library under the section 9.1 channels: what carries unreliable state and reliable lifecycle traffic, how sessions are secured, and how the I/O threads drive it |
| Validation gate | The `dotsix-transport-bench` results below; confirmed with real sockets in the F2 scale track once bots run on separate machines (section 19.2) |

**Context.** Section 9.1 asks for an established secure transport, benchmarked against the channel requirements, before the replication core depends on one. It names two classes: QUIC with RFC 9221 unreliable datagrams (quinn, msquic) and Valve's GameNetworkingSockets. Bots on separate machines (section 19.2) wait for this choice.

**Benchmark.** `crates/dotsix-transport-bench` runs server, clients, and an optional lossy UDP relay as separate processes, so the server's CPU and memory are its own. The workload copies the pipeline skeleton's measurements (DR-003). Each tick, every client gets a 250-byte unreliable state message and sends a 27-byte one. Once a second per client, the server sends a 24-byte reliable lifecycle message, and the client echoes it on the reliable channel. At 2,048 clients that is about 127,000 messages per second at the server, inside section 9.1's 50,000–100,000 packets-per-second range once acknowledgments are counted.

- **quinn:** 0.11 with rustls on aws-lc-rs. It runs TLS 1.3 with a certificate the clients pin and a post-quantum hybrid key exchange, on a `tokio` runtime with 4 workers and a few tasks per connection.
- **GameNetworkingSockets:** 1.6.1, behind a small C++ shim (DR-001). One polling thread uses a poll group and batched `SendMessages`, while the library's service thread does the socket work. Sessions are encrypted but **not authenticated**: the open-source library authenticates only through its own certificate authority, which the benchmark does not set up.

Reproduction: `tools/gns/README.md`. Raw results: `docs/transport-bench/*.jsonl`.

**Results, Linux.** Docker Desktop's WSL2 virtual machine on the i7-12700K (20 hardware threads), with server and clients on one host, 15-second windows.

| Run | Connected | Join | Server cores | CPU per message | Memory per connection | State latency p50 / p99 | Reliable RTT p50 / p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| GNS, 512 | 512 | 0.4 s | 0.28 | 8.8 µs | 19 KiB | 3.0 / 9.3 ms | 5.2 / 13 ms |
| quinn 4 endpoints, 512 | 512 | 0.3 s | 0.55 | 17.3 µs | 85 KiB | 0.09 / 0.41 ms | 0.16 / 0.62 ms |
| GNS, 1,024 | 1,024 | 0.6 s | 0.30 | 4.7 µs | 16 KiB | 3.4 / 13 ms | 5.6 / 41 ms |
| quinn 4 endpoints, 1,024 | 1,024 | 1.1 s | 0.65 | 10.3 µs | 76 KiB | 0.09 / 0.38 ms | 0.15 / 0.50 ms |
| GNS, 2,048 | 2,048 | 0.8 s | 0.61 | 4.8 µs | 14 KiB | 6.1 / 101 ms | 10 / 145 ms |
| quinn 4 endpoints, 2,048 | 2,048 | 1.0 s | 1.14 | 9.0 µs | 76 KiB | 0.12 / 0.79 ms | 0.23 / 1.1 ms |
| quinn 1 endpoint, 2,048 | 1,790 | 16 s | 1.19 | 10.7 µs | 72 KiB | 0.11 / 0.68 ms | 0.36 / 1.1 ms |

Through the lossy relay, at 256 clients:

| Path | Backend | State delivered | Reliable delivered | Reliable latency p50 / p99 | Server CPU per message |
|---|---|---:|---:|---:|---:|
| 2% loss, 25 ± 5 ms each way | GNS | 98.0% | all | 30 / 166 ms | 5.5 µs |
| 2% loss, 25 ± 5 ms each way | quinn | 98.0% | all | 28 / 120 ms | 17.5 µs |
| 5% loss, 50 ± 10 ms each way | GNS | 94.9% | all | 58 / 266 ms | 5.7 µs |
| 5% loss, 50 ± 10 ms each way | quinn | 95.0% | all | 57 / 211 ms | 18.3 µs |

What the numbers show:

- **CPU and memory:** GameNetworkingSockets used about half quinn's CPU per message, and a fifth of its memory per connection. Both fit easily: at 2,048 clients quinn took 1.14 cores against the roughly 3-core framework budget of section 10.1, and both stay far below 1 MB per player. The memory comparison flatters GameNetworkingSockets slightly, since it skips certificate authentication.
- **Latency:** quinn delivers as soon as data arrives: 0.1 ms median on loopback, under 1 ms at p99. GameNetworkingSockets is poll-driven, so its latency follows the polling loop (1 ms sleeps here). Its p99 at 2,048 clients was 101 ms, a tail the 30 Hz pipeline would feel.
- **Loss:** both delivered every reliable message, in order, at 2% and 5% loss. Unreliable state was lost in proportion to the path, with no reliable backlog. quinn's reliable tail recovered faster (120 vs 166 ms p99 at 2%; 211 vs 266 ms at 5%).
- **Join waves:** with all 2,048 clients connecting at once, quinn with one endpoint (one UDP socket and driver task) lost 258 handshakes, and joining took 16 seconds. Four endpoints joined every client in about one second. GameNetworkingSockets joined 2,048 in 0.8 s.
- **Relay compatibility:** both ran unchanged through a plain UDP forwarder that hides the server's address. That is the shape of the section 18.3 relay; the traffic stays encrypted end to end.
- **Batched I/O (section 9.6):** `strace` at 512 clients showed:
  - quinn receives with `recvmmsg`, many datagrams per call, and sends one packet per `sendmsg`. Each connection sends its own small packet per tick, so there is nothing to coalesce.
  - GameNetworkingSockets uses one `recvmsg` per packet.
  - quinn made about 12 times as many `futex` calls, the cost of `tokio` task hand-offs.
- **Windows:** at 2,048 clients with the load generator on the same host, GameNetworkingSockets failed to join in time (70 s) and lost most traffic. quinn joined and delivered everything, but upstream latency built up to seconds. Below 1,024 clients quinn was clean apart from latency tails. A Windows server at design load is not validated for either library. Since community hosts often run Windows, this needs its own test on a separate load generator.

**Decision.** Use quinn.

1. **Security fits section 9.1.** QUIC with TLS 1.3 gives authenticated sessions, encryption, replay protection, address validation (Retry tokens and an anti-amplification limit), standard congestion control with pacing, and path MTU discovery, all from one maintained implementation. Getting authentication from GameNetworkingSockets means running its own certificate authority. Its relay network is Steam's.
2. **It is Rust (DR-001).** No native toolchain is needed for the server, the bots, or the client networking core. Building GameNetworkingSockets on Windows took about 25 minutes through vcpkg: protobuf, abseil, and OpenSSL. Using it from Rust needs an `unsafe` boundary, and every client would ship it.
3. **Its cost fits the budget,** and the remaining gap is in quinn's async layer, not in QUIC. The `futex` counts point at `tokio` hand-offs. DR-003 already allows driving `quinn-proto` directly on our own I/O threads, which removes them.
4. **Latency and loss recovery are better.** quinn delivers immediately, and its reliable tail under loss was shorter.

Integration rules:

- One quinn endpoint per I/O thread, so a connection belongs to one I/O thread for life (DR-003).
- State goes in RFC 9221 datagrams; lifecycle in one reliable stream per ordering domain (section 9.1).
- Connection admission is paced, so a join wave cannot flood a handshake driver.

msquic was not measured. It is the same protocol class through a C library, so it would bring GameNetworkingSockets' integration costs without its CPU advantage being known.

**Consequences.**

- The transport costs about 9 µs of CPU per message at 2,048 clients, until the `quinn-proto` driver is measured. Section 10.1's CPU budget includes it.
- The 1,200-byte datagram budget (section 9.1) is a QUIC datagram payload. The skeleton's state packets fit.
- Distributed bots (section 19.2) can now be built on quinn.

**Fallback.** If driving `quinn-proto` directly does not bring transport CPU within the framework budget at 2× design load, or if Windows hosting cannot be made to work with quinn, benchmark GameNetworkingSockets with its certificate authority set up, and msquic, at that load before switching. The section 9.1 channel abstraction keeps either switch below the replication core.

**Next gate.** Run quinn on separate client machines in the F2 scale track. Measure the `quinn-proto` driver against the async layer, and Windows hosting with an external load generator.

**Follow-up (2026-12-06).** Bots now run over quinn in separate processes (section 19.2). With the pipeline at 2,048 players, the transport and its hand-off cost 26–36 µs per player per tick, against 10–16 µs for the pipeline phases, so the `quinn-proto` driver is the priority. That run also found Windows power throttling of background processes, which the server must opt out of (section 19.2).

**Follow-up (2026-12-06): the `quinn-proto` driver.** The server side now drives `quinn-proto` directly (`dotsix_net::driver`). Each pipeline I/O thread owns one endpoint: one UDP socket through `quinn-udp` (batched receives and sends where the platform has them), its connections, and their timers, waited on with `mio` together with a waker the pipeline uses when it has messages. There is no async runtime, no bridge thread, and no channel hop between the encoder and the connection. Connection `c` must arrive on endpoint `c % endpoints`. The wire format is unchanged, so the async client still serves the bots. The pipeline takes either transport (`pipeline::Transport`); the async server stays behind `distributed --driver async` for comparison.

Paired runs, same build, same machine (i7-12700K, bots in 4 local processes), 20-second windows. Server CPU per player per tick excluding scripts, against the 50 µs budget. Every run had every bot connected and consistent, no overruns or skipped views, and all 9 checks passing:

| Platform | Players | Workload | Async quinn | `quinn-proto` driver | Change | Server cores (async → driver) |
|---|---:|---|---:|---:|---:|---|
| Linux (Docker, WSL2) | 2,048 | Dispersed | 35.9 µs | 27.1 µs | −25% | 2.20 → 1.66 |
| Linux (Docker, WSL2) | 2,048 | Hot spot | 37.0 µs | 30.8 µs | −17% | 2.27 → 1.89 |
| Linux (Docker, WSL2) | 4,096 | Dispersed | 39.2 µs | 24.9 µs | −36% | 4.80 → 3.05 |
| Linux (Docker, WSL2) | 4,096 | Hot spot | 38.8 µs | 26.8 µs | −31% | 4.74 → 3.28 |
| Windows 11 | 2,048 | Dispersed | 46.0 µs | 36.0 µs | −22% | 2.82 → 2.21 |
| Windows 11 | 2,048 | Hot spot | 44.8 µs | 39.2 µs | −13% | 2.74 → 2.40 |
| Windows 11 | 4,096 | Dispersed | 43.9 µs | 36.4 µs | −17% | 5.32 → 4.42 |
| Windows 11 | 4,096 | Hot spot | 45.2 µs | 36.7 µs | −19% | 5.49 → 4.45 |

The transport's share outside the pipeline phases fell from 23–34 µs to 8–13 µs. The pipeline's own phase 7 now includes the transport's send work, so the phase timings rise while the process total falls. On Linux the join wave also got faster (0.24 s against 1.2–2.0 s at 2,048). Absolute numbers vary by a few µs between sessions on this machine, so compare within a row.

What this settles: the fallback condition above (transport CPU not fitting the budget at 2× design load) did not occur. 4,096 players fit with 13–25 µs of headroom per player per tick. Windows remains about 10 µs costlier than Linux, mostly in the socket calls (no GSO or `recvmmsg`). Next: measure with bots on separate machines, and add the driver's client side if load generation becomes the bottleneck.
