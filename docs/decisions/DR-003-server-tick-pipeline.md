# DR-003: Server tick pipeline and concurrency

Part of the [consolidated plan](../multiplayer-framework-consolidated-plan.md); section numbers refer to it.

| Field | Value |
|---|---|
| Status | Accepted (project decision, 2026-12-06); skeleton results below, F2 confirmation pending |
| Date | 2026-12-06 |
| Decides | How the section 4.1 pipeline is built: threads, how tick views are published, how phases hand off work, the order of the Apply phase, how deltas find their baseline, and what happens on overrun |
| Validation gate | Pipeline skeleton at 2,048 synthetic clients (DR-001 spike item 3, backlog item 4); confirmed by the F2 scale track |

**Context.** Section 4.1 fixes the shape of the pipeline: one logical writer, an immutable view sealed each tick, parallel readers, and only Apply and Seal serial. It does not say how a view is published without copying the world, which threads run which phases, how phases of consecutive ticks overlap without locks, or how the encoder finds the state a client has acknowledged. Those choices are hard to change once scripts and gameplay code depend on them, so they are recorded here before the skeleton is built.

The forces:

- **Serial work must scale with changes, not population** (invariants 9 and 10). Apply and Seal get at most about 25% of the tick at design load, which is about 8.3 ms at 30 Hz.
- **Parallel phases take no locks on world state** (section 4.1), and DR-001 wants that enforced by the compiler.
- **Framework CPU is at most 50 µs per player per tick** in total, about 100 ms of CPU per tick at 2,048 players, so roughly 3 of 32 hardware threads (section 10.1).
- **No steady-state heap allocation** per packet or per entity update (section 4.2).
- **The same binary** serves 32 players on 2 vCPUs and 2,048 players on 32 threads.
- **The transport is still open** (section 9.1), so the pipeline must not depend on a particular transport's threading model.

**Decision.**

*1. Threads.* Four kinds of thread, each pool sized from the host and overridable in configuration:

| Thread | Count (default) | Runs | Never does |
|---|---|---|---|
| World writer | 1 | Tick timer, phase 2 Apply, phase 3 Seal, synchronous script hooks under a hard budget | Socket I/O, encoding, database calls, waiting on other phases |
| Network I/O | 1 per 4 cores, at least 1, at most 8 | Phase 1 Ingest and phase 7 Send for the connections it owns; batched system calls (section 9.6) | Touching world state |
| Script workers | Configured share of cores, at least 1 | Phase 4: Luau VMs, each pinned to one worker and moved between workers only between ticks | Touching world state except through the sealed view and command buffers |
| Compute pool (`rayon`) | Remaining cores, at least 1 | Phases 5 and 6, partitioned by client | Blocking |

A connection belongs to one I/O thread for its lifetime. If the chosen transport needs an async runtime, that runtime lives only on the I/O threads; with a sans-I/O library such as `quinn-proto`, the I/O threads drive it directly. On a 2-vCPU host the pools oversubscribe the cores and the operating system schedules them; the phase structure does not change.

*2. Tick views.* Seal publishes an `Arc<TickView>`: dense component columns (section 4.2), the tick's dirty set, the spatial index changes, and for every entity a **last-changed tick per field group** (for example motion, appearance, vehicle state). Readers hold the `Arc` for as long as they need the view. Because `TickView` has no interior mutability, the compiler rules out writes from parallel phases.

Views come from a pool of three buffers: one being read by tick N's parallel phases, one being sealed for tick N+1, and one spare. A buffer returns to the pool when its last `Arc` is dropped. Seal brings a recycled buffer up to date by copying only the rows named in the dirty sets of the ticks it missed, so Seal is proportional to changes. If no buffer is free because a reader still holds an old view, Seal allocates a fourth buffer and records an overrun. That is a bounded fallback, never a wait.

*3. Deltas and baselines (amends section 4.2).* Per ghost, the server records the newest tick the client has acknowledged as usable. A state entry for that ghost carries every field group whose last-changed tick is newer than the acknowledged tick, with full quantized values, and omits the rest. The client applies an entry only if it is newer than the state it holds (section 6.1). Since the client acknowledges only state it has applied, the fields omitted from an entry are already correct on the client (invariant 5). A lost packet needs no retransmission: the acknowledged tick does not advance, so the next entry carries the same fields again with newer values. After a spawn, the acknowledged tick is the tick of the spawn record's initial state.

This makes the shared ring of past values in section 4.2 unnecessary: the encoder needs only which fields changed since the client's baseline, not their old values. The encoded form of an entity depends only on (entity, field mask, precision tier), so the shared encoding cache (section 9.3) holds at most 2^g variants per entity per tick for g field groups. A history ring returns only if coding values relative to the baseline, such as small position offsets, proves worthwhile in the section 9.5 measurements.

Per client, the server keeps a bounded window of sent packets, each listing its tick and the ghosts it carried. When a packet is acknowledged, each of those ghosts advances its acknowledged tick. Packets older than the window count as lost. With a 64-packet window and 255 entries per packet this is about 32 KB per client, within the 1 MB budget.

*4. Handoffs between phases.* Every handoff is a bounded, lock-free queue of batches, and every batch is tagged with the tick that produced it:

| From → to | Carries | When full |
|---|---|---|
| I/O → writer | Validated world proposals: movement samples, gameplay commands, creation requests | Ingest drops the newest optional proposals for that connection and counts them; lifecycle and authority traffic has reserved capacity (section 17.2) |
| I/O → client slot | Replication traffic: state acknowledgments, spawn readiness, despawn acknowledgments | Bounded per client; overflow disconnects the client, because a well-behaved client cannot overflow it |
| Scripts → writer | One command buffer per resource per tick | Over-budget resources are stopped by the DR-002 rules; the queue is sized for the configured resource count |
| Compute → I/O | Encoded datagrams per connection | Encoding for that connection skips the tick and records a deadline miss |

Each client's replication state (ghost allocator, acknowledged ticks, sent-packet window, priority accumulators, relevant set) lives in a client slot that phase 5 and 6 workers borrow mutably, one slot per task. Client slots are never shared between tasks, so no locks are needed.

*5. Apply order.* Apply drains its inputs in a fixed order, and changes later in the order see the results of earlier ones:

1. Authority commits and lease expiry (section 7.3), so proposals are checked against current epochs.
2. Client proposals, grouped by entity, in the order they arrived on each connection.
3. Script command buffers, ordered by source tick, then resource load order, then command sequence.
4. Completions of asynchronous work: persistence outcomes and finished host calls.
5. Destruction and despawn, last, so nothing earlier in the same Apply can refer to an entity that has already gone.

*6. Overlap and overrun.* Tick N+1's Apply and Seal run while tick N's scripts, relevance, encoding, and sending are still in progress. When a stage finishes tick N and both N+1 and N+2 are already sealed, it skips to N+2 and counts a deadline miss. Relevance and encoding may skip, because state is always superseded. Scripts never skip: a late command buffer is applied at the next Apply, ordered by its source tick. If the writer itself overruns, the next tick starts at once without trying to catch up: the server does not integrate physics, so a skipped tick number simulates nothing. Repeated overruns trigger the section 17.2 overload policy. Time dilation stays excluded.

*7. Storage, memory, and metrics.* The world store is a small purpose-built column store, not a general ECS crate. Per-tick scratch memory uses arenas reset at the tick boundary; datagrams and command buffers come from pools. Each phase records its time per tick in a fixed-size histogram, together with queue depths, overruns, deadline misses, and per-client encode time, which are the section 17.1 metrics.

**Alternatives considered.**

| Alternative | For | Against | Outcome |
|---|---|---|---|
| Single-threaded world loop | Simplest; no concurrency bugs | Cannot reach 2,048 players; section 4.1 rejects it | Rejected |
| Shared world behind a read-write lock | Easy to start with | Writer starvation and contention at scale; breaks the no-locks rule | Rejected |
| Async tasks per client on `tokio` for every phase | One runtime; familiar | Per-task scheduling overhead, poor cache locality for column scans, and CPU budgets that are hard to attribute | Rejected for CPU phases; allowed on I/O threads if the transport needs it |
| General ECS (`bevy_ecs`, `hecs`) as the world store | Mature storage and schedulers; `bevy_ecs` already tracks change ticks | No immutable snapshot that outlives the tick, so phases of consecutive ticks cannot overlap; less control over Seal cost | Rejected for the world store; may be reused in the stand-in client (backlog item 11) |
| Persistent data structures (for example `im`) for views | Structural sharing makes snapshots cheap | Pointer chasing and allocation on every change; slow column scans | Rejected for hot components; may suit large, rarely changing script state |
| Actors per entity or per region | Natural isolation | Message overhead on every interaction and hard cross-actor ordering; regions are deferred (section 17.3) | Rejected |
| Per-entity history ring for deltas (section 4.2 as drafted) | Allows value-relative coding | Copies values every tick and needs memory per revision; field-mask entries don't need old values | Replaced by last-changed ticks; returns only with value-relative coding |

**Consequences and rules.**

- Scripts see world changes one tick late, as section 4.1 already states. Synchronous hooks run on the writer with a restricted API and a hard budget.
- The baseline is per ghost and implicit. `StatePacket.baseline` was removed from `dotsix-protocol` with the skeleton; absent fields mean "unchanged since your acknowledged state of this entity".
- A view held too long costs memory, not correctness. Holding one is a measured overrun, so a slow phase shows up in metrics instead of blocking the writer.
- Phase 2 can later be split across independent spatial partitions inside the process (section 4.1), because Apply's order is defined per entity group, not globally.
- The world store and view types are server-internal. The script host and the replication layer see only `TickView` reads and command buffers, so the store can change without changing the SDK.

**What this decision does not claim.** It does not show that 2,048 players fit in the budgets. It records a design whose serial cost should scale with changes, and the skeleton below is what tests that. The thread counts are starting points. The three-buffer pool assumes no parallel phase runs more than about one tick behind, which the skeleton has to confirm under load.

**Evidence to collect (pipeline skeleton).**

1. `dotsix-server` with the four thread kinds, three-buffer views, and the queues above, driving synthetic entities and 2,048 synthetic clients that use the real `dotsix-protocol` messages over loopback queues (no sockets yet).
2. Workloads: dispersed movement with 10,000 entities and 5% of them changing per tick, and a hot spot with 500 entities in one cell.
3. Measured per phase at p50, p95 and p99: Apply plus Seal must stay at or below 25% of the tick, and total framework CPU at or below 50 µs per player per tick.
4. Repeated at 256, 512, 1,024 and 2,048 clients at fixed density, to flag cost growing faster than linear (section 19.2).
5. A counting global allocator in the benchmark confirms zero heap allocations per tick in steady state.
6. View pool behavior: how often a fourth buffer is needed, and how far behind each phase runs.

**Skeleton results (2026-12-06).** Measured with `cargo run --release -p dotsix-bench --bin skeleton` on one desktop: Intel Core i7-12700K (12 cores, 20 threads), 32 GB, Windows 11. The server ran with 4 I/O threads and 10 compute threads. The bots ran on 4 threads of the same machine. The transport is an in-process loopback, so Ingest and Send include decoding and routing but no system calls, encryption, or transport framing. There is no shared encoding cache yet: every client encodes its own entries. Each run lasted 10 seconds at 30 Hz plus 2 seconds of settling. Density was fixed: 10,000 NPCs over 4 × 4 km at 2,048 clients, scaled down with the client count, with 5% of NPCs changing per tick. Every player moved every tick.

| Clients | Apply + Seal p99 (share of tick) | Framework CPU per player per tick | Cores used | Relevance / encode p99 (wall) | Downstream per player | Allocations per tick (phases 5–6 / I/O) |
|---:|---:|---:|---:|---:|---:|---:|
| 256 | 107 µs (0.3%) | 13.7 µs | 0.10 | 0.76 / 0.73 ms | 53 kbps | 696 / 563 |
| 512 | 162 µs (0.5%) | 16.0 µs | 0.25 | 1.10 / 0.86 ms | 56 kbps | 1,411 / 1,094 |
| 1,024 | 254 µs (0.8%) | 16.4 µs | 0.50 | 1.94 / 1.36 ms | 58 kbps | 2,827 / 2,149 |
| 2,048 | 476 µs (1.4%) | 18.9 µs | 1.15 | 4.06 / 2.72 ms | 60 kbps | 5,689 / 4,270 |
| 2,048, hot spot | 568 µs (1.7%) | 18.5 µs | 1.12 | 3.23 / 2.46 ms | 67 kbps | 6,119 / 4,291 |

The hot-spot run adds 500 NPCs in one 128 m cell, with 256 of the players starting within 100 m of it.

What the numbers show:

- **Serial phases:** Apply plus Seal stay under 2% of the tick against the 25% budget, and grow with changes, not population.
- **Framework CPU** is under 19 µs per player per tick against the 50 µs budget. Per-player cost rose 38% from 256 to 2,048 clients at fixed density, so growth is slightly faster than linear. The scale track has to explain this (cache effects are the first suspect) before linearity is claimed.
- **Overlap:** in every run there were no overruns, no skipped views, coordinator lag of 0 ticks, and no extra view buffers. The three-buffer assumption held at this load.
- **Allocation (evidence item 5) is not met.** The writer allocates about 6 times per tick. Phases 5–6 allocate about 2.8 times per client per tick and I/O about 2.1, mostly per-datagram buffers, outbound batches, and decoded acknowledgments and reports. Pooled buffers are the next step.
- **Join burst:** the largest relevance time, about 12 ms, came on the first tick, when every client ran a full refresh at once instead of the staggered tenth per tick. That is a mass-join burst, still inside the tick.
- **Consistency:** at the end of every run, every bot held exactly the server's bindings, and every bound entity's motion matched the final view within quantization error. There were zero decode or protocol errors and nothing was dropped from a queue.

**Follow-up results (2026-12-06).** Three changes followed the findings above:

- **Shared encoding cache.** After Relevance, one parallel pass encodes every entity changed since the last processed view, one code per field group. Each client's packet copies those codes for the groups it needs, so any field mask is assembled from at most three codes and no per-mask variants are stored. The packets are byte-identical to per-client encoding, which a protocol test checks.
- **Recycled buffers.** Outbound packets, inbound batches, motion-report batches, and script command buffers come back to the thread that fills them once they are emptied. Ingest decodes into reused messages, and acknowledgments travel inline instead of in their own allocation. Each client keeps its sent-packet bindings in one ring rather than one list per packet.
- **Bound-only iteration.** Relevance and Encode visit only a client's bound ghost indices, about 141 at this density, instead of all 1,024.

The machine was noisier on this day than when the first table was measured: `main` measured 26 to 29 µs per player per tick at 2,048 clients, against 18.9 µs in the first table. Only back-to-back runs are compared below.

| Measure, 2,048 clients, 10 s runs | `main` | Follow-ups |
|---|---:|---:|
| Framework CPU per player per tick, two alternating pairs | 28.2, 29.4 µs | 11.9, 12.3 µs |
| Allocations per tick, server only | about 10,000 | 3.8 (last 20 s of a 40 s run) |

The CPU gain comes mostly from bound-only iteration. The cache alone saved little, because quantization was never the main cost of encoding; it matters more as clients share more entities.

**Allocation (evidence item 5) is nearly met.** Over the last 20 seconds of a 40-second run at 2,048 clients, the server allocated 3.8 times per tick: 2.6 in Seal, 1.2 in phases 5–6, and almost none in I/O or scripts. Over the second half of a 10-second run the figure was 14, so the remainder is buffers still growing toward their high-water marks, mainly per-cell lists in the view buffers. It falls with run length. Copies handed to the loopback transport, about 2,100 per tick, are counted separately, because a socket send copies into the kernel instead of allocating.

**Per-player cost growth is mostly the test machine.** The i7-12700K mixes performance and efficiency cores, and pairs of hardware threads share a core. Per-client times are measured on whichever thread ran the client, so they rise as more of the machine is busy. Runs sized with `--threads 12` (2 I/O and 4 compute threads), at 256 and 2,048 clients, twice each:

| Cores the process may use | 256 clients | 2,048 clients | Growth |
|---|---:|---:|---:|
| One hardware thread per performance core | 6.3, 6.4 µs | 7.0, 7.0 µs | +10% |
| All 20 hardware threads | 8.4, 7.4 µs | 10.3, 10.2 µs | +30% |

With default sizing on all 20 threads (4 I/O and 10 compute threads), growth was +107%: 7.2 µs at 256 clients against 14.9 µs at 2,048. On one hardware thread per performance core, the remaining growth is about 10%, mostly in Encode (+28%), consistent with the clients' combined state outgrowing the cache. The F2 scale track should pin cores or use homogeneous machines before it judges linearity.

These figures come from one machine, with loopback I/O and synthetic movement. They support the design but are not capacity claims (section 10.3).

**Fallback.** If Seal is too expensive with three-buffer views, publish only the changed rows as an immutable per-tick change log, and let readers combine the log with a base view refreshed less often. If phase 2 exceeds its share, split it by spatial partition as section 4.1 allows. If the compute pool causes scheduling jitter, replace `rayon` with fixed worker threads, each owning a range of client slots.

**Next gate.** The skeleton results are recorded in this record before gameplay features are built on the pipeline (backlog item 4). The F2 scale track confirms them nightly.
