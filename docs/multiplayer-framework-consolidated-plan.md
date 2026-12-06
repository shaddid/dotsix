# dotsix: GTA VI Multiplayer Framework - Consolidated Architecture and Plan

| Field | Value |
|---|---|
| Status | Proposed architecture v0.3; implementation and engine feasibility unverified |
| Date | 2026-12-05 |
| Working name | `dotsix`; a project label, not a shipping product |
| Inputs | [Multiplayer Sync Spec v0.1](multiplayer-sync-spec.md), the FiveM / SA-MP / RAGE Multiplayer investigation, and the v0.2 scale-and-efficiency review |
| Scope | Client integration, replication, world simulation, server performance, resources, content, voice, persistence, hosting platform, operations, and delivery milestones |
| Design targets | Thousands of independently operated servers; **2,048 concurrent players per server process** as the design target (4,096 stretch for dispersed workloads); low CPU and bandwidth per player on commodity hardware |
| Platform prerequisite | A usable retail PC release and a verified integration path; console builds are outside this plan |
| Relationship to v0.1 | Consolidates and revises the design in a new document. The original remains an unchanged design input. Where recommendations conflict, this document states the revised direction. |
| Changes in v0.3 | Makes scale and efficiency design requirements instead of deferred research. Adds the server concurrency model, crowd level-of-detail, bandwidth and I/O efficiency, an operator cost model, the hosting/developer platform, a continuous scale track, and legal/platform risks. See [section 22.2](#222-v03-scale-and-efficiency-review). |

Quick navigation:

- [Decisions and guarantees](#3-initial-decisions-and-guarantees)
- [Architecture and server concurrency](#4-system-architecture-and-deployment) and [engine feasibility](#5-engine-adapter-and-feasibility-contract)
- [Entities](#6-entity-model-identity-and-lifecycle), [authority](#7-authority-controllers-and-handoff), [interest and crowds](#8-interest-management-density-and-streaming), and [replication](#9-replication-protocol-and-transport)
- [Performance targets and cost model](#10-performance-targets-and-honest-budgeting)
- [Movement and combat](#11-movement-combat-and-collisions), [sync tracks](#12-track-a-and-track-b-compatibility), and [population](#13-shared-population-and-world-state)
- [Resources and UI](#14-resource-platform-sdk-and-ui), [persistence](#15-persistence-and-transaction-correctness), and [joining/content/voice](#16-join-flow-content-identity-and-voice)
- [Operations and scaling](#17-operations-failure-recovery-and-later-scaling) and [hosting/developer platform](#18-platform-for-operators-and-developers)
- [Validation](#19-validation-strategy-and-acceptance-profiles), [milestones](#20-implementation-milestones-and-exit-criteria), [open decisions](#21-open-decisions-and-risk-register), [change ledger](#22-consolidation-ledger), and [decision records](#appendix-a-decision-records)

## 1. Product and design direction

Build an independent multiplayer platform for GTA VI on which communities can run freeroam, roleplay, racing, survival, and competitive modes. Players should select a server, fetch only missing content, enter a consistent world, and recover from ordinary connection failures without duplicated characters or transactions.

The platform has two scale dimensions, and both shape the architecture from the first line of code:

| Dimension | Target | What it demands |
|---|---|---|
| **Platform scale** | Thousands of servers run by independent communities, many by hobbyists | A server that is trivial to install and cheap to host; a stable SDK; trustworthy discovery; DDoS resilience; player safety on untrusted servers (section 18) |
| **Server scale** | Thousands of concurrent players per server (design target 2,048; stretch 4,096 for dispersed play) | Framework cost per player proportional to *local activity*, not world population; a multi-core server; crowd level-of-detail; bandwidth that is affordable at that scale (sections 4, 8, 9, 10) |

Scale is retrofitted badly. FiveM's history shows that a server that starts single-threaded, has a fixed player-slot layout, and lets every script loop over every player each frame spends years being reworked. The rule in this plan is: **scale and efficiency are design requirements from day one; capacity *claims* are published only after measurement.** Correctness gates still come first in delivery order, but no early design choice may block the 2,048-player target.

The recommended foundation combines:

- An approachable gamemode and callback model, informed by SA-MP and its continuation in open.mp.
- Modular client/server/content resources, informed by FiveM.
- Explicit server, client, and browser UI boundaries, informed by RAGE Multiplayer.
- A framework-owned entity model with interest management, acknowledged replication state, and measurable resource budgets.
- An engine adapter that isolates game-build dependencies.
- Server control over accepted world state and durable outcomes, while acknowledging the limits of client-simulated physics.

The platform supplies networking, identities, entities, resource execution, content delivery, voice integration, and operations. Inventories, jobs, economies, character systems, and game rules are optional gameplay packages.

The first playable deliverable is a small freeroam server that survives late joins, collisions, ownership changes, resource failures, and disconnects. A continuous scale track runs alongside it from the first protocol milestone (section 20), so the server core reaches its throughput targets with headless clients while the engine adapter is still being proven with a few real ones.

## 2. Evidence, assumptions, and lessons from prior systems

### 2.1 Evidence boundaries

This document proposes an implementation; it does not demonstrate a working GTA VI adapter, extracted network schemas, reliable headless game simulation, or any particular player capacity. No shipped GTA VI executable was analyzed for this consolidation.

Public documentation explains the predecessor platforms but does not prove that GTA VI exposes equivalent engine behavior. All engine-dependent decisions remain subject to the feasibility gates in section 20. Avoid assuming that a console executable or an experimental port satisfies the retail PC prerequisite.

### 2.2 Lessons to retain

| Reference | Supported observation | Design lesson |
|---|---|---|
| SA-MP / open.mp | The documented migration path retains gamemodes, side scripts, plugins, and Pawn tooling. | Offer a coherent starter server, callbacks, examples, and simple configuration. |
| FiveM resources | A resource groups scripts and streaming assets and has an independent lifecycle. | Make the resource the deployment unit, with explicit dependencies and cleanup. |
| FiveM OneSync | The documented system incorporates server-side synchronization state, entity scope, and ownership migration. | Scope and ownership are protocol concerns; entity replication needs more than coordinates. |
| FiveM event security and state bags | Network events require validation; replicated state has write policies and serialization constraints. | Make authorization, bounded schemas, and visibility rules part of the SDK. |
| RAGE Multiplayer | The development guide distinguishes server packages, client packages, and browser UI. | Define typed, permission-checked boundaries between those execution environments. |

Sources: [open.mp migration](https://open.mp/docs/server/Installation), [FiveM resources](https://docs.fivem.net/docs/scripting-manual/introduction/introduction-to-resources/), [OneSync](https://docs.fivem.net/docs/scripting-reference/onesync/), [event security](https://docs.fivem.net/docs/developers/server-security/), [state bags](https://docs.fivem.net/docs/scripting-manual/networking/state-bags/), and [RAGE Multiplayer development](https://wiki.rage.mp/wiki/Getting_Started_with_Development).

Do not treat broad historical comparisons in v0.1 as verified descriptions of current internals. In particular, SA-MP and MTA should not be collapsed into one implementation, and FiveM behavior must be qualified by game edition/build. Public APIs also do not establish RAGE Multiplayer's complete proprietary synchronization implementation.

### 2.3 Reusable networking ideas

Retain spatial relevance, dormancy, priority accumulation, snapshot interpolation, delta baselines, quantization, and bounded lag compensation as techniques to evaluate. Their applicability and parameters must be measured in this engine.

[State Synchronization](https://gafferongames.com/post/state_synchronization/) is useful background on state updates, priority accumulators, and jitter. [Snapshot Compression](https://gafferongames.com/post/snapshot_compression/) explains baseline-dependent deltas and quaternion encoding. These examples inform experiments rather than supply GTA VI performance guarantees.

MMO concepts such as instances and regional authority are useful future directions. Time dilation, dynamic server meshing, and seamless transfers are not baseline requirements merely because another game uses related techniques.

### 2.4 Scale lessons that do apply now

| Source | Lesson | Where used |
|---|---|---|
| FiveM roleplay servers (community operating experience) | On large servers, the framework is rarely the first bottleneck; **script CPU and per-frame script loops over all players** are. | Script API designed around queries, subscriptions, and budgets (section 14.5) |
| OneSync's evolution | Player-slot limits, entity ID layout, and threading were expensive to change after an ecosystem depended on them. | No fixed slot layout; multi-core server from day one (sections 4.1, 6.1) |
| Tribes / Torque ghosting | Per-connection compact object indices and delivery notifications keep per-update overhead small. | Wire IDs and acknowledgment design (sections 6.1, 9.2) |
| Distributed Interactive Simulation (IEEE 1278) dead reckoning | Sending state only when the receiver's prediction diverges beyond a threshold cuts traffic sharply for smooth motion. | Send-on-divergence (section 9.5) |
| Quake 3 / Unreal Iris | Quake 3 keeps snapshot entity states in a server-wide circular buffer that per-client frames reference, instead of copying state per client. Iris serializes replicated state once and reuses it across connections. | Baseline storage and shared encoding (sections 4.2, 9.3) |
| Large-battle games such as PlanetSide 2 | Players far away cost little if their representation and update rate degrade with distance. Concentration, not total count, breaks servers and clients. | Crowd level-of-detail (section 8.4) |

These are design inputs. GTA VI-specific parameters still come from measurement.

## 3. Initial decisions and guarantees

| Decision | Direction |
|---|---|
| Primary architecture | One world process per server, using all cores; replication and simulation have separate internal interfaces. Regional multi-process simulation is a later option, not a prerequisite for 2,048 players. |
| Server concurrency | One logical writer for world state per tick; network I/O, relevance, prioritization, serialization, and scripts run in parallel against immutable tick views (section 4.1). See [DR-003](#dr-003-server-tick-pipeline-and-concurrency). |
| Implementation languages | Rust for the server core, the shared protocol codec, the bot load generator, the client networking core, and the adapter logic; a minimal C++ shim, wrapped by Rust, only where the engine's C++ conventions require it. The reasons are memory safety on untrusted input and compiler-checked concurrency, not raw speed. See [DR-001](#dr-001-implementation-languages-and-code-layout). |
| Authority | The server owns existence, permissions, accepted state, and durable outcomes. Client-simulated state has explicitly limited validation. |
| Sync tracks | Framework-defined Track A first; validated, build-specific native Track B where it improves fidelity. Neither is assumed available before adapter proof. |
| Entity identity | Session-scoped, non-reused 64-bit entity numbers on the server; compact per-connection ghost indices on the wire (section 6.1); local handles and durable database IDs are separate. |
| Gameplay population | Shared simulation for collidable or gameplay-relevant population, with density budgets that shrink where players are dense. Local-only content must be cosmetic. |
| Resource runtime | **Decided: Lua, using the Luau dialect, for all gameplay scripts on server and client.** One sandboxed, interruptible VM per resource. TypeScript/HTML/CSS for browser UI and tooling. See [DR-002](#dr-002-gameplay-scripting-language) and section 14.1. |
| Transport | Benchmark an established secure transport implementation; do not make a new crypto/reliability stack a prerequisite. Batched, multi-threaded socket I/O is required (section 9.6). Decided: quinn (QUIC with unreliable datagrams); see [DR-004](#dr-004-transport). |
| Bandwidth | Efficiency is a release criterion: send-on-divergence, compact IDs, distance-scaled precision, and measured per-component byte accounting (section 9.5). |
| Content delivery | HTTPS/content service with hash-addressed caching; bulk assets do not share the gameplay reliability queue. |
| Persistence | Transactional durable state with idempotent commands and recoverable publication of results; batched write-behind for non-critical state. Embedded database by default, external database for large servers. |
| Scale | Design for 2,048 players per process from day one; certify capacity in published steps (section 10.3). Concentration is handled by crowd level-of-detail and density admission, not by assuming players spread out. |
| Hosting platform | Single server binary for Linux and Windows, a server browser with verified counts, an optional DDoS relay, and a stable, versioned SDK (section 18). |
| Compatibility | Explicit game-build, protocol, schema, and resource-version negotiation. Fail closed for unsupported combinations. |

Required invariants:

1. A replicated simulation bundle has at most one accepted simulation producer per authority epoch.
2. A stale packet cannot restore a deleted entity or overwrite a newer ownership epoch.
3. An entity leaving scope does not delete its canonical or durable record.
4. Clients never receive private data merely because they receive an entity.
5. A delta references state the receiver has acknowledged as usable.
6. Retry or reconnect cannot commit a durable command twice within its defined idempotency contract.
7. Unsupported native state is neither blindly forwarded nor automatically applied.
8. Overload has bounded queues and explicit failure behavior.

Required scale properties (checked by the continuous scale track, section 19.2):

9. No framework work per tick is proportional to players × players or players × world entities. Per-client work is proportional to changes in that client's relevant set, plus bounded periodic refresh.
10. Idle and dormant entities cost memory but no per-tick CPU or bandwidth.
11. Every per-player, per-entity, and per-resource cost has a declared budget and a metric; a regression beyond budget fails CI.

## 4. System architecture and deployment

```mermaid
flowchart TB
    D[Platform services: discovery, identity, relay] --> L[Launcher and server browser]
    L --> C[Client session runtime]
    A[Content service and local cache] --> C
    C <--> G[Authenticated session gateway]
    D -.-> G
    C <--> V[Voice service]
    C --> E[Per-build engine adapter]
    E <--> W[GTA VI world]
    C --> U[Client resources and browser UI]
    G <--> R[Replication layer]
    R <--> S[World simulation and entity registry]
    S --> H[Server resource host]
    H --> P[Persistence and transaction service]
    O[Administration and diagnostics] --> G
    O --> S
```

These are logical boundaries, not a requirement to deploy eight services. Gateway, replication, simulation, and resource scheduling can share one server process at first. Storage, content, and voice can be separate according to operational needs.

| Boundary | Contract |
|---|---|
| Engine adapter -> client runtime | Build capabilities, asset readiness, entity operations, state samples, and supported correction modes |
| Gateway -> replication | Authenticated connection identity, negotiated features, transport limits, and bounded messages |
| Simulation -> replication | Immutable tick views/change records, visibility policy, entity lifecycle, and authority changes |
| Replication -> simulation | Validated envelopes and client proposals; replication cannot independently authorize gameplay |
| Resource host -> simulation | Permission-checked commands executed on the owning world scheduler |
| Resource host -> persistence | Asynchronous commands with durable outcomes; no blocking database calls on the world tick |
| Simulation -> voice | Authorized world membership, radio grants, and proximity inputs |

Keep ordering and backpressure explicit at each boundary. An internal API prepares for later separation but does not make distributed simulation a deployment-only change: remote ordering, latency, failures, and recovery still require new work.

### 4.1 Server concurrency and tick pipeline

A single-threaded world loop cannot serve thousands of players. Retrofitting threads after scripts depend on single-threaded behavior is the expensive path. The pipeline below is the baseline.

Default tick rate is 30 Hz. It is a per-server setting; 20 Hz is a candidate for the largest servers, and the choice is measured together with interpolation delay (section 11.2).

| Phase | Runs on | Work | Cost scales with |
|---|---|---|---|
| 1. Ingest | Network I/O pool | Receive in batches, decrypt, decode, enforce shape and rate limits, route proposals to per-entity inbound queues | Inbound packets |
| 2. Apply | World writer | Validate and apply proposals, lifecycle and authority changes, and script command buffers, in a defined order | Changes this tick |
| 3. Seal | World writer | Publish an immutable tick view: versioned component columns, dirty sets, spatial index changes | Changes this tick |
| 4. Scripts | Script worker pool | Resources run against the sealed view and emit command buffers for the next Apply | Script work, budgeted per resource |
| 5. Relevance | Worker pool, partitioned by client | Update each client's relevant set incrementally from cell subscriptions and dirty sets; full refresh at a lower rate | Changes near each client |
| 6. Prioritize and encode | Worker pool, partitioned by client | Pick what fits the budget; encode deltas through the shared encoding cache | Updates actually sent |
| 7. Send | Network I/O pool | Frame, encrypt, batch, pace | Outbound packets |

Phases 4–7 of tick N overlap phases 1–3 of tick N+1 ([DR-003](#dr-003-server-tick-pipeline-and-concurrency) records how). Only phases 2–3 are serial. They must stay proportional to changes, not to population, and use at most about 25% of the tick at design load. That ceiling is a target to measure, not a fact.

Rules:

- World state has one logical writer. Parallel phases read immutable views and never lock world state. If measurement shows that phase 2 is the bottleneck, it can later be split by independent spatial partitions inside the same process, before any multi-process design is considered.
- Scripts read a consistent snapshot and write through commands, so script writes become visible one tick later. Hooks that must answer synchronously, such as validators, run on the world writer under a hard time budget and with a restricted API.
- Every phase has bounded queues and per-tick metrics (section 17.1). Overruns trigger the overload policy (section 17.2).
- Thread pools size to the host. A 32-player server on 2 vCPUs and a 2,048-player server on 32 hardware threads run the same binary.

### 4.2 Data layout and memory

- Hot components are stored column-wise per component type and indexed by a dense internal slot. A table maps the 64-bit entity reference to its slot. Each phase scans only the columns it needs.
- **Shared history, per-client revision numbers.** *(Amended by [DR-003](#dr-003-server-tick-pipeline-and-concurrency): the view stores a last-changed tick per field group instead of a ring of past values, and a history ring returns only if value-relative coding is adopted.)* Each entity keeps a bounded ring of recent component revisions. Per ghost, a client stores only the last revision it acknowledged as usable. A delta is computed from the history entry at that revision to the current state, and clients that acknowledged the same revision share the encoded bytes (section 9.3). Per-client memory is then proportional to relevant entities × a few integers, not × component size. If the acknowledged revision has left the ring, the client gets full state (section 9.2).
- Steady state does no heap allocation per packet or per entity update: per-tick arenas, pooled buffers, fixed-capacity queues.
- Every structure that grows with players, entities, subscriptions, or resources has a declared memory budget (section 10.1) and is reported by the server.

## 5. Engine adapter and feasibility contract

The adapter isolates build-dependent hooks, layouts, native calls, population behavior, and asset formats. Some build changes require adapter code changes; addresses stored in data files alone cannot absorb semantic changes.

Illustrative contract, not an existing API:

```text
EngineAdapter:
  identifyBuild() -> BuildFingerprint
  capabilities() -> CapabilitySet
  requestAssets(manifest) -> AssetTicket
  assetStatus(ticket) -> Pending | Ready | Failed
  spawn(entityDescription) -> LocalHandle
  despawn(handle)
  sample(handle, componentMask) -> SupportedState
  apply(handle, state, correctionMode)
  setSimulationMode(handle, mode)
  configurePopulation(regionPolicy)
  pollGameplayEvents() -> BoundedEventBatch
  nativeSync? -> ValidatedNativeSyncAdapter
```

The capability profile must describe movement modes, animation/task support, collision behavior for remote entities, damage interception, vehicle seats/attachments, asset loading, population suppression, and lifecycle cleanup. Hooks run on supported game threads and respect per-frame work budgets.

For scale, the profile must also report client-side limits, because these, not the server, cap how many players one client can see in full:

- Engine entity pool sizes (peds, vehicles, objects) and how much of each the framework may use.
- Measured cost per frame to spawn, update, and despawn a remote entity, on minimum and recommended hardware.
- Whether lightweight proxies are possible: cheap representations that are not full engine peds or vehicles, such as instanced meshes or simplified actors (section 8.4).

The client advertises an entity budget derived from these limits and its hardware tier. The server never sends more full-fidelity entities than that budget.

Required early proofs:

- Two real clients agree on player and vehicle identity and lifecycle.
- A remote representation can be updated without fighting the engine's own scripts or physics.
- Seat changes, entry/exit, respawn, and repeated destruction/recreation remain consistent.
- Ambient traffic can be controlled enough to prevent conflicting local collisions.
- Disconnects and adapter shutdown leave no orphan simulation producers.
- Entity pool limits and per-entity frame cost are measured, so the client entity budget is known before crowd design is finalized.

If the engine cannot support an operation, expose that limitation as a capability. A gameplay package requiring it must refuse activation or explicitly select a reduced feature mode.

## 6. Entity model, identity, and lifecycle

### 6.1 Identity and relationships

- `EntityRef = (worldSessionEpoch, entityNumber:u64)`. The number increases without reuse during a world session. The session epoch may be implicit on the wire after negotiation.
- Durable vehicles, characters, and properties have separate persistent IDs. Re-materializing one creates a new runtime entity reference.
- An entity reference is never a pointer, local engine handle, database row number, or client-supplied identity.
- Temporary client IDs are scoped to a connection and request ID, expire, and cannot authorize creation.
- Seats, attachments, trailers, occupants, and mission relationships form dependency graphs. Replication and handoff must preserve their invariants.

This replaces v0.1's fixed 20-bit slot / 12-bit generation layout.

**Wire encoding: per-connection ghost indices.** IDs are sent in every update, so they must be compact. Following the Tribes/Torque ghost model:

- When an entity enters a client's scope, the server binds it to a free *ghost index* for that connection, sized to the client's ghost budget (for example 10–11 bits for 1,024–2,048 ghosts). The binding travels in the reliable spawn record together with the full entity reference and subscription revision.
- State updates carry only the ghost index.
- An index is released only after the client acknowledges the despawn. The client records the server packet sequence at which each binding became active and drops state from older packets. A delayed update can therefore never land on a rebound index.
- Full entity references appear only in lifecycle, authority, and script-facing messages.

This keeps session isolation and reuse protection while costing about 10 bits per update instead of 64.

### 6.2 Component categories

| Component | Typical contents | Producer and validation |
|---|---|---|
| Transform / Motion | Position, orientation, linear/angular velocity, movement mode | Delegated producer; server accepts within the declared validation envelope |
| PedCore | Model, stance, weapon selection, accepted health/armor | Field-specific policies; damage outcomes remain server-controlled |
| PedAnimation / Tasks | Supported clips, phases, task transitions | Track A subset or validated Track B; unsupported tasks are explicit |
| VehicleCore | Controls, drivetrain indicators, lights, doors, siren | Driver/controller proposals plus server permissions |
| VehicleDamage | Visual damage and accepted mechanical state | Visual observations separated from server-approved gameplay effects |
| Appearance | Models, clothing, accessories | Server-approved assets; sent on change |
| ScriptState | Declared typed values | Explicit writers, readers, size limits, and lifetime |
| NativeSync | Supported native nodes | Build-specific schema and validation, never arbitrary blobs |

Components are schema-versioned. Physics-coupled state such as transform, velocity, and controller task state moves as an atomic simulation bundle. Separate field permissions do not imply that every field can safely have an independent physics controller.

### 6.3 Canonical and per-client lifecycle

Canonical lifecycle: `Allocated -> Active <-> Dormant -> Destroyed`.

Per-client lifecycle: `OutOfScope -> PreparingAssets -> SpawnPending -> Live -> StreamOut -> OutOfScope`.

Creation carries model, schema, revision, dependencies, and a usable initial state. The client acknowledges spawn readiness only after required assets and collision are ready. Buffer subsequent changes within limits or request a fresh snapshot; never buffer indefinitely.

Destroy messages carry a lifecycle revision. Retain tombstones for the session, or use a proven bounded-retention policy with a rejection watermark. Late updates for unknown/destroyed IDs cannot instantiate anything. Scope-exit and scope-reentry use subscription revisions so delayed messages cannot despawn a newly streamed-in instance.

Relationships use explicit unresolved-reference handling and deadlines. A passenger must not become live in a missing vehicle. Durable state survives ordinary stream-out; dormant state costs memory and baseline bookkeeping even when it produces no regular updates.

## 7. Authority, controllers, and handoff

### 7.1 Meaning of authority

| State | Canonical decision maker | Simulation/trust limit |
|---|---|---|
| Existence, ownership grants, world membership | Server | Client requests are proposals |
| Money, inventory, permissions, durable ownership | Server transaction logic | Never inferred from client state |
| Player locomotion | Server accepts/rejects samples | Client simulates; heuristics are not full physics verification |
| Vehicle/NPC motion | Server delegates a producer and validates reports | Actual engine simulation is client-side unless separately demonstrated |
| Damage | Server rules | Confidence depends on weapon, world, pose, and collision knowledge |
| Cosmetic effects | Local client where harmless | Cannot affect shared damage, visibility rules, collisions, or rewards |

Distinguish account ownership, resource ownership, shard authority, and temporary simulation control. None automatically grants the others. Anti-cheat may supplement validation but is not the consistency model.

### 7.2 Controller selection

Eligible controllers must have loaded the entity, share its world instance, advertise the required features, and remain within upload/CPU budgets. Prefer the actual driver for a vehicle, but allow a different tested policy for interaction groups or unsupported engine behavior.

Use normalized scores for RTT, proximity, recent rejection rate, and load. Evaluate v0.1's 30% improvement / two-second dwell as provisional hysteresis parameters. Forced migration can bypass hysteresis after timeout, disconnection, world transfer, or lost capability.

At scale, controllers are a shared resource. Each client has a controller quota: a maximum number of controlled entities and an upstream byte budget, scaled by its hardware tier and measured upload. Assignment spreads shared vehicles and NPCs across eligible clients instead of loading the nearest one. Entities with no eligible controller stay dormant or server-held rather than overloading one client. Reassignment work is rate-limited per tick, so a mass disconnect (for example a regional internet outage) cannot cause a migration storm.

### 7.3 Handoff state machine

1. Prepare candidate: send supported state/dependencies and proposed epoch; candidate acknowledges readiness without producing accepted simulation yet.
2. Commit at a server tick: capture the final accepted checkpoint for the coupled bundle, publish the new epoch and producer, and retire the previous grant. Send that checkpoint with the commit so preparation-time state cannot become the starting state by accident. Notify relevant observers.
3. The new producer applies the commit checkpoint before emitting updates. Accept reports only from that producer with the current epoch, valid sequence, and lease. Lease expiry uses server time; client clock claims cannot extend it.
4. On preparation failure, retain the old valid producer or select another. On lost producer, enter a documented temporary hold/coarse extrapolation mode.
5. On commit loss, resend idempotently; the old producer cannot regain authority by sending late packets.

The server stores the latest accepted state and a bounded validity period. A timeout does not magically provide server-side GTA physics. A temporary freeze or approximate motion is explicitly degraded behavior.

A 250 ms recovery objective starts after confirmed producer loss, not at an unknowable instant of network failure. Record detection latency and reassignment latency separately. Graceful and ungraceful failures need different expectations.

### 7.4 Client creation requests

Validate model, instance, position, permissions, resource quota, and request identifier. Return the same result for a retried accepted request. Speculative local previews must be non-authoritative and must not introduce shared collisions, damage, or rewards before acceptance.

## 8. Interest management, density, and streaming

### 8.1 Relevance policy

Start with a configurable 128 m XY spatial hash and explicit interior/portal information. Cell size and thresholds are tuning inputs, not GTA VI facts. Large objects require bounds covering their extent or expanded queries; origin-only lookup is insufficient.

Relevance combines world instance, distance, velocity/approach time, interaction graph, attachment/seat dependencies, interior connectivity, and script subscriptions. Check visibility authorization before relevance priority. Party membership can grant a low-rate status record without revealing the member's full entity across private instances.

Initial radius experiments from v0.1:

| Category | Candidate enter radius | Qualification |
|---|---:|---|
| Player | 600 m | Tighten representation by distance; preserve active interactions |
| Moving vehicle | 500 m | Extend prefetch by approach speed |
| Aircraft | 1,500 m | Coarse representation until nearer |
| Parked vehicle | 200 m | Wake/prefetch before potential interaction |
| Shared NPC | 250 m | Density and interaction budgets apply |
| Prop | 150 m | Large or mission-critical props may need more |

Begin with exit radius = 1.15 x enter radius and measure boundary churn. Interior portals may permit visibility across rooms; an interior ID alone is not a complete visibility rule.

**Computing relevance at scale.** Querying the grid from scratch for every client every tick is the classic hidden quadratic cost. Use two levels:

1. **Cell subscriptions (coarse).** Each client subscribes to the cells within its largest radius in its instance. The subscription changes only when the client crosses a cell boundary, with hysteresis. Entities publish changes into per-cell dirty sets, and those reach the cell's subscribers.
2. **Per-client filter (fine).** Distance tiers, class radii, authorization, and dependencies are re-evaluated for changed entities each tick, plus a full refresh per client every 200–500 ms. Full refreshes are staggered across ticks so they don't cluster.

Per-tick relevance cost is then roughly cell crossings + Σ(changed entities × subscribers to their cells). Dense hot cells are where that sum grows, and crowd level-of-detail (section 8.4) bounds it.

### 8.2 Rate and admission policy

| Tier | Candidate relevance | Candidate transform rate |
|---|---|---:|
| T0 | Within 50 m or actively interacting | 30 Hz |
| T1 | 50-150 m | 15 Hz |
| T2 | 150-400 m | 5 Hz |
| T3 | Beyond 400 m | 1 Hz / proxy summary |

These are scheduling inputs. Replication rate, interpolation delay, interaction accuracy, and bandwidth must be tuned together. A 100 ms interpolation buffer cannot hide one-second intervals for unpredictable nearby motion; distant summaries cannot remain collision-critical representations.

Treat 256 relevant entities as an initial budget experiment, not a rule that silently drops nearby players. Reserve capacity for occupants, attackers, approaching colliders, and dependencies. Reduce optional population/proxies first; if required interactions exceed capacity, use admission control or an explicit instance boundary. Report that a workload exceeds the supported density.

Script pins are permission-checked, instance-aware, bounded, and accounted against budgets. A global scoreboard uses a separate data subscription instead of making every player entity always relevant.

### 8.3 Streaming and dormancy

Coordinate network spawn, model/collision loading, and main-thread creation work. Prefetch ahead of fast movement and show progress when a required asset prevents safe entry. Never allow a player to enter an unloaded collidable world merely because a spawn packet arrived.

Dormant entities send no regular unchanged components to clients with acknowledged current state. Writes wake them. Re-entry, lost baselines, and new subscribers still require snapshots. Batch spawn and wake work to avoid a single-frame surge.

### 8.4 Crowd level-of-detail and density admission

Thousands of players spread over the map are cheap. Thousands in one place are not: no client can render or simulate them all as full engine entities, and the server's per-cell fan-out grows with the square of local density. Concentration is the real scale problem, so it gets a first-class policy.

The server assigns each entity a representation level for each client:

| Level | Representation | Typical use | Collision / interaction |
|---|---|---|---|
| L0 Full | Engine entity, full component sync at its tier rate | Nearby, interacting, within the client's entity budget | Yes |
| L1 Reduced | Engine entity, reduced animation/task vocabulary, lower rate | Mid-range when the budget is tight | Yes, at reduced fidelity |
| L2 Proxy | Lightweight representation that is not a full engine entity: position, heading, model, coarse animation state at 1–5 Hz | Distant crowds, spectators at events | No |
| L3 Aggregate | Per-cell summary: count, bounds, density, dominant models | Very distant or over-budget groups | No |

Rules:

- The protected interaction set (occupants, attackers, targets, likely colliders, dependencies) is always L0. Levels are assigned by priority within the client's advertised entity budget (section 5).
- An entity must be promoted to L1/L0 before it can enter collision or interaction range. Promotion is prefetched from approach speed, so nothing becomes collidable without warning.
- Aggregates are computed once per cell per tick and shared by all subscribers, so they cost almost nothing per client.
- **Density admission.** A server declares density caps per area or instance, such as the maximum number of players whose protected sets can overlap within 100 m. When an area hits its cap, the server applies an explicit policy: queue, overflow instance, or spectator-only (L2) admission, with a visible reason. It never silently drops participants who are already interacting.
- Large planned events (concerts, races, rallies) use an event instance: participants at L0/L1 and the audience at L2/L3.
- If F1 shows the engine cannot support L2 proxies, the client budget and density caps shrink accordingly. That is a measured product limit, not a hidden failure.

## 9. Replication protocol and transport

### 9.1 Transport selection and channels

Benchmark established secure transports against the channel requirements before choosing one. [DR-004](#dr-004-transport) records the benchmark and the decision: quinn. QUIC with unreliable datagrams is one candidate class; [RFC 9221](https://www.rfc-editor.org/rfc/rfc9221.html) defines that extension alongside reliable streams (implementations to evaluate include msquic and quinn). A maintained game-oriented UDP transport is another candidate, such as Valve's [GameNetworkingSockets](https://github.com/ValveSoftware/GameNetworkingSockets), which also supports relayed connections. Document licensing, platforms, congestion behavior, latency, and implementation cost in a decision record.

Scale adds selection criteria: CPU per packet at 50,000–100,000 packets per second per server, memory per connection at 2,000–4,000 connections, support for batched socket I/O (section 9.6), and compatibility with a relay network that hides server addresses (section 18.3).

Required properties include authenticated sessions, encryption, replay protection, address validation, congestion control, pacing, path/MTU handling, bounded reassembly, and reconnect behavior. Do not prescribe a home-grown X25519/AEAD handshake from a few primitive names.

| Logical channel | Semantics | Limits |
|---|---|---|
| State | Unreliable, sequenced by entity/component revision | Supersede stale state; no reliable backlog |
| Lifecycle / authority | Reliable, idempotent, ordered within the affected object/dependency domain | Reserved capacity and bounded queue |
| Gameplay commands/events | Reliable with explicit ordering domain, request IDs, expiry, and application acknowledgment | Authorization and per-resource quotas |
| Appearance / metadata | Reliable, independently scheduled | Bounded size/reassembly; no blocking of authority changes |
| Bulk content | Separate HTTPS transfers | Admission and download budgets; do not compete in a gameplay reliable queue |

Use a conservative initial datagram size near 1,200 bytes where supported by the selected transport/path. Define whether this is UDP payload, transport frame, or application payload; subtract headers accordingly. The send scheduler may emit several paced datagrams per tick. Large messages use a bounded reliable path rather than unbounded fragmentation.

Avoid one globally ordered reliable channel. A delayed script response must not block ownership transfer. Reliable delivery lasts only while a connection and its budgets remain viable; expiry, rejection, or disconnect is explicit. Durable commands recover through persistence, not infinite retransmission.

### 9.2 Snapshots, baselines, and acknowledgments

- Begin with a 30 Hz world tick. Packet scheduling is paced independently from world updates.
- Negotiate protocol version, schemas, required adapter capabilities, and resource manifest hash before entering a world.
- Each usable state has an entity/component revision, tick, authority epoch where relevant, and baseline identifier.
- The receiver acknowledges state only after decoding and retaining the baseline. Transport packet receipt alone is not proof of usable application state.
- Maintain bounded per-client baseline history; use a full component snapshot when a baseline is unavailable, expired, or invalidated by stream-in/schema change.
- Permit explicit baseline reset/resync. Never apply a delta to a guessed state.
- Bound unacknowledged spawn state, outstanding requests, dictionaries, and queued dependent updates.

A fixed 32-bit acknowledgment mask is not mandatory. Select acknowledgment range/window behavior appropriate to the packet rate, RTT, reordering, and recovery needs of the chosen transport. Loss inference is provisional; delayed packets can still arrive.

### 9.3 Scheduling and shared serialization

Accumulate priority using relevance, interaction urgency, and time since last useful delivery. Reserve budget for lifecycle changes and critical interactions. Split large components or route them through the bounded reliable path so they cannot permanently fail to fit.

Priority accumulation is a fairness aid, not proof that every entity can be served under overload. Track maximum state age, admission failures, and per-class deadline misses. Lost reliable records are retransmitted; stale movement is superseded; unavailable baselines trigger recovery.

Cache encoded deltas only when entity/component revision, baseline, schema, visibility mask, quantization profile, and sync track match. Share serialization before per-connection encryption, never private values across recipients. Bound cache memory and compare its CPU benefit with hit rate.

### 9.4 Encoding experiments

| Field | Candidate | Required safeguards |
|---|---|---|
| Position | Sector coordinates plus local fixed-point offsets | Explicit XY/Z range, origin, precision, and overflow escape |
| Ped orientation | Heading where sufficient | Full orientation for supported swimming/falling/attachment modes |
| Vehicle orientation | Smallest-three quaternion | Normalize; measure angular error and collision impact |
| Linear/angular velocity | Quantized components with wide escape | No silent clamping of legitimate fast motion |
| Model / animation | Negotiated dictionary | Acknowledge dictionary entries before use; bound size |
| Flags / enums | Bit-packed with versioned definitions | Reject invalid values and non-finite numeric inputs |

Do not freeze v0.1's 64-bit position claim until sector count, height range, and coordinate conventions are known. With 12 signed bits at 0.05 m/s, a velocity axis covers approximately -102.4 to +102.35 m/s; faster aircraft or impulses require a wider representation.

### 9.5 Bandwidth efficiency

At thousands of players, bandwidth is both a playability limit and the operator's largest running cost (section 10.2). Techniques in expected order of payoff, each kept only if captures show its gain:

1. **Send on divergence (dead reckoning).** Sender and receiver run the same extrapolation model for each motion component. The server sends an update only when the receiver's prediction would differ from the accepted state by more than a tolerance. The tolerance scales with distance tier and entity class (centimeters at T0, meters at T3), with a maximum interval as a keepalive. Straight-line driving, standing, and sitting players then cost close to nothing.
2. **Compact identifiers.** Per-connection ghost indices (section 6.1) and acknowledged dictionaries for models and animations.
3. **Precision by distance.** Quantization profiles per tier: fine near the player, coarse far away. A profile change counts as a baseline change.
4. **Field-level change masks.** Group fields that change together so one bit covers each group; send nothing for unchanged components.
5. **Packing and header amortization.** Pack many entities and channels into each datagram. Piggyback acknowledgments. Skip empty ticks. Keep transport and security overhead per datagram visible in accounting.
6. **Entropy coding.** Evaluate static per-field models trained on gameplay captures (in the style of Quake 3's static Huffman tables) against general-purpose compression with a trained dictionary. Adopt only if the CPU per byte saved is worth it at design load.
7. **Adaptive rate.** The per-client budget follows that client's congestion estimate. The tier rates in section 8.2 are ceilings, not commitments.

Every byte is attributed to a channel, component, entity class, and resource. Bandwidth regressions fail CI like CPU regressions (invariant 11).

### 9.6 Server network I/O

At 2,048 players and 30 Hz, the server sends at least 61,440 datagrams per second, and more when budgets allow several datagrams per tick. Per-packet system call overhead then matters:

- Batch receives and sends: `recvmmsg`/`sendmmsg`, UDP generic segmentation and receive offload (GSO/GRO) on Linux, and Registered I/O on Windows. Evaluate `io_uring` where available.
- Shard sockets across I/O threads (`SO_REUSEPORT` on Linux) and keep each connection on one I/O thread.
- Use hardware-accelerated AEAD (AES-GCM with AES-NI, or ChaCha20-Poly1305 where AES acceleration is absent) as provided by the chosen transport. Encryption happens after shared serialization (section 9.3).
- Pace sends with a timer wheel instead of bursting every client at the tick boundary. Bursts cause loss at hosting providers' rate limiters.
- Measure packets per second per core and CPU per megabit, and publish them with each capacity profile.

## 10. Performance targets and honest budgeting

This section uses two kinds of numbers, and they must not be confused:

- **Design targets** are what the architecture must be capable of. The continuous scale track enforces them with headless clients from F2 onward (section 19.2).
- **Certified capacity** is what the project publishes, for named hardware, game build, scripts, and density, after real-client tests (section 10.3).

No capacity, latency, fidelity, or patch-recovery figure has been achieved by this document.

### 10.1 Design targets and budgets

| Dimension | Design target | Certification requirement |
|---|---|---|
| Players per server process | 2,048 for dispersed and mixed play; 4,096 stretch for dispersed play | Published per profile: density, hardware, scripts, fidelity, network conditions |
| Reference large host | One commodity dedicated server: 16 cores / 32 threads, 64 GB RAM, 1 Gbps unmetered | Publish the actual hardware with each profile |
| Small-server floor | 32 players on 2 vCPU / 4 GB RAM | Measure idle and loaded CPU and memory |
| World tick | 30 Hz default; 20 Hz option for the largest servers | p50/p95/p99 tick time; no sustained backlog |
| Serial phases (Apply + Seal) | ≤ 25% of the tick at design load | Measured at 1× and 2× design load |
| Framework CPU, excluding scripts | ≤ 50 µs per player per tick across all phases: about 3 cores at 2,048 players and 30 Hz | CI regression budget, plus published per-profile figures |
| Framework memory, excluding scripts and content | ≤ 1 MB per connected player (about 2 GB at 2,048) | Reported per structure (section 4.2) |
| Registry size | 50,000 logical records; inactive records cost no per-tick CPU | Separate inactive records from active physics, scripts, and subscriptions |
| Per-client relevance | Client-advertised L0/L1 budget (256 as a starting experiment), plus L2/L3 proxies and aggregates | Demonstrate safe admission at concentrated density |
| Downstream per player | Typical play ≤ 128 kbps; dense play ≤ 256 kbps sustained; bursts ≤ 1 Mbps | Measure full gameplay network cost over defined windows |
| Upstream per player | Ordinary player ≤ 32–64 kbps | Controllers have separate quotas (section 7.2) |
| Network conditions | Qualify 50/100/150/200 ms RTT plus loss/jitter | 400 ms is a stress case; do not promise normal interaction quality |
| Patch recovery | Minimize affected surface and diagnose failures | Measure actual changes; no hours/days guarantee |

The CPU and memory figures are budgets to design against, not predictions. If measurement shows a budget is unrealistic, change it in a decision record. Do not quietly exceed it.

### 10.2 Operator cost model

Most servers will be hosted by communities paying their own bills, so bandwidth per player is directly hosting cost per player. Gameplay egress at the typical-play target of 128 kbps per player:

| Concurrent players | Gameplay egress | Monthly transfer if sustained 24/7 |
|---:|---:|---:|
| 128 | 16.4 Mbps | 5.3 TB |
| 512 | 65.5 Mbps | 21.2 TB |
| 2,048 | 262 Mbps | 84.9 TB |

Dense play at 256 kbps doubles these figures. Monthly figures are upper bounds, because average concurrency is below peak. Voice comes on top of this. As an assumption to measure, it adds about 20–60 kbps per listener depending on talk density and the cap on audible streams (section 16.3), or roughly 40–120 Mbps at 2,048 players.

Consequences:

- A 2,048-player server needs an unmetered port of roughly 1 Gbps class. On metered cloud egress, bandwidth would dominate the hosting bill. Every efficiency technique in section 9.5 is a direct cost reduction for operators.
- The server reports bandwidth per player, per resource, and per component, so operators can size hosting and find expensive scripts.
- Publish a hosting guide with these figures, updated from measured profiles rather than this model.

### 10.3 Certification ladder

| Step | Real players | Headless load | Gate |
|---|---:|---:|---|
| C1 | 32 | 512 | F3 |
| C2 | 128 | 2,048 | F6 |
| C3 | 512, via public stress tests | 4,096 | F6 |
| C4 | 1,024, via public stress tests | 4,096 | F6 |
| C5 | 2,048, via public stress tests | 8,192 | F6 |

Headless load runs at about twice the real-player step, to show headroom in the server core. Real-player steps above 128 need organized public stress tests. Plan them as product events, with crash and telemetry collection, rather than relying on internal testers. Each step publishes a frozen profile (section 19.1). A server may advertise only capacity backed by a certified profile for comparable hardware and density.

### 10.4 Worked estimate retained from v0.1

```text
20 entities x 30 Hz + 40 x 15 Hz + 60 x 5 Hz + 30 x 1 Hz
= 1,530 entity updates/second

At an assumed 14 bytes/update:
1,530 x 14 = 21,420 bytes/second = 171,360 bits/second
```

This is component payload arithmetic, not a measured wire budget. The 14-byte average must be demonstrated and must declare whether IDs, masks, and revisions are included. Add transport/security headers, acknowledgment traffic, lifecycle changes, dictionaries, appearance, script events, baseline resets, retransmissions, and congestion behavior. Report voice and content separately and also show total client network demand.

At 30 datagrams/second and 1,200 bytes/datagram, even the raw datagram ceiling is only 288 kbps; a 1 Mbps burst needs multiple paced datagrams, not exactly one packet per tick. Controller upstream must include every assigned vehicle/NPC, so a universal 64 kbps cap is not credible without assignment budgets.

For 1,024 clients averaging 256 kbps downstream, aggregate gameplay egress alone is 262.144 Mbps before separately budgeted services. Memory also grows with subscriptions, baseline history, native state, and caches, not just entity count. Publish those costs alongside CPU time.

The estimate assumes every relevant entity sends at its tier rate. With send-on-divergence (section 9.5), predictable motion sends far less often, so the update count is expected to be lower in practice. The 128 kbps typical-play target depends on that saving and must be confirmed with captures.

## 11. Movement, combat, and collisions

### 11.1 Local motion and corrections

The local player simulates immediately and sends sequenced inputs plus relevant state samples. The server validates movement mode, permitted transitions, speed/acceleration envelopes, instance membership, and available world constraints. It records acceptance/rejection reasons.

Heuristic validation is not authoritative re-simulation. Coarse geometry does not capture every dynamic door, destructible, vehicle, or animation displacement. Declare the validation level per server/gameplay mode rather than implying full protection.

Full input replay requires the ability to snapshot and restore all relevant engine state and re-run inputs safely. Until demonstrated, use authoritative accepted-state corrections with bounded visual blending; do not claim deterministic replay for GTA physics. Keep corrected simulation state and visual smoothing distinct so a smooth visual offset cannot corrupt collision state.

### 11.2 Remote motion

Use timestamped interpolation with an adaptive, bounded delay based on send rate, jitter, and loss. A roughly 100 ms buffer is only an initial T0/T1 experiment. Choose separate policies for distant proxies.

Evaluate Hermite interpolation for vehicles when velocity is reliable. Cap extrapolation by entity type and uncertainty; 250 ms is an experiment, not permission to move blindly through obstacles. On prolonged loss, mark stale state and enter the documented fallback.

Remote entities need a tested collision mode. A purely kinematic visual proxy does not produce correct two-way impacts with a local vehicle, and simply blending its position does not fix that. Engine behavior decides whether a particular remote mode is usable.

### 11.3 Vehicle interactions are an early research gate

Do not resolve collisions by choosing whichever controller has lower RTT. That neither establishes a physically valid outcome nor handles asymmetric local contacts fairly.

Prototype these alternatives before selecting a supported driving mode:

| Candidate | Potential benefit | Main unresolved cost |
|---|---|---|
| Framework state sync with bounded corrections | Available with a smaller engine contract | Divergent contact simulation and visible correction |
| Temporary controller for a small interaction group | One producer for coupled physical state | Driver input delegation, added latency, and merge/split stability |
| Validated native synchronization | May preserve more engine contact/task state | Adapter effort, build sensitivity, and validation gaps |
| Reduced collision rules for specific modes | Simpler, explicit behavior | Changes gameplay; unsuitable as an undisclosed default |

Any interaction-group experiment needs bounded size, atomic ownership epochs for coupled state, and stable merge/split rules. The driver-preference rule is subordinate to the selected, tested physics policy.

Test head-on impacts, side swipes, pileups, trailers, vehicle entry during motion, passengers changing seats, and driver loss mid-contact. Record positional/velocity divergence, correction frequency, and perceived control latency. If realistic collisions cannot be demonstrated, do not claim seamless driving or high-fidelity racing support.

### 11.4 Combat and lag compensation

Maintain bounded server-time history of accepted shooter/target poses and relevant world state. The client submits a shot request and sequence; it never chooses a target hit or authoritative damage.

Validate weapon ownership, ammunition, fire cadence, origin near the accepted muzzle, aim constraints, world/instance, life state, and duplicate requests. Estimate shot time from synchronized server/client clocks and observed timing; clamp untrusted timestamps to an allowed window. Account for the server-approved presentation delay once, rather than blindly subtracting a client-supplied interpolation value.

A candidate rewind maximum is 200 ms, with a bounded history ring and an explicit fairness policy. The final limit depends on measured hit quality and gameplay rules. Rewind tests need occlusion, dynamic blockers, instance changes, respawns, attachments, and clock manipulation, not just capsule intersections.

Without adequate collision/pose data, declare limited validation and restrict competitive claims. Capsules are approximate hitboxes. Hitscan, projectiles, explosions, melee, and vehicle damage need separate rules; a moving projectile that persists across ticks should be an entity or equivalent persistent simulation record, not only a transient event.

## 12. Track A and Track B compatibility

### 12.1 Track A: framework-defined state

Track A defines explicit components for supported motion, appearance, vehicle controls, damage representation, and a limited animation/task vocabulary. It reduces dependence on native network formats but still depends on a working spawn/read/apply adapter.

Track A is not automatically full-fidelity. Ragdolls, complex AI tasks, deformation, attachments, and animations may require additional mapped state or an explicitly reduced mode. Passing Track A tests is a prerequisite for calling it a viable fallback.

### 12.2 Track B: validated native state

Track B is optional per feature and entity type, not a bypass around canonical state policy. Require:

- An exact supported build fingerprint and versioned node schema.
- Bounds on node counts, sizes, nested structures, asset references, and resource use.
- Server checks for producer, authority epoch, allowed state transitions, and gameplay permissions.
- Clear ownership of each field: a native blob cannot overwrite server-approved health, identity, or world membership.
- A declared mapping between native state and canonical components, with one active producer/encoding policy for each field.
- Parser fuzzing, malformed-state rejection, and measured bandwidth/CPU cost before activation.

Unknown, incompatible, or unvalidated native payloads are rejected. Do not forward them opaquely to game clients.

### 12.3 Negotiated fallback and patch recovery

A resource manifest declares required features, acceptable reduced modes, and build constraints. A server advertises a tested feature set, and joining clients must support it.

Switching a live entity between tracks requires a coordinated checkpoint, capability confirmation, epoch/revision change, full state refresh, and baseline invalidation. If required state cannot be represented, pause/recreate the entity safely or stop the affected resource. An automatic downgrade that discards task or physics state is not seamless recovery.

After a game update, identify the changed build, run adapter smoke tests and representative gameplay scenarios, then publish a supported profile. Preserve rollback paths and separate client/resource updates. Neither track guarantees recovery within hours or days.

## 13. Shared population and world state

### 13.1 Population modes

| Content | Default treatment | Constraint |
|---|---|---|
| Persistent characters, owned vehicles, property | Durable server records with streamed runtime entities | Scope changes never delete durable ownership |
| Nearby traffic, police, mission NPCs, collidable pedestrians | Canonical shared identity and assigned simulation | Players in an interaction see the same participant |
| Distant ambience and harmless particles | Local cosmetic representation | Cannot block, damage, reward, or alter shared outcomes |

Each population region has server-approved spawn rules, quotas, and lifecycle. A seed can help produce a canonical spawn schedule, but statistically similar independent crowds do not create shared identity or collision consistency.

Shared population is budgeted together with players. Where players are dense, shared NPC and traffic quotas shrink, because the players are the crowd. This keeps each client within its entity budget and keeps controller quotas balanced. Where players are sparse, quotas grow back toward the server's configured density. Shared population is only maintained near players; empty regions hold no active shared NPCs.

If the engine cannot suppress or isolate local gameplay population, that is an adapter blocker for coherent shared traffic. Do not conceal it behind a promotion feature.

### 13.2 Population promotion as a later optimization

Visual-only distant proxies may become shared entities before entering the interaction horizon. The server reserves a canonical identity, arbitrates concurrent requests, prepares shared assets, and tells nearby clients which cosmetic representation to replace.

Promotion must complete before shared collision or damage. Test duplicate requests, simultaneous approaches, disconnects, and proxies with no stable cross-client correspondence. Until a safe identity/replacement protocol exists, use shared population in interactive areas and disable promotion.

### 13.3 World data and state services

Keep accepted time/weather, mission phases, doors, persistent objects, and relevant environmental changes under explicit world/instance policy. Not every visual detail needs replication, but anything used by gameplay rules needs an agreed representation.

An optional versioned world pack may provide simplified collision, portals, and navigation information through a verified tooling path. Bind it to a game build and content manifest and expose missing data as a capability limit. Static data cannot validate dynamic obstacles by itself; extracted data availability and processing cost remain unproven.

## 14. Resource platform, SDK, and UI

### 14.1 Manifest and dependency contract

Each resource declares version, API range, dependencies, client/server/UI entry points, supported builds/features, permissions, quotas, and state migration hooks. Resolve dependencies into a lockfile and hash-addressed deployment manifest. Detect cycles, incompatible versions, and missing features before activation.

**Scripting language: Lua, using the [Luau](https://luau.org/sandbox) dialect (decided; see DR-002).** Large community servers commonly run hundreds of resources, so the runtime was chosen for low per-resource overhead, sandboxing of untrusted code, and the ability to interrupt runaway scripts. Familiarity also counts: most of the existing community writes Lua for FiveM.

| Runtime | Role |
|---|---|
| Luau | All gameplay scripts, on server and client. One VM per resource, sandboxed, with time and memory budgets |
| TypeScript/HTML/CSS | Browser UI (section 14.4), the web administration panel, and tooling. Not a gameplay scripting language |
| WebAssembly with fuel metering (for example wasmtime) | Possible later route for compiled languages (C#, Rust, Go); needs its own decision record |

Generate Luau type definitions for commands, events, and components from the shared schemas, and TypeScript definitions for the UI bridge. Familiar FiveM-style concepts can ease migration; binary compatibility, native compatibility, and drop-in script compatibility are not promised. Luau derives from Lua 5.1 with extensions, while FiveM uses a Lua 5.4 variant, so existing scripts need porting. A migration guide covers the differences (section 18.5).

Illustrative SDK intent:

```lua
-- Proposed API only: the handler's identity comes from the authenticated session.
server.command("vehicle.purchase", PurchaseRequest, function(ctx, request)
  return purchases.execute({
    accountId = ctx.accountId,
    requestId = request.requestId,
    listingId = request.listingId,
  })
end)

-- Price, balance, eligibility, and ownership are resolved and committed server-side.
-- purchases.execute yields this coroutine while storage works; the scheduler
-- resumes it before world state is changed.
```

### 14.2 Permissions and isolation

- Distinguish authenticated network commands, server-local events, UI messages, and inter-resource exports.
- Validate schemas, limits, authorization, and routing at every boundary. Unpredictable event names are not security.
- Declare script-state writers and readers, including owner-only/private data and persistence lifetime.
- Meter CPU, memory, network traffic, entities, timers, event handlers, and browser work by resource.
- Provide explicit, restricted filesystem and network capabilities. Client packages cannot access server secrets.
- Deny arbitrary client native plugins. Treat server native extensions as separately trusted operator-installed code.

A shared event loop or language runtime is not a security or crash-isolation boundary by itself. The baseline is one sandboxed Luau VM per resource, with interrupt-based deadlines and memory limits (DR-002). Verify that this satisfies the intended trust model, and use worker processes where a resource needs stronger crash isolation. A resource that can block the only world thread indefinitely cannot be described as safely isolated.

### 14.3 Lifecycle and upgrades

Track ownership of resource-created entities, subscriptions, timers, UI, and temporary state. Stop/restart removes or explicitly transfers them. Durable records are not deleted simply because a resource stops.

Use development hot reload where supported. Production upgrades need quiescing, version pinning, state migration, and a recovery plan. Do not promise arbitrary stateful hot replacement or automatic database rollback. Stage migrations, preserve backups, and validate both upgrade and rollback compatibility.

### 14.4 Browser UI

Use a constrained bridge with typed messages, size/rate limits, navigation/network restrictions, and origin separation. The UI requests gameplay actions; it cannot grant money or permissions. Profile UI memory, frame time, rendering, and focus/input behavior. Prefer bounded/shared UI infrastructure over an unlimited browser instance for every resource.

### 14.5 Script APIs designed for scale

On large servers, scripts usually exhaust CPU before the framework does (section 2.4). The SDK makes the efficient pattern the easy one:

- **Spatial queries and area events instead of polling.** Areas, proximity, and "players near X" are answered from the server's spatial index. `onEnter`/`onLeave` events replace per-frame distance checks over every player.
- **Change subscriptions instead of tick loops.** Scripts subscribe to component or state changes with filters, and the host calls them only when something changes.
- **Broadcast through the interest system.** "Send to players near X" and "send to this group" encode once and fan out through replication, instead of a script looping over players and sending one message each.
- **Coalesced timers.** Timers run on the scheduler with a minimum resolution. Many per-player timers batch into one scheduler entry.
- **Asynchronous I/O only.** Database and HTTP calls never block the world writer; results resume through the scheduler (section 14.1).
- **Per-resource budgets with an always-on profiler.** CPU per tick (warning, then interruption), memory, entities, timers, and network bytes are enforced per resource. Cost is attributed by resource and function, with history, so operators can find the script that degrades their server.
- **Lint rules for known anti-patterns**, such as iterating over all players every tick, unbounded state writes, or per-frame client-to-server events.

Illustrative intent, not an existing API:

```lua
-- Proposed API only.
local garage = world.area.sphere(vector3(120, -450, 30), 25)

garage:onEnter(function(player)
  player:notify("Entering the garage")
end)

-- One encode, delivered by the interest system to players within 150 m.
world.broadcastNear(position, 150, "fx.explosion", { kind = "vehicle" })
```

## 15. Persistence and transaction correctness

Separate transient world state from durable character, inventory, vehicle, and property records. Materialized game entities are views of durable identity where applicable.

For a purchase or item transfer:

1. Authenticate the actor; validate the request shape, permissions, and bounded request ID.
2. Resolve canonical prices, balances, stock, and ownership server-side.
3. In one storage transaction, enforce constraints, record the idempotency outcome, change the relevant records, and write an outbox/change record.
4. Acknowledge durable success only after commit. If the connection fails, retry returns the recorded outcome for the same actor/request/payload.
5. Apply committed changes to the world through the scheduler; replay unprocessed change records after a crash. Consumers deduplicate application by change ID.

Bind idempotency keys to actor, command, and payload hash. Reject reuse with a different payload. Define retention and request-expiry rules so an expired key cannot silently permit an old command to be re-executed. Concurrency constraints must prevent simultaneous purchases or transfers from duplicating ownership.

Do not claim network-wide exactly-once delivery. The goal is a single durable effect per accepted command under a documented retry contract. High-frequency motion need not be persisted each tick; important transitions and periodic checkpoints have separate policies.

On database outage, stop accepting affected durable commands or return explicit pending/retryable outcomes backed by durable intent. Never show committed rewards based only on an in-memory queue. Existing movement can continue only within a declared degraded mode.

Provide operator-visible transaction history, recovery status, backups, restore drills, and reconciliation for durable objects that failed to materialize.

### 15.1 Persistence at scale and for small operators

- **Durability classes.** *Transactional* covers money, items, ownership, and purchases: committed before acknowledgment, as above. *Checkpointed* covers position, vehicle condition, and stats: batched write-behind every N seconds and on significant transitions, with a bounded loss window that the server declares. *Ephemeral* state is never written.
- **Write batching.** Checkpoints from many players are coalesced into a few batched statements per interval, not one write per player per event. At 2,048 players, 60 s checkpoints amount to about 34 player writes per second, which is easy if batched and wasteful if every event becomes its own round trip.
- **Connection discipline.** Use a bounded connection pool, with backpressure into the durable command queue instead of unbounded parallel queries from scripts.
- **Defaults by size.** An embedded database (for example SQLite in write-ahead-log mode) is the zero-configuration default, so a hobby server needs no separate database. An external database (for example PostgreSQL) is the documented path for large servers. Both sit behind the same persistence API and pass the same transaction test suite.
- **Hot data stays in memory.** Online players' durable state is cached on the server and changed through the transaction service, so reads in gameplay code never wait on the database.

## 16. Join flow, content, identity, and voice

### 16.1 Connection and reconnect

1. Discover/direct-connect to a server and inspect its identity, requirements, and content size.
2. Check game build, protocol, schema, resource lockfile, and adapter capabilities.
3. Authenticate with short-lived server/audience-bound credentials; reserve a bounded slot with expiry.
4. Fetch and verify missing content; resume interrupted downloads without extending reservations forever.
5. Prepare spawn assets and obtain a consistent world snapshot at revision/tick N.
6. Apply subsequent changes after N using bounded buffering and resnapshot on overflow.
7. Enter gameplay after dependencies and collision are ready.

Failures show a concrete reason and retry path. Reconnect uses expiring, server-bound recovery credentials, retains only valid session state, and fences the previous connection before admitting a replacement. A second connection cannot create another live character for the same active session.

Treat identity-provider outages and server-browser outages separately from already active sessions. A full account platform is not an engine milestone; development can use explicit local identities while preserving the authenticated-session interface.

### 16.2 Content delivery

Use immutable content hashes, resumable HTTPS downloads, bounded cache quotas, staged verification, and atomic installation. Trust a manifest through an authenticated server/update channel; a hash alone proves content identity, not author trust. Sign framework updates and adapter packages.

Validate archive paths, file types, asset sizes, decompression limits, and engine-facing references before activation. Content-addressed caching can deduplicate identical public files, but execution permissions and server-specific configuration remain separate. A server publishes a complete versioned manifest rather than replacing files in place during joins.

Serve only custom packages and references needed by the supported install; this design does not require bundling base game executables/assets. Never distribute server entry points, database credentials, tokens, or private configuration in client archives.

### 16.3 Voice

Voice has a separate processing/network budget but shares authenticated player identity and authoritative world membership. Spatial indexing can accelerate recipient selection; final routing must enforce instance, proximity, radio permissions, mute, and channel rules.

Clients may request to join a radio or transmit; the server grants eligibility. Revoke stale grants on disconnect, role change, or instance transfer. Sending audio to unauthorized clients and relying on their local mute controls is not privacy enforcement.

Use a proven real-time voice stack and codec integration after benchmarking. Voice failure should report degraded audio while leaving world simulation operable.

At thousands of players, voice can rival gameplay traffic (section 10.2). Design it as selective forwarding:

- The server forwards encoded packets and does not mix them, since mixing thousands of streams costs too much CPU.
- Cap the number of streams audible at once per listener (4–6 as a starting experiment), chosen by proximity, radio priority, and speech activity.
- Use discontinuous transmission so silence costs almost nothing. Use lower bitrates for radio and distant speakers.
- Reuse the cell subscriptions from section 8.1 to select recipients.
- Allow the voice service to run as a separate process or host, so its egress and CPU don't compete with the world tick. Measure proximity transitions, radio contention, packet loss, CPU cost, and device handling with real users. Account for voice in total network demand and test gameplay/content contention on the same connection.

## 17. Operations, failure recovery, and later scaling

### 17.1 Observability and administration

| Surface | Required evidence |
|---|---|
| Client overlay | RTT/loss/jitter, interpolation delay, correction count, baseline resets, entity/assets pending, resource/UI frame cost |
| Server metrics | Per-phase pipeline percentiles (section 4.1), CPU/memory per structure, queue depth, state age/deadline misses, bytes by channel/component/resource and per player, packets per second per I/O thread, encoding-cache hit rate, migration failures |
| Resource profiler | CPU per tick, memory, entities, timers, and network bytes per resource and function, with history and budget violations (section 14.5) |
| Entity inspector | Identity, lifecycle/subscription revisions, producer/epoch, last accepted sample, relevance decisions, dependencies |
| Transactions | Actor/command/request correlation, commit outcome, change publication, deduplicated recovery |
| Operations | Resource/config versions, build profiles, crash reports, rejected-action reasons, administrative audit |

Use permissioned administration, versioned configuration, health/readiness endpoints, graceful drains, backup/restore procedures, and redacted diagnostics. Record network sessions and accepted decisions for replay where useful, with bounded retention. Protocol replay is not deterministic replay of GTA physics and cannot alone validate visual outcomes.

### 17.2 Bounded overload behavior

Apply degradation in this order, respecting gameplay requirements:

1. Reduce optional distant updates, cosmetic work, and nonessential content concurrency.
2. Reduce shared population creation and optional resource work; retain existing critical interactions.
3. Apply per-resource and per-client backpressure; reject new optional requests with explicit reasons.
4. Stop admitting players or starting new instances/resources that exceed capacity.
5. Drain or disconnect a stalled connection if critical queues cannot make progress; recover durable commands from storage.

Do not silently remove nearby colliders or participants to meet an entity cap. Reserve authority/lifecycle capacity but do not claim reliable delivery can be guaranteed through indefinite overload or disconnection.

Time dilation is excluded from baseline operation. It would require verified control over engine physics, AI, animations, input timing, combat clocks, scripts, and voice presentation. Slowing only interpolation is insufficient, and time dilation does not fix network congestion.

### 17.3 Instancing and regional simulation

Instancing is supported as explicit world membership for missions, interiors, races, or server-defined sessions. Keep social groups together when policy allows. Moving an existing crowd into invisible layers is not a transparent solution to a shared public event; instance transitions need a visible gameplay policy and transactional transfer of occupants/dependencies.

Regional multi-process simulation is deferred. The single multi-core process (section 4.1) is the path to 2,048 players. Consider regions only when certified profiles show that one process cannot meet product needs, for example beyond 4,096 dispersed players, or when world-writer time and script CPU cannot be reduced further. A later design needs one authoritative shard per entity/bundle, neighboring read-only ghosts, fencing and ownership transfer, crash recovery, interaction-group handling across borders, global service contracts, and cross-region script semantics.

A persistent client gateway can avoid reconnects, but cannot by itself hide simulation discontinuities. Derive overlap width from speed, maximum entity extent, prefetch time, and handoff latency rather than assuming a fixed 200 m zone suffices. Prove a fixed two-region boundary before dynamic resizing.

## 18. Platform for operators and developers

"Thousands of servers" is a platform problem as much as an engine problem. Most operators will be communities without dedicated operations staff. Most players will join servers they have no particular reason to trust.

### 18.1 Server distribution and hosting

- One self-contained server binary per OS (Linux x86-64 first-class, Windows supported, ARM64 to evaluate later), plus an official container image. No runtime dependencies beyond the OS.
- `dotsix-server init <template>` produces a working server from a template (freeroam, racing, roleplay base) in minutes. Configuration is versioned text.
- The same binary spans the small-server floor and the design target (section 10.1). A hosting guide publishes measured profiles and the cost model (section 10.2).
- A built-in web administration panel covers players, resources, the live profiler, bans, backups, and configuration history. Metrics export uses a standard format (for example OpenTelemetry or Prometheus), so operators can use existing tooling.
- Release channels (stable/beta), with a compatibility window: a server release accepts at least the current and the previous client protocol, so players and operators don't have to update in lockstep.

### 18.2 Discovery and server browser

- Servers register through heartbeats signed with a server key. The discovery service verifies reachability with a challenge before listing.
- Player counts come from authenticated sessions the platform can attest, not only from the server's own report. Unverifiable counts are marked as such, which removes the incentive to fake population for ranking.
- Listings carry mode, tags, language, content rating, required download size, and certified capacity profile.
- Registrations are rate-limited, and there is a documented delisting and abuse-report process.

### 18.3 DDoS resilience and relays

Community game servers are frequent DDoS targets.

- Offer an optional relay network. Clients connect through nearby relays using short-lived relay tickets, the server's address is never published, and the server can firewall to relay ranges only.
- Relays forward traffic that stays encrypted end to end, where the chosen transport supports it (section 9.1). Relays cannot read or forge gameplay.
- Measure the latency relays add and route through the nearest one. Who pays for relay capacity is an open decision (section 21).
- Servers without relays get a documented hardening guide: rate limits, connection-attempt cost, and provider-level protection.

### 18.4 Identity, bans, and player safety

- The platform account issues short-lived, audience-bound tokens per server (section 16.1). The server receives a stable per-server player ID. Identifiers that correlate a player across servers are exposed only by policy and with consent.
- Bans are server-local by default. Shared ban lists are opt-in, curated by operators, and have an appeal path. Platform-level bans are reserved for platform terms violations, such as distributing cheats or attacking infrastructure.
- **Players must be safe on servers they don't trust.** Client resources run sandboxed: no file system, processes, native code, or arbitrary network access, and UI with origin isolation. Downloaded content is validated (section 16.2). An operator cannot read a player's local files, another server's data, or platform credentials.
- The platform can revoke a package signature or delist a server in response to reports of malicious content.
- Server authority and validation (section 7) are the primary defense against cheating. Optional client integrity checks are a supplement, never the consistency model, and get their own decision record covering privacy and coexistence with the game's own anti-cheat.

### 18.5 Developer ecosystem

- **API stability.** Semantic versioning for the SDK and protocol schemas. Deprecations carry a minimum support window (12 months as a starting policy) before removal. A public compatibility test suite runs in resource authors' CI.
- **Local development.** One command starts a local server with hot reload, the profiler, and scriptable bot clients, so a resource's performance can be checked before it reaches a large server.
- **Package registry.** Signed packages, provenance, version pinning through lockfiles (section 14.1), owner two-factor authentication, and abuse reporting. Operators install by lockfile, not by copying folders.
- **Reference gamemodes.** Maintained freeroam, racing, and roleplay bases that follow the patterns in section 14.5. Templates get copied, so their patterns become the ecosystem's patterns.
- **Documentation.** API reference generated from schemas, scaling guides (cost model, profiler), and migration guides that map FiveM, RAGE Multiplayer, and open.mp concepts.
- **Telemetry.** Opt-in, aggregated crash reports and performance profiles to find platform-wide hot spots. No gameplay content or personal data without consent.

## 19. Validation strategy and acceptance profiles

Maintain two separate evidence tracks:

- **Protocol/headless harness:** serialization, parsers, lifecycle, baseline recovery, load, queue bounds, transport, and transaction failures.
- **Real game clients:** physics, visual consistency, animation/tasks, collision, asset hitches, seats, input feel, and audio.

Headless clients cannot prove real engine fidelity or frame performance. Real clients cannot cheaply prove server throughput at thousands of connections. Each gate runs the evidence relevant to its claims, and the continuous scale track (section 19.2) runs alongside every gate from F2 onward. Reuse earlier checks when changes can invalidate them.

| Scenario | Candidate setup | Required observations |
|---|---|---|
| Adapter lifecycle | Two clients, repeated create/move/delete/respawn | No leaked handles, duplicate IDs, or stale resurrection |
| Dense junction | 32 real players, several occupied vehicles, shared NPCs | Collision divergence, frame time, state age, and correction rate recorded |
| Crowd hot spot | Real clients inside a venue holding several hundred bot players, with the rest of the server populated | Client entity budget respected; protected sets stay L0; L2/L3 representation and density admission act visibly; client frame time and server per-cell fan-out recorded |
| Dispersed world | Same population over distant regions/interiors | Scope/bandwidth changes follow relevance, with no private-instance leakage |
| Loss and timing | 50-200 ms RTT, 0/1/2/5% loss, jitter and reordering | Correct recovery; bounded queues, stale state, and resync time |
| Outage/reconnect | Burst loss, producer termination, reconnect mid-action | Single character and authority producer; durable request outcomes retained |
| Late join | Join during combat, ownership transfer, and asset loading | Consistent snapshot plus changes; dependencies ready before interaction |
| Resource lifecycle | Restart/fault a resource with entities and subscriptions | Cleanup/transfers are explicit; durable records remain intact |
| Persistence failure | Crash before/after commit and before/after world publication | No duplicated durable effects; recoverable committed changes |
| Compatibility | Unsupported build/schema/native node and feature downgrade | Safe rejection or a tested reduced mode; no opaque native forwarding |
| Content and voice | Cold cache, interrupted transfer, proximity/radio transitions | Validated assets, bounded loading, authorized audio recipients |

### 19.1 Correctness gates and acceptance profiles

Proposed initial correctness gates: zero stale-epoch acceptances, entity resurrection, or duplicate durable effects in the specified fault suite; 10,000 simulated handoff cycles with correct ownership invariants; and repeated real-client migration tests. These are test outcomes within a scenario, not claims of mathematical perfection under every engine/network condition.

Before each playability/load gate, freeze a profile recording hardware, game build, resource/content versions, active entities, player distribution, bandwidth scope, and thresholds for tick/frame time, corrections, state age, join time, and recovery. Reject a profile if its required interaction set cannot be served. Publish actual distributions; do not replace them with a single average or an undefined claim such as "within 5% of local play."

### 19.2 Continuous scale track

The server core can be load-tested long before the engine adapter is finished, and architectural scale problems are cheapest to fix early. Headless protocol clients therefore run continuously from F2:

- **Bot workloads** model real behavior, not uniform random walks. They include dispersed freeroam, dense hot spots (a junction, an event venue), convoys of fast vehicles, mass join/leave waves, mass disconnects, and script-heavy roleplay patterns. Workloads come from recorded movement and event traces once real clients exist.
- **Scale levels:** nightly at 1× design target (2,048 bots), weekly at 2× (4,096) and with loss/jitter profiles, and before each release at the stretch level.
- **Budgets as tests.** Per-player CPU, per-player memory, bytes per player per component, serial-phase share of the tick, and packets per second per core are compared against section 10.1 budgets. A regression beyond budget fails the build (invariant 11).
- **Quadratic-cost detection.** Each nightly run repeats at several player counts and density levels. Cost growth faster than linear in players, at fixed density, is flagged.
- **Distributed load generation.** Bots run on separate machines from the server, so the load generator is never the bottleneck. Its own capacity is reported with the results.

Bot results certify the server core, not gameplay fidelity. Capacity claims still require the real-client ladder in section 10.3.

**Status (2026-12-06).** Budgets as tests run nightly (`.github/workflows/scale.yml`). The `skeleton` benchmark measures each run and compares it with section 10.1. It fails the build when serial share, CPU per player, memory per player, downstream, upstream, steady-state allocations, overruns, skipped views, or end-state consistency exceed their limits. It flags per-player CPU growing more than 1.5× across the fixed-density sweep. Memory is reported per structure, estimated from container capacities: per-client replication state, world, view buffers, encoding cache, and recycled buffers. It stood at about 165 KiB per player at 1,024 players, against the 1 MB budget.

**Distributed load generation (2026-12-06).** Bots now reach the server over quinn (DR-004) through `crates/dotsix-net`, from other processes or other machines. The `distributed` binary in `dotsix-bench` runs a server process and bot processes. Each bot connects, names its connection, and plays as it does in-process. At the end it sends what it holds, so the server checks consistency exactly as the in-process run does. When the run has real sockets, the CPU budget counts the server's whole process, quinn included and scripts excluded, because phases 1 and 7 contain the transport. Nightly, a hosted runner runs 1,024 bots in separate processes on the same 4-vCPU machine. A `reference` job runs 2,048 dispersed and hot-spot runs once a self-hosted runner with the `dotsix-reference` label is registered.

Measured at 2,048 bots, 20-second windows, with the bots on the same i7-12700K. Every run had every bot connected and consistent, no skipped views, no lost packets, and every budget passing:

| Platform | Workload | Join | Server cores | Server CPU per player per tick | Of which quinn and hand-off | Memory per player |
|---|---|---:|---:|---:|---:|---:|
| Linux (Docker, WSL2) | Dispersed | 1.9 s | 2.57 | 41.8 µs | 25.9 µs | 165 KiB |
| Linux (Docker, WSL2) | Hot spot | 1.5 s | 2.89 | 47.2 µs | 31.4 µs | 174 KiB |
| Windows 11 | Dispersed | 1.0 s | 2.61 | 42.7 µs | 32.1 µs | 167 KiB |
| Windows 11 | Hot spot | 1.0 s | 2.89 | 47.2 µs | 36.3 µs | 171 KiB |

Two findings:

- **The transport is now most of the server's CPU,** 60–75% of it, and the hot spot sits within 6% of the 50 µs budget. The pipeline phases themselves stayed at 10–16 µs. Driving `quinn-proto` directly on the I/O threads (DR-004) is the next scale step. It removes the async hand-offs and the per-message copy and channel hop between the pipeline and the connection.
- **Windows throttles background processes.** Started as a child process without a console, the server got about 1.4 cores. It then skipped 40% of its views and failed consistency, while the same binary started from a shell kept up. Windows 11's power throttling (EcoQoS) caused it. The harness processes now opt out at startup, and the dedicated server must do the same: community hosts start servers from launchers, panels, and service managers.

Gaps, in order of closure:

- Bots on separate machines have been run only on loopback so far, and the 2,048-player and weekly 2× runs need the reference-class self-hosted runner. Until it is registered, the nightly sweep covers 1,024 players.
- On Linux, socket receive buffers are capped by `net.core.rmem_max` (208 KiB by default), below the 8 MiB the transport requests. The harness warns about it. Host setup must raise the cap.
- Workloads are still uniform movement. Hot spots run locally. Convoys, join and leave waves, mass disconnects, and loss profiles through the transport benchmark's relay come next.

## 20. Implementation milestones and exit criteria

| Gate | Deliverable | Exit evidence |
|---|---|---|
| F0: assumptions | Supported-platform check, capability inventory, legal/policy review, decision records for adapter, transport, server language, and concurrency pipeline, harness skeleton | Every required engine operation has a proof plan; unsupported operations and blockers are listed; legal position documented (section 21) |
| F1: engine proof | Two real clients sharing players and a vehicle | Lifecycle, seat entry/exit, movement, repeated recreation, and controlled population behavior demonstrated; entity pool limits and per-entity frame cost measured |
| F2: replication correctness | Entity registry, schemas, authority epochs, spawn readiness, interest, snapshots/resync, tick pipeline (section 4.1), ghost indices | Fault harness passes lifecycle/baseline/handoff invariants; real clients survive late join and controller loss; **scale track running nightly at 2,048 bots, with dispersed-workload budgets from section 10.1 met** |
| F3: playable freeroam | 8 then 32 players, driving, shared NPCs, supported combat, voice | Dense-junction scenario passes a declared profile; collision mode and combat validation limits documented; certification step C1 |
| F4: resource platform | Luau runtime integration and the 300-resource budget benchmark (DR-002), SDK, manifests/lockfile, permissions, typed messages, per-resource budgets and profiler, scale-oriented APIs (section 14.5), content pipeline, UI budgets | A sample gamemode installs reproducibly and survives resource faults/restarts and cold-cache joins; the reference gamemodes stay within their per-resource budgets at 2,048 bots |
| F5: durable gameplay | Character plus vehicle ownership, one purchase/transfer flow, checkpoint write-behind | Retry/crash/outbox recovery suite passes; restore drill and audit trail demonstrated; checkpoint load at 2,048 bots within budget on both database defaults |
| F6: certified scale | Certification ladder C2–C5 (128 → 2,048 real players through public stress tests) with 2× headless load; crowd level-of-detail and density admission | Dense, dispersed, and crowd-hot-spot profiles meet declared thresholds in an eight-hour soak at each step; publish CPU, memory, bandwidth per player, and operator cost figures |
| F7: native fidelity | Track B only where evidence shows benefit | Parser/authority tests, Track A comparison, and negotiated fallback across a simulated build/schema change |
| F8: optional expansion | Regional split beyond single-process limits (for example over 4,096 dispersed players), additional runtimes | Separate decision record and workload evidence; regional handoff includes moving interaction groups and shard failure |
| P1: platform alpha | Server binary and container, admin panel, discovery with verified counts, package registry, generated SDK docs, compatibility policy | Third-party operators install, list, update, and roll back a server with no project staff involved; verified counts and delisting work |
| P2: safety and resilience | Relay network, client sandbox hardening, package revocation, abuse reporting | External security review of the client sandbox; relay latency overhead measured; DDoS drill against a relayed server |

Development of protocol harnesses, the scale track, and adapters can proceed independently, but protocol load success cannot waive F1/F3. Persistence, resource, and platform work can overlap once their contracts exist. A public persistent-world release requires F4 and F5. An open release, where any operator can list a server, also requires P1 and P2. Track B may move earlier if F3 proves it necessary for acceptable collisions/tasks.

Do not commit to release dates or population claims until engine feasibility and representative real-client profiles are established.

### 20.1 First implementation backlog

1. Record retail PC availability/integration assumptions and supported build fingerprint requirements; no executable porting work is implied. Obtain a legal and policy review of the project's position (section 21).
2. Define adapter capability probes, including entity pool limits and per-entity frame cost, and capture a two-client player/vehicle lifecycle experiment.
3. Specify entity references, ghost indices, lifecycle/subscription revisions, authority epochs, and relationship invariants in executable protocol schemas.
4. Run the DR-001 spike (Appendix A): a Rust client DLL wrapping a minimal C++ shim, decoder fuzzing, and the pipeline skeleton at 2,048 synthetic clients. Write the tick pipeline decision record (section 4.1; proposed as DR-003), and build the pipeline skeleton with per-phase metrics before any gameplay features.
5. Build a transport-independent loopback/fault harness with delayed, duplicated, reordered, and lost messages.
6. Build the headless bot load generator and nightly budget checks (section 19.2) alongside the fault harness, so scale regressions are visible from the first replication code.
7. Benchmark secure transport candidates against state/lifecycle/event separation, packets per second per core, batched I/O, relay compatibility, and bandwidth accounting. Done for quinn and GameNetworkingSockets: [DR-004](#dr-004-transport).
8. Implement creation, spawn-readiness acknowledgment, state snapshots, baseline reset, destruction, and stream reentry before compression tuning.
9. Add prepared ownership handoff and failure injection; inspect stale-packet rejection in the entity debugger.
10. Run low-player vehicle collision experiments and choose a supported physics policy before scaling or broad gameplay API commitments.
11. Build a stand-in client on an open engine (for example Bevy with Rapier physics) that implements the same adapter interface. Before a PC release exists, it lets `dotsix-client-core` interpolation, prediction, controller handoff, and the collision-policy experiments in section 11.3 run with real rendering and physics. Results are provisional, because GTA VI's physics will differ, but the code and test scenarios carry over.
12. Integrate Luau through `mlua` with one VM per resource, sandboxing, and time/memory budgets, then run the 300-resource benchmark (DR-002) before freezing the SDK.

## 21. Open decisions and risk register

| Question | Required evidence / next action | Impact if unresolved |
|---|---|---|
| Do the publisher's terms and policies permit an independent multiplayer platform? | Legal review of the PC EULA, modding policy, and trademark use before public work. Take-Two has owned Cfx.re (FiveM's developer) since 2023, and Take-Two has acted against GTA modding tools before (for example the 2017 OpenIV cease-and-desist). | Existential: may block the project or force a different form, such as operating within an official program |
| Will a first-party or publisher-endorsed alternative compete for the same communities? | Track announcements; keep clear differentiation (self-hosting, open SDK, efficiency) | The ecosystem may consolidate elsewhere |
| Can the supported PC build expose the required lifecycle/control hooks? | F1 capability probes and repeatable real-client demo | Blocks a functional client adapter |
| Can remote physics and multi-controller collisions remain acceptable? | F3 collision experiments under loss/latency | Blocks seamless driving claims; may force earlier Track B or reduced modes |
| Which tasks, animations, ragdolls, and damage states are representable? | Per-feature Track A/B capability matrix | Limits gameplay packages and fallback guarantees |
| Can local population be controlled safely? | Shared traffic plus suppression/isolation experiment | Blocks coherent ambient gameplay |
| How much world/pose data is available for validation? | Build-bound world/pose prototype and measured costs | Limits combat and movement validation strength |
| Which transport meets the performance needs, and does Luau meet the scripting budgets? | Transport decision record with packets-per-core benchmarks and fault tests; DR-002's 300-resource benchmark | Prevents freezing implementation dependencies; a failed Luau benchmark triggers DR-002's fallback |
| What real network budget does shared population require? | Component/channel captures in dense real-client scenarios | May revise the 128/256/64 kbps targets and the operator cost model |
| How many full-fidelity entities can a client handle, and are lightweight proxies possible? | F1 pool and frame-cost measurements; proxy prototype | Sets client entity budgets and density caps; without proxies, concentrated crowds need tighter admission |
| Can one process reach 2,048 players? | Scale track (world-writer share, per-player CPU and memory) plus the certification ladder | Decides whether regional simulation (F8) becomes necessary sooner |
| Will community scripts follow scale patterns? | Reference gamemodes, lint rules, profiler adoption on early large servers | Large servers end up bottlenecked by scripts however efficient the core is |
| Who funds relay and discovery infrastructure? | Relay egress cost model; operator tiers or sponsorship options | Without funding, DDoS protection falls back to each operator |
| What density can be certified on target hardware? | Dense/dispersed F6 profiles with real clients | Sets an honest player and entity admission policy |
| Can Track B updates and downgrade paths be maintained? | Supported-build matrix and state conversion tests | Some features must be disabled after patches |
| Is regional simulation justified by actual bottlenecks? | Profile one-process CPU, memory, bandwidth, and script costs first | Defer distributed authority complexity |

Every decision record should state alternatives, evidence, chosen limitations, rollback/fallback, and the next validation gate. This is more useful than silently treating an optimistic draft parameter as an established requirement.

## 22. Consolidation ledger

### 22.1 Against v0.1

| v0.1 topic / assumption | Consolidated treatment |
|---|---|
| Framework-owned entities, thin adapter, two sync tracks | Retained, with explicit capability gates and native validation (sections 5, 6, 12) |
| Server authority | Retained for canonical decisions; client physics trust limits made explicit (section 7) |
| Component schemas and field policies | Retained; coupled simulation bundles cannot be split arbitrarily (section 6) |
| 32-bit slot/generation ID | Replaced by session-scoped non-reused IDs; compact wire representation deferred (section 6) |
| Immediate revoke/grant; driver always controls | Replaced by prepare/commit/epoch fencing and a physics-policy-dependent driver preference (section 7) |
| 128 m grid, distance tiers, hysteresis, dormancy | Retained as measurable experiments (section 8) |
| Hard 256-entity drop rule and unlimited always-relevant sets | Replaced by protected interactions, bounded pins, and admission policy (section 8) |
| Custom crypto/reliability and one packet per tick | Established transport evaluation, independent channels, paced sends, bounded queues (section 9) |
| Packet acknowledgments as sufficient baselines | Require usable-state acknowledgment and explicit recovery (section 9) |
| Shared delta serialization | Retained with schema/visibility/quantization-aware cache keys and memory bounds (section 9) |
| Fixed position layout and universal bandwidth claims | Encoding ranges, overhead, controller uploads, and aggregate costs require measurement (sections 9, 10) |
| Automatic input replay and low-RTT collision winner | Replay is capability-gated; collision policy must be prototyped (section 11) |
| Client-selected rewind timing / approximate hit accuracy promise | Server-time validation, occlusion requirements, and declared test profiles (sections 11, 19) |
| Opaque native forwarding and automatic Track A fallback | Rejected; use schemas, negotiated capabilities, and coordinated conversion (section 12) |
| Independent local traffic promoted after interaction | Shared gameplay population by default; cosmetic promotion must precede interaction (section 13) |
| Resource compatibility with FXServer | Familiar concepts retained; isolation, lifecycle, and compatibility are specified rather than assumed (section 14) |
| Persistence, join flow, content, UI, and voice gaps | Added as first-class architecture and release requirements (sections 14-16) |
| Time dilation and invisible layering for overload | Removed from baseline; bounded backpressure/admission and explicit instances (section 17) |
| Spatial partitioning as a deployment change | Deferred design requiring distributed handoff, interaction, and failure semantics (section 17) |
| 2,000 bots first; 512 players early; 1,024-player v1 | Engine proof and small real-client fidelity first; continuous headless scale track from F2; capacity certified step by step up to 2,048 (sections 10.3, 19, 20) |
| Patch recovery in hours/days | Replaced by supported-build testing and measured recovery evidence (section 12) |

### 22.2 v0.3 scale and efficiency review

v0.2 fixed many correctness problems in v0.1, but it treated scale as research to do after everything else. That conflicts with the product goal of thousands of servers with thousands of players each. v0.3 keeps v0.2's correctness rules and changes the following:

| v0.2 position | v0.3 treatment |
|---|---|
| 1,024/2,048 players were research targets; larger populations were optional expansion (F8) | 2,048 per process is a design target; certification ladder to 2,048 within F6 (sections 1, 10) |
| No server concurrency model; a single world scheduler implied | Tick pipeline with one logical writer and parallel I/O, relevance, encoding, and scripts (section 4.1) |
| Per-client baseline storage unspecified | Shared per-entity history with per-client acknowledged revisions (section 4.2) |
| Compact wire IDs deferred | Per-connection ghost indices with stale-packet protection (section 6.1) |
| Per-client entity cap as the only density tool | Crowd level-of-detail L0–L3, density admission, event instances; client entity budgets from adapter measurements (sections 5, 8.4) |
| Relevance computed by per-client queries | Cell subscriptions plus incremental per-client filtering (section 8.1) |
| Bandwidth reduction limited to deltas and quantization | Send-on-divergence, precision by distance, packing, evaluated entropy coding, byte attribution (section 9.5) |
| Socket I/O unspecified | Batched, multi-threaded I/O with pacing (section 9.6) |
| 256 kbps average exploration; no cost view | 128 kbps typical / 256 kbps dense targets, CPU and memory budgets per player, operator cost model (sections 10.1, 10.2) |
| JavaScript/TypeScript as the initial runtime | Lua (Luau dialect) decided for all gameplay scripts; TypeScript kept for UI and tooling (section 14.1, DR-002) |
| Script cost metered but not designed for | Spatial queries, change subscriptions, interest-based broadcast, profiler, lints (section 14.5) |
| Persistence correctness only | Durability classes, batched checkpoints, embedded and external database defaults (section 15.1) |
| Voice budget unspecified | Selective forwarding with caps on audible streams (section 16.3) |
| Scope limited to one server | Hosting, discovery with verified counts, relays, identity, player safety, developer ecosystem (section 18) |
| "Do not require thousands of bots at every milestone" | Continuous scale track from F2 with budgets enforced as CI tests (section 19.2) |
| No legal or publisher risk listed | At the top of the risk register; legal review in F0 (sections 20, 21) |
| Implementation language left to a future decision record | DR-001: Rust for the server, protocol, bots, client networking core, and adapter logic; a minimal C++ shim wrapped by Rust; thread-affinity, interface, and panic rules; explicit non-claims; F0 spike and fallback (Appendix A) |

The resulting priority is: prove engine access, prove shared-state correctness, and prove interactive fidelity, while building the server core for 2,048 players from the start and checking it continuously. Then build safe resources, durable gameplay, and the hosting platform, and certify capacity step by step.

## Appendix A. Decision records

### DR-001: Implementation languages and code layout

| Field | Value |
|---|---|
| Status | Proposed |
| Date | 2026-12-05 |
| Decides | Languages for the server core, shared protocol, client networking core, engine adapter, and tooling |
| Validation gate | F0 spike (below); confirmed by the F2 scale track |

**Context.** The language choice is driven by requirements elsewhere in this plan, not by raw speed. A well-built server in Rust or C++ performs about the same; the large gains come from architecture (sections 4, 8, 9). The requirements that do separate languages:

- **Untrusted input on both sides.** Thousands of public servers parse packets from strangers, and players' clients parse data from servers they have no reason to trust (section 18.4). A memory-safety bug in a parser can become remote code execution on a server or on a player's PC.
- **A multi-threaded pipeline** with one writer and many readers of immutable views (section 4.1). Its correctness should be enforced by the compiler, not by convention.
- **Predictable tail latency** at 30 Hz with large heaps. Garbage-collector pauses show up as tick spikes at the 99th percentile.
- **One self-contained server binary** (section 18.1) and **parser fuzzing** (section 12.2).
- **One codec for the server, the bots, and the client**, so the load tests in section 19.2 exercise exactly what players run.

**Decision.**

| Component | Language | Reason |
|---|---|---|
| `dotsix-protocol`: schemas, bit-packing, ghost tables, delta codec | Rust | Shared by the server, bots, and client as an ordinary Rust crate |
| `dotsix-server`: tick pipeline, world, relevance, scheduling | Rust | Memory safety on untrusted input; data races are compile errors |
| `dotsix-bots`: headless load generator | Rust | Reuses the real codec and protocol state machines |
| `dotsix-client-core`: packet parsing, interpolation, prediction buffers | Rust | Everything that parses network data on a player's PC is memory-safe |
| `dotsix-adapter`: state sampling, batching, apply scheduling, entity budget | Rust | Adapter logic stays in safe Rust; only the shim below touches engine conventions |
| `dotsix-engine-shim`: hooks, virtual calls, engine-specific layouts | C++, wrapped by the Rust adapter | Only where the engine's C++ conventions make Rust impractical; as small as possible |
| Gameplay scripting | Lua (Luau dialect), embedded with `mlua`; see DR-002 | Accessible without compiling native code; small per-resource footprint; sandboxed and interruptible |
| Web administration panel and UI tooling | TypeScript | Browser-native |

**Alternatives considered.**

| Alternative | For | Against | Outcome |
|---|---|---|---|
| C++ throughout | One language with the adapter; largest pool of GTA modding developers; FiveM precedent | Memory-safety bugs in untrusted parsers on servers and clients; thread safety only by convention; heavier build and dependency tooling | Rejected for networked code; kept for the engine shim |
| C# (.NET) server | Productive; large community; good throughput | Garbage-collector tail latency at this heap size and tick rate; still needs a native client core | Rejected for the core; possible later as a scripting language through WebAssembly |
| Go server | Simple concurrency; good for I/O services | Garbage collector; less control over memory layout and SIMD | Rejected for the core; acceptable for separate platform services such as discovery |
| Zig | Fine-grained control; easy C interop | Pre-1.0 language and small ecosystem | Rejected for now |

**Consequences and rules.**

- **Foreign-function boundary.** The Rust client library hosts the logic and calls the C++ shim through a plain C interface, with bindings generated by `bindgen`. No Rust types or C++ classes cross it. Buffer ownership is explicit in every function. Component reads and writes are batched per frame, never per entity field. See the Rustonomicon's [FFI chapter](https://doc.rust-lang.org/nomicon/ffi.html).
- **Engine objects in Rust.** Wrappers for engine handles and pointers are neither `Send` nor `Sync`, so the compiler confines them to the game thread. Handles are revalidated each frame, because the engine may free objects at any time. Engine callbacks into Rust go through trampolines that check thread and lifetime. This boundary is the audited `unsafe` surface of the client.
- **Panics.** Decoders never panic on untrusted input; they return errors, and fuzzing enforces this. A panic must not unwind across the C interface: since Rust 1.81 that aborts the process. Every callback and exported function catches panics and returns an error code, so the client can disconnect cleanly instead of crashing the game. On the server, a broken internal invariant fails fast and writes a crash report.
- **`unsafe` code** is confined to named modules for I/O, SIMD, and the foreign-function interface. Each module documents its invariants and gets dedicated review. All other crates use `#![forbid(unsafe_code)]`.
- **Game state as indices.** Entities and relationships are dense arrays and indices (section 4.2), not reference graphs, which avoids fighting the borrow checker and is the cache-friendly layout anyway.
- **Toolchain.** A pinned stable Rust version (`rust-toolchain.toml`) and a stated minimum supported version. The client builds with the Windows MSVC target. The server builds for Linux (static musl build to evaluate) and Windows. Allocators such as mimalloc or jemalloc are evaluated alongside per-tick arenas.
- **Contributors.** Engine reverse-engineering specialists work in the C++ shim and don't need Rust. Contributor documentation covers the boundary, and the workspace is split into crates to keep incremental builds fast.

**What this decision does not claim.** Rust manages memory without a tracing garbage collector, and safe Rust rejects many memory and [concurrency](https://doc.rust-lang.org/book/ch16-00-concurrency.html) mistakes at compile time. It does not by itself produce a fast server. Allocations, locks, embedded script runtimes, and foreign code can still stall a tick, and a Rust server with excessive locking and allocation can perform worse than a carefully designed C++ one. The gains come from the architecture this plan already requires:

- spatial queries instead of scans (section 8.1)
- contiguous component storage (section 4.2)
- reusable packet buffers (section 4.2)
- shared serialization (section 9.3)
- one writer with parallel work on consistent snapshots (section 4.1)
- bounded work for scripts, assets, database calls, and queues (sections 14.5, 17.2)

Rust makes those choices safer to implement; it doesn't make them for you. Choosing Rust also does not improve GTA VI's rendering performance, and it doesn't establish any player count. The language stays justified only while measured tick latency, CPU, memory, bandwidth, and client frame time meet the budgets in section 10.1.

**Evidence to collect (F0 spike).**

1. Build the Rust client library as a DLL that links a minimal C++ shim compiled with MSVC, loaded into a test host process. Round-trip entity snapshots through `dotsix-protocol` and the shim, check the thread-affinity and panic rules, and measure call overhead per batch.
2. Fuzz the decoder with `cargo-fuzz` for a fixed CPU-hour budget. Pass criterion: zero crashes, and every malformed input returns an error.
3. Build a pipeline skeleton: world writer plus parallel per-client phases (`rayon`) with 2,048 synthetic clients. Record per-phase time and confirm that parallel phases take no locks on world state.
4. Optionally, benchmark the hot encode loop against a minimal C++ equivalent. Accept parity within about 20%; anything worse points to a design problem, not the language.
5. Produce server binaries for Linux and Windows and record size, startup time, and idle memory.
6. Load Luau through `mlua` with 300 trivial resources and record memory (the first step of the DR-002 benchmark).

**Fallback.** If Rust cannot host the client side inside the game process, first invert the arrangement: a C++ host calls the Rust protocol and client core as a static library. If that also proves impractical, for example because of build or runtime conflicts, keep Rust for the server and bots. Then generate a C++ codec for the client from the same schemas, kept in sync by shared test vectors run in CI on both implementations. The server-side decision does not depend on the client-side one.

**Next gate.** F0 exit requires the spike results recorded in this record. The F2 scale track confirms the pipeline under load.

### DR-002: Gameplay scripting language

| Field | Value |
|---|---|
| Status | Accepted (project decision, 2026-12-05) |
| Decides | The language community resources use for gameplay logic on server and client |
| Validation gate | 300-resource benchmark during F4; budgets confirmed by the scale track |

**Decision.** Gameplay scripts are written in Lua, using the [Luau](https://luau.org/sandbox) dialect, embedded in the Rust host through `mlua`. TypeScript/HTML/CSS remains the language for browser UI, the web administration panel, and tooling. There is one scripting language for gameplay at launch.

**Why Lua, and why the Luau dialect.**

- **Community fit.** Most existing FiveM resources and their authors use Lua, so the platform starts with the largest pool of people who can write gameplay code. No compile step is needed.
- **Many small VMs.** Lua VMs are small, so one VM per resource stays affordable with the hundreds of resources large servers run (section 14.1).
- **Sandboxing.** Luau was built to run untrusted user code. Its sandbox mode makes the standard library read-only and omits unsafe functions.
- **Time budgets.** Luau's interrupt callback lets the host stop a resource that exceeds its CPU budget (section 14.5). Stock Lua can only approximate this with count hooks.
- **Types and tooling.** Luau's gradual type checker lets the SDK ship generated type definitions, and editor tooling exists, such as the luau-lsp language server and the StyLua formatter.
- **Performance headroom.** Luau's interpreter is fast, and its optional native code generation can be evaluated for hot scripts.

**Alternatives considered.**

| Alternative | Outcome |
|---|---|
| TypeScript on V8 | Rejected for gameplay. Strong ecosystem, but each isolate costs far more memory, and sharing isolates between resources weakens isolation. Kept for UI and tooling. |
| Stock Lua 5.4 (closest to FiveM's Lua) | Rejected as the primary runtime. Less built-in sandboxing, no interrupt callback, and no type checker. Kept as the fallback below. |
| LuaJIT | Rejected. Fast, but it targets Lua 5.1 semantics, its JIT is restricted on some platforms, and sandboxing and interruption are harder. |
| C# or other compiled languages | Deferred. Possible later through WebAssembly with fuel metering, under a separate decision record. |

**Consequences and rules.**

- **One VM per resource.** Each resource gets its own Luau state with a memory limit, the read-only sandboxed standard library, and no file, process, or raw network access. Capabilities come only from the host API (section 14.2).
- **Budgets.** The interrupt callback enforces CPU budgets per tick (warning, then stop), and a per-VM allocator limit enforces memory. Both feed the resource profiler (section 17.1).
- **Asynchronous calls.** Database, HTTP, and other slow host calls yield the calling coroutine, and the scheduler resumes it with the result. No host call blocks the world writer.
- **Threading.** A VM runs on one thread at a time. The scheduler places resource VMs on the script worker pool (section 4.1). Synchronous hooks such as validators run under a tighter budget.
- **Types.** Luau type definitions are generated from the shared schemas with every SDK release, and the public compatibility suite type-checks reference resources (section 18.5).
- **Migration.** Luau derives from Lua 5.1 with extensions, while FiveM uses a Lua 5.4 variant, so existing scripts are not drop-in. Ship a migration guide that maps common FiveM patterns, such as threads with waits and events, onto the SDK's scheduler and event APIs.

**Evidence to collect (F4 benchmark).**

1. 300 resources loaded: idle and active memory per VM, startup time, and hot-reload time.
2. Host-call overhead for common API calls, such as spatial queries, state reads, and event dispatch.
3. Interrupt latency: time from budget overrun to the resource being stopped.
4. A reference roleplay-style workload at 2,048 bots, with script CPU measured per resource and per function.

The results set the per-resource budgets in section 10.1.

**Fallback.** If Luau cannot meet the budgets or cannot be embedded reliably, switch to stock Lua 5.4. Use count hooks for time budgets, custom environments for sandboxing, and the same host API. Gameplay scripts then port with small changes, mostly removing type annotations.

### DR-003: Server tick pipeline and concurrency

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

### DR-004: Transport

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
