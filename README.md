# dotsix

Working codebase for the GTA VI multiplayer framework described in
`../GTA6/docs/multiplayer-framework-consolidated-plan.md` (v0.3, with
decision records DR-001 and DR-002 in Appendix A).

Nothing here touches the game. Per the plan, the engine-independent core is
built first, while the engine adapter waits for a retail PC release.

## Layout

| Crate | Purpose | Plan reference |
|---|---|---|
| `crates/dotsix-protocol` | Bit-level encoding, entity references, authority epochs, sequence numbers, ghost indices, quantization. Dependency-free; every decoder rejects bad input with an error instead of panicking. | Sections 6.1, 7.3, 9.2, 9.4; DR-001 |
| `crates/dotsix-netsim` | Deterministic network fault simulator: latency, jitter, loss, duplication, reordering. | Section 20.1, backlog item 5 |

Planned next, in order (section 20.1):

1. Protocol messages: spawn/despawn records, entity state deltas, acknowledgments.
2. `dotsix-server`: tick pipeline skeleton with per-phase metrics (section 4.1).
3. `dotsix-bots`: headless load generator and nightly budget checks (section 19.2).
4. Transport benchmark: quinn vs GameNetworkingSockets (section 9.1).
5. `dotsix-client-core` and a stand-in client on an open engine (section 20.1).
6. Luau script host (DR-002).

## Commands

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

The toolchain is pinned in `rust-toolchain.toml`. CI runs the same three
commands on Linux and Windows (`.github/workflows/ci.yml`).

## Rules

- `unsafe` code is forbidden workspace-wide. Future I/O, SIMD, and FFI modules
  will opt out individually, with documented invariants (DR-001).
- Decoders handle untrusted input: return errors, never panic.
- The license is not chosen yet; until it is, nothing here is published.
