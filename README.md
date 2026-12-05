# dotsix

Working codebase for the GTA VI multiplayer framework described in
`docs/multiplayer-framework-consolidated-plan.md` (v0.3, with
decision records DR-001 and DR-002 in Appendix A).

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

Planned next, in order (section 20.1):

1. `dotsix-server`: tick pipeline skeleton with per-phase metrics (section 4.1).
2. `dotsix-bots`: headless load generator and nightly budget checks (section 19.2).
3. Transport benchmark: quinn vs GameNetworkingSockets (section 9.1).
4. `dotsix-client-core` and a stand-in client on an open engine (section 20.1).
5. Luau script host (DR-002).

Protocol follow-ups: baseline retention and resync on the client, entity
dependencies in spawn records (seats, attachments), authority handoff
messages (section 7.3), and coverage-guided fuzzing with `cargo-fuzz`.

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
