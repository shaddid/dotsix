# DR-002: Gameplay scripting language

Part of the [consolidated plan](../multiplayer-framework-consolidated-plan.md); section numbers refer to it.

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
