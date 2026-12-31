# Jessica

Jessica is a deterministic Rust agent runtime with WASM sandbox extensions and
event-sourced persistence.

> 不信模型自述，只信可验证轨迹。

## Workspace

| Crate | Role |
| --- | --- |
| `jessica-core` | Frozen public types, trait contracts, and the versioned event envelope |
| `jessica-runtime` | Deterministic agent loop and session execution |
| `jessica-sandbox` | wasmtime/WASI sandbox and capability policy |
| `jessica-harness` | Guards, policy, sensors, acceptance, supervisor, and OS command isolation |
| `jessica-providers` | OpenAI-compatible and Anthropic streaming providers with reliability controls |
| `jessica-tools` | Native file, search, git, and command tools |
| `jessica-memory` | Event store, trace chain, memory, skills, and data lifecycle |
| `jessica-engine` | Governed turn runtime: ports, journal, pump, acceptance, resume (frozen public API) |
| `jessica-config` | Pure configuration schema, TOML parsing, validation, and hot reload |
| `jessica-observability` | Logging subscriber and runtime metrics primitives (registry, snapshots, sinks) |
| `jessica-mcp` | MCP stdio client and tool discovery |
| `jessica-evidence` | Trace audit, verify, replay, digest, bundle, signature, and lifecycle |
| `jessica-app` | Runtime assembly, engine ports, tool catalog, memory/skills/delegation adapters |
| `jessica-acp` | ACP v1 server, sessions, persistence index, event projection, and terminal backend |
| `jessica-cli` | Thin CLI composition root: argument parsing, dispatch, rendering, signals, and wiring |
| `xtask` | Development/CI dependency-boundary and hygiene checks (not published) |

See `CLAUDE.md` for project rules, `docs/ROADMAP.md` for the current backlog and `docs/DEFERRED.md` for deferred items,
`docs/CHANGELOG.md` for release notes, and `docs/README.md` for the documentation
map and historical archive.

## Development checks

CI runs the same checks as the local acceptance commands:

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run -p xtask -- check-boundaries --locked
cargo deny --locked check all
sh -n install.sh
```

The workflow is defined in `.github/workflows/ci.yml` and uses no secrets.
`cargo deny` requires a local `cargo-deny` installation (CI installs the pinned
release binary with a SHA-256 check).

`xtask` also enforces library print hygiene: library crates route diagnostics
through `tracing` or return output to the CLI, and any CLI-rendering exception
must be explicitly listed in `architecture.toml` under
`[hygiene.allow_cli_output]`.

## Dependency audit

`deny.toml` is the dependency audit policy:

- **Advisories**: vulnerabilities, unsound crates, unmaintained crates, and
  yanked versions are denied. There are currently no advisory exceptions;
  future exceptions must record an owner, reason, and review/expiry date.
- **Licenses**: third-party crates must match the reviewed permissive allowlist.
  Workspace crates are explicitly `publish = false` and excluded from the
  private-license check; this does not exempt third-party dependencies.
- **Bans**: external wildcard dependencies are denied, while internal workspace
  path dependencies are allowed via `allow-wildcard-paths`; duplicate versions
  are denied except for the documented upstream baseline in `bans.skip`.
- **Sources**: only crates.io is allowed.

CI runs the pinned `cargo-deny` `0.22.3` Linux binary after verifying its
SHA-256 and invokes `cargo deny --locked check all --show-stats`.

## Logging

Process-wide diagnostics use `tracing`; the CLI composition root installs the
subscriber once after loading configuration. Normal CLI/stdout output is
unchanged, and ACP never uses stdout as a logging sink.

```toml
[logging]
level = "warn"          # error | warn | info | debug | trace
format = "auto"         # auto | pretty | json
sink = "stderr"         # stderr | file | ring
file = ".jessica/jessica.log"
ring_capacity = 1024
redact = true
file_max_bytes = 10485760
# filter = "jessica_acp=debug,jessica_engine=info"
```

- `format = "auto"` uses pretty text when stderr is an interactive terminal and
  JSONL otherwise; file and ring sinks use JSONL.
- `sink = "file"` appends and rotates to a single `.1` backup at
  `file_max_bytes`; relative paths resolve against the workspace root.
- `sink = "ring"` keeps the latest `ring_capacity` lines in memory and is
  intended for diagnostics/tests rather than durable retention.
- ACP only accepts `stderr` or `file` sinks; configuring `sink = "ring"` for
  `jessica acp` fails closed before serving.
- `redact = true` masks sensitive field names and credential-shaped text
  (bearer credentials, sensitive key/value assignments, and URL userinfo).
  `debug`/`trace` still requires care: prompts and command arguments are not
  logged by default, but newly added events must follow the same rule.
- `logging.level` and target directives in `logging.filter` are hot-reloadable
  for REPL and ACP watchers. Target directives use tracing target prefixes
  (`jessica_acp=debug`); `level` remains the default for unlisted targets.
  Changing `format`, `sink`, `file`, `ring_capacity`, `redact`, or
  `file_max_bytes` requires a restart and rejects the whole reload.

## Runtime metrics

Jessica keeps a lightweight in-process metrics registry (`Counter`, `Gauge`, and
duration `Histogram`) shared by the engine journal, ACP, skills, MCP, provider,
and command execution paths. It does not require Prometheus, OpenTelemetry, or
an HTTP endpoint.

```toml
[metrics]
export = "none"          # none | file
file = ".jessica/metrics.json"
interval_secs = 60
```

- `export = "none"` is the default; the registry is still available in process
  through `RuntimeManager::metrics_snapshot()`.
- `export = "file"` writes an atomic JSON snapshot periodically and once at
  exit; relative paths resolve against the workspace root.
- Labels are static and low-cardinality. Session ids, prompts, raw error text,
  and paths are never used as metric labels.
- `[metrics]` is startup-only; changing it rejects configuration reload.
- ACP protocol messages are unchanged and metrics never write to stdout.

Metric names follow `jessica_<subsystem>_<metric>[_unit]`, for example
`jessica_journal_commits_total`, `jessica_acp_prompts_total`,
`jessica_journal_commit_batch_size`, `jessica_provider_retries_total`, and
`jessica_command_duration_ms`.
Command preflight rejections increment `jessica_sandbox_denials_total`.

## Embedding `jessica-engine`

`jessica-engine` is the assembly layer for governed turns. Its A-level public
API is frozen per ADR-0003: `RuntimeEvent`, the event envelope, core capability
traits, and the `Engine::{run_turn_request, resume_turn}` entry points require
a separate review to change; domain event kinds and payloads are versioned and
extensible (B-level), and internal journal/verifier/projector structures are
C-level implementation details. The crate is pre-1.0, so minor releases may
contain breaking changes; patch releases carry fixes and documentation only.

An embedder supplies the provider, tool catalog, and durable journal through
public ports, then runs a turn:

```rust
use jessica_engine::{EngineBuilder, EngineConfig, TracePolicy, TurnRequest};

let engine = EngineBuilder::new()
    .provider(provider)       // Arc<dyn jessica_core::llm::LlmProvider>
    .tool_provider(tools)     // Arc<dyn jessica_engine::ToolProvider>
    .config(EngineConfig::new(TracePolicy::Required))
    .event_journal(journal)   // Arc<dyn jessica_engine::EventJournal>
    .build()?;

let outcome = engine
    .run_turn_request(TurnRequest::new("fix the failing test"))
    .await?;
```

`Engine::run_turn_request` and `Engine::resume_turn` are the complete turn
entry points; `Engine::run_turn` is the trace-store-only variant for embedders
that do not need acceptance, memory/skills, delegation, or resume.

`EngineConfig::with_catalog_profile` narrows the host catalog before exposure
budgets, delegation parent capabilities, and the model-visible registry are
computed. `CatalogProfile::Full` is the default; the CLI maps its `tools.profile`
onto the same enum.

Artifact storage is engine-owned. Embedders can install the built-in
`ResultManager` through `EngineBuilder::result_manager`, or construct one from
`ResultConfig`, and register `ReadArtifactTool` with an `ArtifactStore` built by
`ArtifactStore::from_result_config`. The manager writes the v1 sidecar, runs
cleanup at most once per turn, and lets `read_artifact` results bypass result
management. `READ_ARTIFACT_TOOL` is the stable tool name.

The runnable example drives a tool through an approval gate and verifies the
durable trace using only public APIs:

```bash
cargo run -p jessica-engine --example governed_turn
```

Verify the dependency boundaries with:

```bash
cargo tree -p jessica-engine --edges normal
cargo run -p xtask -- check-boundaries --locked
```

`architecture.toml` is the authoritative policy for workspace-internal edges
and controlled external dependencies; `xtask` evaluates it against
`cargo metadata --locked`.

## Install

Choose one of three install modes.

Build and install from a checkout (requires a Rust toolchain):

```bash
./install.sh
```

Or install the latest prebuilt release (currently Linux x86_64; no Rust
toolchain required):

```bash
./install.sh --from-release
```

Release mode downloads `jessica-linux-x86_64.tar.gz` and its `.sha256` file
from this project's GitHub Releases, verifies the SHA-256 checksum, and only
then installs the binary. The checksum detects corrupted or tampered downloads;
it is not a signature. If downloading or verification fails, the installer
stops with an error and suggests rebuilding from source with `./install.sh`.

Or install an explicit local binary without rerunning the build:

```bash
./install.sh --binary target/release/jessica
```

`--binary` requires an explicit path (nothing is discovered under `target/`),
accepts only a regular executable, rejects symbolic links, and requires
`jessica --version` to equal this checkout's `[workspace.package].version`.
It skips both the `--locked` build and the release SHA-256 check, so use it
only with binaries you trust. It cannot be combined with `--from-release`.

All modes install the `jessica` binary into `~/.local/bin` and create a
`jessica-cli` compatibility symlink for one release cycle. They also prepare
`~/.jessica`:

- `harness.toml` configuration, created when absent (re-running keeps it;
  `--force-config` backs it up and regenerates it). Newly generated files
  enable `[context]` compression by default; set `[context].enabled = false`
  to opt out;
- `acp-state/` for ACP session indexes. The event log `~/.jessica/events.db`
  is created on first run, and `memory.db` / `skills.db` stay there when those
  optional features are enabled.

To register Jessica with a local Paseo installation, run:

```bash
./install.sh --paseo
```

This creates a `~/.local/bin/jessica-paseo` launcher and merges a `jessica`
provider into `~/.paseo/config.json`, keeping a timestamped backup. The
generated launcher answers Paseo's `--version` probe by running
`jessica --version`, runs `jessica acp` with `~/.jessica/harness.toml`, and
reads provider credentials from `~/.jessica/paseo.env`. That file is created
as a commented template with mode 600; fill in one provider:

```bash
# ~/.jessica/paseo.env
JESSICA_PROVIDER=openai
OPENAI_API_KEY=...
OPENAI_MODEL=...
```

Credentials stay in this file instead of `~/.paseo/config.json`. A launcher
already installed at `<bin-dir>/jessica-paseo` takes precedence; a generated
one is regenerated. Otherwise an existing custom launcher is kept unchanged
when found at `~/jessica-paseo` or on `PATH`, and the provider entry is
updated to use it. If the launcher does not already pass `--config`, the
installer adds `--config <home>/harness.toml` to the Paseo provider command so
that ACP sessions are persisted and can be resumed. A kept custom launcher
owns its own credentials; `--paseo-env-file` is not read by it, and values
imported with `--paseo-env-from` or set with `--paseo-env-set` are written to
the credential file but are not consumed by that launcher. A kept custom
launcher must still answer Paseo's `--version`
probe itself; the installer warns when its version differs from the installed
binary. The generated launcher delegates to `jessica --version`.

To import existing credentials instead of editing the template, pass
`--paseo-env-from` and map non-Jessica names with `--paseo-env-map`:

```bash
./install.sh --paseo \
  --paseo-env-from ~/.hermes/.env \
  --paseo-env-map DEEPSEEK_API_KEY=ANTHROPIC_API_KEY \
  --paseo-env-set JESSICA_PROVIDER=anthropic \
  --paseo-env-set ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic \
  --paseo-env-set 'ANTHROPIC_MODEL=deepseek-flash[1m]'
```

Recognized credential variables are `JESSICA_PROVIDER`, `OPENAI_API_KEY`,
`OPENAI_BASE_URL`, `OPENAI_MODEL`, `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`,
and `ANTHROPIC_MODEL`. The credential file is created with mode 600; imported
values are written atomically, and values are never printed.

After updating the Paseo config, `install.sh` runs `paseo reload` and
`paseo provider diagnostic jessica` when `paseo` is available. Use
`--no-paseo-reload` and `--no-paseo-verify` to skip those steps, or
`--paseo-strict` to turn failed checks into an installation error. If the
credential file has no active provider/key, the installer warns that prompts
will fail until it is filled.

Options include `--from-release`, `--bin-dir <dir>`, `--home <dir>`,
`--paseo-home <dir>`, `--paseo-env-file <path>`, `--paseo-env-from <file>`,
`--paseo-env-map <SRC=DEST>`, `--paseo-env-set <KEY=VALUE>`,
`--no-paseo-reload`, `--no-paseo-verify`, `--paseo-strict`, `--no-config`, and
`--force-config`; run `./install.sh --help` for the full list.
`JESSICA_RELEASE_BASE_URL` overrides the release download base URL, for mirrors
or local testing.

Run it with:

```bash
export PATH="$HOME/.local/bin:$PATH"
export OPENAI_API_KEY=...

jessica --config ~/.jessica/harness.toml "your prompt"
jessica acp --config ~/.jessica/harness.toml
```

## Governed CLI demo

> `examples/typo.md` deliberately contains a misspelling. The example config
> in `examples/harness.toml` verifies that it is corrected, which makes the
> acceptance-failure retry path observable.

Run the example from the workspace root:

```bash
cargo run -p jessica-cli --bin jessica -- --config examples/harness.toml "修改 examples/typo.md 中的拼写错误并验证"
```

`OPENAI_API_KEY` is required. `OPENAI_BASE_URL` and `OPENAI_MODEL` select an
OpenAI-compatible endpoint and model.

## Profiles and effective configuration

Jessica resolves configuration in this order: built-in defaults, the selected
`profile.preset`, then explicit fields in the TOML document. Explicit values
always win, including an explicit empty `policy.allowed_tools`.

```toml
[profile]
preset = "dev"   # default; also accepts "safe", "ci", or "lab"
trace = "strict" # default; use "off" to disable persistence
```

Presets only supply safe defaults; they never enable memory, skills, or
reliability. `safe` narrows the default allowlist to `read_file`; `dev`, `ci`,
and `lab` use `bash`, `read_file`, and `write_file`. Side-effecting subsystems
therefore stay opt-in.

Presets and allowlists do not enable the native `bash` tool by themselves. It
also requires `[tools.bash] enabled = true`; without that explicit opt-in bash
stays hidden even when the profile and `policy.allowed_tools` include it.
The code default remains `enabled = false`; new installations generated by
`install.sh` opt in explicitly, while existing configurations are never
rewritten. Add the opt-in manually to keep or enable command execution:

```toml
[tools.bash]
enabled = true

[tools.command]
backend = "auto"          # auto | local | acp
max_terminals_per_session = 4
```

Trace persistence is strict by default. A relative path resolves against the
startup workspace, and the event store plus any missing parent directories are
created on first run:

```toml
[events]
path = ".jessica/events.db" # the default when omitted
```

Set `trace = "off"` to disable persistence. Combining it with an explicit
`events.path` is rejected instead of silently overriding one side. `--resume`,
`replay`, and ACP session recovery require trace persistence.

`jessica config` prints the fully resolved configuration as JSON without
opening a provider, event store, memory or skills database, or wasm module:

```bash
jessica --config ~/.jessica/harness.toml config
```

### Context-window budget

`[context]` is separate from `[budget].max_tokens`: the budget caps the tokens
charged across a turn, while the context window describes one provider request.
A missing `[context]` section disables compression; the `harness.toml`
generated by `install.sh` enables it. The runtime defaults are shown below.

```toml
[context]
enabled = false             # disabled when the section is absent
max_context_tokens = 128000 # model context window
reserve_output_tokens = 8000 # room left for the response
compression_threshold = 0.8 # fraction of the usable window
keep_recent_turns = 4       # completed turns compression preserves
summary_max_tokens = 2000   # cap for one compression summary
```

`reserve_output_tokens` must be smaller than `max_context_tokens`, and
`compression_threshold` must be finite and between `0.0` and `1.0`; invalid
values fail configuration loading. With `enabled = true`, the engine estimates
the prompt from UTF-8 byte lengths before each provider call and calibrates
later estimates from the provider's reported prompt-token usage. When the
calibrated estimate reaches the trigger, the oldest completed turns are
replaced for that request by one marked, system-provided summary. The system
prompt, memory and skill injections, the most recent `keep_recent_turns`
completed turns, the current input, and complete assistant tool-call/tool-result
pairs are preserved. The summary request uses the same provider with no tools
and a fixed prompt; both it and the main request are charged against
`[budget].max_tokens`.

Compression is fail-open: a provider error, timeout, empty summary, incomplete
tool pair, or summary that does not reduce the estimate leaves the original
context in place. It affects only the messages of the current provider call —
the runtime transcript and legacy event stream keep the original history.

Every compressed provider call records a trace-only `ContextCompressed` event
with the call number, strategy version, replaced range and digest, the exact
summary system message, its digest, and the before/after estimates. Trace
schema version 4 introduced this evidence; from v0.21.0 schema version 5
carries it as a versioned `context.compressed` domain event.
`trace verify --replay` uses the recorded summary to rebuild and check the
compressed view, so it never calls a provider and never re-summarises. Missing evidence, a summary or range that
does not match, or an unsent evidence event makes verification fail closed.
Compressed requests are only sent when the turn has a trace sink: without one,
compression is skipped and the original context is used. Summary text is stored
in the trace and its exports with the same privacy as ordinary messages.
Compression remains disabled by default; `enabled = false` turns it off
entirely. The section is hot-reloadable and applies to the next turn.

Requests use one fixed prefix order: system prompt, tool schemas, memory
guidance, skill guidance, conversation history, then the current input. The
prefix is byte-stable between compressions and a new turn only appends to it;
a compression summary is inserted once after the preserved prefix, never by
reordering the prompt, tools, memory, or skill blocks. Anthropic explicit
prompt caching is opt-in with `ANTHROPIC_PROMPT_CACHE=true` (default `false`):
it adds ephemeral `cache_control` breakpoints to the stable system prompt and
the last tool definition. Anthropic may still decline to cache a prefix below
its model-specific minimum. OpenAI-compatible servers cache automatically where
supported, so Jessica sends no client-side marker there and never claims a
cache hit. Cached-token counters reported by either provider are written to the
`tracing` log and are not added to the provider-neutral `TokenUsage`.

#### Long sessions and limits

A long session keeps its original transcript in the event store. Compression
only changes the messages of one provider call; it never rewrites the runtime
transcript, the legacy event stream, or the ACP history. `session/load` and
`--resume` therefore rebuild the uncompressed committed conversation, and the
next turn compresses that view again. Within one turn, a summary for the same
replaced range and digest is computed once and reused by later provider calls,
such as tool rounds.

Limits worth planning for:

- compression requires `enabled = true` and a trace sink on the turn;
- each summary is an additional provider request that counts against
  `[budget].max_tokens`, is bounded by `summary_max_tokens`, and is truncated
  rather than streamed into the transcript;
- token counts are upper-biased estimates from UTF-8 byte lengths and
  per-message/tool-schema overhead, calibrated from reported prompt usage, not
  a model tokenizer;
- `[acp] max_history_messages` and `max_history_bytes` trim committed history
  before the engine runs, so compression cannot recover turns the ACP adapter
  has already dropped;
- every compressed provider call stores its full summary text in trace
  evidence, so event stores and exported bundles grow with each compression and
  must be treated as conversation data.

## Tool catalog and exposure

Every turn rebuilds a host-side tool catalog. A tool is exposed to the model
only when all of these host decisions agree:

1. its source is available this turn (native, configured WASM, session MCP, or
   enabled delegation);
2. its name is in `policy.allowed_tools`;
3. `tools.profile` permits that source/name pair;
4. for the native `bash` tool, `[tools.bash] enabled = true` is set.

Being in the allowlist is necessary but never sufficient. The profile table is
owned by `jessica-engine` (`CatalogProfile`); the CLI only parses
`tools.profile` and reports the same decision in `jessica tools list --all`.

```toml
[tools]
profile = "full"          # default; also "readonly", "coding", "ops"
max_exposed_tools = 64
max_tool_schema_bytes = 131072
inline_threshold_bytes = 32768    # results up to this size stay inline
max_inline_bytes = 65536          # hard cap entering the model context
max_artifact_bytes = 16777216     # bytes stored for one artifact
artifact_dir = ".jessica/artifacts"
artifact_retention_days = 7
artifact_max_bytes = 268435456

[tools.read_file]
timeout_ms = 5000         # defaults to budget.tool_timeout_ms
max_args_bytes = 65536    # optional pre-execution argument limit

[tools.edit_file]
timeout_ms = 5000
max_args_bytes = 65536

[tools.apply_patch]
timeout_ms = 5000
max_args_bytes = 65536

[tools.list_dir]
ignore_dirs = [".git", "target"]  # only single path components
max_entries = 500

[tools.grep]
ignore_dirs = [".git", "target"]
max_files = 2000
max_file_bytes = 1048576
max_matches = 200
max_output_bytes = 65536

[tools.git_status]
timeout_ms = 5000
[tools.git_diff]
timeout_ms = 5000

[tools.exec]
timeout_ms = 10000
max_args_bytes = 65536

[tools.bash]
enabled = false           # code default; install.sh opts in for new installs
sandbox = "process"       # process | isolated; isolated raises the shared policy
timeout_ms = 10000        # cannot exceed bash's internal 10 s deadline

[tools.command]
backend = "auto"          # auto | local | acp
max_terminals_per_session = 4
```

| Profile | Native tools exposed when allowlisted |
| --- | --- |
| `readonly` | `read_file`, `read_artifact`, `list_dir`, `grep`, `git_status`, `git_diff` |
| `coding` | the read-only set plus `write_file`, `apply_patch`, `edit_file`, `exec` |
| `ops` | the read-only set plus `bash`, `exec` |
| `full` | every allowlisted tool, including WASM, MCP, and `delegate_task` |

The six read-only tools in the table are `read_file`, `read_artifact`,
`list_dir`, `grep`, `git_status`, and `git_diff`. `exec` adds arbitrary
program execution, so it is exposed only by `coding`, `ops`, and `full`, must
appear in `policy.allowed_tools`, and still asks for interactive approval when
an ACP permission gate is installed. Reads, searches, and git inspection are
governed by the allowlist alone. The three file writers (`write_file`,
`apply_patch`, and `edit_file`) are exposed only by `coding` and `full`; being
in a compatible profile is still necessary but not sufficient, because the
allowlist must name them too.

### Policy rules v2 and approval modes

`policy.allowed_tools` remains the top-level exposure allowlist: a tool outside
it is never registered, and `jessica policy simulate` reports it as hidden.
Parameter-level rules then decide individual calls for tools that are already
exposed. Rules are optional and additive; an empty `rules` list preserves the
original allowlist-only behavior.

```toml
[policy]
allowed_tools = ["read_file", "write_file", "exec", "delegate_task"]

[[policy.rules]]
id = "protect-secrets"
tool = "read_file"
path_glob = "secrets/**"
action = "deny"
reason = "classified material stays unread"

[[policy.rules]]
id = "ask-push"
tool = "exec"
program = "git"
args_prefix = ["push"]
action = "ask"
reason = "pushing needs review"

[approval]
mode = "ask" # "ask" | "deny" | "allow"; default "ask"
```

A rule may set any combination of these conditions; every present condition
must match (logical AND):

| Field | Meaning |
| --- | --- |
| `tool` | One name or an array of names. Omit it to match every tool. |
| `path_glob` | Glob matched against the canonical workspace-relative path. Native file tools use their `path` argument; `apply_patch` uses the single target path extracted from its `---`/`+++` headers; `exec` uses its canonical `cwd`. |
| `program` | Exact `exec.program`. Only meaningful for `exec`; `bash` is accepted by validation but never matched. |
| `args_prefix` | Required prefix of `exec.args`. Only meaningful for `exec`; `bash` is never tokenized. |

`bash` is deliberately opaque: its command string is never split or parsed, so
`program`/`args_prefix` rules never match bash and `path_glob` never inspects
its command. Paths are canonicalized before matching; `..` escapes, symlink
escapes, and uncanonicalizable paths are structured denials rather than silent
non-matches. `write_file` may name a missing target as long as its nearest
existing ancestor is inside the workspace.

Rules must have a unique non-empty `id`, at least one matching condition,
`action` set to `deny`, `ask`, or `allow`, and no unknown fields. An empty
`path_glob`, `program`, or `args_prefix` is rejected.

Evaluation order is fixed and independent of configuration order: every
matching `deny`, then every matching `ask`, then every matching `allow`.
Within one priority the first configured match wins. If no rule matches, the
approval mode applies to sensitive tools; tools outside the sensitive set stay
allowlisted.

The glob subset is intentionally small and dependency-free: `*` matches zero or
more characters within one segment, `**` is recognized only as a complete
segment and matches zero or more segments, and `?` matches one character.
Character classes, brace expansion, and backslash escapes are literal
characters. Matching always uses slash-separated workspace-relative paths, so
there are no platform-specific path semantics.

`apply_patch` and `edit_file` also refuse protected paths by default. This
check runs after `deny` rules and before `ask` rules and the approval fallback,
so an `ask` rule cannot turn the default denial into a prompt and
`approval.mode = "allow"` cannot auto-approve it. A protected path has a
`.git`, `.jessica`, or `.ssh` component; is named `.env` or starts with
`.env.`; is named `id_rsa`, `id_dsa`, `id_ecdsa`, or `id_ed25519`; or ends in
`.pem`, `.key`, `.p12`, or `.pfx`. This default denial exists because those
files commonly hold credentials and repository control state. Only an explicit
`allow` rule that matches the path overrides it, so an operator who really
means to edit `.env` can say so in one place. `write_file` keeps its pre-9.7
behavior and is not covered by this extra gate.

Approval modes:

| Mode | Behavior |
| --- | --- |
| `ask` (default) | Sensitive tools and matching `ask` rules need one-time approval. A terminal CLI turn prompts on stderr and accepts `y`/`yes`; ACP uses `session/request_permission`. Without a gate, an explicit `ask` fails closed. |
| `deny` | Sensitive tools and `ask` rules are denied unless a matching `allow` rule permits the call. Use this mode for unattended CI. |
| `allow` | Policy-allowed sensitive tools and `ask` rules run without a prompt, but Jessica records a `PermissionDecided { Allow }` event before execution. If that event cannot be recorded, the call does not run. |

An `ask` rule enables the terminal prompt on its own, even without an
`[approval]` section. It does not start prompting for legacy-sensitive tools
that no rule mentions.

The fixed sensitive set is `bash`, `exec`, `write_file`, `apply_patch`,
`edit_file`, and `delegate_task`. External tools are classified by the host,
not by their own claims: an MCP or WASM descriptor whose host classification is
destructive or open-world also requires one-time approval whenever a
permission gate is installed, even without an explicit `[approval]` section.
Provider annotations are advisory. An MCP tool
is treated as read-only only when `readOnlyHint = true` and
`destructiveHint = false`; a missing or conflicting `destructiveHint` keeps the
destructive baseline, and a missing `openWorldHint` keeps the network baseline.
An unannotated MCP tool is therefore destructive and open-world, while a
read-only annotated MCP tool stays policy-only. WASM manifest v2 annotations
can escalate a tool to destructive or open-world, which requires approval;
manifest v1 and unannotated v2 WASM tools keep the read-only sandbox baseline.
The host always owns the final classification: an annotation can make the host
more cautious, never prove a tool safe. Approval requests carry only the tool
name, a bounded argument summary, and a reason. For `write_file` the summary is
a bounded line-diff
summary rather than the file body; for `edit_file` it reports the path plus old
and new byte/line counts; for `apply_patch` it reports the target path, hunk
counts, added/removed lines, and whether the call is a dry run. Neither editor
summary contains patch or file content, and a malformed patch is summarized as
unparseable rather than echoed. For `exec` the summary is program, argument
list, and `cwd`. Unknown tools keep their argument shape with secret-looking
keys redacted and oversized values truncated. Environments and credentials are
never read or sent.

#### Migration from 9.1

- Existing configurations still load. `policy.allowed_tools` keeps its
  meaning, and an empty `rules` list plus no `[approval]` section preserves the
  native split: ACP asks for the fixed sensitive set, while a CLI turn without
  a permission gate runs allowlisted native tools.
- External tools now follow their host classification. Under an ACP gate,
  destructive or open-world MCP/WASM descriptors ask even without `[approval]`.
  Unannotated MCP tools take the conservative destructive/open-world baseline,
  so they prompt; read-only annotated MCP tools and v1 or unannotated WASM
  tools do not.
- Adding `[approval] mode = "ask"` is an explicit choice: a CLI turn without a
  terminal gate now fails closed for sensitive tools instead of running them
  silently.
- Rules cannot expose a tool. Add the name to `policy.allowed_tools` (and use a
  compatible `tools.profile`) before a rule can affect it.
- Prefer a `deny` rule over removing a tool from the allowlist when the model
  should see an explicit, explainable denial.

#### Simulating a decision

```bash
jessica --config harness.toml policy simulate \
  --tool read_file --args '{"path":"secrets/token.txt"}'
```

The output names the tool and source, the final decision, the matched rule (or
`-`), the approval disposition, and the reason:

```text
tool: read_file
source: native
decision: deny
rule: protect-secrets
approval: denied
reason: classified material stays unread
```

Simulation loads the same catalog as `jessica tools` (including WASM manifests)
but never constructs a provider, event store, memory or skill database, MCP
session, or executes a tool. Unknown tools, hidden tools, invalid JSON,
non-object arguments, and uncanonicalizable paths exit nonzero with a
structured diagnostic. `--tool <name> --args '<json>'` and the `--tool=...` /
`--args=...` forms are equivalent.

### Native tools

- `read_file` accepts a workspace-relative `path`, plus optional `offset` and
  `limit`. `offset` is a **1-based line number** (not a byte offset); `limit`
  is a line count defaulting to 2000 and capped at 10000. Output is always
  prefixed with one-based line numbers (`\t` separator). Files are capped at
  16 MiB; a NUL byte or invalid UTF-8 is reported as a binary/invalid text
  error instead of being returned. A footer reports the next offset when more
  lines are available. Paths are canonicalized and must remain inside the
  workspace, so `..` and symlink escapes are rejected.
- `list_dir` accepts an optional workspace-relative `path`. Entries are sorted
  by name, capped at `tools.list_dir.max_entries`, and `.git`/`target` are
  skipped by default (`ignore_dirs` is configurable; entries must be single
  path components). Symlinks are reported with their target but never
  followed. The listing summarizes directories, files with byte sizes, and
  symlinks, and appends an explicit truncation notice when the cap is hit.
- `grep` performs a **literal substring search**; regex metacharacters are
  matched as plain text. It accepts `pattern`, an optional workspace-relative
  `path`, and optional `case_sensitive`. Directories in `ignore_dirs` are
  skipped, as are binary files (NUL or invalid UTF-8), files larger than
  `max_file_bytes`, and unreadable entries. The tool caps scanned files,
  matches, and total output bytes; output is `relative/path:line:text`. A
  summary reports skips and truncation instead of silently dropping them.
- `git_status` and `git_diff` run the `git` binary directly with fixed
  read-only arguments (`status --porcelain=v1 --untracked-files=all` and
  `diff --no-ext-diff --no-color --`). They accept no arguments, so callers
  cannot inject git options or a shell command. The working directory is the
  canonical workspace root. Outside a repository the tool returns a structured
  hint instead of panicking; a spawn failure, timeout, or non-zero git exit is
  a tool error, while a clean tree or empty diff returns a normal message.
- `exec` accepts `{program, args, cwd?, timeout_ms?}`. It runs one program with
  an explicit argument array, never through a shell, so spaces, `$()`, and
  globs are literal. `cwd` must resolve inside the workspace. A non-zero exit
  is a **completed** call with `is_error = false` and a JSON result carrying
  `status`, `exit_code`, `duration_ms`, and capped stdout/stderr plus their
  byte counts and truncation flags. Only spawn, timeout, and I/O failures set
  `is_error = true`. Executions use the Phase 9.2 supervisor: empty inherited
  environment, credential filtering, one deadline, and per-stream output
  caps, plus the configured command isolation policy. `exec` requires policy
  and ACP approval; unlike `bash` it has no separate enable gate.
- `edit_file` accepts `{path, old, new, expected_occurrences?}` and performs a
  **literal** replacement (no regex). `old` must occur exactly the expected
  number of times: one occurrence succeeds without `expected_occurrences`,
  multiple occurrences require an explicit count, and a zero or mismatched
  count is an error instead of a partial edit. The file must already exist,
  be regular, decode as UTF-8, and be at most 16 MiB. The write is atomic: a
  sibling temporary file is flushed and synced, then renamed over the target,
  so a failure leaves the original untouched and no temporary file behind.
- `apply_patch` accepts `{patch, dry_run?}` and applies a minimal single-file
  unified diff. It supports `---`/`+++` headers with optional `a/`/`b/`
  prefixes and `@@ -start[,count] +start[,count] @@` hunks made of context,
  addition, and removal lines. Multiple files, renames, `/dev/null`, CRLF,
  `\ No newline at end of file`, and `.`/`..` path components are rejected.
  Every hunk is verified against the current content before anything is
  written; `dry_run = true` reports the would-be result and writes nothing.
  Like `edit_file`, a successful patch replaces the target atomically and
  never leaves a partially written file. Patch size is capped at 1 MiB and
  the target at 16 MiB. Both editor tools are destructive writers, require
  interactive approval under the fixed sensitive set, and honor the protected
  path gate described above.
- These are the dependency-free 9.7a editor tools. The 9.7b additions -- a
  `glob` tool and regex `grep` -- are **not implemented**, and this build
  adds no `globset` or `regex` dependency; literal `grep` remains the only
  search tool.

`read_artifact` is not in the default allowlist. Add it to
`policy.allowed_tools` if the model should paginate artifacts created by large
tool results; profile filtering is necessary but not sufficient, exactly as for
every other tool. It is read-only, accepts only an artifact digest (never a
filesystem path), and its own results bypass result management so pagination
cannot recursively create more artifacts.

Narrow profiles never expose WASM, MCP, or delegation tools. The default is
`full`; choose a narrower profile to enforce least privilege. `ops` and `full`
still need the `[tools.bash] enabled = true` opt-in before bash is exposed, and
the system prompt does not advertise a disabled bash tool. Adding `exec` to the
profile is necessary but not sufficient: it must also be in the allowlist, and
ACP clients receive a permission request before it runs.

New native tools are never exposed by a narrow profile merely because they
exist. `jessica tools list --all` shows each hidden reason, and `inspect`
reports whether a tool is read-only, its result format, and its effective
limits.

Hidden tools are not registered, so they never appear in the provider tool
schema and cannot execute. A model that hallucinates a hidden name receives an
`unknown tool` error result. `jessica tools list --all` and
`jessica tools inspect <name>` explain every hidden reason, including
`disabled; set [tools.bash].enabled = true` for a bash tool that the policy and
profile would otherwise permit. Exceeding either exposure budget fails turn
startup with an actionable error instead of silently dropping tools. Per-tool
`max_args_bytes` is checked before policy, approval, and execution; `timeout_ms`
overrides the global tool timeout for that tool. The whole `[tools]` section,
including `[tools.bash]` and `[tools.supervisor]`, is hot-reloadable and applies
to the next turn.

### Command execution

`bash` and `exec` share one command backend selected by `[tools.command]`:

```toml
[tools.command]
backend = "auto"          # auto | local | acp
max_terminals_per_session = 4
```

- `local` runs the command inside the Jessica process through the supervisor:
  cleared environment, credential filtering, one deadline, bounded output, and
  the configured isolation policy. Use `[command_isolation] mode = "isolated"`
  (or `[tools.bash] sandbox = "isolated"`) when OS isolation is required.
- `acp` runs the command through the ACP client's `terminal/create`,
  `terminal/wait_for_exit`, `terminal/output`, `terminal/kill`, and
  `terminal/release` methods. The client owns the process and environment.
  Jessica attaches the terminal to the originating tool call with
  `ToolCallContent::Terminal`, so ACP clients such as Paseo can show its live
  output. A client that does not advertise `terminal` receives a structured
  tool error instead of a silent local fallback.
- `auto` uses the ACP terminal when the client advertises `terminal` and the
  local supervisor otherwise. The code default is `local`; new `install.sh`
  configurations set `auto`. `bash` still requires `[tools.bash].enabled =
  true`, and `exec` still must appear in `policy.allowed_tools`.

ACP v1 terminals have no stdin method. Commands that prompt for input (`ssh`,
`vim`, `git rebase -i`) will wait until the tool deadline and are then killed;
use non-interactive flags instead. ACP terminal output is a merged
stdout/stderr stream and is truncated from the start by the client's
`outputByteLimit`; results are marked `merged`/`truncated`. Local output keeps
stdout and stderr separate.

The ACP backend executes on the client side. It inherits the client's launch
environment, not Jessica's filtered environment; if that launch environment
contains credentials, the command can read them. Use `backend = "local"` when
strict environment or OS isolation matters; `command_isolation.mode =
"isolated"` rejects an external command backend instead of letting it bypass
the Linux process/rlimit boundary. Cancelling a prompt, closing or deleting a
session, and process shutdown kill and release every tracked terminal.
Delegated child agents always use the local backend.

### WASM tool manifests

WASM plugins are declared with `[wasm] manifests = [...]`; a tool must also be
in `policy.allowed_tools` and exposed by the `full` profile. A manifest's
optional `version` selects the schema: missing means version 1, and the only
accepted values are 1 and 2. The catalog reports `manifest-v1` or
`manifest-v2` as the descriptor version.

Both versions keep the same sandbox boundary: the guest runs with read-only
preopens, no write directory, no network capability, a fresh instance per call,
and fuel, wall-clock, memory, table, and instance limits. A v1 manifest has no
annotations and is classified as read-only and policy-only.

A v2 manifest may add an `annotations` object with required `read_only`,
`destructive`, and `open_world` booleans. Every field must be present; unknown
fields, a v1 manifest with `annotations`, or an unsupported version is rejected
at load time. `read_only = true` together with `destructive = true` or
`open_world = true` is rejected as a conflicting declaration. The host derives
the descriptor capabilities from the declaration: `destructive` or `open_world`
escalates the tool, makes it non-read-only, and requires one-time approval
under an ACP permission gate, while a fully read-only declaration keeps the
policy-only path. The host computes `read_only` as
`!destructive && !open_world`, so a declaration can make the host more cautious
but can never widen the sandbox; even a tool that declares destructive behavior
still has no write preopens and no network.

Results from every manifest version pass through the result manager. A result
above `tools.inline_threshold_bytes` is stored as a workspace artifact and the
model receives only a bounded preview, digest, and `read_artifact` cursor. See
[Result manager and artifacts](#result-manager-and-artifacts). The
`examples/plugins/echo/manifest.json` fixture is a v2 manifest with fully
read-only annotations.

### Execution supervisor

`bash`, `exec`, `git_status`, `git_diff`, the command sensor, and the
acceptance check run under one supervisor:

```toml
[tools.supervisor]
env_allowlist = ["CARGO_HOME", "RUSTUP_HOME"]  # additions to the defaults
command_timeout_ms = 10000    # defaults to min(budget.tool_timeout_ms, 10 s)
max_output_bytes = 65536      # defaults to min(64 KiB, budget.max_result_bytes)
sensor_timeout_ms = 10000     # defaults to command_timeout_ms
acceptance_timeout_ms = 10000 # defaults to command_timeout_ms
```

Every child starts from an empty environment. The defaults `PATH`, `HOME`,
`LANG`, `TERM`, and `TMPDIR` are always present; `env_allowlist` adds names and
cannot remove them. Empty names, wildcards, and credential-bearing names
(`OPENAI_*`, `ANTHROPIC_*`, `JESSICA_*`, `*_KEY`, `*_TOKEN`, `*_SECRET`,
`*_PASSWORD`, SSH/dynamic-linker variables, and similar) are rejected at load
time and filtered again at execution time. Provider keys and Jessica host
credentials therefore never reach a command, sensor, or acceptance process.

The deadline covers spawning, reading both pipes, and waiting for exit. A
timeout fails the tool or check instead of hanging the turn. The default
`process` mode keeps the compatibility behavior: it kills only the direct child
and applies no rlimits. It is **not** a security sandbox.

### Command isolation

OS isolation is explicit opt-in and fail-closed:

```toml
[command_isolation]
mode = "process"        # process | isolated; default is process
network = false         # isolated mode denies IP networking by default
max_cpu_seconds = 10
max_memory_mb = 512
max_file_size_mb = 64
max_processes = 1024
max_open_files = 256
writable_roots = []     # extra writable dirs; relative to the workspace
```

`mode = "isolated"` (or `[tools.bash] sandbox = "isolated"`) is enforced by
the shared `IsolationPolicy` on every local command path: `bash`, `exec`, git
tools, the command sensor, acceptance checks, and delegated child commands.
`[tools.bash] sandbox = "isolated"` raises the shared effective mode to
`isolated`; a `process` bash setting can never relax a globally isolated
policy. `container` is rejected by configuration loading.

On Linux, `isolated` runs each command in a fresh session/process group and
sets `RLIMIT_CPU`, `RLIMIT_AS`, `RLIMIT_FSIZE`, `RLIMIT_NOFILE`,
`RLIMIT_NPROC`, `RLIMIT_CORE = 0`, `PR_SET_NO_NEW_PRIVS`, and a parent-death
signal. Timeout, cancellation, drop, and normal completion clean remaining
process-group members with `SIGTERM`, a short grace period, then `SIGKILL`.
Linux enforces `RLIMIT_NPROC` per real UID across the user's processes and
threads, not per command tree; cgroup-based per-tree accounting is deferred.

Filesystem isolation uses Linux Landlock. `/usr`, `/bin`, `/sbin`, `/lib`,
`/lib64`, `/lib32`, `/etc`, `/opt`, `/dev`, and `/sys` are read-only; `/dev`
device files such as `null`, `zero`, and `urandom` remain writable. The
command's working directory, configured `writable_roots` (relative entries
resolve against the workspace root), and a dedicated mode-0700 temporary
directory are writable. The dedicated directory is exported as `TMPDIR` and
removed after the command. `$HOME`, `~/.ssh`, `~/.aws`, `~/.config`, other
common credential directories, and arbitrary paths outside the allowed roots
are not readable or writable. `/proc` is restricted to the supervised process's
own `/proc/self` entry rather than all of procfs. `writable_roots` entries
cannot contain `.`/`..`, name `/`, or overlap system, home, or credential
paths; violating roots fail closed before spawn.

By default, `network = false`. On Linux this combines Landlock ABI 4 TCP
bind/connect denial with a narrow seccomp filter that rejects
`socket(AF_INET)` and `socket(AF_INET6)` creation, covering UDP and raw IP
creation as well while leaving `AF_UNIX` and ordinary file/process syscalls
untouched. `network = true` explicitly disables those network restrictions
while keeping filesystem and resource isolation active. Default isolated mode
therefore requires Landlock ABI 4 (Linux 6.7+) and seccomp; with
`network = true`, Landlock ABI 3 (Linux 6.2+) is sufficient for filesystem
isolation. ABI or seccomp failures are reported as `IsolationUnavailable`.

Before a turn is assembled and again before each command, preflight verifies
the kernel prerequisites. If the platform or host cannot enforce the requested
policy, Jessica returns a structured `IsolationUnavailable` error and does not
spawn the command or silently fall back to `process`. Because ACP client
terminals run outside Jessica's OS boundary, `isolated` mode rejects an
external command backend and requires local execution.

The effective mode and failure kind are emitted as structured `tracing` fields
(`isolation_mode`, `error_kind`, `timeout_ms`) without command arguments or
environment values, and preflight rejections increment
`jessica_sandbox_denials_total`. The A-level trace schema is unchanged; no
isolation metadata is inserted into `AgentEvent` or `TracePayload`. `isolated`
is not a VM or container and does not defend against kernel vulnerabilities,
hardware side channels, or local privileged daemons.

Policy is not a complete security boundary for `bash` or `exec`. Jessica does
not parse command strings, and `exec` deliberately accepts an arbitrary
program path plus argument array, so `policy.allowed_tools` can only permit or
block the tool as a whole. In `process` mode run either tool only in trusted
workspaces; in `isolated` mode the Linux process, rlimit, Landlock filesystem,
and network boundaries apply.

Output beyond `max_output_bytes` per stream is truncated with a notice that
records the original byte count. The rendered `bash`, `exec`, and git results
are also capped at the same value, and any tool result above
`inline_threshold_bytes` is stored as an artifact with a bounded preview, so a
large command output cannot trip `ResultSizeGuard` or turn into
`BudgetExceeded`. A non-zero exit still means “the command ran and failed” and
keeps its exit code; only spawn, timeout, read, and wait failures are supervisor
errors.

`[tools.supervisor]` and `[command_isolation]` are rebuilt for each turn, so
changes apply to the next turn and never to an already running child. Delegated
child `bash` and `exec` use the same resolved supervisor settings and isolation
policy: the environment allowlist, per-tool deadlines, per-stream output caps,
and process-group/rlimit enforcement. Child `exec` runs through the same
`HarnessCommandRunner` path as native `exec`, and every child result passes
through the parent turn's result manager, so an oversized child result becomes
a workspace artifact with a bounded preview. Each child tool call is still
bounded by the fixed 5-second child tool timeout in addition to the configured
deadline.

```bash
jessica --config ~/.jessica/harness.toml tools list
jessica --config ~/.jessica/harness.toml tools list --all
jessica --config ~/.jessica/harness.toml tools inspect write_file
```

`list` prints exposed tools sorted by name. `--all` adds hidden tools and the
reason each is hidden. `inspect` prints the descriptor, capabilities, effective
limits, approval policy, argument-field hints, and the schema digest. The
schema digest is `sha256:` plus the SHA-256 of the canonical schema JSON with
object keys sorted recursively, so the same configuration always produces the
same output. These commands never open a provider, event store, memory or
skills database, or MCP connection; they also do not create `.jessica/`.

### Delegated child agents

`delegate_task` is exposed only by the `full` profile, only when
`policy.allowed_tools` names it, and only when `[delegation] enabled = true`.
Its descriptor is destructive and interactive: under an ACP permission gate the
top-level call asks for approval before any child starts, and the decision is
recorded as a `PermissionDecided` trace event. The child's own tools never send
separate permission requests; the single parent approval covers the child run.

Delegation is single-level. A child may request only names the parent currently
exposes: the requested names are checked against the parent's exposed set, and
the child then receives only the native subset (`read_file`, `write_file`,
`bash`, and `exec`). WASM, MCP, and `delegate_task` are always removed, so a
child cannot reach a tool the parent did not expose or start a nested
delegation. A request for a name outside the parent's exposed set fails before
any child provider request is made.

Several `delegate_task` calls in one assistant message can run as a bounded
concurrent batch when `[delegation].max_concurrent_children` is greater than
`1` (the default is `1`, which keeps the sequential path). Calls start in call
order within the limit, and the parent records all `tool_call_started` events
before the batch settles; `child_session_ended` and `tool_call_finished` follow
in call order. A child timeout or failure only fails its own call, sibling
children continue, and parent cancellation closes every open child. Siblings
still share the parent token budget, and the parent `max_tool_calls` budget
counts each `delegate_task` call once.

The engine validates at build time that `[delegation].timeout` is strictly
greater than the fixed 5000 ms child tool timeout and strictly less than the
parent `delegate_task` tool timeout; the CLI validates the same nesting at
startup. If a parent nevertheless finishes while a child is still open (for
example because a parent tool timeout dropped the child future), the journal
records the child as `cancelled` before the parent session end. A dropped child
is never recorded as `completed`.

Child `bash` and `exec` use the resolved supervisor settings described above,
including the environment allowlist, deadlines, output caps, and shared command
isolation policy. Every child tool result passes through the parent turn's
result manager, so oversized output becomes a workspace artifact with a bounded
preview. The child transcript is trace-only and linked to the parent
`delegate_task` call; see
[Trace verification and digests](#trace-verification-and-digests).

### Result manager and artifacts

Every tool result passes through the engine result manager before it reaches
the transcript, trace, sensor, or model. The manager is applied after execution
and before `ResultSizeGuard`; the guard remains the final backstop, but a
managed result never needs to trip it. Only `read_artifact`'s own output
bypasses management, so pagination cannot recursively create artifacts.

- A result at or below `inline_threshold_bytes` is returned unchanged.
- A larger result is stored as a content-addressed artifact. The model receives
  a bounded preview plus the `sha256:` digest, original byte count, `truncated`
  flag, and the next `read_artifact` offset.
- A result larger than `max_artifact_bytes` is truncated at a UTF-8 boundary,
  marked `truncated: true`, and its digest covers the stored bytes.
- `max_inline_bytes` is a hard cap on the text delivered to the model. The
  effective caps are additionally clamped to `budget.max_result_bytes`, so an
  existing configuration with a small result budget keeps working instead of
  producing `BudgetExceeded`.

The transcript and trace record this managed envelope — digest, byte counts,
truncation flag, cursor, and bounded preview — not the full stored artifact.
The complete bytes are only read back through `read_artifact` under its own
bounds.

All `[tools]` numeric artifact limits must be at least 1, and
`inline_threshold_bytes <= max_inline_bytes <= max_artifact_bytes` must hold.
`artifact_dir` must be a relative path inside the workspace; empty paths,
absolute paths, `..`, and paths that resolve outside the workspace through a
symlink are rejected at load time.

Artifacts are stored at `<artifact_dir>/<first two digest hex>/<64 hex digest>`.
Each artifact has a `.json` sidecar recording the version, digest, stored size,
tool name, creation time, original size, and truncation flag. The sidecar never
contains provider credentials, environment variables, tool arguments, or
command text. Writes use a same-directory temporary file, `fsync`, and rename;
directories are created with mode `0700` and files with mode `0600`. Existing
artifacts are content-addressed, so writing the same bytes again reuses the
same path.

`read_artifact` accepts `digest`, optional `offset`, and optional `limit`. It
returns one UTF-8 page with the artifact digest, actual offset, page byte count,
total size, and next offset. Offsets past the end, unknown or malformed digests,
symlinked paths, and missing or inconsistent sidecars produce structured tool
errors. The tool reads only files selected by digest under the configured
artifact directory; it never executes a tool, accepts a filesystem path, or
creates another artifact. `ArtifactStore`, `ResultManager`, and
`ReadArtifactTool` live in `jessica-engine`; the CLI only maps `[tools]` into
the engine `ResultConfig`. Reads require the v1 sidecar, so an artifact written
without one is rejected rather than served.

Once per turn, before the first oversized write, the manager runs one bounded
cleanup pass: artifacts older than `artifact_retention_days` are deleted first,
then the oldest remaining artifacts are deleted until the total is at most
`artifact_max_bytes`. Cleanup only considers well-formed artifact files and
sidecars under the configured directory, skips symlinks and corrupt entries,
and logs failures as warnings. A cleanup or write failure never fails the tool
call; the model receives a bounded fallback preview marked as unavailable.

> **Privacy:** artifacts contain raw tool output, are stored unencrypted inside
> the workspace, and may include secrets printed by a command or file. The
> sidecar omits credentials, but the artifact body does not redact anything.
> Keep `artifact_dir` out of version control, choose a short retention period,
> and avoid enabling tools that emit secrets in untrusted workspaces.

## Trace verification and digests

`jessica trace verify` audits recorded turn traces without creating or
migrating the configured event store (default `.jessica/events.db` relative to
the startup workspace). It does not execute a replay unless `--replay` is
requested:

```bash
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id>
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id> --replay
jessica --config ~/.jessica/harness.toml trace verify --all --json
jessica --config ~/.jessica/harness.toml trace verify --all --allow-open
jessica --config ~/.jessica/harness.toml trace verify --all --replay
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id> --expect <digest>
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id> --allow-pruned
jessica --config ~/.jessica/harness.toml trace prune --keep 100 --dry-run
jessica --config ~/.jessica/harness.toml trace prune --older-than 30d --yes
jessica --config ~/.jessica/harness.toml trace forget --turn <turn_id> --reason privacy --yes
jessica --config ~/.jessica/harness.toml trace forget --session <session_id> --reason privacy --yes
```

It checks structural completeness, v2 round/permission/child-session semantics,
v3 nested child-agent evidence, v4 compression evidence, and that every mirrored
agent event still exists in the legacy event stream with the same session,
timestamp, and payload. It also recomputes each turn's
SHA-256 hash chain from the stored column bytes, so an edited, deleted, or
inserted trace row is reported as a structural failure instead of being
verified. Trace schema version 5 is the current producer version; versions 1
through 5 remain readable, while a version newer than the build is rejected.
Version 5 introduces the versioned domain-event envelope (`EventEnvelope`,
`EventKind`, `EventSchema`, and `EventRegistry`): new writes carry
`TracePayload::Event` with an independent event kind/version, while unknown
kinds and versions are preserved for verification, replay, and export.
`AgentEvent` remains the deprecated v1–v4 compatibility decoder.
`--turn` and `--all` are mutually exclusive; `--allow-open` accepts traces
without a `turn_ended` marker but never accepts an invalid trace and is
rejected with `--replay`. `--allow-pruned` accepts a tombstoned turn as
structurally verified, reports its original digest and metadata, and skips its
replay; without it, a pruned turn exits `1`.

Schema version 3 adds `child_agent` entries. Each entry nests one event emitted
inside a delegated child session under the parent turn's trace chain; the
envelope keeps the parent attempt and the child session, and `call_id` links the
event to the parent `delegate_task` call. Child entries are trace-only and have
no legacy mirror row. When a trace contains child-agent evidence, `verify`
requires the child's `session_started.messages` to equal exactly the fixed
child system prompt plus the task from the preceding, not-yet-finished
`delegate_task` call in the same parent attempt and session. It then enforces
one-based child rounds, model deltas only inside an open round, paired tool
start/finish events, and the absence of parent-only or nested child lifecycle
events. The child `session_ended` reason, rounds, tool calls, and tool errors
must agree with the parent's `child_session_ended`; a missing child terminal is
accepted only for a cancelled (timed-out) child, and only when the reported
counters match the observed prefix. Traces with lifecycle-only child evidence
(for example version-2 traces or older version-3 producers) keep the earlier
relaxed checks.

Schema version 4 adds trace-only `context_compressed` evidence emitted before a
provider call whose prompt was compressed. The event records the provider-call
number, strategy version, replaced message range and digest, the exact summary
system message, its digest, the full compressed-view digest, before/after token
estimates, trigger, and summary provider/model. The verifier reconstructs the
transcript from the trace, requires evidence inside an open round and before
model output, and checks that the range, replaced digest, summary digest, and
rebuilt view all match. A mismatch is a `context_evidence` problem and makes
the turn invalid; replay is not attempted on invalid evidence.

`--replay` accepts `--turn` or `--all` but cannot be combined with
`--allow-open`. It rebuilds each fresh attempt from the trace's own bootstrap
messages and recorded runtime events, drives the deterministic replay engine,
and requires the produced event sequence to match. Version-1 fresh traces use
`turn_started.messages` as the bootstrap. Resumed traces start the real
`AgentLoop` from the recorded checkpoint conversation; the first
`round_started` supplies the checkpoint's completed-round offset, and replay
uses the same total round budget so budget-exhaustion messages match. It covers
closed fresh v1–v5 traces ending `completed`, `error`, or on the max-rounds
budget, plus closed single-attempt resumed v2–v5 traces with at least one model
round; broader subsets report `unsupported` and exit `1` instead of being
silently skipped. Compression evidence is a replay input, not a replayed
output: replay applies each recorded summary before the matching provider call,
validates the reconstructed view, and never calls a provider or re-summarises.
Unused, duplicate, misplaced, or tampered evidence fails the replay. Nested
`child_agent` lanes are replayed from their own recorded
`session_started.messages` and child events, so replay still never executes a
delegated child or issues a child provider call. A lane is compared event for
event when it ends `completed`, in a provider error, or on the max-rounds
budget. A cancelled lane, a tool-call-limit stop, a lane missing a reproducible
terminal, or a lane truncated mid-round cannot be reproduced: the parent attempt
may still replay, but the turn reports `replay.status: "partial"` with each
child's status and exits `1` (a missing terminal at a complete round boundary is
compared only as a recorded prefix and remains unsupported). A divergent child
lane invalidates the turn. Traces with only lifecycle child evidence and no
`child_agent` lanes keep the earlier behavior. `--all --replay` loads, verifies,
and replays one turn at a time so memory stays bounded by the largest single
trace. A mismatch invalidates that turn and the batch continues; an unsupported
but otherwise valid trace stays `ok` with `replay.status: "unsupported"`, a
parent-replayed trace with unsupported child lanes stays `ok` with
`replay.status: "partial"`, and the run exits `1` naming the affected turns.
`--expect` requires `--turn` and a 64-character hexadecimal digest
(case-insensitive); a matching digest leaves the report unchanged, while a
mismatch adds a `digest_mismatch` problem. Exit code `0` means every selected
trace passed; `1` means an invalid trace, an unallowed open trace, an unknown
turn, a pruned turn without `--allow-pruned`, a replay mismatch, an unreplayable
or partially replayable trace, or a storage/configuration error. `--json` emits
a stable report with `report_version: 3`, or `4` when tombstoned turns are
included; per-turn statuses (`ok`/`open`/`invalid`/`pruned`), per-turn `digest`,
optional `tombstone` details, optional replay results, and machine-readable
problem kinds.

Child evidence and compression summaries are as sensitive as parent evidence:
the child bootstrap contains the delegated task, the trajectory records child
model output, tool arguments, and tool results, and compression evidence stores
the exact model-written summary of earlier conversation. These entries live in
the same append-only trace database as the parent and appear in exported
bundles. `trace prune` and `trace forget` can remove them, but only as part of a
whole turn: a pruned/forgotten turn leaves an immutable tombstone with its
original digest. Treat any surviving event database or exported bundle as
carrying the full conversation of every turn that has not been explicitly
removed.

Auditing requires event-store schema version 4, which includes the tombstone
receipts, delete guards, and data-lifecycle receipt tables. A version-1 or
version-2 database must be opened once by a current read-write build before it
can be audited; read-only audit
never migrates and reports the required schema version instead. When a
read-write run leaves committed WAL frames, `trace verify`, `digest`, and
`export` audit a consistent in-memory snapshot without modifying the source
database or WAL.

### Trace retention and privacy deletion

`trace prune` and `trace forget` delete evidence only as a whole turn. Both
plan against the same audit snapshot used by `trace verify`, require a closed
turn that still passes structural, semantic, and legacy-mirror verification,
and then revalidate the closed state and digest in one read-write transaction.
Every deletion writes an immutable tombstone containing the original turn
digest, entry count, creation/removal timestamps, reason, and released payload
bytes. The database rejects an ordinary `DELETE` unless the matching tombstone
or `forgotten_sessions` receipt exists in the same transaction, so live rows
remain append-only.

- `trace prune` is retention. Choose exactly one of `--older-than <30d|24h|15m|10s>`,
  `--keep <n>` (keep the newest N closed turns), or `--max-bytes <n>` (prune the
  oldest closed turns until live trace payload fits). `--dry-run` prints the
  plan, `--yes` is required to delete, `--json` emits the report, and
  `--reason` defaults to `retention`. Open, corrupt, or digest-changed turns
  are never candidates; a turn whose sessions are still referenced by a
  surviving turn is skipped and reported. `--max-bytes` counts trace payload
  only.
- `trace forget` is privacy deletion. Choose `--turn <id>` or `--session <id>`;
  `--session` resolves to every turn that references it. `--reason` is
  required, `--dry-run` plans, and `--yes` deletes. A shared session, an
  open/invalid turn, or a missing trace refuses the whole request. Repeating a
  forget is idempotent.

`trace forget` removes only trace and legacy event evidence. To delete a
session across memory, skills, terminal skill jobs, the ACP index, and
trace/legacy together, use `jessica data forget` below. Prune and forget are
offline single-writer operations; do not run them while another process is
writing the same event store. On Unix, new evidence directories and files are
owner-only (0700/0600), and exported bundles are 0600.

### Cross-store data lifecycle

`jessica data forget --session <id>` is the privacy path for every store that
records session ownership:

```bash
jessica --config ~/.jessica/harness.toml data forget --session <id> \
  --reason privacy --yes
jessica --config ~/.jessica/harness.toml data forget --session <id> \
  --reason privacy --dry-run --json
jessica --config ~/.jessica/harness.toml data forget --artifact <sha256:digest> \
  --reason privacy --yes
```

The session path plans first and refuses the whole request while a skill job is
still pending or processing. It deletes memory entries and skills through their
existing soft-delete triggers, removes terminal skill jobs, deletes the ACP
index, records an explicit `skipped` line for artifacts, and deletes trace
evidence last. If any earlier store fails, the trace evidence is kept, the
operation is marked `partial`, and a rerun converges with `already_absent`
receipts. Artifacts have no session/turn ownership in their sidecars, so
session deletion never guesses; use `--artifact <digest>` to remove one
content-addressed data file plus sidecar, or let the configured retention do
it. Artifact deletion re-hashes the content and refuses a mismatched digest.

Every operation is recorded in the event store as a `data_operations` row and
append-only `data_receipts` rows (store, target, status, row/byte counts, time,
and a bounded detail). Receipts never contain memory text, prompts, tool
arguments, or file contents. `--operation <32-lowercase-hex>` reuses an
operation id; `--json` emits the stable report; `--yes` is required outside
`--dry-run`. The command requires an existing `[events].path` because receipts
live there, and it never initializes a provider, wasm tool, or turn loop.

`jessica data prune` applies explicit retention; it never runs implicitly:

```bash
jessica --config ~/.jessica/harness.toml data prune --memory --older-than 30d --yes
jessica --config ~/.jessica/harness.toml data prune --skills --older-than 90d --yes
jessica --config ~/.jessica/harness.toml data prune --acp --older-than 30d --yes
jessica --config ~/.jessica/harness.toml data prune --artifacts --yes
```

Memory and skills are soft-deleted, ACP only deletes index files, and
artifacts reuse `[tools].artifact_retention_days` / `artifact_max_bytes`.
`--dry-run` reports counts (artifact cleanup is planned but not counted without
running it), and every store gets a receipt. Trace retention is still
`trace prune`; `data prune` does not replace it. Stop any ACP process using the
same `[acp].state_dir` before running data commands; there is no cross-process
lock. Event-store schema 4 adds the receipt tables; a schema-3 database is
migrated on the next read-write open, and a read-only audit still requires the
current schema.

`jessica trace digest` prints the verified digest for one turn or all turns
without a full verification report:

```bash
jessica --config ~/.jessica/harness.toml trace digest --turn <turn_id>
jessica --config ~/.jessica/harness.toml trace digest --all
jessica --config ~/.jessica/harness.toml trace digest --all --include-pruned
jessica --config ~/.jessica/harness.toml trace digest --all --json
jessica --config ~/.jessica/harness.toml trace digest --turn <turn_id> --allow-pruned
```

A single live turn prints only the digest, so it can be captured directly. An
`--all` run prints one `turn_id<TAB>digest` line per live turn in ascending
turn-id order. After `trace prune`/`forget`, `--all` keeps the live-only
`jessica.trace.digest.v1` contract and warns on stderr when tombstones are
excluded; `--all --include-pruned` adds `turn_id<TAB>pruned<TAB>digest` rows and
a final `lifecycle<TAB>digest` computed with `jessica.trace.lifecycle.v1` over
live turn digests and tombstone metadata. A single pruned turn is reported as a
tombstone and requires `--allow-pruned` to exit successfully. `--json` emits
`report_version: 1` for a live-only report and `report_version: 2` when
tombstones are included or reported; the lifecycle fields are present only for
the full-state form.

## Portable evidence bundles

`jessica trace export` writes a self-contained JSON evidence bundle. The
bundle can be verified on a machine that has no event database and no
`[events]` configuration:

```bash
jessica --config ~/.jessica/harness.toml trace export --turn <turn_id> --out evidence.json
jessica --config ~/.jessica/harness.toml trace export --all --out evidence.json
jessica --config ~/.jessica/harness.toml trace export --all --allow-open --out evidence.json
jessica trace verify-bundle --bundle evidence.json
jessica trace verify-bundle --bundle evidence.json --json
jessica trace verify-bundle --bundle evidence.json --allow-open
jessica trace verify-bundle --bundle evidence.json --expect <digest>
```

Export runs against the event store read-only and refuses to write a bundle
for an invalid trace (for example one with a `Gap`, a broken lifecycle, or a
broken hash chain); no partial file is written. Open traces without a
`turn_ended` marker are rejected unless `--all --allow-open` is used;
`--allow-open` is not accepted with `--turn`. The same store exports
byte-identically every time, with turns in ascending turn-id order.

A bundle with no tombstones is `bundle_version: 1`, `bundle_format:
"jessica.trace.bundle.v1"`. Each turn carries its id, `closed` flag, declared
turn digest, trace entries (`seq`, `timestamp`, exact `payload_json`), and the
legacy mirror rows (`session_id`, `timestamp`, `payload_json`) that the mirror
check consumes. Entries are exported verbatim, so nested child-agent evidence is
covered by the per-turn hash chain, `trace digest`, `trace export`, and
`verify-bundle` without a separate bundle format: editing, inserting, or
deleting a child event changes the chain and is detected like any other trace
edit. The v1 `aggregate_digest` is the SHA-256 of the
`jessica.trace.bundle.v1` domain, the big-endian turn count, and each turn's id
and raw 32-byte digest in ascending turn-id order, with every field length
prefixed.

After `trace prune`/`forget`, `trace export --all` writes `bundle_version: 2`,
`bundle_format: "jessica.trace.bundle.v2"`, adding a sorted `tombstones` array
with each removed turn's original digest and metadata. The v2 aggregate is
`jessica.trace.lifecycle.v1` over the live turn digests and the tombstone
records. A v1 bundle remains readable; `trace export --turn` on a pruned turn
is refused and points at `--all`.

`verify-bundle` never reads `[events]`, opens a database, migrates a schema, or
creates sidecars. It reconstructs every chain in a private in-memory store,
re-runs the same structural, semantic, hash-chain, and trace-to-legacy mirror
checks, compares each declared turn digest with the recomputed value, and
compares the declared aggregate with the aggregate recomputed from the
verified chains and tombstones. `--expect` additionally requires the recomputed
aggregate to equal an externally recorded 64-character hexadecimal digest
(case-insensitive). `--json` emits a stable report with `report_version: 1`
for v1 and `report_version: 2` for v2, the declared/computed/expected
aggregate, bundle-level problems, and per-turn statuses; v2 reports include
pruned rows and `summary.pruned`. Exit code `0` means the bundle has no problems
and every turn is acceptable; open turns require `--allow-open`. A valid v2
bundle exits `0` even when it contains tombstones, because the tombstones are
part of the anchored aggregate. Exit code `1` means a bundle problem, an
invalid or unallowed open turn, a malformed or oversized bundle, or a digest
mismatch. Bundles larger than 64 MiB are rejected before parsing. Replay is not
run from a bundle, so `--replay` is rejected.

A bundle without a signature is evidence, not proof of authorship. An attacker
able to rewrite the whole bundle can recompute every chain and the aggregate;
compare the aggregate with a value recorded outside the bundle, for example
through `--expect`, to detect that case. The bundle also records only positive
evidence: an exporter that omits a turn is not proven inconsistent unless the
expected aggregate or turn set is anchored externally.

## Trace consistency audit and turn-set manifests

`jessica trace audit` is a read-only cross-table check. It never repairs,
migrates, or writes:

```bash
jessica --config ~/.jessica/harness.toml trace audit
jessica --config ~/.jessica/harness.toml trace audit --turn <turn_id> --json
```

It reports orphan `trace_events` turns without a head, heads without events,
event/chain sequence mismatches, head `last_seq` or `closed` mismatches, and
tombstones that still have live rows. The JSON report contains only turn ids,
sequence numbers, counts, and stable messages; no payload or prompt content.
Exit code `0` means clean, `1` means findings, and `2` means the store or audit
command could not be read. A finding is not repaired automatically.

`trace export --all --manifest <path>` also writes a detached
`jessica.trace.manifest.v1` document containing the sorted live turn ids and
digests, tombstone metadata, the bundle aggregate, and a
`jessica.trace.turnset.v1` turn-set digest:

```bash
jessica --config ~/.jessica/harness.toml trace export --all \
  --out evidence.json --manifest evidence.manifest.json
jessica trace verify-bundle --bundle evidence.json \
  --manifest evidence.manifest.json --json
```

`verify-bundle --manifest` recomputes the bundle turn set and reports missing,
extra, or digest-mismatched turns/tombstones, an aggregate mismatch, or a
turn-set digest mismatch. It accepts v1, v2, and v3 bundles; `--manifest` is
detached and does not change the bundle format or signatures. It detects
omission only relative to the manifest you keep outside the bundle; the
manifest is not itself signed, so protect or record its turn-set digest
separately. `--manifest` requires `--all`.

Bundles and manifests are published atomically with a same-directory temporary
file, `fsync`, and `rename`, with mode 0600 on Unix. A failed write removes the
temporary file rather than leaving a partial final file. If manifest creation
fails after the bundle was published, the command exits non-zero; re-export to
produce a matching pair. The audit and manifest do not change `trace verify`,
`trace digest`, or `trace export --all` enumeration: orphan rows are reported
only by `trace audit`.

## Evidence signatures and trust

Ed25519 detached signatures anchor a turn digest, the full-state lifecycle
digest, or a bundle aggregate without changing the trace envelope version. Keys
are local files; Jessica never uploads them and never prints a private key.

```bash
# Generate a private key and its <path>.pub companion (0600 / 0644).
jessica trace keygen --out ~/.jessica/keys/agent-2026.key

# Export just the public key, or print it to stdout.
jessica trace key export-public --key ~/.jessica/keys/agent-2026.key \
  --out ~/.jessica/trust/agent-2026.pub

# Sign one verified closed turn or the full lifecycle state.
jessica --config ~/.jessica/harness.toml trace sign --turn <turn_id> \
  --key ~/.jessica/keys/agent-2026.key --out turn.sig.json
jessica --config ~/.jessica/harness.toml trace sign --all \
  --key ~/.jessica/keys/agent-2026.key --out lifecycle.sig.json

# Sign while printing a digest report.
jessica --config ~/.jessica/harness.toml trace digest --turn <turn_id> \
  --sign --key ~/.jessica/keys/agent-2026.key --signature-out turn.sig.json

# Verify a turn signature. A signature needs an explicit trust source.
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id> \
  --signature turn.sig.json --public-key ~/.jessica/trust/agent-2026.pub \
  --require-signature

# Or trust a directory of public keys.
jessica --config ~/.jessica/harness.toml trace verify --turn <turn_id> \
  --signature turn.sig.json --trust-dir ~/.jessica/trust --require-signature
```

`trace sign` and `trace digest --sign` run the same structural and semantic
verifier as `trace verify`; a turn must be fully valid and closed, and an
`--all` signature always covers the full-state lifecycle digest including
tombstones. Signing a pruned single turn or an open trace is refused. The key
id is `sha256:` plus the SHA-256 of the 32-byte public key; the signature
envelope records the key id, public key, self-asserted `signed_at`, the exact
subject payload, and the 64-byte signature. `signed_at` is not trusted time.

`trace verify --signature` reports each signature as `valid`, `untrusted`,
`invalid`, or `missing` in text and JSON. Supplying `--signature` without
`--public-key` or `--trust-dir` is untrusted, not a pass; there is no implicit
`~/.jessica/trust`. Multiple `--signature` flags are allowed and at least one
valid trusted signature is required. A signature failure blocks replay and
exits `1`. `trace key export-public` without `--out` prints the public key JSON.

Signed bundles use `bundle_version: 3` and
`bundle_format: "jessica.trace.bundle.v3"`. `trace export --sign --key` embeds
one bundle-level signature over the lifecycle aggregate, the bundle format and
version, and the turn/tombstone counts. `verify-bundle` accepts v1, v2, and v3;
unsigned bundles are reported as `unsigned` and still verify normally, while
`--require-signature` rejects them. v1 and v2 remain readable.

Key rotation is explicit: generate a new key, add its public key to the trust
directory, and re-sign the evidence that must remain anchored. Old signatures
remain valid while the old public key stays trusted. Removing a public key only
stops future trust; there is no revocation list in this release. The Ed25519
signature proves integrity relative to a trusted key and detects changes made
after signing; it does not prevent deletion or a signer from rewriting and
re-signing the evidence. Trusted timestamping (RFC 3161) is a design record for
a later release, not implemented here.

## ACP (Agent Client Protocol)

Jessica serves stable **ACP v1** over newline-delimited JSON-RPC on stdin/stdout.
Start it directly or through an ACP client:

```bash
cargo build -p jessica-cli
./target/debug/jessica acp --config /absolute/path/harness.toml
```

`--config` is optional. Provider credentials come from the process environment:
`JESSICA_PROVIDER` selects `openai` (default) or `anthropic`; the matching
provider reads `OPENAI_API_KEY` / `OPENAI_BASE_URL` / `OPENAI_MODEL` or the
`ANTHROPIC_*` equivalents. `ANTHROPIC_PROMPT_CACHE=true` optionally enables
explicit Anthropic prompt caching (see the context-window section).
`ANTHROPIC_MAX_TOKENS` overrides the output-token limit sent to the Anthropic
endpoint (default 8192; must be a positive integer). Raise it only when the
endpoint supports a larger output limit. When the endpoint stops a response at
the limit, Jessica reports a truncation error naming the limit instead of
treating the incomplete tool JSON as a malformed response; the error is not
retried because an identical request would hit the same limit.

A failed prompt returns a content-free `-32603` whose `error.data.reason`
classifies the cause as `provider_output_truncated`, `acceptance_failed`, or
`internal`; `error.data.sessionId` and `error.data.turnId` identify the failed
turn. Truncation uses an actionable message naming `ANTHROPIC_MAX_TOKENS`.
Provider messages, prompt content, tool arguments, and credentials are never
echoed back to the client.

`initialize`, `session/new`, `session/prompt`,
`session/cancel`, and `session/close` are always implemented. `session/load`,
`session/list`, `session/resume`, and `session/delete` are implemented when
durable ACP state is configured (see below). Stdout carries JSON-RPC only;
diagnostic messages go to stderr, and prompts, tool arguments, environment
values, and secrets are never logged.

### Limits

```toml
[acp]
max_sessions = 8
max_prompt_bytes = 1048576
max_history_messages = 200
max_history_bytes = 2097152
```

All four values must be positive. They are enforced at session creation, prompt
validation, and history commit. The history limits apply to committed prior
turns; the current prompt is separately bounded by `max_prompt_bytes`. History
trimming drops only the oldest complete user turn and never separates a tool
call from its result. Creating a session
past `max_sessions` returns `-32602` with
`{"reason":"session_limit_reached","maxSessions":N}`; an oversized or empty
prompt returns `-32602` with a stable, actionable message.

The `[acp]` section is startup-only. ACP reuses the REPL configuration watcher:
changes to reloadable sections such as `[budget]`, `[context]`, `[policy]`,
`[tools]`, `[sensor]`, `[acceptance]`, and `[delegation]` apply to the next
prompt, while changes to
`profile`, `events`, `memory`, `skills`, `wasm`, `reliability`, or `acp` reject
the whole reload and keep the startup value. WASM tools are loaded once at
startup.

### Stdio MCP servers

`session/new` accepts MCP servers using the **stdio** transport. Jessica starts
one child process per server, runs the MCP `initialize` handshake, sends
`notifications/initialized`, discovers tools with paginated `tools/list`, and
returns the new session only after discovery succeeds. The command must be an
absolute path; `args` and `env` are passed to the child, and the child's working
directory is the session cwd. ACP-provided environment variables are overlaid
on the inherited process environment.

Each discovered tool is exposed to the model as
`mcp__<server>__<tool>`. Characters that providers commonly reject are replaced
with `_` in that provider-visible name; the original MCP tool name is still
used for `tools/call`. MCP tools are **not** automatically exposed. Add the
namespaced name to the policy allowlist explicitly and use the `full` tool
profile:

```toml
[policy]
allowed_tools = ["read_file", "mcp__filesystem__read_file"]

[tools]
profile = "full"
```

MCP tool `annotations` are passed into the host catalog, where they are treated
as advisory claims and never as proof of safety. The host derives the
descriptor conservatively:

- `readOnlyHint = true` marks the tool `read_only` **only** when
  `destructiveHint` is explicitly `false`. A missing or conflicting destructive
  hint is interpreted as destructive.
- `destructiveHint = true` marks the tool destructive and requires one-time
  approval under an ACP permission gate.
- `openWorldHint = true` marks the tool as network-capable and also requires
  one-time approval. A missing `openWorldHint` keeps the conservative network
  classification, so approval is still required.
- A tool with no annotations keeps the baseline
  execute+network+destructive classification.

Consequently a fully read-only annotated MCP tool stays on the allowlist path
and does not prompt, while an unannotated or destructive/open-world MCP tool
requests permission even when the configuration has no `[approval]` section.
The host descriptor records the resulting capabilities, approval policy, and
`mcp-2025-06-18` version. MCP tools are never auto-allowed: the allowlist still
decides whether the tool is exposed at all.

Policy is reloadable, so a later turn can pick up a changed allowlist. Every
MCP call still passes through the same policy, `budget.tool_timeout_ms`,
`ToolTimeoutGuard`, result manager, and `ResultSizeGuard` path as native and
WASM tools. A result above `tools.inline_threshold_bytes` is stored as a
workspace artifact and the model receives only the bounded preview, digest,
and `read_artifact` cursor; the full payload never enters the transcript or
trace.
MCP `isError` results become failed `ToolResult`s; protocol and transport
failures also become tool errors rather than panics. Text content is preserved,
while image/audio payloads and other binary data are represented by short
placeholders instead of being copied into the transcript.

Fixed MCP bounds apply per session: at most 8 servers, at most 256 tools, a
4 MiB maximum server line, 10 seconds for initialization and discovery, and an
internal 60-second safety bound for a tool call (normally the configured tool
timeout fires first). There are no MCP-specific configuration keys.

MCP children are session-scoped. `session/close`, `session/delete`, transport
failure, session creation failure, and process shutdown kill and reap every
child. `session/cancel` only cancels the active prompt; it does not stop the
session's MCP servers. Child stderr is drained and discarded, and MCP
environment values and credentials are never logged, persisted, or included in
ACP errors.

HTTP and SSE MCP transports are not supported and return `-32602`. Invalid
server declarations (empty or duplicate names, relative commands, too many
servers, or colliding/oversized tool sets) also return `-32602`; failures after
a process starts, including initialization or discovery errors, return a
content-free `-32603` with `{"reason":"mcp_server_startup_failed"}`. Only
`session/new` starts MCP servers: non-empty `mcpServers` on `session/load` or
`session/resume` remain rejected with `-32602`.

### Session recovery and lifecycle

Enable the persisted session lifecycle with the ACP state directory. The
default strict trace supplies the event store, so no `[events]` section is
required:

```toml
[acp]
state_dir = "acp-state"

# Optional: override the default .jessica/events.db store.
[events]
path = "events.db"
```

Relative paths resolve against the startup workspace. `state_dir` requires
trace persistence; startup fails when `profile.trace = "off"` disables the
event store. The state directory
contains one small index per ACP session: the session id, canonical cwd,
timestamps, and committed turn ids. It never stores prompt text, tool
arguments, model output, environment values, or credentials. Conversation
history remains in the append-only event store.

When both open successfully, `initialize` reports
`agentCapabilities.loadSession = true` and advertises
`sessionCapabilities.list`, `delete`, `resume`, and `close`. Without
persistence, only `close` is advertised. `session/load` accepts a persisted
session id and the same cwd recorded at creation, reconstructs the newest
recoverable committed turn, filters internal system/bootstrap messages, applies
the normal history limits, and replays the remaining user, assistant, and tool
history as `session/update` notifications **before** the load response. The
restored session then accepts `session/prompt` with the recovered context.
Unknown session ids return `-32002`; mismatched cwd, already-loaded sessions,
and unsupported request fields return `-32602`.

`session/resume` restores the same conversation context and cwd checks as
`session/load` but sends **no replay notifications**. Resuming an already live
session with its recorded cwd is idempotent.

`session/list` returns only `sessionId`, canonical `cwd`, and `updatedAt` for
sessions under Jessica's startup workspace root. It never returns titles or
conversation content. Results are sorted by `updatedAt` descending with the
session id as a tie-break and are paged at 100 entries; pass the opaque
`nextCursor` back unchanged to fetch the next page. An optional `cwd` filters
to exactly that canonical directory. Malformed index files are skipped so one
damaged entry cannot hide every healthy session; a malformed cursor returns
`-32602`.

`session/delete` removes the ACP index and releases a live session, but it does
**not** delete event-store rows. The event log remains append-only, so deletion
is logical from ACP's perspective. A deleted session no longer appears in
`session/list`, cannot be loaded or resumed, and a repeated delete returns
`-32002`.

`session/close` cancels active work, waits a bounded time for it to stop, and
releases the in-memory session. When persistence is configured, the index is
retained, so the session stays listed and can be loaded or resumed later;
closing an indexed session that is not live is an idempotent success. Without
persistence, close releases the live session and a second close returns
`-32002`.

Recovery covers sessions created after this feature was configured. Older ACP
conversations have no index and are not recoverable. If the index points to a
turn whose event metadata is missing or corrupt, Jessica falls back to the
newest older recoverable turn. When no indexed turn is recoverable, loading
fails with `-32603` rather than returning a silently empty conversation.

### Editor and client configuration

Zed `settings.json` (Linux path: `~/.config/zed/settings.json`):

```json
{
  "agent_servers": {
    "Jessica": {
      "type": "custom",
      "command": "/absolute/path/to/jessica",
      "args": ["acp", "--config", "/absolute/path/harness.toml"],
      "env": {
        "OPENAI_API_KEY": "sk-...",
        "OPENAI_MODEL": "your-model",
        "OPENAI_BASE_URL": "https://api.openai.com/v1"
      }
    }
  }
}
```

`./install.sh --paseo` performs this integration automatically (see
[Install](#install)). To configure Paseo manually, add this entry under
`agents.providers` in `~/.paseo/config.json` (or the `config.json` inside the
directory passed to `paseo --home`):

```json
{
  "agents": {
    "providers": {
      "jessica": {
        "extends": "acp",
        "label": "Jessica",
        "description": "Deterministic Rust agent runtime",
        "command": [
          "/absolute/path/to/jessica",
          "acp",
          "--config",
          "/absolute/path/harness.toml"
        ],
        "env": {
          "OPENAI_API_KEY": "sk-...",
          "OPENAI_MODEL": "your-model",
          "OPENAI_BASE_URL": "https://api.openai.com/v1"
        },
        "supportsMcpServers": true,
        "additionalModels": []
      }
    }
  }
}
```

`supportsMcpServers` may be `true`: Jessica accepts stdio MCP servers on
`session/new`. A client that offers only HTTP/SSE MCP transports still receives
`-32602`; use stdio servers. MCP servers are rejected on `session/load` and
`session/resume`, so a client that persists MCP configuration should start a new
session rather than resuming one with `mcpServers`. Sessions are recoverable
only when the harness file passed with `--config` configures `[acp].state_dir`
and trace persistence is enabled (the default, or an explicit `[events].path`).
With persistence, clients that check `loadSession` use `session/load`; clients
that prefer the non-replaying lifecycle can use `session/resume`.

Paseo 0.15.x performs a **global** provider catalog probe with
`cwd = $HOME`. Jessica's startup workspace root is the directory in which its
ACP process starts, and every `session/new` cwd must stay inside that root.
Start the Paseo daemon from a directory that contains both `$HOME` and the
project workspace (for example `cd "$HOME"` before `paseo daemon start`, or use
a wrapper that `cd`s to a common ancestor). Otherwise the provider can show
`error` with `cwd must be inside the startup workspace root` during catalog
refresh. A workspace located below `$HOME` works without a wrapper when the
daemon is started from `$HOME`, as in the acceptance run.

The exact settings key and file location vary by client version; consult the
client's ACP documentation if it differs.

### Permission requests

Before running a sensitive tool, Jessica sends ACP
`session/request_permission` and waits for the client. The fixed sensitive set is
`bash`, `exec`, `write_file`, `apply_patch`, `edit_file`, and `delegate_task`;
`read_file`, `list_dir`, `grep`, `git_status`, and `git_diff` remain governed
only by the policy allowlist. Configured WASM and MCP tools are also policy-only
when the host classifies them read-only. A destructive or open-world descriptor
— from an MCP `destructiveHint`/`openWorldHint` or a WASM v2 declaration —
requests permission even without an `[approval]` section. For MCP, only a
consistent read-only claim (`readOnlyHint = true`, `destructiveHint = false`,
and `openWorldHint = false`) avoids the prompt; unannotated or conflicting
tools take the conservative baseline. Policy v2 `ask` rules request permission
for any exposed tool they match. The request's `rawInput` is a bounded, redacted
argument summary and never contains the full environment or secret-looking
values.

- Every request offers exactly `allow_once` ("Allow this execution") and
  `reject_once` ("Reject this execution"). Jessica keeps no persistent approval
  state across calls or turns.
- The call is announced as a `tool_call` with its provider `toolCallId` before
  the request is sent. That update carries the default `pending` status, which
  ACP omits on the wire. On `allow_once` Jessica emits a `tool_call_update` with
  status `in_progress` and the same id before execution starts.
- A rejection, a client `cancelled` outcome, cancellation, transport failure, or
  an unanswered request never executes the tool. Rejection and the 5-minute
  answer deadline fail only that call and return an error result to the model; a
  client `cancelled` outcome, `session/cancel`, close, or disconnect ends the
  prompt as `cancelled`.
- The 5-minute answer deadline is fixed and separate from the tool timeout. The
  tool timeout starts only after approval.
- Only the top-level `delegate_task` call asks for permission. The child agent's
  tools run under that single delegation approval and never send their own
  permission requests.

### cwd and capability boundaries

- `session/new` requires an absolute `cwd` that exists, resolves to a directory,
  and remains inside the process startup workspace (Jessica's working directory)
  after symlink resolution. Relative, missing, file, and outside-root paths are
  rejected with `-32602`. `session/load` and `session/resume` apply the same
  validation and require the cwd to equal the persisted canonical cwd.
  `session/list` validates an optional filter cwd the same way.
- Supported prompt content is text and `resource_link`. Image, audio, embedded
  resource blocks, and unknown variants are rejected before any model call.
- **MCP**: stdio servers are supported on `session/new`; their tools are
  namespaced and go through the normal policy and guards. HTTP/SSE transports
  are rejected, and `session/load`/`session/resume` still reject non-empty
  `mcpServers`. See [Stdio MCP servers](#stdio-mcp-servers).
- **Permissions**: `bash`, `exec`, `write_file`, `apply_patch`, `edit_file`, and
  `delegate_task` ask through `session/request_permission` before execution.
  Destructive or open-world MCP/WASM descriptors ask as well, even without an
  `[approval]` section, and policy v2 `ask` rules can request permission for
  other exposed tools; see [Permission requests](#permission-requests). A
  denied call produces a failed `tool_call_update`.
- **No archive/fork/status/set_title**: the stable v1 `list`, `delete`,
  `resume`, and `close` lifecycle methods are implemented, but archive, fork,
  status, session titles, and other unstable lifecycle extensions are not.
  Without `[acp].state_dir` no session is persisted, `loadSession` is `false`,
  and `list`/`delete`/`resume` return `-32601`; `close` remains available for
  live in-memory sessions. Titles are never fabricated or persisted.
- No client `fs/*` methods, image/audio/embedded resources, session
  modes/config options/plan/usage updates, or ACP v2. Client `terminal/*`
  methods are used only when the client advertises `terminal`, and only for
  `bash`/`exec`; see [Command execution](#command-execution).
- Notices are sent only when the client advertises
  `clientCapabilities.session.notices`; otherwise Jessica sends zero notices and
  relies on stop reasons and tool updates. Budget exhaustion still returns
  `max_tokens` / `max_turn_requests` as the primary signal.
- A session can run one prompt at a time; different sessions may run
  concurrently. `session/cancel` affects only the named session and leaves it
  usable. Shutdown and client disconnects cancel and drain active prompts with a
  bounded timeout.

See `docs/DEFERRED.md` for the complete Phase 6 known-limitations and Deferred list.
