# Changelog

## Unreleased

### Added

- Added `xtask check-dead-code-policy --locked` and a CI `architecture` job
  step enforcing that every `allow(dead_code)` in `src/**/*.rs` is registered
  in `architecture.toml` with a non-empty reason.

### Changed

- `jessica-app` command isolation mapping now constructs `IsolationPolicy` via
  its builder methods, including `with_writable_roots`, instead of direct field
  initialization.
- Clarified that `EventRegistry` is an optional host/contract-test schema
  registry; runtime event codecs use `EventData` static kind/version contracts
  and do not automatically consult it.
- Added a built-in `EventRegistry` validation contract test for known and
  malformed payloads.

### Removed

- Removed unused internal wrappers `jessica_app::provider::build_provider` and
  `jessica_app::engine_ports::build_sensors`; callers use the metrics-aware
  entry points.
- Removed stale `#[allow(dead_code)]` annotations from ACP data-lifecycle
  helpers (they are called by `jessica-cli`) and moved
  `ManifestVerification::is_ok` into `#[cfg(test)]`.

## v0.21.1 — 2026-12-31

Theme: internal module-boundary cleanup (no behavior change).

### Changed

- **Engine module split**: mechanically split `jessica-engine/src/api.rs` into
  `api/{mod,request,outcome,engine,builder,tests}.rs`, preserving the
  `jessica_engine::api::{TurnRequest, TurnOutcome, Engine, EngineBuilder}`
  paths and all compile-fail doctests.
- **ACP server split**: mechanically split `jessica-acp/src/server.rs` into
  `server/{mod,transport,helpers,prompt,permission,output,tests}.rs`, preserving
  `jessica_acp::run` and `crate::server::AcpOutputQueue`.
- No functional, protocol, or wire-format changes.

### Compatibility

- No public API, event/trace schema, bundle/signature format, CLI, or ACP
  behavior changes. No third-party crate was added.
- Acceptance: 1488 passed, 0 failed, 2 ignored.

## v0.21.0 — 2026-12-30

Theme: decoupled event contracts, library-ized domain capabilities, and governed OS command isolation.

### Added

- **Event contract decoupling (ADR-0003)**: added versioned domain event
  envelopes (`EventKind`, `EventEnvelope`, `EventSchema`, `EventRegistry`) and
  `TracePayload::Event`, separating per-event versions from the trace envelope
  version. New traces use schema v5 and preserve unknown event kinds/versions;
  v1–v4 traces remain readable, verifiable, and exportable. `AgentEvent` is
  retained as the deprecated v1–v4 compatibility decoder. Skill-job lifecycle is
  recorded as versioned domain events with projection rebuild support.
- **Library-ized domain capabilities (ADR-0004)**: split the monolithic CLI into
  `jessica-config`, `jessica-observability`, `jessica-mcp`, `jessica-evidence`,
  `jessica-app`, and `jessica-acp`; `jessica-cli` is now a thin composition
  root for argument parsing, dispatch, rendering, signals, and wiring.
- **Governance and operations (ADR-0005)**: added `xtask` and
  `architecture.toml` dependency-boundary and library-print hygiene checks with
  dedicated CI jobs; structured logging with stderr/file/ring sinks, redaction,
  rotation, ring buffer, and level/target reload; an injected metrics registry
  with deterministic snapshots, atomic file export, and component coverage;
  and `cargo-deny` advisory/license/ban/source auditing.
- **OS command isolation (ADR-0005)**: added shared `[command_isolation]` with
  explicit `process`/`isolated` modes. Linux `isolated` mode provides a fresh
  session/process group, `SIGTERM→SIGKILL` process-tree cleanup, rlimits,
  `no_new_privs`, Landlock filesystem boundaries, read-only system directories,
  workspace/`writable_roots`/dedicated `TMPDIR`, `$HOME` and credential-path
  denial, `/proc/self` scoping, and default network denial with explicit
  `network = true`. Unsupported hosts fail closed with `IsolationUnavailable`.

### Changed

- **Control/observation separation (ADR-0001)**: pre-tool guards run
  synchronously before side effects; `EventPump` is observation-only; sensors
  run in a bounded worker; producer-side journaling owns durable evidence and a
  lagging observer can no longer turn a complete trace into an incomplete one.
  `TurnOutcome` carries the authoritative transcript.
- **Persistence batching and backpressure (ADR-0002)**: journal commits are
  coalesced into bounded SQLite batches under event/byte budgets; ACP prompt
  output uses a bounded queue with reserved control capacity; and deterministic
  `ModelDelta` coalescing is applied at the engine boundary while replay and
  child paths preserve recorded boundaries.
- **CLI/ACP integration**: `jessica-cli` now consumes the extracted domain
  libraries, and terminal rendering, interactive approval prompts, and resume
  rendering live in the composition root. ACP logging is restricted to
  `stderr`/`file` sinks; memory-only `ring` logging is rejected before serving.

### Security

- `isolated` command execution is explicit opt-in and fail-closed; `process`
  remains the compatibility default and is documented as a non-security
  boundary. Environment clearing, credential filtering, deadlines, output caps,
  and the new OS isolation layers share one `CommandRunner`/`IsolationPolicy`.
- ACP stdout remains JSON-RPC-only; structured logs redact sensitive fields and
  credential-shaped values; library crates no longer print diagnostics
  directly. Dependency boundaries, dependency audit, and library print hygiene
  are enforced in CI.

### Compatibility

- `Engine::{run_turn_request, resume_turn}` signatures, ACP v1 stdio protocol,
  CLI flags, JSON report shapes, and exit codes remain compatible. Event-store
  schema remains 4; existing bundle v1/v2/v3 and signature envelopes remain
  unchanged.
- New trace writers emit schema v5; v1–v4 traces remain readable, verifiable,
  and exportable, and unknown v5 event kinds are preserved rather than treated
  as corrupt.
- `tracing-subscriber` is the newly approved third-party crate (plus its
  lockfile transitive dependencies); `libc` was already present transitively
  and is now a direct dependency only of `jessica-harness`; `cargo-deny` is a
  CI/development tool. No Prometheus, OpenTelemetry, or HTTP metrics service is
  introduced.
- Acceptance: 1488 passed, 0 failed, 2 ignored.

## v0.20.1 — 2026-12-09

Theme: command-execution cleanup patch.

### Fixed

- A prompt that is cancelled while a client terminal is being created could
  leave the terminal unreleased: the tool future may be dropped before the
  runner observes cancellation. `run_prompt_worker` now reclaims any registered
  terminal after every prompt execution, and the ACP cancellation test waits
  for the terminal to reach its wait state before cancelling. This closes the
  race without changing the terminal protocol or tool result shape.
- Removed redundant concurrent terminal-shutdown paths while a prompt was
  cancelling, which could issue several `terminal/kill` requests for one
  terminal.

### Compatibility

- No `jessica-core` / `jessica-engine` public API changes. Trace schema 4,
  event-store schema 4, bundle v1/v2/v3, and signature envelopes are unchanged.
  No third-party crate was added.
- Acceptance: 1356 passed, 0 failed, 2 ignored.

## v0.20.0 — 2026-12-09

Theme: governed agent command execution.

### Added

- `[tools.command]` selects the command backend for native `bash` and `exec`:
  `local` runs in the Jessica process through the supervisor, `acp` runs
  through the ACP client's `terminal/create`, `terminal/wait_for_exit`,
  `terminal/output`, `terminal/kill`, and `terminal/release` methods, and
  `auto` uses the client terminal when the client advertises `terminal` and
  the local supervisor otherwise. `max_terminals_per_session` bounds concurrent
  client terminals.
- ACP terminal commands embed `ToolCallContent::Terminal` in the originating
  tool call, so clients such as Paseo can display live command output. The
  backend maps the terminal's exit code, signal, merged stdout/stderr, and
  truncation into the existing `bash`/`exec` result shapes.
- Session-scoped `TerminalRegistry` kills and releases every tracked terminal
  on prompt cancel, timeout, `session/close`, `session/delete`, transport
  failure, and process shutdown. A client that does not advertise `terminal`
  receives a structured tool error under `backend = "acp"` and falls back to
  local under `auto`.
- New installations generated by `install.sh` enable `[tools.bash]` and set
  `[tools.command] backend = "auto"`. The `safe` profile still excludes bash,
  `exec` is still absent from the default allowlist, and existing
  configurations are not rewritten.

### Changed

- `CommandRequest` carries the originating tool-call id; `CommandOutput` now
  reports normalized `exit_code`, `signal`, and `merged` fields in addition to
  the local `ExitStatus`. `BashTool` accepts an injected `CommandRunner` while
  preserving its original direct-spawn path for standalone use.
- Command output from an ACP terminal is a merged stream and may be truncated
  from the beginning by the client's output limit; results disclose both.

### Security

- The local backend keeps the supervisor's cleared environment, credential
  filtering, deadline, output caps, and `kill_on_drop`.
- The ACP backend executes on the client side and inherits the client's launch
  environment, not Jessica's filtered environment. `backend = "local"` is the
  strict-isolation option; this boundary is documented.
- ACP v1 has no terminal stdin method. Interactive commands (`ssh`, `vim`,
  `git rebase -i`) wait until the deadline and are then killed.
- Delegated child agents always use the local backend. Process-group cleanup
  and rlimits remain deferred.

### Compatibility

- No `jessica-core` or `jessica-engine` public API changes. Trace schema 4,
  event-store schema 4, bundle v1/v2/v3, and signature envelopes are unchanged.
  No third-party crate was added.
- The code default backend is `local`; the installer opts new configurations
  into `auto`. Existing configurations and their command behavior are
  unchanged until they set `[tools.bash].enabled = true`.
- Acceptance: 1356 passed, 0 failed, 2 ignored.

Notable changes to Jessica. Older release notes are published on GitHub
Releases.

## v0.19.0 — 2026-12-08

Theme: audit completeness and negative evidence.

### Added

- `jessica trace audit [--turn <id>] [--json]` is a read-only cross-table
  audit. It reports orphan `trace_events` turns without a head, heads without
  events, event/chain sequence mismatches, head `last_seq` or `closed`
  mismatches, and tombstones that still have live rows. Exit code `0` is clean,
  `1` means findings, `2` means the audit could not read the store.
- `trace export --all --manifest <path>` writes a detached
  `jessica.trace.manifest.v1` document with sorted live turn ids/digests,
  tombstone metadata, the bundle aggregate, and a
  `jessica.trace.turnset.v1` turn-set digest.
- `verify-bundle --manifest <path>` recomputes the bundle turn set and reports
  missing, extra, or mismatched turns/tombstones, aggregate mismatch, or
  turn-set mismatch. It accepts v1, v2, and v3 bundles; the manifest is
  detached and does not change the bundle format or signatures.

### Changed

- Bundle and manifest exports are published atomically through a same-directory
  temporary file, `fsync`, and `rename`, with mode 0600 on Unix. Failures remove
  the temporary file and never leave a partial final file.
- `trace audit` and the manifest do not change `trace verify`, `trace digest`,
  or `trace export --all` enumeration. Orphan rows remain visible only through
  the audit.

### Compatibility

- No `jessica-core` or `jessica-engine` public API changes. Trace schema 4,
  event-store schema 4, bundle v1/v2/v3, and signature envelopes are unchanged.
  No third-party crate was added.
- The manifest is not signed; omission is detected only relative to the
  externally kept manifest or its turn-set digest. Merkle inclusion/omission
  proofs and redaction remain future work.

## v0.18.0 — 2026-12-08

Theme: auditable cross-store data lifecycle.

### Added

- `jessica data forget --session <id> --reason <text>` deletes one session's
  memory entries, skills, terminal skill jobs, ACP index, and trace/legacy
  evidence with append-only receipts. It plans first, refuses active skill
  jobs, keeps trace evidence until every other store settles, and reruns
  idempotently after a partial failure.
- `jessica data forget --artifact <sha256:digest>` deletes one
  content-addressed artifact data file and sidecar after re-hashing the bytes
  and rejecting a mismatched digest, symlink, or unsafe path.
- `jessica data prune` applies explicit retention: `--memory`, `--skills`, and
  `--acp` with `--older-than`, or `--artifacts` using the existing
  `[tools].artifact_retention_days` / `artifact_max_bytes` cleanup. Every
  store is selected explicitly; dry-run reports counts and receipts record the
  outcome.
- Event-store schema 4 adds `data_operations` and append-only `data_receipts`.
  Receipts record the store, target, status, row/byte counts, time, and a
  bounded detail; they never contain memory text, prompts, tool arguments, or
  file contents. Operation status only moves forward.
- Memory and skills gain session-scoped and age-cutoff soft deletes; skill
  jobs expose active/terminal counts and terminal-only cleanup; ACP indexes
  can be deleted offline without creating a missing state directory.

### Changed

- `trace forget` remains the trace/legacy-only path. The README now directs
  session-wide privacy deletion to `data forget`, and trace retention to
  `trace prune`; `data prune` does not replace it.
- Event-store schema 3 migrates to 4 on the next read-write open. A read-only
  audit still requires the current schema, so a schema-3 database must be
  opened once with a read-write build.

### Security

- Data commands are offline single-writer operations; ACP must be stopped
  before using its `state_dir`. Receipts are owner-only SQLite rows and are
  not deleted by the same operation. Artifact deletion is fail-closed on
  digest, symlink, or path mismatch.
- Session-scoped artifact deletion is not implemented: artifact sidecars do
  not record session/turn ownership. Use `--artifact` or configured retention;
  a reference index is planned for v0.19.0.

### Compatibility

- Trace schema 4 and the `jessica-core` / `jessica-engine` public APIs are
  unchanged. No third-party crate was added.
- `trace prune`/`trace forget`, signatures, bundles, ACP session deletion, and
  memory/skill recall behavior are otherwise unchanged.

## v0.17.0 — 2026-12-07

Theme: externally verifiable evidence signatures.

### Added

- Ed25519 detached signatures over turn digests, full-state lifecycle digests,
  and bundle aggregates. `jessica trace keygen` creates a 0600 private key and
  a 0644 `<path>.pub`; `trace key export-public` prints or writes the public
  key. The key id is `sha256:` plus the SHA-256 of the 32-byte public key.
- `trace sign --turn/--all` signs only fully verified, closed evidence;
  `trace digest --sign` writes a detached signature while printing the digest.
  The signature covers a domain-separated, length-prefixed canonical message
  bound to the algorithm, key id, subject, digest, and self-asserted
  `signed_at`.
- `trace verify --signature` accepts repeatable detached signatures with an
  explicit `--public-key` or `--trust-dir`, reports `valid`, `untrusted`,
  `invalid`, or `missing`, and supports `--require-signature`. A signature
  failure blocks replay and exits `1`.
- Signed bundles use `jessica.trace.bundle.v3`. `trace export --sign --key`
  embeds a bundle-level signature over the lifecycle aggregate, format,
  version, turn count, and tombstone count. `verify-bundle` accepts embedded or
  detached signatures, reports `unsigned` v1/v2/v3 bundles, and rejects them
  under `--require-signature`.
- Explicit trust directories and key rotation: multiple public keys may be
  trusted; old signatures remain valid while their public key is trusted.
  There is no implicit trust store and no revocation list in this release.

### Security

- Only `jessica-cli` uses the approved `ed25519-dalek` v2 and `getrandom`
  dependencies. Private keys are never written to traces, bundles, logs, or
  error output; verification uses `verify_strict`; key files reject symbolic
  links and the private file must be owner-only.
- Signing first runs the structural and semantic verifier, so invalid or open
  traces cannot be signed. The signature detects changes made after signing;
  it does not prevent deletion or a signer from rewriting and re-signing.

### Compatibility

- No `jessica-core` or `jessica-engine` public API changes. Trace schema 4 and
  event-store schema 3 are unchanged. Bundle v1/v2 remain readable; unsigned
  evidence keeps its existing behavior and is reported as `unsigned`.
- RFC 3161 trusted timestamps are design-only (G4 not approved) and are not
  implemented; `signed_at` is not trusted time.

## v0.16.1 — 2026-12-07

Theme: delegation lifecycle hardening.

### Fixed

- `EngineBuilder::build` now rejects a delegation timeout that is greater than
  or equal to the parent `delegate_task` tool timeout. Embedders can no longer
  configure the parent to drop an in-flight child before the child can emit its
  own terminal event. The CLI keeps its startup validation.
- Journal and verifier child brackets are keyed by
  `(parent attempt, child session, call id)` instead of only the child session
  and call id. An acceptance retry may reuse the same `child_session_hash` and
  parent call id without a false `started twice` error; replay already used the
  attempt-scoped grouping.
- A parent that finishes with an open child (including `Completed` and
  `AcceptanceFailed`, for example after a parent tool timeout) now synthesizes
  the child's parent-side terminal before the parent session end. The journal
  uses the child's recorded terminal when present and `Cancelled` otherwise;
  it never records a dropped child as `Completed`. The `finish_turn`
  open-child check remains as a last defense.

### Compatibility

- No `jessica-core` or `jessica-engine` public API signature changes. Trace
  schema 4 and event-store schema 3 are unchanged, and existing traces remain
  readable. Replay of a cancelled or otherwise unsupported child lane remains
  `unsupported`, so an affected parent turn may report `partial`.

## v0.16.0 — 2026-12-07

Theme: auditable trace lifecycle and reliable audit access.

### Added

- `jessica trace prune` selects closed turns by end time (`--older-than`),
  count (`--keep`), or live trace payload budget (`--max-bytes`), supports
  `--dry-run`, `--yes`, `--json`, and an optional `--reason`, and deletes only
  turns that still match the digest verified during planning. Open, corrupt,
  or digest-changed turns are never deleted; turns whose sessions are still
  referenced by a survivor are skipped and reported.
- `jessica trace forget --turn <id> | --session <id> --reason <text>` removes
  trace and legacy event evidence for the selected turn or session with
  `--dry-run`, `--yes`, and `--json`. A shared session, an open/invalid turn,
  or a missing reason refuses the whole request; already-forgotten turns are
  idempotent.
- Event-store schema 3 adds immutable `trace_tombstones` and
  `forgotten_sessions` receipts. Trace/legacy delete triggers now only allow a
  delete when the matching receipt was written in the same transaction;
  ordinary deletes and every update remain rejected.
- `trace verify` reports tombstoned turns as `status: "pruned"` with the
  original digest, kind, timestamps, reason, and released bytes.
  `--allow-pruned` accepts them; report version 4 is used only when tombstones
  are present. Replay reports a pruned turn as `unsupported` and skips it only
  with `--allow-pruned`.
- `trace digest --all --include-pruned` emits tombstones and a
  `jessica.trace.lifecycle.v1` full-state digest over live turn digests and
  tombstone metadata. The default live-only digest keeps its v1 contract and
  warns on stderr when tombstones are excluded.
- Portable evidence bundles gain v2 (`jessica.trace.bundle.v2`): live turns
  plus tombstones and a lifecycle aggregate digest. Bundles are v2 only when
  tombstones exist; v1 bundles remain readable and `verify-bundle` accepts
  both. `trace export --turn` on a pruned turn is refused with a pointer to
  `--all`.
- `EventStore::open_audit` audits a store with pending WAL frames by copying a
  consistent committed snapshot into a private in-memory database with
  SQLite's online backup API. A clean store keeps using the immutable,
  sidecar-free audit path.

### Changed

- One-shot CLI shutdown now waits for the journal writer task to release its
  recorder handle before `std::process::exit`, so a clean turn checkpoints its
  WAL and can be audited immediately. The writer is aborted only after a
  bounded wait.
- New evidence directories and event-store files are owner-only on Unix
  (0700/0600), and exported bundles are written with mode 0600.

### Compatibility

- Trace schema 4 is unchanged and versions 1–4 remain readable. Event-store
  schema 2 upgrades to 3 on the next read-write open; a read-only audit still
  requires a current schema.
- `jessica-core` and the `jessica-engine` public API are unchanged. The only
  dependency change is enabling the existing `rusqlite` `backup` feature; no
  new third-party crate was added.
- `trace forget` covers trace and legacy event evidence only. Memory, skills,
  artifacts, and ACP indexes keep their own lifecycle and are not deleted by
  this command.

## v0.15.0 — 2026-12-06

Theme: sibling child agents and replayable child traces.

### Added

- `[delegation].max_concurrent_children` (default `1`) runs the
  `delegate_task` calls from one assistant message as a bounded concurrent
  batch. Calls start in call order within the limit; the parent records all
  `tool_call_started` events first, then emits `child_session_ended` and
  `tool_call_finished` in call order after the batch settles. A single child
  timeout or failure only fails that call, while parent cancellation closes
  every open child. The shared parent token and tool-call budgets still apply.
- `trace verify --replay` now replays nested delegated child lanes from their
  own recorded `session_started.messages` and child events, comparing each lane
  with the same deterministic replay engine used for parent attempts. Lanes
  ending `completed`, in a provider error, or on the max-rounds budget are
  replayed event for event. A cancelled lane, a tool-call-limit stop, a lane
  missing a reproducible terminal, or a lane truncated mid-round makes the turn
  `replay.status: "partial"` and exits `1`, with every child's status shown in
  text and JSON. A divergent child event makes the turn invalid. A trace
  without child-agent evidence keeps the existing report shape.

### Fixed

- A parent turn that is cancelled or fails now closes every open
  child-session bracket in the journal before the parent `session_ended`,
  using the child's recorded terminal when available and `cancelled`
  otherwise. Late child evidence after the synthetic closure is dropped once,
  so cancellation no longer leaves a trace that fails its own child-bracket
  integrity check.

### Compatibility

- The only frozen-API change is the additive, explicitly approved
  `DelegationLimits.max_concurrent_children` field. `jessica-core` is
  unchanged, and the rest of the `jessica-engine` public API is unchanged.
- No new third-party crates. Trace schema 4 remains current and readable
  (versions 1 through 4); turns without child evidence behave as before.

## v0.14.0 — 2026-12-06

Theme: diagnosable failures and a releasable install path.

### Added

- `ANTHROPIC_MAX_TOKENS` optionally sets the Anthropic output-token limit.
  The default remains 8192; raise it only when the endpoint supports a larger
  output limit.
- ACP `session/prompt` failures now carry a stable classification in the
  JSON-RPC error data: `reason` is `provider_output_truncated`,
  `acceptance_failed`, or `internal`, together with `sessionId` and `turnId`.
  Truncation errors explain the output limit and name
  `ANTHROPIC_MAX_TOKENS`; provider messages, prompt content, tool arguments,
  and credentials are never forwarded.
- `install.sh --binary <path>` installs an explicitly supplied local binary.
  It rejects symbolic links and version mismatches, and skips the locked
  build and release SHA-256 check.

### Changed

- Newly generated `~/.jessica/harness.toml` files enable `[context]`
  compression with a 128,000-token window. A missing `[context]` section still
  disables compression, and existing configurations are not rewritten.

### Fixed

- Anthropic responses that stop at `max_tokens` are reported as a
  non-retryable truncation failure instead of an `InvalidResponse` caused by
  the incomplete tool-call JSON. The partial tool call is suppressed, no
  `Done` is emitted, and the error names the configured limit. Streams that
  end without a `max_tokens` stop reason still report malformed tool JSON as
  `InvalidResponse`.

### Compatibility

- The frozen `jessica-core` and `jessica-engine` public APIs are unchanged.
- No new third-party crates. Trace schema 4 remains current and readable.

## v0.13.0 — 2026-11-29

Theme: context-window governance and verifiable long tasks.

### Added

- `[context]` configuration (`enabled`, `max_context_tokens`,
  `reserve_output_tokens`, `compression_threshold`, `keep_recent_turns`,
  `summary_max_tokens`). It is separate from `[budget].max_tokens` and is
  disabled by default.
- Opt-in compression: before a provider call, the engine estimates the prompt
  from UTF-8 byte lengths, calibrates from reported prompt-token usage, and
  replaces the oldest completed turns with one marked system summary. The
  system/memory/skill prefix, the most recent completed turns, the current
  input, and complete tool call/result pairs are preserved. Provider errors,
  timeouts, empty or non-reducing summaries, and incomplete tool pairs fail
  open and keep the original context.
- Trace schema version 4 with the trace-only `ContextCompressed` event. It
  records the call number, strategy version, replaced range and digest, the
  exact summary and its digest, the rebuilt-view digest, before/after
  estimates, trigger, and summary provider/model.
- `trace verify --replay` applies recorded compression evidence to rebuild and
  check the provider view without calling a provider or re-summarising.
- Cache-friendly request prefix order (system, tools, memory/skill, history,
  current input) and byte-stable prefixes across turns and compressions.
- Optional Anthropic prompt caching with `ANTHROPIC_PROMPT_CACHE=true`
  (default `false`). Cached-token counters from Anthropic and OpenAI-compatible
  providers are written to `tracing` only and never folded into `TokenUsage`.
- Long-session E2E coverage: 31 scripted turns, multiple compressions,
  fail-open summaries, oversized tool results stored as artifacts,
  `session/load` resume after compression, and `trace verify --all --replay`;
  plus CLI and ACP regressions proving the default-off path is unchanged.

### Changed

- Trace schema version 4 is the current producer version. Versions 1 through 4
  remain readable; a build older than the trace it reads still rejects a newer
  schema. The event-store schema is unchanged (`user_version` remains 2), so
  stores already on schema 2 need no migration.

### Compatibility

- Compression remains disabled by default. Single-turn, ACP, and trace v1–v3
  behavior are unchanged when `[context]` is absent.
- The only `jessica-core` change is the approved additive trace schema v4
  (`ContextCompressed`). The frozen `jessica-engine` public API is unchanged.
- No new third-party crates.
