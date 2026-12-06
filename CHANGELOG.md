# Changelog

Notable changes to Jessica. Older release notes are published on GitHub
Releases.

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
