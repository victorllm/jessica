# Changelog

Notable changes to Jessica. Older release notes are published on GitHub
Releases.

## Unreleased

### Added

- `ANTHROPIC_MAX_TOKENS` optionally sets the Anthropic output-token limit.
  The default remains 8192; raise it only when the endpoint supports a larger
  output limit.

### Fixed

- Anthropic responses that stop at `max_tokens` are reported as a
  non-retryable truncation failure instead of an `InvalidResponse` caused by
  the incomplete tool-call JSON. The partial tool call is suppressed, no
  `Done` is emitted, and the error names the configured limit. Streams that
  end without a `max_tokens` stop reason still report malformed tool JSON as
  `InvalidResponse`.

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
