# ADR 0001: use a native Rust download backend

- Status: accepted
- Date: 2026-12-17

## Context

The Motrix integration delegated every personal-drive download to a separate
desktop process. That process kept its own runtime, task state and connection
pool resident even when Quark Drive Lite needed only one active file, which
made memory and shutdown behavior unpredictable. The transfer manager already
owned the public task lifecycle, persistent queue and session boundary.

## Decision

Implement one-file/one-connection streaming in `quark-transfer` with `reqwest`
and `tokio`, while retaining `TransferManager` as the scheduler and source of
truth. Multi-file parallelism remains controlled by `downloadConcurrency`.

Use `quark-core::download_handoff` for the signed request so account/session
isolation remains in Core. Persist only non-secret resume metadata in the
per-task sidecar. Remove Motrix RPC, status IPC, UI controls and documentation.

## Consequences

- The application no longer requires, discovers, starts or monitors Motrix.
- Pause and cancel stop the in-flight read directly instead of polling an RPC
  task and waiting for an external engine.
- Resume behavior and final-file publication can be tested deterministically
  against a loopback server.
- One file is not split into multiple parallel HTTP ranges in this version.
- Legacy Motrix task ids and external partial files are ignored rather than
  migrated or deleted.
