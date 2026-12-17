# ADR 0002: Windows session shutdown interception

## Status

Accepted for the Windows desktop build.

## Context

Tauri's current Windows event loop handles `WM_ENDSESSION` by calling
`std::process::exit(0)`. That bypasses the application's normal bounded
shutdown coordinator, so running transfers may not pause and flush their
latest checkpoints before Windows ends the session.

The event loop does not currently expose the Windows shutdown reason to Tauri's
`RunEvent` API. A window message hook is therefore required.

## Decision

Install one `SetWindowSubclass` callback on the main window:

- `WM_QUERYENDSESSION` marks the process as entering a system shutdown.
- A cancelled `WM_ENDSESSION` clears that mark and keeps the application open.
- An accepted `WM_ENDSESSION` starts the same single-flight shutdown coordinator
  used by normal exit, waits at most 3.5 seconds for transfer checkpoints, then
  exits directly because Windows has already committed to ending the session.
- `WM_NCDESTROY` removes the subclass and releases its `Box<Hook>` allocation.
- User-initiated close requests continue to use the normal close/tray policy
  and never use this path.

The coordinator keeps all user-facing prompts out of the system shutdown path.
Its system-shutdown budgets are shorter than the normal interactive exit
budgets so Windows can end the session promptly.

## Safety boundary

`unsafe` is confined to `src-tauri/src/windows_session.rs`:

- the HWND comes from the live Tauri window;
- the callback and subclass ID are fixed and removed on destruction;
- `dwRefData` owns exactly one `Box<Hook>` and is reclaimed exactly once;
- all non-accepted messages are forwarded through `DefSubclassProc`; an accepted
  session end terminates only after the bounded coordinator returns.

The unsafe callback contains safety comments and a pure message-classification
unit test. A separate Windows script posts query, cancelled-end, and
accepted-end messages to an isolated test process and verifies the bounded
checkpoint report and exit result.

## Consequences

- System shutdown is allowed even when the main WebView has been released or
  the configured close action is “ask”.
- A cancelled system shutdown may leave transfers paused; it never resumes work
  automatically after a shutdown attempt.
- The hook is Windows-only. Other platforms keep their normal Tauri lifecycle.
