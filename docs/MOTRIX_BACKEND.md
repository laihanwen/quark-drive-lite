# Motrix 2 external download backend

This experimental backend hands ordinary personal-drive downloads to a locally
running Motrix 2 instance through MDXP. The built-in transfer engine remains the
default.

## Scope

Supported:

- ordinary non-share file downloads;
- Motrix task add, progress, pause, resume, cancellation and cleanup;
- the Motrix connection count derived from `downloadParallel`, capped at the
  MDXP limit of 128.

Not supported by this backend:

- share-link direct downloads;
- internal fast-transfer mode;
- automatic replacement of an expired Quark URL inside an existing Motrix
  task.

Uploads use the native `libquarkpan` backend described in
`UPLOAD_BACKEND.md`. At this stage, tasks without Motrix mode and share
downloads still use the legacy transfer engine. A task's download backend is
fixed when it is admitted to the queue.

## Requirements

- Motrix 2 with its local MDXP bridge enabled and running;
- Motrix 2.6.1 or newer is recommended because it tightened download directory
  and filename validation;
- both applications must run under the same local Windows user (or the same
  desktop user on macOS/Linux).

The backend discovers `<Motrix user data>/bridge/endpoint.json`. On Windows this
is `%APPDATA%\Motrix\bridge\endpoint.json`. The file supplies a loopback port and
a short-lived local bearer token. The bridge must remain on loopback; this
client never contacts a remote Motrix server.

Set `QDL_MOTRIX_USER_DATA_DIR` to override the Motrix user-data directory for
isolated development and tests.

## Data flow

1. `Core::download_handoff` mints a temporary Quark URL and captures the exact
   Cookie snapshot that signed it.
2. The transfer worker calls MDXP `download/add` with the URL, save directory,
   sanitized filename, request headers, connection count and an idempotency key.
   The idempotency key is persisted to the Quark Drive Lite checkpoint before
   the request is sent so a lost response does not create a duplicate task.
3. The worker polls `task/get` and maps progress into the existing transfer
   task UI.
4. Pausing resumes the existing Motrix task. Cancellation removes it.
5. On completion, the returned `finalPath` must resolve inside the requested
   save directory before it is published to the application task.

Only the Motrix task id is stored in the Quark Drive Lite task checkpoint. The
downloaded URL and request headers are not written to its logs or task JSON.

## Security boundary

Direct handoff intentionally gives Motrix the temporary URL and the headers
needed to download it. Those headers include the account Cookie snapshot. They
may therefore remain in Motrix task storage, the bundled Aria2 session or
Motrix diagnostics until that Motrix task is removed.

Enable this backend only on a trusted local machine with a trusted Motrix
profile. Do not send Motrix bridge tokens, Quark Cookies, signed URLs or
credential-bearing logs in bug reports.

If Cookie persistence in Motrix is unacceptable, a later version should use a
loopback Range relay rather than the direct-handoff implementation.

## Link expiry and retries

MDXP does not expose Aria2's URI replacement method. A paused task can continue
through Motrix's existing task state, but an expired signed URL is not replaced
inside that task. Retrying a failed task in Quark Drive Lite creates a new
Motrix task with a newly minted URL. Partial-file reuse then depends on
Motrix/Aria2's own file-conflict behavior.

Canceling a task clears its transient checkpoint data but retains the backend
fixed when the task entered the queue. Retrying a canceled Motrix download
therefore creates a new Motrix task even if the application's default download
backend was changed in the meantime.

The canceled state is published as soon as the local worker has stopped; removal
of the old remote Motrix task continues in the background because Aria2 may take
a long time to stop and delete a partial file. A retry remains pending until that
cleanup finishes, which keeps the control action responsive without allowing the
old cleanup to race a new Motrix task writing to the same destination.

## MDXP methods used

- `download/add`
- `task/get`
- `task/pause`
- `task/resume`
- `task/remove`

The local bridge is called with unary HTTP requests:

```text
POST http://127.0.0.1:<port>/mdxp
Authorization: Bearer <endpoint.json localToken>
```

