# Native Rust download backend

Personal-drive downloads run inside the Rust process. No external downloader,
loopback control port or sidecar process is required.

## Scheduling model

`TransferManager` owns the durable task queue and chooses how many files run at
once from `downloadConcurrency`. A file uses one connection by default. The
`downloadSegments` setting can opt a new file into 2–4 parallel Range segments
when the file is at least 16 MiB and the server proves stable Range support.
Value `0` selects automatic mode: it stays single-connection until measured
samples from that host prove a segmented mode is consistently faster.

Old profiles are migrated once on open: the retired `downloadParallel` and
`downloadStrategy` fields are removed while unknown future fields are kept.

## Transfer flow

`crates/quark-transfer/src/download.rs` implements one task as follows:

1. Ask `quark-core` for a fresh signed URL, its non-secret request headers and
   an in-memory Cookie snapshot.
2. Keep the partial data in a task-owned file beside the destination, named
   `.qdl-<stable-task-hash>.qdlpart`.
3. Persist the selected final name and response validators in the
   `nativeDownload` checkpoint sidecar.
4. Resume with `Range` and, when available, `If-Range`.
5. Validate `Content-Range`, `Content-Length`, file size and ETag consistency.
6. Verify the server-provided MD5 when available, then publish with a
   no-overwrite operation and record the final path.

HTTP `206 Partial Content` resumes the saved offset. If a server answers a
resume request with `200 OK`, the backend truncates the partial and writes the
complete response from byte zero. A `416` response discards the unusable
partial and starts a clean request. Expired URLs (`401`, `403`, `404`, `410`)
and transient network/server failures request a new signed URL with bounded
retries.

The final name is sanitized with the shared Windows-safe filename rules.
Collisions use `name (1).ext`, `name (2).ext` and so on. Publication never
overwrites an existing file: every platform creates the destination with a
same-directory hard link as the commit point. Both names are retained until
the completed queue state is durable, then the persistence worker removes the
redundant task-owned name. Recovery can therefore prove ownership from the real
file identity instead of guessing from a filename. The download directory is
probed at startup and rejected if it cannot support that atomic no-clobber
operation.

The handoff and download client are shared by the transfer manager. File data
is accumulated in a bounded 512 KiB buffer (smaller for low rate limits) and
flushed at least every 250 ms, reducing disk writes and task-lock contention
without making pause or cancel wait for a large buffer. One cumulative token
bucket applies the per-task rate limit across retry attempts.

Before creating a network request, the backend checks available space for the
remaining bytes plus a bounded safety margin. It does not preallocate the
partial file because that would add write amplification and filesystem
compatibility differences; the regular write path still reports `StorageFull`
if capacity changes while downloading.

Server MD5 is carried in the same handshake response. A fresh uninterrupted
download calculates it while writing. A resumed or retried transfer scans the
partial once before publication. A mismatch deletes the task-owned partial and
starts again instead of publishing corrupt data. Full-file MD5 is performed
only when the service actually returns an MD5; otherwise size, range and
validator checks remain the fallback.

Segmented tasks first issue a one-byte Range probe. A `206` range response
selects the segment layout; `200 OK` or `416` falls back to the
single-connection path before any data file is created when there is no saved
segment progress. Segments are at least 4 MiB, persisted as
start/end/written/done entries in the sidecar, and written at their own file
offsets into a preallocated task-owned `.qdlpart`. Every refreshed handoff,
probe and segment response is bound to the same size, MD5 when present and
strong ETag. A weak or missing ETag is not sufficient evidence that independent
Range responses belong to one version, even when `Last-Modified` matches, so
segmented transfer falls back to one stream. A detected source change discards
all segments and restarts from a clean slate. Segment progress is checkpointed
at least every two seconds. After every segment completes, the whole file is
MD5-verified when the service supplied MD5.

The manager owns a global 16-connection budget across active downloads. Range
requests that stop being supported, return invalid boundaries or exceed a
segment are never merged silently.

Each host is additionally limited to eight connections. Acquiring a connection
first reserves the host slot and then the global slot, so a saturated host
cannot consume the full global budget while another host remains workable.
The scheduler keeps a five-minute in-memory Range capability cache and
per-host EWMA throughput samples for 1/2/4-way modes. Automatic mode requires
at least two single-connection samples and a 15% gain over that measured
baseline. After the baseline exists, it runs a bounded number of 2-way and 4-way
trial downloads to collect the samples needed for a real decision; once those
samples exist it no longer probes indefinitely. If a segmented mode receives
at least two samples and remains more than 10% slower than a measured single
connection, the host enters a ten-minute cooldown and new automatic/fixed tasks
fall back to one connection. Signed URLs and Cookie values are never part of
this cache.

Resumed single-connection downloads scan the already written prefix while the
remaining bytes are downloaded. The scanner reports percentage, byte rate and
ETA through the normal task snapshot, then continues the same MD5 state over
the suffix; it never skips full-file verification. Segmented tasks verify the
assembled file once and report the same progress fields. Cancellation is
checked on every read buffer and clears the ephemeral verification fields.

The manager samples local interfaces, proxy environment changes and
sleep-induced wall-clock jumps every three seconds. A detected change rebuilds
the download HTTP client, advances a network epoch, wakes retry waits and lets
the next attempt fetch a fresh signed URL. Waiting tasks retain the global
concurrency budget; a retry interrupted by a real network change uses a short
80 ms first delay before returning to bounded exponential backoff.

## Pause, cancel, retry and restart

- Pause cancels the in-flight read immediately, flushes the partial and keeps
  the checkpoint. Resume continues from the partial length.
- A user cancellation removes only the `.qdlpart` owned by that task and clears
  its checkpoint. The final file is never deleted.
- A transient error or interrupted connection keeps the partial and resumes
  after the bounded retry delay.
- On application restart, interrupted tasks return to paused state. The
  manager restores the sidecar checkpoint and the next resume continues the
  native transfer.
- A completed transfer is detached from its account/share context by the
  existing manager workflow. A changed login session cannot continue another
  account's checkpoint.

## Security boundaries

Signed URLs and the Cookie snapshot are held only in memory. They are not
written to the task queue, checkpoint, telemetry or logs. Redirect handling is
manual and bounded to five hops. For every hop, Cookies are selected again by
HTTPS scheme, host and path; plain HTTP requests and untrusted destinations
never receive Cookies. Remote handoffs and redirects must use HTTPS. Plain HTTP
is accepted only for `localhost`, `127.0.0.1` and `::1`, and an HTTPS hop is
never allowed to downgrade to a non-loopback HTTP destination. URLs carrying
userinfo are rejected. Handoff headers are allow-listed to Referer and
User-Agent because Cookie headers are constructed per request, and responses
are requested with `Accept-Encoding: identity` so byte counts match the wire
body.

The backend never uses a checkpoint path as an arbitrary delete target. Cleanup
reconstructs the deterministic part filename for the task id and requires a
plain path component inside the task's download directory.

Public task snapshots expose the current internal phase (`fetching`,
`connecting`, `downloading`, `retrying`, `verifying` or `publishing`) and the
offset from which the current attempt resumed. Transport diagnostics record
handoff time, response-header wait, body read/write/hash time, first-byte time,
retries, link refreshes and wire bytes without recording URLs or credentials.

## Current limitations and verification

- Single-connection remains the default and multi-file concurrency is the
  primary speed control. Optional segmented mode is limited to 2–4 connections
  per file and requires server Range support.
- Full-file checksum verification depends on the service returning MD5 for the
  selected file; size, range and validator checks remain the fallback.
- Rate limits apply to bytes received by the Rust process and are averaged per
  task.

Protocol tests use a loopback HTTP server and synthetic tasks. They cover
fresh downloads, collision numbering, Range resume, full-response fallback,
expired-link refresh, `416` recovery, mid-stream cancellation and cleanup
ownership. Segmented tests cover probing, 2/4-way assembly, fallback,
persisted segment resume and checksum-triggered reassembly. A real
manager-worker test also drives the Core handoff path against the loopback
service. They never contact the real service.

Legacy Motrix checkpoint fields are ignored and never trigger an external
process call. Existing files created by Motrix are not deleted or modified.
