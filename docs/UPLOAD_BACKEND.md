# Native Quark upload backend

Uploads use the public `libquarkpan` crate instead of the legacy proprietary
transfer engine. The local `vendor/libquarkpan/` copy is based on `0.4.0`
(`GPL-3.0-only`), compiled with its `native-tls` backend so Windows uses
Schannel. Local modifications inject a shared application HTTP client and a
dynamic Cookie provider; the full modified source and upstream license remain
in the repository.

## Responsibilities

`TransferManager` continues to own:

- local source scanning and cloud directory preparation;
- task persistence, account binding and concurrency scheduling;
- public progress, pause, retry and cancellation state;
- the durable per-task checkpoint sidecar.

`crates/quark-transfer/src/upload.rs` adapts the task to `libquarkpan`:

1. read the source while computing MD5 and SHA-1 in one pass;
2. call `/file/upload/pre` and `/file/update/hash`;
3. finish immediately when Quark reports a rapid upload hit;
4. otherwise upload sequential parts through the OSS authorization flow;
5. persist the returned upload session and completed part ETags after each part;
6. commit and finish the multipart upload and publish the resulting file fid.

All uploads resolve requests through `TransferManager`'s upload HTTP client.
That client is built once with Quark's required browser/index headers, proxy
rules and pool limits, then rebuilt when the network monitor detects an
interface/proxy change. Every request also asks Core for the latest Cookie
header. A `Set-Cookie` rotation observed by the library overlays that fresh
provider value until Core publishes the same rotation, so an active long
upload does not stay pinned to its start snapshot.

The adapter persists local size, modification time and filesystem identity with
the upload checkpoint. A resumed session is accepted only when those values
still match the current file and the saved part state is internally consistent.
Changing the source file causes a fresh preflight instead of uploading mismatched
parts.

The source identity is taken from the open file handle. Unix uses the device and
inode; Windows uses the volume serial number and file index through
`winapi-util`. New uploads keep one open handle for hashing, preflight and every
subsequent part read, so replacing the path after validation cannot redirect the
transfer. A restarted process opens and stamps the path again before accepting a
saved multipart session; a different identity or size causes a fresh preflight.

## Host-file authorization

Desktop uploads receive paths from the native file picker. The public Web host
does not accept arbitrary host paths: `transfer.upload` validates every path
against the service-owned staging root, requires a UUID batch directory and a
regular non-symlink file, and rejects canonical paths that leave that root.

Agent tools may delete their staged copy only after all upload tasks are
successfully complete and `transfer.flush` confirms that completion state is
durable. A failed flush preserves the copy so a retry still has its source.

## Cancellation and progress

Cancellation is applied while hashing, while waiting for upload preflight and
while uploading/committing file parts. Dropping the `libquarkpan` upload future
also cancels its in-flight HTTP request. Completed part ETags and the remote
upload session remain in the local checkpoint so the transfer can resume later.

Progress is published after each completed part. Bytes merely read into the
local upload buffer are not counted as uploaded.

## Current limitations

- Default upload transport remains sequential. The local library supports a
  bounded concurrent part stream, but the adapter enables at most two parts
  only with the explicit live-test environment setting
  `QDL_UPLOAD_PART_CONCURRENCY=2`; the default remains `1` until real-account
  server-limit verification is completed. A loopback protocol test covers two
  simultaneous part PUTs, strict part ordering, ETag commit and byte-for-byte
  reassembly with a synthetic file.
- Completed parts are committed to the durable checkpoint only in contiguous
  part order. Out-of-order results remain in memory until earlier parts finish.
- The upload endpoints are the consumer Quark API rather than a stable public
  partner API. Library upgrades require protocol and real-account regression
  testing.
- A task canceled by the user intentionally clears its upload checkpoint and
  starts again on retry. Pause, transient failure and application restart keep
  resumable part state.

## Development override

Integration tests may set `QDL_QUARKPAN_API_BASE_URL` and, in debug builds,
`QDL_QUARKPAN_OSS_BASE_URL` to local mock servers. Production builds ignore the
OSS override. Quark's preflight response then supplies the real signed OSS
endpoint. The override is used only to exercise the same multipart protocol
without contacting the service or reading a real account session.
