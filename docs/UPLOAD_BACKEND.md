# Native Quark upload backend

Uploads use the public `libquarkpan` crate instead of the legacy proprietary
transfer engine. The crate is pinned at `0.4.0` and compiled with its
`native-tls` backend so Windows uses Schannel and the bundled TLS
implementation does not add an independent `aws-lc` build.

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

The adapter persists local size, modification time and filesystem identity with
the upload checkpoint. A resumed session is accepted only when those values
still match the current file and the saved part state is internally consistent.
Changing the source file causes a fresh preflight instead of uploading mismatched
parts.

## Cancellation and progress

Cancellation is applied while hashing, while waiting for upload preflight and
while uploading/committing file parts. Dropping the `libquarkpan` upload future
also cancels its in-flight HTTP request. Completed part ETags and the remote
upload session remain in the local checkpoint so the transfer can resume later.

Progress is published after each completed part. Bytes merely read into the
local upload buffer are not counted as uploaded.

## Current limitations

- `libquarkpan 0.4.0` uploads parts sequentially; `downloadParallel` and upload
  concurrency tuning do not parallelize one file's parts.
- The library constructs its own HTTP client. It does not directly inherit the
  Core client's proxy configuration or session-cookie rotation. The adapter
  passes the current Cookie snapshot when a task starts and rechecks the account
  session before publishing state.
- The upload endpoints are the consumer Quark API rather than a stable public
  partner API. Library upgrades require protocol and real-account regression
  testing.
- A task canceled by the user intentionally clears its upload checkpoint and
  starts again on retry. Pause, transient failure and application restart keep
  resumable part state.

## Development override

Integration tests may set `QDL_QUARKPAN_API_BASE_URL` to a local mock server.
Production builds leave it unset. The real OSS endpoint is returned by the
preflight response and is not overridden by this variable.
