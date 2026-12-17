# Native download benchmarks

These checks are local regression baselines, not release guarantees. Public
internet speed varies by account, CDN node, time and system proxy, so CI does
not gate on a public throughput threshold.

## Loopback concurrency baseline

Recorded on 2026-12-17 with:

- Windows x64 host and the debug test executable built by the workspace;
- loopback HTTP only, with a fresh synthetic 16 MiB file per task;
- 512 KiB write buffer and one HTTP connection per file;
- `cargo test --locked -p quark-transfer benchmark_local_download_concurrency -- --ignored --nocapture`;
- engine, queue persistence and Core handoff included in the timed run.

| Active files | Total bytes | Elapsed | Aggregate throughput |
|---:|---:|---:|---:|
| 1 | 16 MiB | 197 ms | 81.1 MiB/s |
| 2 | 32 MiB | 219 ms | 145.9 MiB/s |
| 4 | 64 MiB | 227 ms | 280.9 MiB/s |

The local result demonstrates that multiple files scale without a global
download lock. It does not by itself prove that a single public file benefits
from multi-Range download.

## Measurements still required

Before enabling single-file multi-Range support, record the test process's CPU
time and private memory for 1/2/4 active files on the same machine. Memory
must stay bounded by the configured buffer and connection count, independent
of total file size.
