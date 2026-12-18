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
download lock.

## CPU and process memory baseline

Run:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/bench-download.ps1 -MiB 16 -Repeat 1
```

The sampler polls the benchmark test process and records total CPU time,
working set and private bytes. These figures include the debug test executable,
loopback servers and synthetic in-memory fixtures; use them for relative
regressions rather than production RSS claims.

| Active files | CPU time | Peak working set | Peak private bytes |
|---:|---:|---:|---:|
| 1 | 437.5 ms | 46.2 MiB | 34.7 MiB |
| 2 | 593.8 ms | 62.4 MiB | 50.8 MiB |
| 4 | 1109.4 ms | 58.8 MiB | 50.4 MiB |

The 1/2/4-file measurement therefore provides the requested
single-file multi-Range baseline. The engine limits the combined file and
segment connection budget to 16 and keeps per-connection buffers bounded.

## Queue persistence scaling

Recorded with the ignored `benchmark_queue_persistence_scaling` test through
`scripts/bench-queue-persistence.ps1` on Windows x64:

| Tasks | Queue JSON | One fsync write | 20 refreshes | Reopen/load | Private delta |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 314 KiB | 11 ms | 147 ms | 5 ms | 0.70 MiB |
| 5,000 | 1.54 MiB | 38 ms | 648 ms | 28 ms | 5.86 MiB |
| 10,000 | 3.08 MiB | 69 ms | 1.28 s | 56 ms | 11.38 MiB |

Progress persistence is coalesced and per-task checkpoints remain sidecars.
Even at 10,000 tasks the measured full-queue refresh stays below 65 ms and does
not justify a database migration. No SQLite WAL migration is made without new
evidence of a bottleneck; corruption, failed-write and legacy-profile tests
remain in place.

## Large resumed-file verification

`scripts/bench-resume-verification.ps1 -MiB 4096` uses a 4 GiB synthetic file,
scans the 3 GiB prefix while writing the remaining 1 GiB, then continues the
same MD5 state across the suffix:

- full post-download scan: 45,664 ms;
- overlapped prefix scan + remaining write + suffix continuation: 45,759 ms;
- verified bytes: 4,294,967,296; full MD5, no sampling.

The saturated loopback/disk benchmark shows no throughput regression. Its
purpose is to keep verification off the critical network wait and expose
progress; it is not a public-CDN speed claim.
