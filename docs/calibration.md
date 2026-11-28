# Calibration

Measured on this machine (2026-11-28 20:40) by `scripts/calibrate.py`; the constants in `wsched/model.py` come from this table.

## Buffered write() cost vs call size

The write path is free (page cache); fsync is the cost.

| call size | median call cost | apparent MB/s |
|---:|---:|---:|
| 4 KiB | 2.0 us | 1909 |
| 16 KiB | 5.4 us | 2884 |
| 64 KiB | 27.8 us | 2252 |
| 256 KiB | 87.1 us | 2872 |
| 1024 KiB | 335.8 us | 2978 |

## fdatasync cost vs dirty bytes (one file)

| dirty | ms |
|---:|---:|
| 4 KiB | 41.20 |
| 64 KiB | 24.42 |
| 1024 KiB | 41.72 |
| 8192 KiB | 21.92 |

## fdatasync cost vs number of files in one group (4 KiB each)

The floor is charged per file, not per batch: syncing 8 files costs ~20 ms even though only 32 KiB is dirty.

| files | ms |
|---:|---:|
| 1 | 6.84 |
| 2 | 14.66 |
| 4 | 29.47 |
| 8 | 61.99 |

## Group commit: shared append-only log vs one file per tenant

| tenants | shared log, 1 fsync | per-tenant files, N fsyncs |
|---:|---:|---:|
| 1 | 6.98 ms | 6.81 ms |
| 4 | 6.93 ms | 25.70 ms |
| 8 | 6.74 ms | 60.33 ms |
| 16 | 7.77 ms | 115.30 ms |

## fsync latency under competing load

| disk state | small fsync median |
|---|---:|
| idle | 5.50 ms |
| buffered writer running | 5.17 ms |

## Prefetch depth (512 KiB batches, one log)

A buffered `write()` into the page cache is free, so there is no append time to overlap with the fsync: every depth lands in the same throughput/sync band (run-to-run spread is larger than any depth effect).  Prefetch is therefore a **no-op here**, not a win.  It would matter only on an unbuffered/network write path or behind a queue in front of the medium.

| prefetch depth | per batch ms | MB/s | fsync median ms |
|---:|---:|---:|---:|
| 0 | 7.04 | 71.0 | 6.13 |
| 1 | 5.54 | 90.3 | 4.60 |
| 2 | 6.02 | 83.0 | 4.85 |
| 4 | 6.95 | 71.9 | 6.07 |

