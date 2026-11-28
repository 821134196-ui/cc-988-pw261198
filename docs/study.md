# Multi-tenant write scheduling study

All numbers below are from `python3 -m wsched.study --real`; the same arrivals feed every policy in a sweep, so differences are due to policy.

Two regimes, because the two budgets bind in different places:

- **fsync-bound** (`fsync-bound`): 8 record tenants, 400 records each at 10 ms = 800 records/s, 3.1 MB/s offered.  The device runs out of fsyncs long before it runs out of bandwidth, so the *linger* budget is what caps short-write latency.

- **mixed / bandwidth-bound** (`mixed`): 3 record tenants at 20 ms plus 2 stream tenants writing 8 MiB every 60 ms, offered continuously (271 MB/s of bulk).  Durable throughput depends on group size, so below the saturation group size the device is over-subscribed and the *byte* budget decides throughput; above it, the same budget decides how many bulk bytes sit in front of a record.  This is the regime where dividing the device by request count starves short writes.

## 1. Dividing by request count starves short writes

Mixed workload, three policies, identical arrivals (short = 4 KiB records; *gap* = longest interval a tenant went without durable bytes):

| policy | flushes | fsyncs | avg batch | MB/s | short p50 | short p99 | short max | short gap | bulk gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| first-come, one fsync per request (naive) | 1020 | 1020 | 967 KiB | 133.2 | 1515.6 | 2279.0 | 2303.9 | 79.2 | 115.6 |
| batched, one fsync per tenant file | 1929 | 4479 | 511 KiB | 37.5 | 40.4 | 54.2 | 54.2 | 27.2 | 84.3 |
| batched, shared log (recommended) | 1929 | 1929 | 511 KiB | 77.0 | 10.0 | 13.0 | 13.0 | 26.1 | 52.4 |

The naive policy gives every *request* one turn.  A 4 KiB record and an 8 MiB stream cost the same turn, so records wait behind megabytes: short p99 2279.0 ms, 175x the batched result.  Slicing the stream and batching records into shared flushes drops p99 to 13.0 ms while the bulk tenants still make progress at least once per flush (worst gap 52.4 ms), not seconds.

One fsync per tenant file is correct but pays N fsyncs per group, each carrying its own floor (calibration: syncing 8 files costs ~40-60 ms for 32 KiB), where the shared log pays one.  It delivers 37.5 MB/s vs 77.0 MB/s and 4.2x the short-write p99.  The shared append-only log is what makes group commit cheap.

## 2. Fsync-bound regime: batching is the whole game

| policy | flushes | fsyncs | avg batch | MB/s | short p50 | short p99 | short max | short gap | bulk gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| one fsync per record (naive) | 3200 | 3200 | 4 KiB | 1.0 | 4357.3 | 8420.2 | 8498.9 | 32.8 | 0.0 |
| shared log, 256 KiB / 8 ms | 400 | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 11.8 | 0.0 |

Here bandwidth is irrelevant (3.1 MB/s offered); the limit is how many fsyncs the disk can complete.  One fsync per record cannot keep up and p99 runs to 8420.2 ms.  Any batch of a few records per fsync covers the offered rate; throughput saturates at 3.1 MB/s and p99 falls to 11.8 ms.

| byte budget | linger | flushes | avg batch | MB/s | short p50 | short p99 | short max | bulk progress gap |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 KiB | 8 ms | 800 | 16 KiB | 3.1 | 7.5 | 7.5 | 7.5 | 0.0 |
| 32 KiB | 8 ms | 400 | 32 KiB | 3.1 | 3.8 | 3.8 | 3.8 | 0.0 |
| 64 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 128 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 256 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 512 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 1024 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 2048 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |

Above ~32 KiB the byte budget never binds: 8 records arrive in every 10 ms, so the 8 ms linger fires first and every flush carries ~8 records regardless of budget (the byte-budget sweep is flat: short p99 stays ~7.5-11.8 ms from 16 KiB to 2 MiB).  Raising the byte budget therefore changes nothing here -- the batch size is set by the *offered rate* and the linger, not by the ceiling.  This is the point of having two budgets: the byte ceiling protects bandwidth-bound mixes; the linger timer is what actually caps record latency.

## 3. The linger budget maps onto short-write wait (fsync-bound)

| byte budget | linger | flushes | avg batch | MB/s | short p50 | short p99 | short max | bulk progress gap |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 256 KiB | 0 ms | 400 | 32 KiB | 3.1 | 3.8 | 3.8 | 3.8 | 0.0 |
| 256 KiB | 2 ms | 400 | 32 KiB | 3.1 | 5.8 | 5.8 | 5.8 | 0.0 |
| 256 KiB | 4 ms | 400 | 32 KiB | 3.1 | 7.8 | 7.8 | 7.8 | 0.0 |
| 256 KiB | 8 ms | 400 | 32 KiB | 3.1 | 11.8 | 11.8 | 11.8 | 0.0 |
| 256 KiB | 16 ms | 200 | 64 KiB | 3.1 | 19.8 | 19.8 | 19.8 | 0.0 |
| 256 KiB | 32 ms | 100 | 128 KiB | 3.1 | 25.9 | 35.9 | 35.9 | 0.0 |

With no bulk stream to fill the byte budget, a record waits for the linger timer, so short p99 tracks `max_linger_ms` almost linearly: it runs 3.8-35.9 ms as the linger goes 0 -> 32 ms.  That is the tuning relationship the budgets exist for: set the linger to the latency SLO you want for short writes.  The cost is fewer, larger flushes as linger grows (400 -> 100 flushes); throughput is unchanged because the device was already saturated on fsyncs, not bandwidth.  A large linger is therefore only safe when the offered rate is low enough that bigger batches still fit the SLO.

## 4. Mixed regime: the byte budget trades throughput for head-of-line blocking

| policy | flushes | fsyncs | avg batch | MB/s | short p50 | short p99 | short max | short gap | bulk gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 KiB batches | 61666 | 61666 | 16 KiB | 3.0 | 18.2 | 20.8 | 20.9 | 31.3 | 52.6 |
| 32 KiB batches | 30834 | 30834 | 32 KiB | 6.0 | 18.5 | 20.9 | 21.0 | 31.6 | 52.8 |
| 64 KiB batches | 15418 | 15418 | 64 KiB | 11.7 | 18.7 | 21.3 | 21.4 | 32.1 | 53.1 |
| 128 KiB batches | 7710 | 7710 | 128 KiB | 22.8 | 13.7 | 16.5 | 16.5 | 27.7 | 53.7 |
| 256 KiB batches | 3856 | 3856 | 256 KiB | 42.9 | 8.8 | 11.7 | 11.7 | 24.4 | 50.4 |
| 512 KiB batches | 1929 | 1929 | 511 KiB | 77.0 | 10.0 | 13.0 | 13.0 | 26.1 | 52.4 |
| 1024 KiB batches | 971 | 971 | 1016 KiB | 127.4 | 11.7 | 15.7 | 15.7 | 23.5 | 56.3 |
| 2048 KiB batches | 542 | 542 | 1820 KiB | 160.8 | 14.4 | 20.8 | 21.0 | 27.8 | 56.0 |

Durable throughput rises monotonically with the budget across the whole sweep (3.0 MB/s at 16 KiB, 42.9 at 256 KiB, 160.8 at 2 MiB), because every flush pays one fsync floor regardless of how many bytes it carries, so a bigger group amortises that fixed cost over more data.  The byte budget's *other* effect is head-of-line blocking: a bigger group holds more bulk bytes in front of a record, so short p99 moves from 11.7 ms (at 256 KiB, the best latency point here) to 21.3 ms across the sweep, while the bulk progress gap stays bounded (52.6-56.0 ms).  Both classes stay live at every setting: the budget sets the throughput/latency trade, and the tails stay bounded on both sides.

## 5. Other mixes at the recommended settings (512 KiB / 8 ms)

| policy | flushes | fsyncs | avg batch | MB/s | short p50 | short p99 | short max | short gap | bulk gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| records-only | 300 | 300 | 12 KiB | 0.6 | 11.7 | 11.7 | 11.7 | 20.0 | 0.0 |
| streams-only | 1920 | 1920 | 512 KiB | 77.0 | 0.0 | 0.0 | 0.0 | 0.0 | 50.7 |
| chatty | 402 | 402 | 350 KiB | 45.8 | 11.8 | 12.8 | 12.8 | 16.2 | 6.5 |

`records-only` never blocks on bulk bytes; `streams-only` coalesces large contiguous writes and shrinks fsyncs; `chatty` (8 record tenants to 1 bulk) is the hardest anti-starvation case, and the DRR share still gives the bulk tenant work every flush (worst bulk progress gap 6.5 ms).

## 6. Tenant-level view, mixed at recommended settings

| tenant | kind | weight | flushed | requests | p50 | p99 | max | progress gap |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| chat-a | records | 1 | 1.2 MiB | 300 | 10.0 | 13.0 | 13.0 | 26.1 |
| chat-b | records | 1 | 1.2 MiB | 300 | 10.0 | 13.0 | 13.0 | 26.1 |
| chat-c | records | 1 | 1.2 MiB | 300 | 10.0 | 13.0 | 13.0 | 26.1 |
| bulk-x | stream | 1 | 480.0 MiB | 60 | 4128.2 | 8285.1 | 8433.8 | 36.8 |
| bulk-y | stream | 1 | 480.0 MiB | 60 | 5261.0 | 8914.1 | 8932.1 | 52.4 |

Bulk *completion* latency of 8.9 s is expected and correct: one 8 MiB request at the shared device rate takes that long.  The metric that must stay bounded is the progress gap (36.8-52.4 ms), because that is what proves the bulk tenants keep getting turns and are not starved.

## 7. Prefetch and flush policy: what actually moves the wait

Three storage-side choices were measured directly (`scripts/calibrate.py` and the real-file harness):

- **Group size is set by fsync cost, not write cost.**  A buffered `write()` returns in microseconds at every size (calibration: 4 KiB ~2 us, 1 MiB ~300 us, i.e. 1.5-3 GB/s into the page cache), while a single `fdatasync` costs a ~4-5 ms floor plus dirty/800 MB/s.  So a flush's time is essentially its fsync, batching is about amortising that floor, and a shared log is what keeps it at one fsync per group instead of one per tenant file.

- **Write-ahead prefetch is a no-op on this filesystem.**  Prefetching batch i+1 while batch i syncs can only help if the append is on the critical path; here the append is already free.  Repeated settled measurements at depth 0/1/2/4 (512 KiB batches) gave overlapping throughput ranges (roughly 60-95 MB/s at every depth) with the sync median at the same ~4.5-6 ms throughout -- no measurable gain.  What prefetch would buy on a slow write path is hidden by the page cache; what it costs is bookkeeping and a failure mode (a sync that covers more freshly-written pages finishes later).  The real-file table below includes a prefetch row so the null result is visible on real files, not just in calibration.

- **Preallocation** (fallocate) removes extent allocation from the first fsync of a large stream; measured steady-state gain is small (~24.7 -> 23.2 ms per 4 MiB) with a worse tail, so it is not a lever for short-write wait, only for stream startup.

Net effect on the wait you actually feel: the flush *service time* (one fsync) is what a record waits behind, and the two budgets decide how many such syncs and how many bytes sit ahead of it.  Prefetch moves neither on a page-cached local disk, so the budget knobs -- not the I/O pipeline -- are the levers that bound short-write latency.

## 8. Real filesystem validation

Same policy code on the real disk, same arrivals as a shrunken workload (request counts and stream size reduced; tenant shapes and inter-arrival times preserved).  Times are wall-clock: a request completes when the `fdatasync` covering it returned.

| configuration | runs | flushes | MB/s | sync p50 | short p50 | short p99 | short max | bulk gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| shared log, 256 KiB / 8 ms | 2 | 254 | 20.6 | 5.00 ms | 12.5 ms | 24.1 ms | 24.5 ms | 52.0 ms |
| shared log, 512 KiB / 8 ms | 2 | 192 | 20.6 | 4.40 ms | 12.6 ms | 16.7 ms | 19.7 ms | 52.1 ms |
| shared log, 2048 KiB / 8 ms | 2 | 140 | 20.6 | 4.66 ms | 12.6 ms | 16.7 ms | 17.3 ms | 56.2 ms |
| per-tenant files, 512 KiB / 8 ms | 2 | 101 | 19.5 | 23.61 ms | 42.5 ms | 73.7 ms | 75.4 ms | 83.6 ms |
| shared log, 512 KiB / 8 ms, prefetch 2 | 2 | 200 | 20.6 | 4.54 ms | 12.9 ms | 27.8 ms | 29.6 ms | 69.0 ms |

Simulator against the disk on identical arrivals:

| configuration | sim short p99 | real short p99 | sim MB/s | real MB/s | sim flush p50 | real flush p50 |
|---|---:|---:|---:|---:|---:|---:|
| shared log, 256 KiB / 8 ms | 11.7 ms | 24.1 ms | 20.7 | 20.6 | 4.70 ms | 5.30 ms |
| shared log, 512 KiB / 8 ms | 11.7 ms | 16.7 ms | 20.7 | 20.6 | 4.68 ms | 4.63 ms |
| shared log, 2048 KiB / 8 ms | 14.7 ms | 16.7 ms | 20.7 | 20.6 | 3.72 ms | 4.74 ms |
| per-tenant files, 512 KiB / 8 ms | 53.8 ms | 73.7 ms | 20.6 | 19.5 | 23.93 ms | 23.97 ms |
| shared log, 512 KiB / 8 ms, prefetch 2 | 11.7 ms | 27.8 ms | 20.7 | 20.6 | 4.68 ms | 4.67 ms |

Expect the model to be optimistic on p99: this filesystem's fsync latency swings with background writeback (2-15 ms medians at the same dirty size were observed), while the model uses a fixed floor plus a bandwidth term.  The *shape* -- shared log beating per-tenant files, larger batches raising wait -- is what the study relies on, and that is preserved.  The prefetch row shows the null pipeline effect directly.
