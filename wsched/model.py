"""Disk cost model, calibrated on this machine.

Every constant here is produced by ``scripts/calibrate.py``; see
``docs/calibration.md`` for the generated table.  Measured 2026-11-28 inside
WSL2, where ``/workspace`` is a 9p/virtio share.

The single most important property of this filesystem:

  **The buffered write path is essentially free; ``fdatasync`` is the cost.**
  A ``write()`` returns in microseconds at every call size (1.5-3 GB/s into
  the host page cache).  ``O_DIRECT`` is *silently ignored* here -- opening
  with it still populated the page cache and "measured" >3 GB/s -- so it is
  not a usable way to see the device.  What a flush actually pays is the
  fsync, and that has a large fixed floor:

      dirty bytes    median fdatasync
          4 KiB          3.7-10.7 ms
         64 KiB          4-7 ms
        256 KiB          4.5 ms
          1 MiB          5.0-7 ms
          4 MiB          6.9 ms
          8 MiB         10-14 ms

  which is roughly ``SYNC_FLOOR_MS (3.7) + dirty_bytes / DURABLE_MBPS
  (≈ 800 MB/s)``, with the exact floor moving 3.7-5 ms run to run as
  background writeback varies.  The model uses the floor, i.e. it is
  optimistic; the study says so and the real harness measures the truth.

Consequences the scheduler is built around:

  * One fsync per tenant file costs one floor *per file*; measured syncing
    N files each with 4 KiB dirty: 1 file 4-9 ms, 4 files 17 ms, 8 files
    33-61 ms.  A shared append-only log stays at one floor per group no
    matter how many tenants contribute.
  * Because a small group costs almost a full floor, batch size is governed
    by "how many records can ride one floor", not by write bandwidth.  The
    byte budget's job is therefore latency (head-of-line blocking) and
    throughput once groups exceed the floor, not raw write speed.
  * Write-ahead prefetch does **not** help here, and the reason is the same
    fact: there is nothing to overlap.  Appending batch i+1 while batch i is
    syncing (depth 0 vs depth 4) measured 63-94 vs 62-96 MB/s over repeated
    settled runs -- i.e. no difference -- with the sync median staying at
    the ~4.5-6 ms floor either way.  Prefetch pays off only when the append
    itself is expensive (unbuffered I/O, a network path, a slow queue in
    front of the medium); on a page-cached local file the ``write()`` is
    already off the critical path, so the pipeline only adds bookkeeping.
    The real harness can still run pipelined, and the study reports the
    measured (null) result rather than assuming a gain.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

MB = 1 << 20
KB = 1 << 10

# Buffered write() throughput into the page cache.  Measured median call cost:
# 4 KiB 0.003 ms, 64 KiB 0.031 ms, 1 MiB 0.33 ms -> roughly 1.5-3 GB/s.  We
# use a single conservative figure; the write term is negligible beside the
# fsync floor, so precision here does not matter.
WRITE_CACHE_MBPS = 1500.0

# fdatasync floor (small dirty set).  Median was 3.7 ms; the persistence of
# ~4-5 ms across sizes says the floor dominates.
SYNC_FLOOR_MS = 3.7

# Marginal cost of dirty bytes reaching the medium: ~800 MB/s from the 4 KiB
# -> 8 MiB curve ((13.9 - 3.7) ms for ~8 MiB).
DURABLE_MBPS = 800.0

# Congestion: how much an already-busy device inflates per-flush service time.
# Measured here it was mild -- a small fsync went 4.9 -> 5.5 ms under a
# competing buffered writer (the earlier "7x" observation was an artifact of
# unsettled background writeback, and disappears once the page cache is
# drained first).  So the gain is small; the real queueing delay is modelled
# by the simulator's backlog, not by inflating service time.
BACKLOG_SAT_BYTES = 32 * MB
LOAD_GAIN = 1.4


def write_service_ms(segments: list[tuple[str, int]], backlog: float = 0.0,
                     load_gain: float | None = None) -> float:
    """Time to append ``segments`` [(tenant, bytes)] to the page cache."""
    ms = 0.0
    for _, nbytes in segments:
        if nbytes > 0:
            ms += nbytes / (WRITE_CACHE_MBPS * MB) * 1000.0
    return ms * pressure(backlog, load_gain)


def pressure(backlog_bytes: float, load_gain: float | None = None) -> float:
    gain = LOAD_GAIN if load_gain is None else load_gain
    frac = min(1.0, max(0.0, float(backlog_bytes)) / BACKLOG_SAT_BYTES)
    return 1.0 + (gain - 1.0) * frac


def sync_service_ms(n_files: int, dirty_bytes: int, backlog: float = 0.0,
                    load_gain: float | None = None) -> float:
    """Time for one fdatasync covering ``n_files`` files with ``dirty_bytes``.

    The floor is paid *per file*; the dirty-bytes term is the drain rate.  A
    shared log passes ``n_files=1``; per-tenant files pass the tenant count.
    """
    if n_files <= 0:
        return 0.0
    ms = n_files * SYNC_FLOOR_MS + dirty_bytes / (DURABLE_MBPS * MB) * 1000.0
    return ms * pressure(backlog, load_gain)


@dataclass(frozen=True)
class FlushCost:
    write_ms: float
    sync_ms: float

    @property
    def total_ms(self) -> float:
        return self.write_ms + self.sync_ms


def flush_service_ms(segments: list[tuple[str, int]], n_files: int,
                     backlog: float = 0.0,
                     load_gain: float | None = None) -> FlushCost:
    dirty = sum(b for _, b in segments)
    return FlushCost(
        write_service_ms(segments, backlog, load_gain),
        sync_service_ms(n_files, dirty, backlog, load_gain),
    )


def sustainable_mbps(batch_bytes: int, n_files: int = 1,
                     load_gain: float | None = None) -> float:
    """Best-case durable throughput for a fixed group size."""
    cost = flush_service_ms([("t", batch_bytes)], n_files, 0.0, load_gain)
    return batch_bytes / MB / (cost.total_ms / 1000.0)
