"""Real-file harness: the same policy, executed against a real disk.

Nothing here is simulated.  Arrival times are played open-loop against the
wall clock, bytes go through :class:`wsched.storage.StorageEngine`, and every
completion timestamp is taken when ``fdatasync`` actually returned.

Two execution shapes share one policy:

  serial (``prefetch_depth=0``)
      form a batch -> append its bytes -> fdatasync.  Its completion time is
      its own append plus its own sync.

  pipelined (``prefetch_depth=d>0``)
      an appender thread writes batch i+1..i+d while the syncer fdatasyncs
      batch i.  Durability is still "when the sync returns"; a sync covers
      every batch whose write finished before the sync started, so those
      batches all complete together.  Deeper pipelining overlaps write() with
      fsync() (it can raise throughput), but each sync then covers more
      freshly-written pages and the batches sharing it finish later.  The
      harness measures both sides; it does not assume prefetch is free.
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import replace

from .model import MB
from .scheduler import Budget, Flush, WriteScheduler
from .stats import PolicyStats, TenantResult, pct, summarize_waits
from .storage import StorageEngine
from .workload import Request, Workload, generate_requests

FILLER = (b"wsched-payload-" * 8192)[: 1 << 20]


class RealRunner:
    def __init__(self, workload: Workload, budget: Budget, *,
                 layout: str = "shared-log", prefetch_depth: int = 0,
                 directory: str, jitter_frac: float = 0.0,
                 max_seconds: float = 90.0) -> None:
        budget.validate()
        self.wl = workload
        self.budget = budget
        self.layout = layout
        self.prefetch_depth = prefetch_depth
        self.directory = directory
        self.requests = generate_requests(workload, jitter_frac)
        self.per: dict[str, list[Request]] = {}
        for r in self.requests:
            self.per.setdefault(r.tenant, []).append(r)
        self.max_seconds = max_seconds

        self.sched = WriteScheduler(workload, budget)
        self.engine = StorageEngine(directory, layout)
        self.stats = PolicyStats(
            "scheduled" if prefetch_depth == 0 else f"prefetch-{prefetch_depth}",
            budget, mode=layout)
        self.trs = [TenantResult(s.name, s.kind, s.weight, s.offered_bytes)
                    for s in workload.tenants]
        self.trs_by = {t.name: t for t in self.trs}
        self.done_at: dict[tuple[str, int], float] = {}
        self.req_bytes = {(r.tenant, r.index): r.size for r in self.requests}
        self.cursor = {n: 0 for n in self.per}
        self.sync_ms: list[float] = []
        self.write_ms: list[float] = []
        self.flush_ms: list[float] = []
        self._payload_off = 0

    # -- bytes -------------------------------------------------------------

    def _payload(self, flush: Flush) -> list[tuple[str, bytes]]:
        """Produce filler bytes for each contiguous tenant segment."""
        out = []
        for tenant, n in flush.segments():
            pos = self._payload_off
            if pos + n <= len(FILLER):
                piece = FILLER[pos: pos + n]
            else:
                reps = n // len(FILLER) + 2
                piece = (FILLER * reps)[pos: pos + n]
            out.append((tenant, piece))
            self._payload_off = (pos + n) % len(FILLER)
        return out

    # -- arrivals ----------------------------------------------------------

    def _due(self, now_ms: float) -> None:
        for name, rs in self.per.items():
            while (self.cursor[name] < len(rs)
                   and rs[self.cursor[name]].arrival_ms <= now_ms):
                r = rs[self.cursor[name]]
                if not self.sched.submit(r, r.arrival_ms):
                    break
                self.cursor[name] += 1

    def _next_arrival(self) -> float | None:
        vals = [self.per[n][self.cursor[n]].arrival_ms for n in self.per
                if self.cursor[n] < len(self.per[n])]
        return min(vals) if vals else None

    def _all_submitted(self) -> bool:
        return all(self.cursor[n] >= len(self.per[n]) for n in self.per)

    # -- completion accounting --------------------------------------------

    def _record_durable(self, flush: Flush, at_ms: float) -> None:
        for seg, b in flush.segments():
            t = self.trs_by[seg]
            t.flushed_bytes += b
            t.progress_gap_max = max(t.progress_gap_max,
                                     at_ms - t.last_progress_ms)
            t.last_progress_ms = at_ms
        for sl in flush.slices:
            if sl.completes_request:
                self.done_at[(sl.tenant, sl.request.index)] = at_ms

    def _durable_tenants(self, flush: Flush) -> list[str]:
        if self.layout == "shared-log":
            return ["shared"]
        return sorted({s.tenant for s in flush.slices})

    # -- run ---------------------------------------------------------------

    def run(self) -> PolicyStats:
        self.engine.open_tenants([t.name for t in self.wl.tenants])
        t0 = time.perf_counter()
        try:
            if self.prefetch_depth <= 0:
                self._run_serial(t0)
            else:
                self._run_pipelined(t0)
        finally:
            self.engine.close()
        self._finalize((time.perf_counter() - t0) * 1e3)
        return self.stats

    def _run_serial(self, t0: float) -> None:
        deadline = t0 + self.max_seconds
        while True:
            now_ms = (time.perf_counter() - t0) * 1e3
            self._due(now_ms)
            if self._all_submitted() and not self.sched.has_pending():
                return
            if time.perf_counter() > deadline:
                return
            flush = self.sched.next_flush(now_ms)
            if flush is None:
                self._idle_wait(now_ms, self.sched.has_pending())
                continue
            t_a = time.perf_counter()
            self.engine.append(self._payload(flush))
            t_b = time.perf_counter()
            tenants = self._durable_tenants(flush)
            n_sync = self._make_durable(tenants)
            t_c = time.perf_counter()
            self.stats.flushes += 1
            self.stats.fsyncs += n_sync
            self.stats.bytes += flush.bytes
            self.write_ms.append((t_b - t_a) * 1e3)
            self.sync_ms.append((t_c - t_b) * 1e3)
            self.flush_ms.append((t_c - t_a) * 1e3)
            self._record_durable(flush, (t_c - t0) * 1e3)

    def _make_durable(self, tenants: list[str]) -> int:
        if self.layout == "shared-log":
            self.engine.make_durable([])
            return 1
        self.engine.make_durable(tenants)
        return len(tenants)

    def _idle_wait(self, now_ms: float, has_pending: bool) -> None:
        nxt = self._next_arrival()
        if nxt is not None and not has_pending:
            wait = (nxt - now_ms) / 1e3
            if wait > 0:
                time.sleep(min(wait, 0.02))
            return
        oldest = self.sched.oldest_pending_ms(now_ms) or 0.0
        linger = max(0.0, self.budget.max_linger_ms - oldest)
        if nxt is not None:
            linger = min(linger, max(0.0, nxt - now_ms))
        if linger > 0:
            time.sleep(min(linger / 1e3, 0.02))

    # -- pipeline ----------------------------------------------------------

    def _run_pipelined(self, t0: float) -> None:
        """Bounded write-ahead pipeline for the shared-log layout.

        The main thread forms batches and hands them to an appender.  A
        syncer thread fdatasyncs whenever some batch has been written but not
        yet synced.  The main thread stops forming new batches when
        ``prefetch_depth`` batches are waiting for durability, which bounds
        how far ahead writes can run.
        """
        depth = self.prefetch_depth
        app_q: queue.Queue = queue.Queue(maxsize=depth + 2)
        cond = threading.Condition()
        written = [0]           # batches appended, in seq order
        durable_upto = [0]      # batches known durable
        completions: queue.Queue = queue.Queue()
        stop = threading.Event()
        state = {"syncing": False}

        def appender() -> None:
            while not stop.is_set():
                item = app_q.get()
                if item is None:
                    return
                seq, payload = item
                t = time.perf_counter()
                self.engine.append(payload)
                with cond:
                    self.write_ms.append((time.perf_counter() - t) * 1e3)
                    written[0] = seq + 1
                    cond.notify_all()

        def syncer() -> None:
            while not stop.is_set():
                with cond:
                    while written[0] <= durable_upto[0] and not stop.is_set():
                        cond.wait(0.05)
                    if stop.is_set():
                        return
                    upto = written[0]
                    state["syncing"] = True
                t = time.perf_counter()
                self.engine.make_durable([])
                dt = (time.perf_counter() - t) * 1e3
                with cond:
                    self.sync_ms.append(dt)
                    durable_upto[0] = upto
                    state["syncing"] = False
                    completions.put((upto, time.perf_counter()))
                    cond.notify_all()

        th_app = threading.Thread(target=appender, daemon=True)
        th_sync = threading.Thread(target=syncer, daemon=True)
        th_app.start()
        th_sync.start()

        pending: list[tuple[int, Flush]] = []
        seq = 0
        deadline = t0 + self.max_seconds
        try:
            while True:
                pending = self._drain_completions(pending, completions, t0)
                now_ms = (time.perf_counter() - t0) * 1e3
                self._due(now_ms)
                tail = self._all_submitted() and not self.sched.has_pending()
                if tail and not pending:
                    break
                if time.perf_counter() > deadline:
                    break
                flush = self.sched.next_flush(now_ms)
                if flush is None:
                    if not pending:
                        self._idle_wait(now_ms, self.sched.has_pending())
                    else:
                        time.sleep(0.0005)   # let the syncer make progress
                    continue
                # bound the pipeline: do not form more while ``depth`` batches
                # are already waiting for durability
                while len(pending) > depth:
                    pending = self._drain_completions(pending, completions,
                                                      t0, block=True)
                self.stats.flushes += 1
                self.stats.fsyncs += 1
                self.stats.bytes += flush.bytes
                pending.append((seq, flush))
                app_q.put((seq, self._payload(flush)))   # blocks when behind
                seq += 1
        finally:
            stop.set()
            with cond:
                cond.notify_all()
            try:
                app_q.put_nowait(None)
            except queue.Full:
                pass
            th_app.join(timeout=3)
            th_sync.join(timeout=3)
        if self.write_ms and self.sync_ms:
            n = min(len(self.write_ms), len(self.sync_ms))
            self.flush_ms = [w + s for w, s in
                             zip(self.write_ms[-n:], self.sync_ms[-n:])]

    def _drain_completions(self, pending, completions, t0, block=False):
        get = completions.get if block else completions.get_nowait
        while True:
            try:
                upto, tdone = get()
            except queue.Empty:
                return pending
            at_ms = (tdone - t0) * 1e3
            keep = []
            for s, f in pending:
                if s < upto:
                    self._record_durable(f, at_ms)
                else:
                    keep.append((s, f))
            pending = keep
            if block:
                return pending

    # -- reporting ---------------------------------------------------------

    def _finalize(self, now_ms: float) -> None:
        from .simulate import sustainable_rate
        stats = self.stats
        stats.tenants = self.trs
        summarize_waits(stats, self.done_at, self.requests, self.req_bytes,
                        sustainable_rate(self.budget))
        stats.makespan_ms = now_ms
        stats.throughput_mbps = stats.bytes / MB / (now_ms / 1e3) if now_ms else 0.0
        stats.avg_flush_bytes = stats.bytes / max(stats.flushes, 1)
        stats.rejected = sum(s.rejected for s in self.sched.tenants.values())
        if self.flush_ms:
            stats.flush_ms_p50 = pct(sorted(self.flush_ms), 0.50)
            stats.flush_ms_p99 = pct(sorted(self.flush_ms), 0.99)
            stats.flush_ms_max = max(self.flush_ms)
        if self.sync_ms:
            stats.sync_ms_p50 = pct(sorted(self.sync_ms), 0.50)
        if self.write_ms:
            stats.write_ms_p50 = pct(sorted(self.write_ms), 0.50)


def real_variant(wl: Workload, stream_mb: float = 2.0,
                 record_count: int = 120) -> Workload:
    """Shrink a workload so a real run finishes in seconds.

    Every tenant and its inter-arrival time is preserved; only request counts
    and stream sizes shrink, so the shape of the load (short records vs bulk
    streams) is unchanged.
    """
    tenants = []
    for t in wl.tenants:
        if t.kind == "records":
            tenants.append(replace(t, count=min(t.count, record_count)))
        else:
            tenants.append(replace(t, count=min(t.count, 6),
                                   stream_bytes=int(stream_mb * MB)))
    return Workload(wl.name + "-real", tuple(tenants), wl.seed)
