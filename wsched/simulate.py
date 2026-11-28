"""Deterministic simulator over the same scheduler policy and workload.

The disk is replaced by ``wsched.model`` and arrivals are played forward in
virtual time.  Since the policy code is shared with the real-file harness,
the only difference between a simulated and a real run is the storage
service time.

Definitions used throughout the study:

  wait             finish - arrival for a *request*.  For a stream that is
                   the time until its last slice is durable, i.e. the
                   completion latency of one multi-megabyte write.
  excess wait      wait minus the request's own service time at the
                   sustainable rate; the part caused by *other* tenants,
                   which is what the budgets control.
  progress gap     per tenant, the longest interval during its outstanding
                   work with no bytes made durable.  This is the anti-
                   starvation metric: a tenant is starved when its progress
                   gap grows without bound as tenants are added or its
                   weight is lowered.  Completion latency is the wrong metric
                   for bulk tenants, because a huge request *should* take a
                   long time to finish.

Baselines on the same arrivals:

  fifo-per-request  one request per turn in arrival order, one fsync each.
                    "Divide the device equally by request count": a 4 KiB
                    record and an 8 MiB stream each get one turn.
  per-tenant-files  the scheduler's batching, but one fsync per tenant file
                    per group (measured ~2 ms each).
"""

from __future__ import annotations

from .model import MB, flush_service_ms, sustainable_mbps
from .scheduler import Budget, WriteScheduler
from .stats import PolicyStats, TenantResult, pct, summarize_waits
from .workload import Request, Workload, generate_requests


def sustainable_rate(budget: Budget) -> float:
    """MB/s this group size sustains with no backlog."""
    return sustainable_mbps(budget.max_bytes_per_flush, n_files=1, load_gain=0.0)


def _arrival_cursors(requests):
    per: dict[str, list[Request]] = {}
    for r in requests:
        per.setdefault(r.tenant, []).append(r)
    return per, {n: 0 for n in per}


def _next_arrival(per, cursor) -> float | None:
    vals = [per[n][cursor[n]].arrival_ms for n in per
            if cursor[n] < len(per[n])]
    return min(vals) if vals else None


def _new_tenants(wl: Workload) -> tuple[list[TenantResult], dict[str, TenantResult]]:
    out = [TenantResult(s.name, s.kind, s.weight, s.offered_bytes)
           for s in wl.tenants]
    return out, {t.name: t for t in out}


def _progress(trs_by: dict[str, TenantResult], name: str, at_ms: float) -> None:
    t = trs_by[name]
    t.progress_gap_max = max(t.progress_gap_max, at_ms - t.last_progress_ms)
    t.last_progress_ms = at_ms


def _finish(stats: PolicyStats, trs: list[TenantResult], done_at,
            requests, req_bytes, rate: float, now: float) -> PolicyStats:
    stats.tenants = trs
    summarize_waits(stats, done_at, requests, req_bytes, rate)
    stats.makespan_ms = now
    stats.throughput_mbps = stats.bytes / MB / (now / 1e3) if now else 0.0
    stats.avg_flush_bytes = stats.bytes / max(stats.flushes, 1)
    if stats.fsyncs == 0:
        stats.fsyncs = stats.flushes
    return stats


# ---------------------------------------------------------------------------


def simulate(wl: Workload, budget: Budget, jitter_frac: float = 0.0,
             service=None, mode: str = "shared-log") -> PolicyStats:
    """Reference scheduler against the model.

    ``service`` optionally overrides the cost model: a callable
    ``(segments, n_files, backlog) -> (total_ms, sync_ms)``, used by the
    study to add prefetch/prealloc effects without touching the policy.
    ``mode`` is ``shared-log`` (one fsync per flush) or ``per-tenant-files``
    (one fsync per tenant touched).
    """
    requests = generate_requests(wl, jitter_frac)
    sched = WriteScheduler(wl, budget)
    stats = PolicyStats("scheduled", budget, mode=mode)
    trs, trs_by = _new_tenants(wl)
    done_at: dict[tuple[str, int], float] = {}
    req_bytes = {(r.tenant, r.index): r.size for r in requests}
    rate = sustainable_rate(budget)
    per, cursor = _arrival_cursors(requests)
    now = 0.0
    flush_ms: list[float] = []
    while any(cursor[n] < len(per[n]) for n in per) or sched.has_pending():
        for name, rs in per.items():
            while cursor[name] < len(rs) and rs[cursor[name]].arrival_ms <= now:
                if not sched.submit(rs[cursor[name]], rs[cursor[name]].arrival_ms):
                    break
                cursor[name] += 1
        flush = sched.next_flush(now)
        if flush is None:
            nxt = _next_arrival(per, cursor)
            if nxt is not None and not sched.has_pending():
                now = max(now, nxt)
                continue
            oldest = sched.oldest_pending_ms(now) or 0.0
            target = max(0.0, budget.max_linger_ms - oldest)
            if nxt is not None:
                target = min(target, max(0.0, nxt - now))
            now += target + 1e-9
            continue
        backlog = sched.backlog_bytes()
        nfiles = len({s.tenant for s in flush.slices}) if mode == "per-tenant-files" else 1
        if service is not None:
            cost, sync = service(flush.segments(), nfiles, backlog)
        else:
            c = flush_service_ms(flush.segments(), nfiles, backlog)
            cost, sync = c.total_ms, c.sync_ms
        finish = now + cost
        stats.flushes += 1
        stats.fsyncs += nfiles
        stats.bytes += flush.bytes
        flush_ms.append(cost)
        for seg, b in flush.segments():
            trs_by[seg].flushed_bytes += b
            _progress(trs_by, seg, finish)
        for sl in flush.slices:
            if sl.completes_request:
                done_at[(sl.tenant, sl.request.index)] = finish
        now = finish

    if flush_ms:
        stats.flush_ms_p50 = pct(sorted(flush_ms), 0.50)
        stats.flush_ms_p99 = pct(sorted(flush_ms), 0.99)
        stats.flush_ms_max = max(flush_ms)
    stats.rejected = sum(s.rejected for s in sched.tenants.values())
    return _finish(stats, trs, done_at, requests, req_bytes, rate, now)


def simulate_fifo_per_request(wl: Workload,
                              jitter_frac: float = 0.0) -> PolicyStats:
    """Baseline: equal turns by request count, arrival order, one fsync each."""
    requests = generate_requests(wl, jitter_frac)
    stats = PolicyStats("fifo-per-request", mode="shared-log")
    trs, trs_by = _new_tenants(wl)
    done_at: dict[tuple[str, int], float] = {}
    req_bytes = {(r.tenant, r.index): r.size for r in requests}
    rate = sustainable_mbps(1 * MB, n_files=1, load_gain=0.0)
    per, cursor = _arrival_cursors(requests)
    pending: list[Request] = []
    backlog = 0
    now = 0.0
    flush_ms: list[float] = []
    while any(cursor[n] < len(per[n]) for n in per) or pending:
        for name, rs in per.items():
            while cursor[name] < len(rs) and rs[cursor[name]].arrival_ms <= now:
                pending.append(rs[cursor[name]])
                backlog += rs[cursor[name]].size
                cursor[name] += 1
        if not pending:
            nxt = _next_arrival(per, cursor)
            if nxt is not None:
                now = max(now, nxt)
            continue
        req = pending.pop(0)
        backlog -= req.size
        c = flush_service_ms([("x", req.size)], n_files=1, backlog=backlog)
        now += c.total_ms
        flush_ms.append(c.total_ms)
        stats.flushes += 1
        stats.fsyncs += 1
        stats.bytes += req.size
        trs_by[req.tenant].flushed_bytes += req.size
        _progress(trs_by, req.tenant, now)
        done_at[(req.tenant, req.index)] = now
    if flush_ms:
        stats.flush_ms_p50 = pct(sorted(flush_ms), 0.50)
        stats.flush_ms_p99 = pct(sorted(flush_ms), 0.99)
        stats.flush_ms_max = max(flush_ms)
    return _finish(stats, trs, done_at, requests, req_bytes, rate, now)
