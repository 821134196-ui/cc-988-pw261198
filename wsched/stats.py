"""Result types shared by the simulator and the real-file harness."""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import MB


@dataclass
class TenantResult:
    name: str
    kind: str
    weight: float
    offered_bytes: int
    flushed_bytes: int = 0
    requests: int = 0
    wait_p50: float = 0.0
    wait_p99: float = 0.0
    wait_max: float = 0.0
    excess_p99: float = 0.0
    # longest interval with no bytes of this tenant made durable, ignoring
    # the tail after its last request completed (that is not starvation)
    progress_gap_max: float = 0.0
    last_progress_ms: float = 0.0


@dataclass
class PolicyStats:
    policy: str
    budget: object | None = None
    flushes: int = 0
    fsyncs: int = 0
    bytes: int = 0
    makespan_ms: float = 0.0
    throughput_mbps: float = 0.0
    rejected: int = 0
    tenants: list[TenantResult] = field(default_factory=list)
    avg_flush_bytes: float = 0.0
    flush_ms_p50: float = 0.0
    flush_ms_max: float = 0.0
    flush_ms_p99: float = 0.0
    sync_ms_p50: float = 0.0
    write_ms_p50: float = 0.0
    mode: str = ""

    @property
    def records(self) -> list[TenantResult]:
        return [t for t in self.tenants if t.kind == "records"]

    @property
    def streams(self) -> list[TenantResult]:
        return [t for t in self.tenants if t.kind == "stream"]

    def class_wait(self, kind: str, q: str) -> float:
        vals = [getattr(t, f"wait_{q}") for t in self.tenants if t.kind == kind]
        return max(vals, default=0.0)

    def class_p99(self, kind: str) -> float:
        return self.class_wait(kind, "p99")

    def worst_progress_gap(self, kind: str | None = None) -> float:
        vals = [t.progress_gap_max for t in self.tenants
                if kind is None or t.kind == kind]
        return max(vals, default=0.0)


def pct(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    k = min(len(sorted_vals) - 1, int(round(q * (len(sorted_vals) - 1))))
    return sorted_vals[k]


def summarize_waits(stats: PolicyStats, done_at: dict[tuple[str, int], float],
                    requests, req_bytes: dict[tuple[str, int], int],
                    rate_mbps: float) -> None:
    """Fill per-tenant latency fields from completion times.

    A request's own service time is computed from its full size at the
    sustainable rate; for streams that is the whole multi-megabyte write, not
    one slice, because a stream completes only when its last slice is durable.
    """
    by_name = {t.name: t for t in stats.tenants}
    waits: dict[str, list[float]] = {}
    excess: dict[str, list[float]] = {}
    last_done: dict[str, float] = {}
    for req in requests:
        fin = done_at.get((req.tenant, req.index))
        if fin is None:
            continue
        waits.setdefault(req.tenant, []).append(max(0.0, fin - req.arrival_ms))
        size = req_bytes.get((req.tenant, req.index), req.size)
        own = size / MB / rate_mbps * 1e3
        excess.setdefault(req.tenant, []).append(max(0.0, fin - req.arrival_ms - own))
        last_done[req.tenant] = max(last_done.get(req.tenant, 0.0), fin)
    for name, t in by_name.items():
        ws = sorted(waits.get(name, []))
        ex = sorted(excess.get(name, []))
        t.requests = len(ws)
        if ws:
            t.wait_p50 = pct(ws, 0.50)
            t.wait_p99 = pct(ws, 0.99)
            t.wait_max = ws[-1]
        if ex:
            t.excess_p99 = pct(ex, 0.99)
        t.progress_gap_max = max(t.progress_gap_max,
                                 max(0.0, last_done.get(name, 0.0)
                                     - t.last_progress_ms))
