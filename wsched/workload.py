"""Tenant / workload specification shared by the simulator and the real harness."""

from __future__ import annotations

from dataclasses import dataclass, field
import random

KB = 1 << 10
MB = 1 << 20


@dataclass(frozen=True)
class TenantSpec:
    """One tenant's offered load.

    Two shapes, matching the problem statement:

    ``records``  tenants emit many small independent records at a fixed
                 inter-arrival time.  Each record is its own request and its
                 latency is what users feel.
    ``stream``   tenants emit a few huge sequential writes.  Each request is
                 one contiguous run; the scheduler may split it into slices so
                 a single multi-megabyte write cannot monopolise the device.
                 A stream request completes when its last slice is durable.
    """

    name: str
    kind: str                      # "records" | "stream"
    count: int                     # records, or number of streams
    record_bytes: int = 4 * KB     # per record (records tenants)
    interval_ms: float = 10.0      # record inter-arrival (records tenants)
    stream_bytes: int = 8 * MB     # bytes per stream (stream tenants)
    start_ms: float = 0.0          # first request offset
    weight: float = 1.0            # DRR weight

    def __post_init__(self) -> None:
        if self.kind not in ("records", "stream"):
            raise ValueError(f"unknown tenant kind {self.kind!r}")
        if self.count <= 0:
            raise ValueError("count must be positive")

    @property
    def offered_bytes(self) -> int:
        if self.kind == "records":
            return self.count * self.record_bytes
        return self.count * self.stream_bytes


@dataclass(frozen=True)
class Workload:
    """A workload is just a set of tenants plus a seed for jitter."""

    name: str
    tenants: tuple[TenantSpec, ...]
    seed: int = 0

    def __post_init__(self) -> None:
        names = [t.name for t in self.tenants]
        if len(names) != len(set(names)):
            raise ValueError("tenant names must be unique")

    @property
    def offered_bytes(self) -> int:
        return sum(t.offered_bytes for t in self.tenants)


@dataclass(frozen=True)
class Request:
    tenant: str
    index: int          # record index or stream index
    size: int
    arrival_ms: float


def generate_requests(wl: Workload, jitter_frac: float = 0.0) -> list[Request]:
    """Open-loop arrival schedule.

    Fixed inter-arrival times model clients that keep offering load even when
    the disk is slow -- that is exactly how a queue builds up.  Closed-loop
    clients would simply slow down and hide the problem.
    """
    rng = random.Random(wl.seed)
    out: list[Request] = []
    for t in wl.tenants:
        for i in range(t.count):
            if t.kind == "records":
                at = t.start_ms + i * t.interval_ms
                size = t.record_bytes
            else:
                # streams are issued back-to-back; a stream tenant spreads its
                # count with the same interval field to model a producer.
                at = t.start_ms + i * t.interval_ms
                size = t.stream_bytes
            if jitter_frac:
                at += rng.uniform(-jitter_frac, jitter_frac) * (
                    t.interval_ms if t.kind == "records" else 100.0)
                at = max(0.0, at)
            out.append(Request(t.name, i, size, at))
    out.sort(key=lambda r: (r.arrival_ms, r.tenant, r.index))
    return out


# ---------------------------------------------------------------------------
# The reference workload set used for every study and validation run.
# ---------------------------------------------------------------------------

def reference_workloads() -> dict[str, Workload]:
    """Same tenants, different mixes, one shared definition.

    The headline case is *mixed*: three chatter tenants emitting 4 KiB
    records every 20 ms (150 records/s) alongside two tenants writing 8 MiB
    sequential streams every 60 ms.  The streams are offered continuously for
    the whole run (60 each), so the device never drains the bulk backlog and
    is genuinely over-subscribed at every byte budget in the sweep: offered
    ~136 MB/s of bulk against a device whose *durable* rate depends on group
    size (a 16 KiB group sustains ~3 MB/s, a 2 MiB group ~160 MB/s).  That is
    the regime where "divide by request count" starves short writes -- a
    4 KiB record and an 8 MiB stream each get one turn.

    Every policy and every budget sweep runs on this same tenant set, so the
    numbers are directly comparable.
    """
    short_tenants = (
        TenantSpec("chat-a", "records", count=300, interval_ms=20.0),
        TenantSpec("chat-b", "records", count=300, interval_ms=20.0),
        TenantSpec("chat-c", "records", count=300, interval_ms=20.0),
    )
    big_tenants = (
        TenantSpec("bulk-x", "stream", count=60, stream_bytes=8 * MB,
                   interval_ms=60.0, start_ms=30.0),
        TenantSpec("bulk-y", "stream", count=60, stream_bytes=8 * MB,
                   interval_ms=60.0, start_ms=45.0),
    )
    return {
        "mixed": Workload("mixed", short_tenants + big_tenants),
        "records-only": Workload("records-only", short_tenants),
        "streams-only": Workload("streams-only", big_tenants),
        # A harsher mix: eight chat tenants plus one bulk tenant.  Shows what
        # happens when the short-write population dominates the tenant count.
        "chatty": Workload(
            "chatty",
            tuple(TenantSpec(f"chat-{i}", "records", count=300,
                             interval_ms=10.0) for i in range(8))
            + (TenantSpec("bulk-z", "stream", count=8, stream_bytes=16 * MB,
                          interval_ms=80.0),),
        ),
        # Records-only, over-subscribed *relative to fsync*, not bandwidth:
        # 8 tenants emitting 4 KiB every 10 ms = 800 records/s.  With a ~4 ms
        # fsync floor, one fsync per record caps the device at ~250 fsyncs/s,
        # so the queue never drains (p99 seconds).  Batching fixes it: ~8
        # records per group covers the offered rate, and here the *linger*
        # budget maps directly onto short-write latency because there is no
        # bulk byte stream to fill the byte budget.
        "fsync-bound": Workload(
            "fsync-bound",
            tuple(TenantSpec(f"rec-{i}", "records", count=400,
                             interval_ms=10.0) for i in range(8)),
        ),
    }
