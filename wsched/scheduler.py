"""Multi-tenant write scheduler.

Admission and execution are decoupled:

  * every tenant has a bounded FIFO of *admitted* bytes.  When it is full the
    tenant's client is pushed back (the request waits at the door) instead of
    letting one tenant's queue grow without bound.
  * a flush worker repeatedly picks a **byte-weighted fair share** of every
    tenant with pending work, takes at most ``max_bytes_per_flush`` bytes in
    total, appends them to the shared log and fsyncs once.
  * small records from many tenants therefore share one fsync, while a bulk
    tenant still gets its share of every flush.

The two budgets:

  ``max_bytes_per_flush``
      How much work one flush takes.  Bigger groups -> fewer fsyncs and more
      throughput, but each flush takes longer, so a short write can sit behind
      more bytes.  This is the knob that trades throughput for short-write
      latency.

  ``max_linger_ms``
      A flush starts when the byte budget is full **or** when the oldest
      admitted byte has waited this long.  Without it, an almost-empty flush
      would wait for bulk tenants to fill the byte budget.

Starvation: every tenant with pending work is offered a share of *every*
flush, so a bulk tenant makes progress at least once per flush no matter how
many short writes exist.  Its worst-case progress gap is therefore bounded by
the flush service time, not by the record population -- the opposite of
first-come-first-served or record-first policies.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from .model import flush_service_ms
from .workload import Request, TenantSpec, Workload


@dataclass
class Budget:
    """The knobs under test.  Every field has a default and can be swept."""

    # total bytes one flush may take across all tenants.
    max_bytes_per_flush: int = 512 << 10
    # longest time an admitted byte may wait before a flush starts.
    max_linger_ms: float = 8.0
    # floor for one tenant's share of a flush; keeps a single record from
    # being amplified into a whole batch when there are many tenants.
    quantum_bytes: int = 64 << 10
    # per-tenant admitted-but-not-durable backlog cap (backpressure).
    tenant_backlog_bytes: int = 64 << 20
    # stream requests are cut into slices of at most this size, so one huge
    # sequential write cannot monopolise a flush.
    slice_bytes: int = 256 << 10

    def validate(self) -> None:
        if self.max_bytes_per_flush <= 0:
            raise ValueError("max_bytes_per_flush must be positive")
        if self.max_linger_ms < 0:
            raise ValueError("max_linger_ms must be >= 0")
        if self.quantum_bytes <= 0:
            raise ValueError("quantum_bytes must be positive")
        if self.tenant_backlog_bytes < self.slice_bytes:
            raise ValueError("tenant_backlog_bytes must be >= slice_bytes")
        if self.slice_bytes <= 0:
            raise ValueError("slice_bytes must be positive")


# ---------------------------------------------------------------------------


@dataclass
class _Piece:
    """One schedulable unit: a record, or a slice of a stream request."""

    request: Request
    offset: int              # byte offset within the request
    size: int                # remaining bytes of this piece
    admitted_ms: float
    last_piece: bool         # this piece finishes the request


@dataclass
class _TenantState:
    spec: TenantSpec
    pending: deque = field(default_factory=deque)   # _Piece, head is oldest
    admitted_bytes: int = 0
    rejected: int = 0
    accepted: int = 0


@dataclass
class Slice:
    """Bytes handed to the storage layer in one flush."""

    tenant: str
    request: Request
    offset: int
    size: int
    admitted_ms: float
    completes_request: bool

    def resized(self, size: int) -> "Slice":
        return Slice(self.tenant, self.request, self.offset, size,
                     self.admitted_ms, self.completes_request and size == self.size)


@dataclass
class Flush:
    slices: list[Slice]
    started_ms: float
    trigger: str        # "budget" | "linger"
    bytes: int

    def segments(self) -> list[tuple[str, int]]:
        """Per-tenant contiguous byte counts (for the cost model / the disk)."""
        out: dict[str, int] = {}
        for s in self.slices:
            out[s.tenant] = out.get(s.tenant, 0) + s.size
        return list(out.items())


class WriteScheduler:
    """Policy only.  It knows nothing about files or threads.

    ``now`` is supplied by the caller (virtual time in the simulator, real
    wall-clock in the harness), so the identical decisions can be replayed
    against either a model or the real disk::

        sched.submit(req, now)                  # may be refused (backpressure)
        flush = sched.next_flush(now)           # None -> caller waits
        sched.mark_flushed(flush)               # after storage accepted bytes
    """

    def __init__(self, workload: Workload, budget: Budget) -> None:
        budget.validate()
        self.workload = workload
        self.budget = budget
        self.tenants: dict[str, _TenantState] = {
            t.name: _TenantState(t) for t in workload.tenants
        }
        self._rotation = 0        # index used to rotate flush order
        self.flushes = 0
        self.bytes_flushed = 0

    # -- admission ---------------------------------------------------------

    def submit(self, req: Request, now: float) -> bool:
        """Admit one request; False means the tenant is backed up (retry)."""
        st = self.tenants[req.tenant]
        if st.admitted_bytes > 0 and (
                st.admitted_bytes + req.size > self.budget.tenant_backlog_bytes):
            st.rejected += 1
            return False
        if st.spec.kind == "records":
            st.pending.append(_Piece(req, 0, req.size, now, True))
        else:
            off = 0
            while off < req.size:
                n = min(self.budget.slice_bytes, req.size - off)
                st.pending.append(_Piece(req, off, n, now, off + n == req.size))
                off += n
        st.admitted_bytes += req.size
        st.accepted += 1
        return True

    # -- introspection -----------------------------------------------------

    def backlog_bytes(self) -> int:
        return sum(st.admitted_bytes for st in self.tenants.values())

    def oldest_pending_ms(self, now: float) -> float | None:
        best = None
        for st in self.tenants.values():
            if st.pending:
                age = now - st.pending[0].admitted_ms
                if best is None or age > best:
                    best = age
        return best

    def has_pending(self) -> bool:
        return self.backlog_bytes() > 0

    # -- scheduling --------------------------------------------------------

    def next_flush(self, now: float) -> Flush | None:
        """A flush to execute at ``now``, or None if the caller should wait."""
        if not self.has_pending():
            return None
        oldest = self.oldest_pending_ms(now) or 0.0
        byte_ready = self.backlog_bytes() >= self.budget.max_bytes_per_flush
        if not (byte_ready or oldest >= self.budget.max_linger_ms):
            return None
        trigger = "budget" if byte_ready else "linger"
        slices = self._build_batch()
        if not slices:
            return None
        return Flush(slices, now, trigger, sum(s.size for s in slices))

    def _ordered_pending(self) -> list[_TenantState]:
        """Tenants with work, in a per-flush rotating order."""
        names = [n for n, st in self.tenants.items() if st.pending]
        if len(names) > 1:
            self._rotation = (self._rotation + 1) % len(names)
        names = names[self._rotation:] + names[:self._rotation]
        return [self.tenants[n] for n in names]

    def _build_batch(self) -> list[Slice]:
        """Weighted, work-conserving share of the byte budget.

        Each pass splits the remaining budget among the tenants that still
        have work, proportional to their weights, so unused share is
        redistributed within the same flush.  A tenant takes as many head
        pieces as its share allows; a piece bigger than the share is split.
        """
        order = self._ordered_pending()
        slices: list[Slice] = []
        left = self.budget.max_bytes_per_flush
        for _ in range(3):                      # 3 passes converge redistribution
            if left <= 0:
                break
            eligible = [st for st in order if st.pending]
            if not eligible:
                break
            weights = [max(0.0, st.spec.weight) for st in eligible]
            wsum = sum(weights) or float(len(eligible))
            progressed = False
            for st, w in zip(eligible, weights):
                if left <= 0:
                    break
                share = max(self.budget.quantum_bytes,
                            int(left * (w / wsum))) if wsum else left
                share = min(share, left)
                taken = self._take(st, share, slices)
                left -= taken
                if taken:
                    progressed = True
            if not progressed:
                break
        if slices:
            self.flushes += 1
            self.bytes_flushed += sum(s.size for s in slices)
        return slices

    def _take(self, st: _TenantState, share: int,
              out: list[Slice]) -> int:
        taken = 0
        while st.pending and taken < share:
            p: _Piece = st.pending[0]
            n = min(p.size, share - taken)
            if n <= 0:
                break
            completes = p.last_piece and n == p.size
            out.append(Slice(st.spec.name, p.request, p.offset, n,
                             p.admitted_ms, completes))
            st.admitted_bytes -= n
            taken += n
            if n == p.size:
                st.pending.popleft()
            else:
                p.offset += n
                p.size -= n
        return taken


def estimate_flush_cost(flush: Flush, backlog: float, n_files: int = 1,
                        load_gain: float | None = None):
    return flush_service_ms(flush.segments(), n_files, backlog, load_gain)
