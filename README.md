# wsched — a multi-tenant write scheduler for local files

Tenants offer two very different write shapes:

* **records** — many small independent writes (4 KiB chat/log records, one
  every few ms). Their *latency* is what users feel.
* **streams** — a few huge sequential writes (8–32 MiB each). Their
  *throughput* is what matters; a single request completing in seconds is
  expected.

If the device is divided equally **by request count**, a 4 KiB record and an
8 MiB stream each get one turn, so records queue behind megabytes and wait
seconds. This repo implements a scheduler that keeps short-write wait bounded
(a tunable **byte** budget and a tunable **wait/linger** budget) while still
guaranteeing the large sequential writers make steady progress (**no
starvation**), and validates both properties on the *same* workload set against
both a cost-model simulator and the real disk.

Everything is dependency-free (Python standard library only, Python 3.10+).
No third-party packages, no build step.

---

## TL;DR findings

Run `python3 -m wsched.study --real` to regenerate. With the reference mix
(3 chat tenants + 2 bulk tenants, continuously oversubscribed):

| policy | short p99 | durable MB/s | bulk progress gap |
|---|---:|---:|---:|
| one fsync per request (divide by request count) | **~2.3 s** | — | ~116 ms |
| batched, one fsync per tenant file | ~54 ms | ~38 | ~84 ms |
| **batched, shared log, 512 KiB / 8 ms** | **~13 ms** | **~77** | **~52 ms** |

* **Short-write wait is controllable.** Under fsync-bound load, short p99
  tracks `max_linger_ms` almost linearly (2 ms linger → ~6 ms p99, 32 ms →
  ~36 ms). Under the mixed load, the byte budget sets it. You pick the SLO.
* **Bulk is not starved.** Every tenant with pending work gets a share of
  *every* flush, so a bulk tenant's worst **progress gap** (longest interval
  with no durable bytes while it has work outstanding) stays around one flush
  service time (~50 ms), no matter how many record tenants exist. Bulk
  *completion* latency is seconds and that is correct — see the note on
  metrics below.
* **Prefetch buys nothing here**, and that is the honest result: a buffered
  `write()` into the page cache is free, so there is no write time to overlap
  with the fsync. The measured depth-0 vs depth-4 throughput is identical.
* **Flushing (fsync) is the entire cost.** A `fdatasync` carries a ~4 ms floor
  *per file*; batching records into one shared log amortises that floor, which
  is why the shared log beats per-tenant files by ~2x on throughput and p99.

The full study with tables, CSV and SVG charts is in [`docs/study.md`](docs/study.md);
the calibration that produces the cost model is in
[`docs/calibration.md`](docs/calibration.md).

---

## How it works

### The two budgets (`wsched/scheduler.py`)

```python
@dataclass
class Budget:
    max_bytes_per_flush: int = 512 << 10   # work one flush may take (bytes)
    max_linger_ms: float = 8.0             # longest an admitted byte may wait
    quantum_bytes: int = 64 << 10          # per-tenant floor share of a flush
    tenant_backlog_bytes: int = 64 << 20   # per-tenant admission cap
    slice_bytes: int = 256 << 10           # stream requests are cut this small
```

* `max_bytes_per_flush` — **how much work one flush takes.** Bigger groups →
  fewer fsyncs and higher durable throughput, but each flush lasts longer, so a
  record can sit behind more bulk bytes. This is the throughput-vs-latency knob
  that binds in the bandwidth-bound mix.
* `max_linger_ms` — **a flush starts when the byte budget is full OR the oldest
  admitted byte has waited this long.** Without it, a nearly-empty flush would
  wait forever for bulk tenants to fill the byte budget. This is the knob that
  maps directly onto short-write latency when the device is fsync-bound.

`next_flush()` fires on `byte_ready OR oldest >= linger`. `_build_batch()` then
takes a **weighted, work-conserving** share of the byte budget: each pass splits
the remaining budget among tenants with work proportional to weight, so unused
share is redistributed within the same flush. Streams are **sliced** at admission
(`slice_bytes`) so one huge sequential write can never monopolise a flush.

### Why a shared append-only log

A `flush` = append bytes to one file + `fdatasync` once, regardless of tenant
count. Measured on this machine, syncing N files costs one fsync **floor per
file** (8 files ≈ 40–60 ms for only 32 KiB dirty), while the shared log stays at
one floor. That is what makes group commit cheap; `mode="per-tenant-files"`
exists to show the alternative losing.

### Anti-starvation

Every tenant with pending work is offered a share of *every* flush. A bulk
tenant therefore makes progress at least once per flush, so its worst-case
progress gap is bounded by the flush service time — not by the number of record
tenants — which is the opposite of first-come-first-served or "short-first".
The study's `chatty` case (8 record tenants to 1 bulk tenant) is the hard case
and still shows a bounded bulk gap.

### Backpressure at the door, per tenant

Each tenant has a bounded FIFO of admitted-but-not-durable bytes
(`tenant_backlog_bytes`). When it is full, `submit()` returns `False` and that
tenant's client retries — it never blocks *other* tenants. An empty tenant is
always allowed one request, so an oversized request cannot deadlock admission.
Clients are modelled **open-loop** (fixed inter-arrival times): they keep
offering load when the disk is slow, which is how a queue actually builds. A
closed-loop client would just slow down and hide the problem.

---

## Metrics (why "wait" alone is the wrong question)

* **wait** — `finish - arrival` for a request. For a stream, that is until its
  *last* slice is durable, i.e. the completion latency of one multi-MB write.
* **excess wait** — wait minus the request's own service time; the part caused
  by *other* tenants, which is what the budgets control.
* **progress gap** — per tenant, the longest interval during its outstanding
  work with no bytes made durable. **This is the anti-starvation metric.** Bulk
  *completion* latency is expected to be seconds; a bulk tenant is starved only
  when its progress gap grows without bound. The study reports the gap, not the
  completion time, for exactly this reason. (The tail after a tenant's last
  completion is excluded — going quiet when you have no work is not starvation.)

---

## Prefetch and flushing: how they affect the wait

These are measured, not assumed (`scripts/calibrate.py`, and the real-file
harness for the end-to-end version):

* **The write path is free; fsync is the cost.** A buffered `write()` returns
  in microseconds at every size (1.5–3 GB/s into the page cache). A
  single `fdatasync` costs a ~4–5 ms floor plus `dirty / 800 MB/s`. So a flush's
  time is essentially its fsync, and batching is about amortising the fsync
  floor — *not* about write bandwidth. `O_DIRECT` is silently ignored on this
  WSL2 9p share (it "measured" >3 GB/s), so it cannot be used to see the device.
* **Prefetch (writing batch i+1 while batch i syncs) is a no-op here.** It can
  only help if the append is on the critical path; the page cache already takes
  it off. Repeated settled runs at depth 0/1/2/4 gave 60–95 MB/s at every depth
  with the same ~4.5–6 ms sync median. Two things that *would* make prefetch pay
  off: an unbuffered/network write path, or a queue in front of the medium. On a
  local buffered file neither exists. The real harness can still run pipelined,
  and the study reports the measured null result on real files rather than
  asserting a gain.
* **Flush policy is the real lever.** The flush service time (one fsync) is what
  a record waits behind; the two budgets decide how many syncs and how many
  bytes are ahead of it. Prefetch moves neither on a page-cached local disk, so
  the budget knobs — not the I/O pipeline — bound short-write latency.

---

## Layout

```
wsched/
  workload.py    TenantSpec / Workload / open-loop arrival schedule; the
                 reference workload set used by every study and validation run
  scheduler.py   Budget + WriteScheduler — the policy only (no files/threads)
  model.py       disk cost model calibrated by scripts/calibrate.py
  simulate.py    deterministic simulator over the same policy; fifo baseline
  storage.py     real-file engine: shared-log vs per-tenant-files
  harness.py     real-file runner: same policy, real wall clock, real fsync
  stats.py       shared result types + wait/excess/progress-gap accounting
  study.py       sweeps, real validation, tables, CSV, SVG charts, prose
scripts/
  calibrate.py   measures every constant in model.py; writes docs/calibration.md
tests/
  test_scheduler.py  policy, admission, triggers, cost model, simulator,
                     storage, and one real-file smoke test
```

## Running

```bash
# unit + smoke tests (real-file test is tiny; ~seconds)
python3 -m unittest discover -s tests -v

# regenerate the disk calibration (documented constants)
python3 scripts/calibrate.py --out docs/calibration.md

# regenerate the study: tables, CSV, charts, findings (add --real for the disk)
python3 -m wsched.study --out docs --real
```

Outputs land in `docs/` (`study.md`, `study.csv`, `figs/*.svg`,
`calibration.md`). The simulator and the real harness share the *exact same*
policy code; the only difference is storage service time, so a simulated and a
real run replay identical scheduling decisions.

## Honest caveats

* The model is optimistic on tail latency. This filesystem's `fdatasync`
  latency swings with background writeback (2–15 ms medians at the same dirty
  size were observed); the model uses a fixed floor plus a bandwidth term. The
  *shape* of the results — shared log beats per-tenant files, bigger groups
  raise short-write wait, bulk gaps stay bounded — is what the study relies on
  and is preserved on real files.
* The storage engine deliberately does the minimum (append bytes, make them
  durable, report durability). No record framing, indexes or checksums: they
  would not change the wait statistics and keeping them out means the measured
  time is the disk's, not the code's.
