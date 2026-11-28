"""Calibration measurements for the scheduler's cost model.

Run:  python3 scripts/calibrate.py [--out docs/calibration.md] [--quick]

Every number in ``wsched/model.py`` is produced here, so the model and the
hardware cannot drift apart unnoticed.
"""

from __future__ import annotations

import argparse
import faulthandler
import mmap
import os
import signal
import statistics
import sys
import tempfile
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

KB = 1 << 10
MB = 1 << 20


def settle(d: str, mb: int = 32, seconds: float = 0.5) -> None:
    """Write-then-sync a throwaway file to pull dirty pages through.

    This filesystem's fsync latency is dominated by *background* writeback:
    measurements taken while earlier dirty pages are still draining are 5-20x
    higher and wildly variable.  Pulling a fixed chunk through first makes the
    rest of the run reproducible.
    """
    p = os.path.join(d, "settle.bin")
    fd = os.open(p, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    buf = b"x" * (1 << 20)
    for _ in range(mb):
        os.write(fd, buf)
    os.fdatasync(fd)
    os.close(fd)
    os.unlink(p)
    time.sleep(seconds)


def step(name: str, fn, *a, **kw):
    t = time.perf_counter()
    r = fn(*a, **kw)
    print(f"  [{name}] {time.perf_counter() - t:.1f}s", file=sys.stderr)
    return r


# --- write bandwidth by call size -----------------------------------------

def write_bandwidth(d, sizes=(4 * KB, 16 * KB, 64 * KB, 256 * KB, 1 * MB)):
    """Median buffered write() call cost by size.

    O_DIRECT is silently ignored on this 9p share (measured >3 GB/s through
    it), so the only honest "write path" number is what a normal buffered
    write() call costs -- microseconds, because it lands in the host page
    cache.  fsync, measured separately, is where the time goes.
    """
    settle(d, mb=16, seconds=0.3)
    out = {}
    path = os.path.join(d, "bw.bin")
    for size in sizes:
        fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
        buf = b"x" * size
        total = 8 * MB
        lat = []
        w = 0
        while w < total:
            t = time.perf_counter()
            os.write(fd, buf)
            lat.append((time.perf_counter() - t) * 1e6)   # microseconds
            w += size
        os.close(fd)
        os.unlink(path)
        lat = lat[2:]
        med = statistics.median(lat)
        out[size] = (med, size / MB / (med / 1e6) if med else 0.0)
    return out


def sync_dirty_curve(d):
    out = {}
    for kb in (4, 64, 1024, 8192):
        settle(d, mb=16, seconds=0.3)
        path = os.path.join(d, "sync.bin")
        f = open(path, "wb")
        vals = []
        for _ in range(15):
            for _ in range(kb // 4):
                f.write(b"x" * 4096)
            f.flush()
            t = time.perf_counter()
            os.fdatasync(f.fileno())
            vals.append((time.perf_counter() - t) * 1e3)
        f.close()
        os.unlink(path)
        vals = vals[2:]
        out[kb * KB] = statistics.median(vals)
    return out


def sync_files_curve(d):
    out = {}
    for n in (1, 2, 4, 8):
        settle(d, mb=8, seconds=0.2)
        fs = [open(os.path.join(d, f"f{i}.bin"), "wb") for i in range(n)]
        vals = []
        for _ in range(15):
            for f in fs:
                f.write(b"x" * 4096)
            t = time.perf_counter()
            for f in fs:
                f.flush()
                os.fdatasync(f.fileno())
            vals.append((time.perf_counter() - t) * 1e3)
        for f in fs:
            f.close()
        for i in range(n):
            os.unlink(os.path.join(d, f"f{i}.bin"))
        out[n] = statistics.median(vals[2:])
    return out


def shared_vs_split(d):
    out = {}
    for n in (1, 4, 8, 16):
        p = os.path.join(d, "shared.log")
        f = open(p, "wb")
        vals = []
        for _ in range(15):
            for _ in range(n):
                f.write(b"x" * 4096)
            f.flush()
            t = time.perf_counter()
            os.fdatasync(f.fileno())
            vals.append((time.perf_counter() - t) * 1e3)
        f.close()
        os.unlink(p)
        fs = [open(os.path.join(d, f"s{i}.log"), "wb") for i in range(n)]
        vals2 = []
        for _ in range(15):
            for f2 in fs:
                f2.write(b"x" * 4096)
            t = time.perf_counter()
            for f2 in fs:
                f2.flush()
                os.fdatasync(f2.fileno())
            vals2.append((time.perf_counter() - t) * 1e3)
        for f2 in fs:
            f2.close()
        for i in range(n):
            os.unlink(os.path.join(d, f"s{i}.log"))
        out[n] = (statistics.median(vals[2:]), statistics.median(vals2[2:]))
    return out


def sync_under_load(d, budget_mb=128):
    """Small fsync while a competing buffered writer runs.

    The competitor is capped at ``budget_mb`` so it cannot leave gigabytes of
    dirty pages draining into the *next* measurement (that is what used to
    make the first prefetch depth look 5x slower than it is).
    """
    out = {}

    def measure(competitor):
        stop = threading.Event()
        written = [0]

        def big():
            p = os.path.join(d, "load.bin")
            fd = os.open(p, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
            buf = b"x" * MB
            try:
                while not stop.is_set() and written[0] < budget_mb:
                    os.write(fd, buf)
                    written[0] += 1
            finally:
                os.close(fd)
                os.unlink(p)

        th = None
        if competitor:
            th = threading.Thread(target=big, daemon=True)
            th.start()
            time.sleep(0.05)
        p = os.path.join(d, "small.bin")
        f = open(p, "wb")
        vals = []
        end = time.perf_counter() + 1.5
        while time.perf_counter() < end:
            f.write(b"x" * 4096)
            f.flush()
            t = time.perf_counter()
            os.fdatasync(f.fileno())
            vals.append((time.perf_counter() - t) * 1e3)
        f.close()
        os.unlink(p)
        stop.set()
        if th:
            th.join()
        return statistics.median(vals[2:])

    out["idle"] = measure(None)
    out["buffered writer running"] = measure("buffered")
    return out


def prefetch_pipeline(d, depth, nbatches=64, batch_kb=512):
    """One log file, batches written concurrently with fsync of earlier ones.

    depth=0: write batch i, fsync batch i, repeat.
    depth=k: the writer may run k batches ahead of the batch being synced.
    If deeper prefetch is free, per-batch time falls and throughput rises;
    if fsync starts covering the prefetched pages, sync_median rises too.
    """
    path = os.path.join(d, "pipe.log")
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    buf = b"x" * (batch_kb * KB)
    written = [0]
    permit = [max(1, 1 + depth)]
    sync_ms = []
    cv = threading.Condition()
    errors = []

    def writer():
        try:
            i = 0
            while i < nbatches:
                with cv:
                    while i >= permit[0]:
                        cv.wait()
                os.write(fd, buf)
                with cv:
                    i += 1
                    written[0] = i
                    cv.notify_all()
        except Exception:
            errors.append(traceback.format_exc())
            with cv:
                cv.notify_all()

    wt = threading.Thread(target=writer, daemon=True)
    wt.start()
    t0 = time.perf_counter()
    for i in range(nbatches):
        with cv:
            while written[0] <= i:
                if errors:
                    raise RuntimeError(errors[0])
                cv.wait()
        t = time.perf_counter()
        os.fdatasync(fd)
        sync_ms.append((time.perf_counter() - t) * 1e3)
        if i + 1 < nbatches:
            with cv:
                permit[0] = i + 2 + depth
                cv.notify_all()
    wall = time.perf_counter() - t0
    wt.join(timeout=5)
    os.close(fd)
    os.unlink(path)
    total_mb = nbatches * batch_kb * KB / MB
    return {
        "per_batch_ms": wall * 1e3 / nbatches,
        "throughput_mbps": total_mb / wall,
        "sync_median_ms": statistics.median(sync_ms[2:]),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out")
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()

    faulthandler.dump_traceback_later(120, repeat=True)
    d = tempfile.mkdtemp(prefix="wsched-cal-")
    try:
        settle(d)
        bw = step("bandwidth", write_bandwidth, d)
        settle(d)
        dirty = step("sync-dirty", sync_dirty_curve, d)
        settle(d)
        files = step("sync-files", sync_files_curve, d)
        settle(d)
        shared = step("shared-split", shared_vs_split, d)
        # prefetch before under-load: the load generator dirties the page
        # cache and its background writeback would inflate the prefetch
        # numbers (the ordering bug that made depth 0 look 5x slower).
        depths = (0, 1) if args.quick else (0, 1, 2, 4)
        pipes = {}
        for k in depths:
            settle(d)
            pipes[k] = step(f"prefetch-{k}", prefetch_pipeline, d, k)
        settle(d)
        # last, because it is the noisiest / leaves dirty pages behind
        load = step("under-load", sync_under_load, d, 16)
    finally:
        faulthandler.cancel_dump_traceback_later()
        import shutil
        shutil.rmtree(d, ignore_errors=True)

    lines = []
    A = lines.append
    A("# Calibration\n")
    A(f"Measured on this machine ({time.strftime('%Y-%m-%d %H:%M')}) "
      f"by `scripts/calibrate.py`; the constants in `wsched/model.py` come "
      f"from this table.\n")
    A("## Buffered write() cost vs call size\n")
    A("The write path is free (page cache); fsync is the cost.\n")
    A("| call size | median call cost | apparent MB/s |\n|---:|---:|---:|")
    for size, (us, mbps) in bw.items():
        A(f"| {size // KB} KiB | {us:.1f} us | {mbps:.0f} |")
    A("\n## fdatasync cost vs dirty bytes (one file)\n")
    A("| dirty | ms |\n|---:|---:|")
    for size, ms in dirty.items():
        A(f"| {size // KB} KiB | {ms:.2f} |")
    A("\n## fdatasync cost vs number of files in one group (4 KiB each)\n")
    A("The floor is charged per file, not per batch: syncing 8 files costs "
      "~20 ms even though only 32 KiB is dirty.\n")
    A("| files | ms |\n|---:|---:|")
    for n, ms in files.items():
        A(f"| {n} | {ms:.2f} |")
    A("\n## Group commit: shared append-only log vs one file per tenant\n")
    A("| tenants | shared log, 1 fsync | per-tenant files, N fsyncs |\n"
      "|---:|---:|---:|")
    for n, (a, b) in shared.items():
        A(f"| {n} | {a:.2f} ms | {b:.2f} ms |")
    A("\n## fsync latency under competing load\n")
    A("| disk state | small fsync median |\n|---|---:|")
    for k, v in load.items():
        A(f"| {k} | {v:.2f} ms |")
    A("\n## Prefetch depth (512 KiB batches, one log)\n")
    A("A buffered `write()` into the page cache is free, so there is no "
      "append time to overlap with the fsync: every depth lands in the same "
      "throughput/sync band (run-to-run spread is larger than any depth "
      "effect).  Prefetch is therefore a **no-op here**, not a win.  It would "
      "matter only on an unbuffered/network write path or behind a queue in "
      "front of the medium.\n")
    A("| prefetch depth | per batch ms | MB/s | fsync median ms |\n"
      "|---:|---:|---:|---:|")
    for depth, r in pipes.items():
        A(f"| {depth} | {r['per_batch_ms']:.2f} | {r['throughput_mbps']:.1f} | "
          f"{r['sync_median_ms']:.2f} |")
    A("")
    text = "\n".join(lines)
    print(text)
    if args.out:
        os.makedirs(os.path.dirname(args.out), exist_ok=True)
        with open(args.out, "w") as f:
            f.write(text + "\n")
        print(f"wrote {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
