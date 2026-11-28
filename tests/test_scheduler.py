"""Tests for the policy, simulator and real-file harness.

Run:  python3 -m unittest discover -s tests -v

They are deliberately fast: the real-file case uses a tiny workload and only
asserts the two properties the project is about -- short writes stay bounded
and bulk tenants keep making progress.
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import unittest
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wsched.harness import RealRunner, real_variant          # noqa: E402
from wsched.model import MB, flush_service_ms, sync_service_ms  # noqa: E402
from wsched.scheduler import Budget, WriteScheduler          # noqa: E402
from wsched.simulate import simulate, simulate_fifo_per_request  # noqa: E402
from wsched.storage import StorageEngine                     # noqa: E402
from wsched.workload import (Request, TenantSpec, Workload,  # noqa: E402
                             generate_requests, reference_workloads)

KB = 1 << 10


def tiny_mixed() -> Workload:
    """A 2-record-tenant + 1-stream-tenant workload, a second of wall clock."""
    return Workload("tiny", (
        TenantSpec("r0", "records", count=30, interval_ms=20.0),
        TenantSpec("r1", "records", count=30, interval_ms=20.0),
        TenantSpec("s0", "stream", count=2, stream_bytes=256 * KB,
                   interval_ms=100.0, start_ms=10.0),
    ))


class BudgetTests(unittest.TestCase):
    def test_defaults_validate(self):
        Budget().validate()

    def test_rejects_bad_values(self):
        for bad in (Budget(max_bytes_per_flush=0),
                    Budget(max_linger_ms=-1.0),
                    Budget(quantum_bytes=0),
                    Budget(slice_bytes=0),
                    Budget(slice_bytes=8 * MB, tenant_backlog_bytes=KB)):
            with self.assertRaises(ValueError):
                bad.validate()


class AdmissionTests(unittest.TestCase):
    def test_stream_is_split_into_slices(self):
        wl = Workload("w", (TenantSpec("s", "stream", count=1,
                                       stream_bytes=1 * MB),))
        b = Budget(slice_bytes=256 * KB)
        sched = WriteScheduler(wl, b)
        self.assertTrue(sched.submit(Request("s", 0, 1 * MB, 0.0), 0.0))
        st = sched.tenants["s"]
        # 1 MiB request -> 4 slices, only the last completes the request
        self.assertEqual(len(st.pending), 4)
        self.assertEqual([p.size for p in st.pending], [256 * KB] * 4)
        self.assertEqual([p.last_piece for p in st.pending],
                         [False, False, False, True])

    def test_backpressure_is_per_tenant(self):
        """A backed-up bulk tenant must not block a record tenant."""
        wl = Workload("w", (
            TenantSpec("s", "stream", count=8, stream_bytes=8 * MB),
            TenantSpec("r", "records", count=10),
        ))
        b = Budget(tenant_backlog_bytes=1 * MB, slice_bytes=256 * KB)
        sched = WriteScheduler(wl, b)
        # fill the bulk tenant to its cap
        while sched.submit(Request("s", 0, 1 * MB, 0.0), 0.0):
            pass
        self.assertGreater(sched.tenants["s"].rejected, 0)
        # the record tenant's door is still open
        self.assertTrue(sched.submit(Request("r", 0, 4 * KB, 1.0), 1.0))

    def test_empty_tenant_always_admits_one_oversized_request(self):
        wl = Workload("w", (TenantSpec("s", "stream", count=1,
                                       stream_bytes=2 * MB),))
        b = Budget(tenant_backlog_bytes=1 * MB, slice_bytes=256 * KB)
        sched = WriteScheduler(wl, b)
        self.assertTrue(sched.submit(Request("s", 0, 2 * MB, 0.0), 0.0))


class TriggerTests(unittest.TestCase):
    def _one_record_tenant(self):
        wl = Workload("w", (TenantSpec("r", "records", count=1),))
        return WriteScheduler(wl, Budget(max_bytes_per_flush=64 * KB,
                                         max_linger_ms=5.0))

    def test_nothing_fires_before_linger(self):
        sched = self._one_record_tenant()
        sched.submit(Request("r", 0, 4 * KB, 0.0), 0.0)
        self.assertIsNone(sched.next_flush(4.9))

    def test_linger_fires(self):
        sched = self._one_record_tenant()
        sched.submit(Request("r", 0, 4 * KB, 0.0), 0.0)
        flush = sched.next_flush(5.0)
        self.assertIsNotNone(flush)
        self.assertEqual(flush.trigger, "linger")
        self.assertEqual(flush.bytes, 4 * KB)

    def test_byte_budget_fires_immediately(self):
        wl = Workload("w", (TenantSpec("r", "records", count=1,
                                       record_bytes=64 * KB),))
        sched = WriteScheduler(wl, Budget(max_bytes_per_flush=64 * KB,
                                          max_linger_ms=1000.0))
        sched.submit(Request("r", 0, 64 * KB, 0.0), 0.0)
        flush = sched.next_flush(0.0)
        self.assertIsNotNone(flush)
        self.assertEqual(flush.trigger, "budget")

    def test_flush_never_exceeds_byte_budget(self):
        wl = Workload("w", tuple(
            TenantSpec(f"r{i}", "records", count=100, record_bytes=4 * KB)
            for i in range(8)))
        b = Budget(max_bytes_per_flush=128 * KB, max_linger_ms=0.0)
        sched = WriteScheduler(wl, b)
        for i in range(100):
            for j in range(8):
                sched.submit(Request(f"r{j}", i, 4 * KB, i * 1.0), i * 1.0)
        for _ in range(10):
            f = sched.next_flush(1e9)
            if f is None:
                break
            self.assertLessEqual(f.bytes, b.max_bytes_per_flush)


class CostModelTests(unittest.TestCase):
    def test_sync_floor_is_per_file(self):
        one = sync_service_ms(1, 4 * KB)
        four = sync_service_ms(4, 4 * KB)
        self.assertAlmostEqual(four, one + 3 * 3.7, places=6)

    def test_bigger_batch_sustains_more_throughput(self):
        from wsched.model import sustainable_mbps
        self.assertGreater(sustainable_mbps(512 * KB),
                           sustainable_mbps(16 * KB))

    def test_flush_cost_splits_write_and_sync(self):
        c = flush_service_ms([("a", 256 * KB), ("b", 256 * KB)], 1)
        self.assertEqual(c.write_ms + c.sync_ms, c.total_ms)
        self.assertGreater(c.sync_ms, c.write_ms)


class SimulatorTests(unittest.TestCase):
    def test_deterministic(self):
        wl = reference_workloads()["mixed"]
        b = Budget()
        a = simulate(wl, b)
        c = simulate(wl, b)
        self.assertEqual(a.throughput_mbps, c.throughput_mbps)
        self.assertEqual(a.flushes, c.flushes)
        self.assertEqual([(t.name, t.wait_p99) for t in a.tenants],
                         [(t.name, t.wait_p99) for t in c.tenants])

    def test_shared_log_costs_one_fsync_per_flush(self):
        wl = reference_workloads()["mixed"]
        st = simulate(wl, Budget(), mode="shared-log")
        self.assertEqual(st.fsyncs, st.flushes)

    def test_per_tenant_files_cost_more_fsyncs(self):
        wl = reference_workloads()["mixed"]
        shared = simulate(wl, Budget(), mode="shared-log")
        split = simulate(wl, Budget(), mode="per-tenant-files")
        self.assertGreater(split.fsyncs, shared.fsyncs)
        self.assertGreater(split.class_p99("records"),
                           shared.class_p99("records"))

    def test_batching_beats_fifo_on_short_writes(self):
        wl = reference_workloads()["mixed"]
        naive = simulate_fifo_per_request(wl)
        good = simulate(wl, Budget())
        self.assertGreater(naive.class_p99("records"), 100.0)
        self.assertLess(good.class_p99("records"), 50.0)

    def test_bulk_tenants_are_not_starved(self):
        """The anti-starvation property: bounded progress gap, live bytes."""
        wl = reference_workloads()["mixed"]
        st = simulate(wl, Budget())
        for t in st.streams:
            self.assertGreater(t.flushed_bytes, 0)
            self.assertEqual(t.flushed_bytes, t.offered_bytes)
            # a few flush times, not seconds
            self.assertLess(t.progress_gap_max, 300.0)

    def test_linger_bounds_short_writes_when_fsync_bound(self):
        wl = reference_workloads()["fsync-bound"]
        tight = simulate(wl, Budget(max_bytes_per_flush=256 * KB,
                                    max_linger_ms=2.0))
        loose = simulate(wl, Budget(max_bytes_per_flush=256 * KB,
                                    max_linger_ms=32.0))
        self.assertLess(tight.class_p99("records"),
                        loose.class_p99("records"))


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="wsched-test-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_shared_log_is_one_file(self):
        eng = StorageEngine(self.dir, "shared-log")
        eng.open_tenants(["a", "b"])
        eng.append([("a", b"x" * 1024), ("b", b"y" * 1024)])
        self.assertEqual(eng.make_durable([]), 1)
        eng.close()
        self.assertEqual(os.listdir(self.dir), ["log"])

    def test_per_tenant_files_count_syncs(self):
        eng = StorageEngine(self.dir, "per-tenant-files")
        eng.open_tenants(["a", "b", "c"])
        eng.append([("a", b"x" * 1024), ("c", b"z" * 1024)])
        self.assertEqual(eng.make_durable(["a", "c"]), 2)
        eng.close()
        self.assertEqual(sorted(os.listdir(self.dir)),
                         ["a.log", "b.log", "c.log"])


class RealSmokeTests(unittest.TestCase):
    """One tiny real run: bounded short wait + live bulk progress."""

    def test_real_run_bounds_both_classes(self):
        d = tempfile.mkdtemp(prefix="wsched-real-test-")
        try:
            wl = real_variant(tiny_mixed(), stream_mb=0.25, record_count=20)
            runner = RealRunner(wl, Budget(max_bytes_per_flush=64 * KB,
                                           max_linger_ms=8.0),
                                layout="shared-log", directory=d,
                                max_seconds=20.0)
            st = runner.run()
        finally:
            shutil.rmtree(d, ignore_errors=True)
        self.assertGreater(st.bytes, 0)
        self.assertGreater(st.class_p99("records"), 0.0)
        self.assertLess(st.class_p99("records"), 1000.0)
        for t in st.streams:
            self.assertGreater(t.flushed_bytes, 0)
            self.assertLess(t.progress_gap_max, 2000.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
