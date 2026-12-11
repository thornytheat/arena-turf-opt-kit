"""Unit tests for the in-flight alignment starting gate."""

from __future__ import annotations

import threading
import unittest

from arena_turf_opt.paddock_feed import build_sample_paddock_records
from arena_turf_opt.starting_gate import (
    POLICY_AUTO,
    POLICY_PUBLISH,
    POLICY_WAIT,
    AlignmentMismatchError,
    StartingGateCapacityError,
    StartingGateClosedError,
    StartingGateError,
    StartingGateService,
)

WS, WE = 1_700_000_000, 1_700_003_600


def _by_shard(records):
    buckets: dict[str, list] = {}
    for rec in records:
        buckets.setdefault(rec.shard_id, []).append(rec)
    return buckets


class TestStartingGate(unittest.TestCase):
    def setUp(self) -> None:
        self.records = build_sample_paddock_records(24)
        self.buckets = _by_shard(self.records)
        self.shards = sorted(self.buckets)

    def test_publish_policy_releases_every_admitted_batch_immediately(self) -> None:
        gate = StartingGateService(policy=POLICY_PUBLISH)
        decision = gate.stage("b1", self.buckets[self.shards[0]], "ep1", WS, WE)
        self.assertTrue(decision.released)
        self.assertEqual(decision.reason, "publish_immediate")
        ready = gate.drain_ready()
        self.assertEqual(len(ready), 1)
        self.assertEqual(ready[0].batch_id, "b1")

    def test_wait_policy_parks_until_explicit_flush(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT, expected_shards=self.shards)
        for sid in self.shards:
            decision = gate.stage(f"mb-{sid}", self.buckets[sid], "ep1", WS, WE)
            self.assertFalse(decision.released)
            self.assertEqual(decision.reason, "wait_policy_parked")
        snap = gate.snapshot()
        self.assertEqual(snap.staged_count, len(self.shards))
        flushed = gate.flush()
        self.assertEqual([item.batch_id for item in flushed], [f"mb-{sid}" for sid in self.shards])
        self.assertFalse(gate.is_open)

    def test_auto_policy_waits_for_all_expected_shards_then_releases_together(self) -> None:
        gate = StartingGateService(policy=POLICY_AUTO, expected_shards=self.shards)
        decisions = []
        for sid in self.shards:
            decisions.append(gate.stage(f"mb-{sid}", self.buckets[sid], "ep1", WS, WE))
        self.assertFalse(any(d.released for d in decisions[:-1]))
        self.assertTrue(decisions[-1].released)
        self.assertEqual(decisions[-1].reason, "aligned_complete")
        # The releasing decision carries every parked batch id, none are mixed early.
        self.assertEqual(set(decisions[-1].ready_batch_ids), {f"mb-{sid}" for sid in self.shards})

    def test_unaligned_observation_is_rejected_before_staging(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT)
        bad = type(self.records[0])(
            record_id="stray-1", arena_id="arena-x", shard_id="shard-x", mix_id="mix-x",
            observed_at=WE,  # window_end is excluded by the half-open window
            target_elasticity=0.5, sample_weight=1.0,
        )
        with self.assertRaises(AlignmentMismatchError):
            gate.stage("bad", [bad], "ep1", WS, WE)
        self.assertEqual(gate.snapshot().staged_count, 0)

    def test_flush_with_missing_shard_raises_and_keeps_gate_intact(self) -> None:
        gate = StartingGateService(policy=POLICY_AUTO, expected_shards=self.shards)
        gate.stage("mb-only", self.buckets[self.shards[0]], "ep1", WS, WE)
        with self.assertRaises(AlignmentMismatchError):
            gate.flush()
        self.assertEqual(gate.snapshot().staged_count, 1)

    def test_duplicate_batch_id_is_rejected(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT)
        gate.stage("dup", self.buckets[self.shards[0]], "ep1", WS, WE)
        with self.assertRaises(StartingGateError):
            gate.stage("dup", self.buckets[self.shards[1]], "ep1", WS, WE)

    def test_capacity_budget_blocks_unbounded_inflight_memory(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT, max_staged_records=5)
        with self.assertRaises(StartingGateCapacityError):
            gate.stage("too-big", self.records[:8], "ep1", WS, WE)
        self.assertEqual(gate.snapshot().staged_records, 0)

    def test_close_gate_drops_parked_batches(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT)
        gate.stage("b1", self.buckets[self.shards[0]], "ep1", WS, WE)
        gate.close_gate()
        self.assertFalse(gate.is_open)
        self.assertEqual(gate.snapshot().staged_count, 0)
        with self.assertRaises(StartingGateClosedError):
            # With auto-open disabled a closed gate rejects instead of silently reopening.
            gate.stage(
                "b2", self.buckets[self.shards[0]], "ep1", WS, WE, auto_open=False
            )

    def test_records_are_canonically_ordered_deterministically(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT)
        shuffled = list(self.records[:6])[::-1]
        gate.stage("order", shuffled, "ep1", WS, WE)
        staged = gate.drain_ready()[0]
        keys = [rec.canonical_key() for rec in staged.records]
        self.assertEqual(keys, sorted(keys))

    def test_concurrent_staging_is_thread_safe_and_lossless(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT)
        threads = [
            threading.Thread(
                target=gate.stage,
                args=(f"mb-{sid}", self.buckets[sid], "ep1", WS, WE),
            )
            for sid in self.shards
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        snap = gate.snapshot()
        self.assertEqual(snap.staged_count, len(self.shards))
        self.assertEqual(snap.staged_records, len(self.records))
        self.assertEqual(set(snap.arrived_shards), set(self.shards))

    def test_identical_expected_shard_reconfiguration_is_idempotent(self) -> None:
        gate = StartingGateService(policy=POLICY_WAIT, expected_shards=self.shards)
        gate.stage("b1", self.buckets[self.shards[0]], "ep1", WS, WE)
        gate.configure(expected_shards=self.shards)  # no-op, must not raise
        with self.assertRaises(StartingGateError):
            gate.configure(expected_shards=("shard-only",))  # changing mid-gate is rejected


if __name__ == "__main__":
    unittest.main()
