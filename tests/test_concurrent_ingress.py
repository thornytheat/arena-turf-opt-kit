"""Integration tests for concurrent ingress, version-collision rejection, and generation isolation."""

from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request

from arena_turf_opt.bounce_ranker import EpochMismatchError, RuleEpochSpec
from arena_turf_opt.equine_vault import (
    EpochRegistrationConflictError,
    EquineVaultService,
    OptimisticLockError,
)
from arena_turf_opt.http_api import create_http_server
from arena_turf_opt.paddock_feed import FEATURE_FIELDS, build_sample_paddock_records
from arena_turf_opt.pipeline import ArenaTurfPipeline, load_default_configs

WS, WE = 1_700_000_000, 1_700_003_600


def _by_shard(records):
    buckets: dict[str, list] = {}
    for rec in records:
        buckets.setdefault(rec.shard_id, []).append(rec)
    return buckets


class TestVersionCollisionAndRollback(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = ArenaTurfPipeline(":memory:")
        self.records = build_sample_paddock_records(16)

    def tearDown(self) -> None:
        self.pipe.close()

    def test_optimistic_lock_rejection_does_not_pollute_next_ranking(self) -> None:
        # Commit a baseline batch and freeze the resulting board.
        first = self.pipe.rank_and_commit_batch("batch-a", self.records[:8])
        weights_after_first = dict(self.pipe.ranker.weights)
        step_after_first = self.pipe.ranker.step_count
        checkpoint_after_first = first["checkpoint_version"]

        # Simulate a concurrent venue writer committing between this pipeline's
        # version read and its checkpoint write: the expected-version check fails.
        vault = self.pipe.vault
        original_commit = vault.commit_batch_checkpoint

        def colliding_commit(batch_id, payload_digest, epoch_id, expected_version, *args, **kwargs):
            # Another writer advances the global checkpoint version first.
            vault.save_checkpoint(
                epoch_id, expected_version, weights_after_first,
                step_after_first, tuple(), f"external_writer:{batch_id}",
            )
            # Replaying the original (now stale) expected version must be rejected.
            return original_commit(
                batch_id, payload_digest, epoch_id, expected_version, *args, **kwargs
            )

        vault.commit_batch_checkpoint = colliding_commit  # type: ignore[method-assign]
        try:
            with self.assertRaises(OptimisticLockError):
                self.pipe.rank_and_commit_batch("batch-collide", self.records[8:])
        finally:
            vault.commit_batch_checkpoint = original_commit  # type: ignore[method-assign]

        # The rejected request's gradient step must have been rolled back.
        self.assertEqual(self.pipe.ranker.weights, weights_after_first)
        self.assertEqual(self.pipe.ranker.step_count, step_after_first)
        self.assertEqual(
            self.pipe.vault.get_latest_checkpoint().version, checkpoint_after_first + 1
        )

        # A subsequent legitimate batch must be computed from the unpolluted board
        # and match a reference pipeline that never saw the rejected request.
        reference = ArenaTurfPipeline(":memory:")
        reference.rank_and_commit_batch("batch-a", self.records[:8])
        ref_next = reference.rank_and_commit_batch("batch-b", self.records[8:])
        live_next = self.pipe.rank_and_commit_batch("batch-b", self.records[8:])
        for fname in FEATURE_FIELDS:
            self.assertEqual(live_next["weights"][fname], ref_next["weights"][fname])
        self.assertEqual(
            [m["mix_id"] for m in live_next["ranked_mixes"]],
            [m["mix_id"] for m in ref_next["ranked_mixes"]],
        )
        reference.close()

    def test_epoch_mismatch_request_is_rejected_without_touching_state(self) -> None:
        before_weights = self.pipe.ranker.weights
        with self.assertRaises(EpochMismatchError):
            self.pipe.rank_and_commit_batch(
                "wrong-epoch", self.records[:4], rule_epoch="epoch-does-not-exist"
            )
        self.assertEqual(self.pipe.ranker.weights, before_weights)

    def test_inplace_parameter_change_is_rejected_and_old_board_stays_isolated(self) -> None:
        self.pipe.rank_and_commit_batch("evolve-v1", self.records[:8])
        evolved_weights = dict(self.pipe.ranker.weights)
        evolved_step = self.pipe.ranker.step_count
        active_epoch = self.pipe.ranker.epoch_id

        changed_weights = dict(evolved_weights)
        changed_weights["rebound_kn"] += 0.125
        with self.assertRaises(EpochRegistrationConflictError):
            self.pipe.register_rule_epoch(
                active_epoch, changed_weights, activate=True
            )

        # Old generation remains active, its progress untouched.
        self.assertEqual(self.pipe.ranker.epoch_id, active_epoch)
        self.assertEqual(self.pipe.ranker.weights, evolved_weights)
        self.assertEqual(self.pipe.ranker.step_count, evolved_step)

    def test_reactivating_old_generation_restores_its_evolution_progress(self) -> None:
        v1 = self.pipe.ranker.epoch_id
        self.pipe.rank_and_commit_batch("v1-step", self.records[:8])
        v1_weights = dict(self.pipe.ranker.weights)
        v1_step = self.pipe.ranker.step_count
        self.assertGreaterEqual(v1_step, 1)

        # Switch to a new generation and evolve it separately.
        v2_weights = {fname: 0.27 for fname in FEATURE_FIELDS}
        self.pipe.register_rule_epoch("epoch-next-v2", v2_weights, activate=True)
        self.assertEqual(self.pipe.ranker.epoch_id, "epoch-next-v2")
        self.pipe.rank_and_commit_batch("v2-step", self.records[8:12])
        v2_evolved = dict(self.pipe.ranker.weights)
        self.assertNotEqual(v2_evolved, v1_weights)

        # Reactivate the old generation: its weights + step count come back.
        reactivated = self.pipe.activate_rule_epoch(v1)
        self.assertEqual(reactivated["restored_step_count"], v1_step)
        self.assertEqual(self.pipe.ranker.epoch_id, v1)
        self.assertEqual(self.pipe.ranker.weights, v1_weights)
        self.assertEqual(self.pipe.ranker.step_count, v1_step)
        self.assertTrue(self.pipe.ranker.buffer.is_empty())

        # And the new generation's own progress is still preserved in the vault.
        v2_ckpt = self.pipe.vault.get_latest_checkpoint("epoch-next-v2")
        self.assertIsNotNone(v2_ckpt)
        self.assertEqual(v2_ckpt.weights, v2_evolved)

    def test_failed_version_switch_keeps_previous_ranking_live(self) -> None:
        active_epoch = self.pipe.ranker.epoch_id
        active_weights = dict(self.pipe.ranker.weights)
        # Invalid hyperparameters make RuleEpochSpec construction fail before any switch.
        with self.assertRaises(ValueError):
            self.pipe.register_rule_epoch("epoch-bad", {fname: 0.1 for fname in FEATURE_FIELDS},
                                          learning_rate=0.0, activate=True)
        self.assertEqual(self.pipe.ranker.epoch_id, active_epoch)
        self.assertEqual(self.pipe.ranker.weights, active_weights)

    def test_vault_registration_conflict_rolls_back_its_transaction(self) -> None:
        vault = self.pipe.vault
        mixes_cfg, _ = load_default_configs()
        spec = RuleEpochSpec("epoch-conflict", mixes_cfg["initial_weights"])
        vault.register_rule_epoch(spec, activate=False)
        mutated = RuleEpochSpec(
            "epoch-conflict", {fname: 0.5 for fname in FEATURE_FIELDS}
        )
        with self.assertRaises(EpochRegistrationConflictError):
            vault.register_rule_epoch(mutated, activate=True)
        stored = vault.get_rule_epoch_spec("epoch-conflict")
        assert stored is not None
        self.assertEqual(stored.initial_weights, spec.initial_weights)
        # The failed activate must not have flipped the active generation.
        self.assertEqual(vault.get_active_rule_epoch().epoch_id, self.pipe.ranker.epoch_id)


class TestInFlightAlignmentIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = ArenaTurfPipeline(":memory:")
        self.records = build_sample_paddock_records(24)
        self.buckets = _by_shard(self.records)
        self.shards = sorted(self.buckets)

    def tearDown(self) -> None:
        self.pipe.close()

    def test_wait_then_flush_matches_direct_batch_ranking_exactly(self) -> None:
        for sid in self.shards:
            res = self.pipe.stage_venue_micro_batch(
                f"mb-{sid}", self.buckets[sid], window_start=WS, window_end=WE,
                expected_shards=self.shards, policy="wait", micro_batch_size=4,
            )
            self.assertFalse(res["published"])

        flush_res = self.pipe.flush_alignment_gate()
        self.assertTrue(flush_res["published"])

        reference = ArenaTurfPipeline(":memory:")
        direct = reference.rank_and_commit_batch(
            "direct", self.records, window_start=WS, window_end=WE, micro_batch_size=4
        )
        for fname in FEATURE_FIELDS:
            self.assertEqual(
                flush_res["commit_result"]["weights"][fname], direct["weights"][fname]
            )
        self.assertEqual(
            [m["mix_id"] for m in flush_res["commit_result"]["ranked_mixes"]],
            [m["mix_id"] for m in direct["ranked_mixes"]],
        )
        reference.close()

    def test_auto_policy_publishes_only_after_full_alignment(self) -> None:
        results = []
        for sid in self.shards:
            results.append(self.pipe.stage_venue_micro_batch(
                f"mb-{sid}", self.buckets[sid], window_start=WS, window_end=WE,
                expected_shards=self.shards, policy="auto", micro_batch_size=4,
            ))
        self.assertFalse(any(r["published"] for r in results[:-1]))
        self.assertTrue(results[-1]["published"])

    def test_unaligned_ingress_is_rejected_and_never_mixes_into_board(self) -> None:
        weights_before = dict(self.pipe.ranker.weights)
        stray = type(self.records[0])(
            record_id="stray-1", arena_id="arena-x", shard_id="shard-stray", mix_id="mix-x",
            observed_at=WE + 10, target_elasticity=0.5, sample_weight=1.0,
        )
        with self.assertRaises(Exception):
            self.pipe.stage_venue_micro_batch(
                "stray-batch", [stray], window_start=WS, window_end=WE, policy="publish"
            )
        self.assertEqual(self.pipe.ranker.weights, weights_before)
        self.assertEqual(self.pipe.gate_snapshot()["staged_records"], 0)

    def test_failed_commit_keeps_aligned_micro_batches_parked(self) -> None:
        pipe = ArenaTurfPipeline(":memory:")
        for sid in self.shards:
            pipe.stage_venue_micro_batch(
                f"mb-{sid}", self.buckets[sid], window_start=WS, window_end=WE,
                expected_shards=self.shards, policy="wait", micro_batch_size=4,
            )
        weights_before = dict(pipe.ranker.weights)

        # Inject a commit failure at the vault boundary during the forced flush.
        original_commit = pipe.vault.commit_batch_checkpoint

        def failing_commit(*args, **kwargs):
            raise OptimisticLockError("injected external version bump")

        pipe.vault.commit_batch_checkpoint = failing_commit  # type: ignore[method-assign]
        try:
            with self.assertRaises(OptimisticLockError):
                pipe.flush_alignment_gate()
        finally:
            pipe.vault.commit_batch_checkpoint = original_commit  # type: ignore[method-assign]

        # The aligned data is still parked and the in-memory ranker was rolled back.
        snap = pipe.gate_snapshot()
        self.assertEqual(snap["staged_count"], len(self.shards))
        self.assertEqual(snap["staged_records"], len(self.records))
        self.assertEqual(pipe.ranker.weights, weights_before)

        # A subsequent flush now succeeds and matches the direct batch ranking.
        flush_res = pipe.flush_alignment_gate()
        self.assertTrue(flush_res["published"])
        reference = ArenaTurfPipeline(":memory:")
        direct = reference.rank_and_commit_batch(
            "direct", self.records, window_start=WS, window_end=WE, micro_batch_size=4
        )
        self.assertEqual(
            [m["mix_id"] for m in flush_res["commit_result"]["ranked_mixes"]],
            [m["mix_id"] for m in direct["ranked_mixes"]],
        )
        reference.close()
        pipe.close()

    def test_fixed_input_reordering_yields_identical_published_ranking(self) -> None:
        order_a = list(self.shards)
        order_b = list(reversed(self.shards))

        def run(order):
            pipe = ArenaTurfPipeline(":memory:")
            for sid in order:
                pipe.stage_venue_micro_batch(
                    f"mb-{sid}", self.buckets[sid], window_start=WS, window_end=WE,
                    expected_shards=self.shards, policy="auto", micro_batch_size=4,
                )
            snap = pipe.gate_snapshot()
            result = pipe.rank_and_commit_batch(
                "readback", self.records, window_start=WS, window_end=WE, micro_batch_size=4
            )
            pipe.close()
            return snap, result

        snap_a, res_a = run(order_a)
        snap_b, res_b = run(order_b)
        self.assertEqual(snap_a["arrived_shards"], snap_b["arrived_shards"])
        self.assertEqual(
            [m["mix_id"] for m in res_a["ranked_mixes"]],
            [m["mix_id"] for m in res_b["ranked_mixes"]],
        )
        for fname in FEATURE_FIELDS:
            self.assertEqual(res_a["weights"][fname], res_b["weights"][fname])


class TestConcurrentHttpIngress(unittest.TestCase):
    def setUp(self) -> None:
        self.server = create_http_server(host="127.0.0.1", port=0, db_path=":memory:")
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._thread.start()
        self.records = build_sample_paddock_records(24)
        self.buckets = _by_shard(self.records)
        self.shards = sorted(self.buckets)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.server.pipeline.close()
        self._thread.join(timeout=2.0)

    def _request(self, method, path, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_concurrent_arrivals_block_until_aligned_then_publish_once(self) -> None:
        def ingest(sid):
            return self._request("POST", "/arena/arrivals/ingest", {
                "batch_id": f"http-mb-{sid}",
                "records": [r.to_dict() for r in self.buckets[sid]],
                "window_start": WS, "window_end": WE,
                "expected_shards": self.shards, "policy": "auto",
                "micro_batch_size": 4,
            })

        outcomes: list[tuple] = []
        threads = [threading.Thread(target=lambda s=sid: outcomes.append(ingest(s))) for sid in self.shards]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        statuses = [code for code, _ in outcomes]
        self.assertTrue(all(code == 200 for code in statuses))
        published = [payload for _, payload in outcomes if payload["published"]]
        self.assertEqual(len(published), 1)  # exactly one release, no mixed partial boards
        self.assertEqual(published[0]["gate_decision"]["reason"], "aligned_complete")

    def test_http_conflict_on_inplace_epoch_mutation(self) -> None:
        payload = {
            "epoch_id": "epoch-2026-q4-v1",
            "weights": {fname: 0.777 for fname in FEATURE_FIELDS},
            "activate": True,
        }
        status, body = self._request("POST", "/arena/rules", payload)
        self.assertEqual(status, 409)
        self.assertIn("different spec", body["error"])

    def test_gate_inspection_route_reports_state(self) -> None:
        status, body = self._request("GET", "/arena/arrivals/gate")
        self.assertEqual(status, 200)
        self.assertIn("is_open", body)


if __name__ == "__main__":
    unittest.main()
