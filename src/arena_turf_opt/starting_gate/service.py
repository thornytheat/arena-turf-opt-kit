"""In-flight alignment board deciding wait-vs-publish for concurrent venue batches.

The gate is deliberately independent of the persistence vault: it only orders
and aligns in-flight micro-batches.  Admission is deterministic (records are
re-keyed by canonical key, batches by insertion index), bounded in memory, and
never mutates any observation, so the same fixed input always yields the same
stage/flush sequence regardless of request arrival interleaving.
"""

from __future__ import annotations

import threading
from typing import Any, Mapping, Sequence

from arena_turf_opt.paddock_feed.contracts import CuringWindow, PaddockObservation

from .contracts import (
    ALIGNMENT_POLICIES,
    POLICY_AUTO,
    POLICY_PUBLISH,
    AlignmentKey,
    AlignmentMismatchError,
    StagedMicroBatch,
    StartingGateCapacityError,
    StartingGateClosedError,
    StartingGateDecision,
    StartingGateError,
    StartingGateSnapshot,
)


class StartingGateService:
    """Thread-safe, single-open-gate alignment board for venue micro-batches."""

    def __init__(
        self,
        policy: str = POLICY_AUTO,
        expected_shards: Sequence[str] | None = None,
        max_staged_records: int = 100_000,
    ) -> None:
        if policy not in ALIGNMENT_POLICIES:
            raise StartingGateError(f"Unknown alignment policy {policy!r}; expected one of {sorted(ALIGNMENT_POLICIES)}")
        if max_staged_records <= 0:
            raise StartingGateError("max_staged_records must be positive")
        self._lock = threading.RLock()
        self._policy = policy
        self._max_staged_records = int(max_staged_records)
        self._expected_shards = tuple(sorted(expected_shards)) if expected_shards else ()
        self._alignment: AlignmentKey | None = None
        self._is_open = False
        self._staged: list[StagedMicroBatch] = []
        self._seen_batch_ids: set[str] = set()
        self._arrived_shards: set[str] = set()
        self._total_records = 0

    # ------------------------------------------------------------------ state
    @property
    def policy(self) -> str:
        return self._policy

    @property
    def is_open(self) -> bool:
        with self._lock:
            return self._is_open

    @property
    def alignment(self) -> AlignmentKey | None:
        with self._lock:
            return self._alignment

    def snapshot(self) -> StartingGateSnapshot:
        with self._lock:
            missing = tuple(s for s in self._expected_shards if s not in self._arrived_shards)
            complete = bool(self._expected_shards) and not missing and self._is_open
            return StartingGateSnapshot(
                alignment=self._alignment,
                policy=self._policy,
                expected_shards=self._expected_shards,
                arrived_shards=tuple(sorted(self._arrived_shards)),
                missing_shards=missing,
                is_complete=complete,
                is_open=self._is_open,
                staged_count=len(self._staged),
                staged_records=self._total_records,
                staged_batch_ids=tuple(item.batch_id for item in self._staged),
                max_staged_records=self._max_staged_records,
            )

    def configure(self, policy: str | None = None, expected_shards: Sequence[str] | None = None) -> None:
        """Update policy / expected shards; expected shards may only change while the gate is empty."""
        with self._lock:
            if policy is not None:
                if policy not in ALIGNMENT_POLICIES:
                    raise StartingGateError(f"Unknown alignment policy {policy!r}")
                self._policy = policy
            if expected_shards is not None:
                normalized = tuple(sorted(expected_shards))
                # Re-declaring the identical boundary is an idempotent no-op even mid-gate.
                if normalized != self._expected_shards and self._staged:
                    raise StartingGateError("Cannot reconfigure expected shards while micro-batches are staged")
                self._expected_shards = normalized

    # ------------------------------------------------------------------ open/close
    def open_gate(
        self,
        rule_epoch: str,
        window_start: int,
        window_end: int,
        expected_shards: Sequence[str] | None = None,
        policy: str | None = None,
    ) -> AlignmentKey:
        """Open (or adopt) a gate for a concrete rule-epoch / curing-window boundary."""
        window = CuringWindow(int(window_start), int(window_end))
        key = AlignmentKey(str(rule_epoch), window.start_ts, window.end_ts)
        with self._lock:
            if policy is not None:
                if policy not in ALIGNMENT_POLICIES:
                    raise StartingGateError(f"Unknown alignment policy {policy!r}")
                self._policy = policy
            if expected_shards is not None:
                self._expected_shards = tuple(sorted(expected_shards))
            if self._is_open and self._alignment is not None:
                if self._alignment != key:
                    raise AlignmentMismatchError(
                        f"Gate already open for {self._alignment.to_dict()}; cannot switch to {key.to_dict()}"
                    )
                return key
            self._alignment = key
            self._is_open = True
            self._staged.clear()
            self._seen_batch_ids.clear()
            self._arrived_shards.clear()
            self._total_records = 0
            return key

    def close_gate(self) -> StartingGateSnapshot:
        """Close the gate and drop everything still parked behind it."""
        with self._lock:
            snap = self.snapshot()
            self._is_open = False
            self._staged.clear()
            self._seen_batch_ids.clear()
            self._arrived_shards.clear()
            self._total_records = 0
            self._alignment = None
            return snap

    # ------------------------------------------------------------------ admission
    @staticmethod
    def _validate_alignment(alignment: AlignmentKey, records: Sequence[PaddockObservation]) -> None:
        window = CuringWindow(alignment.window_start, alignment.window_end)
        for rec in records:
            if rec.is_padding:
                continue
            if not window.contains(rec.observed_at):
                raise AlignmentMismatchError(
                    f"Record {rec.record_id!r} observed_at={rec.observed_at} falls outside curing window "
                    f"[{window.start_ts}, {window.end_ts}) for epoch {alignment.rule_epoch!r}"
                )

    def stage(
        self,
        batch_id: str,
        records: Sequence[PaddockObservation | Mapping[str, Any]],
        rule_epoch: str,
        window_start: int,
        window_end: int,
        micro_batch_size: int = 4,
        policy: str | None = None,
        auto_open: bool = True,
    ) -> StartingGateDecision:
        """Admit one venue micro-batch; decide immediately whether it may be published.

        With ``auto_open=True`` (default) the first admission opens the gate for the
        declared boundary; later admissions must match it.  With ``auto_open=False``
        staging into a closed gate raises :class:`StartingGateClosedError`.
        """
        if not str(batch_id).strip():
            raise StartingGateError("batch_id must be a non-empty string")
        if micro_batch_size <= 0:
            raise StartingGateError("micro_batch_size must be positive")
        coerced = tuple(rec for rec in records if isinstance(rec, PaddockObservation))
        if len(coerced) != len(records):
            raise StartingGateError("Starting gate only accepts coerced PaddockObservation records")
        ordered = tuple(sorted(coerced, key=lambda rec: rec.canonical_key()))
        candidate = AlignmentKey(str(rule_epoch), int(window_start), int(window_end))
        # Validate the half-open curing window before touching any gate state.
        CuringWindow(candidate.window_start, candidate.window_end)

        with self._lock:
            if not self._is_open or self._alignment is None:
                if not auto_open:
                    raise StartingGateClosedError(
                        "Alignment gate is closed; call open_gate() before staging micro-batches"
                    )
                self.open_gate(
                    candidate.rule_epoch, candidate.window_start, candidate.window_end, policy=policy
                )
            key = self._alignment
            if key != candidate:
                raise AlignmentMismatchError(
                    f"Gate is open for {key.to_dict()}; cannot stage {candidate.to_dict()}"
                )
            self._validate_alignment(key, ordered)
            if batch_id in self._seen_batch_ids:
                raise StartingGateError(f"Micro-batch {batch_id!r} is already staged behind the gate")
            if self._total_records + len(ordered) > self._max_staged_records:
                raise StartingGateCapacityError(
                    f"Staging {len(ordered)} records would exceed budget of {self._max_staged_records}"
                )

            shard_ids = tuple(sorted({rec.shard_id for rec in ordered}))
            staged_item = StagedMicroBatch(
                batch_id=str(batch_id),
                alignment=key,
                records=ordered,
                shard_ids=shard_ids,
                micro_batch_size=int(micro_batch_size),
                staged_index=len(self._staged),
            )
            self._staged.append(staged_item)
            self._seen_batch_ids.add(str(batch_id))
            self._arrived_shards.update(shard_ids)
            self._total_records += len(ordered)

            effective_policy = policy or self._policy
            missing = tuple(s for s in self._expected_shards if s not in self._arrived_shards)
            complete = bool(self._expected_shards) and not missing
            should_release = effective_policy == POLICY_PUBLISH or (
                effective_policy == POLICY_AUTO and complete
            )
            if should_release:
                ready_ids = tuple(item.batch_id for item in self._staged)
                reason = "aligned_complete" if complete and effective_policy == POLICY_AUTO else "publish_immediate"
                decision = StartingGateDecision(
                    batch_id=str(batch_id),
                    released=True,
                    reason=reason,
                    alignment=key,
                    staged_batch_ids=ready_ids,
                    ready_batch_ids=ready_ids,
                )
            else:
                reason = "awaiting_aligned_shards" if effective_policy == POLICY_AUTO else "wait_policy_parked"
                decision = StartingGateDecision(
                    batch_id=str(batch_id),
                    released=False,
                    reason=reason,
                    alignment=key,
                    staged_batch_ids=tuple(item.batch_id for item in self._staged),
                    ready_batch_ids=(),
                )
            return decision

    # ------------------------------------------------------------------ release
    def peek_ready(self) -> tuple[StagedMicroBatch, ...]:
        """Return parked micro-batches without removing them (pre-commit inspection)."""
        with self._lock:
            return tuple(self._staged)

    def drain_ready(self) -> tuple[StagedMicroBatch, ...]:
        """Return and remove every parked micro-batch in deterministic staging order."""
        with self._lock:
            ready = tuple(self._staged)
            self._staged.clear()
            self._seen_batch_ids.clear()
            self._total_records = 0
            return ready

    def flush(self) -> tuple[StagedMicroBatch, ...]:
        """Force-release the whole gate; fails loudly if expected shards never arrived."""
        with self._lock:
            missing = tuple(s for s in self._expected_shards if s not in self._arrived_shards)
            if missing:
                raise AlignmentMismatchError(
                    f"Cannot flush incomplete alignment gate; missing shards {list(missing)}"
                )
            ready = self.drain_ready()
            self._is_open = False
            self._arrived_shards.clear()
            self._alignment = None
            return ready

    def staged_records(self) -> tuple[PaddockObservation, ...]:
        """Concatenate parked records in deterministic (batch-index, canonical-key) order."""
        with self._lock:
            return tuple(rec for item in self._staged for rec in item.records)
