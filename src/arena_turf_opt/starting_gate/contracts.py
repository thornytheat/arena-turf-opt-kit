"""Contracts for the in-flight multi-venue micro-batch alignment starting gate.

The starting gate holds concurrently reported venue micro-batches behind an
explicit alignment boundary.  Unaligned observations are never mixed into a
published ranking; the board decides (per its policy) whether an aligned
micro-batch is released immediately ("fast board") or parked until the gate is
flushed once every expected venue shard has reported ("aligned board").
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from arena_turf_opt.paddock_feed.contracts import PaddockObservation

#: Publish aligned micro-batches as soon as they are admitted.
POLICY_PUBLISH = "publish"
#: Park every admitted micro-batch until an explicit flush releases the gate.
POLICY_WAIT = "wait"
#: Publish immediately once all expected shards have reported, otherwise park.
POLICY_AUTO = "auto"

ALIGNMENT_POLICIES: frozenset[str] = frozenset({POLICY_PUBLISH, POLICY_WAIT, POLICY_AUTO})


class StartingGateError(ValueError):
    """Base class for starting-gate admission and alignment failures."""


class AlignmentMismatchError(StartingGateError):
    """Raised when a micro-batch carries observations outside the open gate boundary."""


class StartingGateClosedError(StartingGateError):
    """Raised when a micro-batch is staged after its alignment gate has been closed."""


class StartingGateCapacityError(StartingGateError):
    """Raised when staging would exceed the bounded in-flight memory budget."""


@dataclass(frozen=True)
class AlignmentKey:
    """Canonical boundary that every staged micro-batch must match exactly."""

    rule_epoch: str
    window_start: int
    window_end: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_epoch": self.rule_epoch,
            "window_start": self.window_start,
            "window_end": self.window_end,
        }


@dataclass(frozen=True)
class StagedMicroBatch:
    """One admitted venue micro-batch parked behind the alignment boundary."""

    batch_id: str
    alignment: AlignmentKey
    records: tuple[PaddockObservation, ...]
    shard_ids: tuple[str, ...]
    micro_batch_size: int
    staged_index: int

    @property
    def record_count(self) -> int:
        return len(self.records)


@dataclass(frozen=True)
class StartingGateSnapshot:
    """Serializable diagnostic view of the current alignment gate state."""

    alignment: AlignmentKey | None
    policy: str
    expected_shards: tuple[str, ...]
    arrived_shards: tuple[str, ...]
    missing_shards: tuple[str, ...]
    is_complete: bool
    is_open: bool
    staged_count: int
    staged_records: int
    staged_batch_ids: tuple[str, ...]
    max_staged_records: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "alignment": self.alignment.to_dict() if self.alignment else None,
            "policy": self.policy,
            "expected_shards": list(self.expected_shards),
            "arrived_shards": list(self.arrived_shards),
            "missing_shards": list(self.missing_shards),
            "is_complete": self.is_complete,
            "is_open": self.is_open,
            "staged_count": self.staged_count,
            "staged_records": self.staged_records,
            "staged_batch_ids": list(self.staged_batch_ids),
            "max_staged_records": self.max_staged_records,
        }


@dataclass(frozen=True)
class StartingGateDecision:
    """Result of admitting a micro-batch: release immediately or keep waiting."""

    batch_id: str
    released: bool
    reason: str
    alignment: AlignmentKey
    staged_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    ready_batch_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "released": self.released,
            "reason": self.reason,
            "alignment": self.alignment.to_dict(),
            "staged_batch_ids": list(self.staged_batch_ids),
            "ready_batch_ids": list(self.ready_batch_ids),
        }
