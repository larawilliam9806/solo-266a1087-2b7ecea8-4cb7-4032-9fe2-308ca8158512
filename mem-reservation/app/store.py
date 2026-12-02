"""In-memory reservation store with per-namespace async locking.

Accounting model
----------------
The store keeps two kinds of usage per namespace:

``cluster_used_mib``
    The used quota reported by the most recently *applied* accounting
    snapshot (the real cluster's figure).

``uncounted_mib``
    The total of valid (not withdrawn) reservations that the most recent
    snapshot does **not** list as already counted.  Those reservations have
    not yet appeared in the cluster figure, so they must still be deducted.

The available balance is therefore::

    remaining_mib = quota_mib - cluster_used_mib - uncounted_mib

Every read of the balance and every new reservation is O(1): aggregates are
maintained incrementally, so neither scans the reservation table.
"""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Iterable, Optional

from .models import PodSpec


class QuotaExceededError(Exception):
    """Raised when a batch cannot fit inside the namespace quota."""

    def __init__(self, namespace: str, requested: int, remaining: int, quota: int):
        self.namespace = namespace
        self.requested = requested
        self.remaining = remaining
        self.quota = quota
        super().__init__(
            f"namespace {namespace!r} quota exceeded: "
            f"batch needs {requested} MiB but only {remaining} of {quota} MiB remains"
        )


class UnknownNamespaceError(Exception):
    def __init__(self, namespace: str):
        self.namespace = namespace
        super().__init__(f"unknown namespace {namespace!r}")


class StaleSnapshotError(Exception):
    """Raised when a snapshot sequence is not newer than the applied one."""

    def __init__(self, namespace: str, snapshot_seq: int, last_snapshot_seq: int):
        self.namespace = namespace
        self.snapshot_seq = snapshot_seq
        self.last_snapshot_seq = last_snapshot_seq
        kind = "duplicate" if snapshot_seq == last_snapshot_seq else "stale"
        self.kind = kind
        super().__init__(
            f"{kind} snapshot {snapshot_seq} for namespace {namespace!r}: "
            f"last applied snapshot is {last_snapshot_seq}"
        )


class UnknownReservationIdsError(Exception):
    """Raised when a snapshot names reservations that do not belong here."""

    def __init__(self, namespace: str, reservation_ids: list[str]):
        self.namespace = namespace
        self.reservation_ids = reservation_ids
        super().__init__(
            f"snapshot for namespace {namespace!r} names unknown reservations: "
            f"{', '.join(reservation_ids)}"
        )


@dataclass
class Reservation:
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    default_memory_mib: int
    default_version: int
    released: bool = False
    # True while the reservation is active *and* listed by the latest snapshot.
    counted_in_snapshot: bool = False
    # True when it was withdrawn while listed by the snapshot: the batch was
    # settled, but the cluster figure still contains it until the next snapshot.
    released_from_snapshot: bool = False
    # Balance observed atomically at the moment the batch was booked.
    remaining_after_mib: int = 0
    # Snapshot of every pod's computed usage (MiB), for later inspection.
    pod_usages_mib: list[int] = field(default_factory=list)


@dataclass
class ReleaseOutcome:
    reservation: Reservation
    already_released: bool
    released_mib: int
    remaining_mib: int
    # Whether the reservation was snapshot-counted at (first) withdrawal time.
    counted_when_released: bool
    pending_cluster_update: bool


@dataclass
class ReconcileOutcome:
    namespace: str
    snapshot_seq: int
    previous_snapshot_seq: Optional[int]
    cluster_used_mib: int
    counted_reservation_ids: list[str]
    ignored_released_ids: list[str]
    settled_released_ids: list[str]
    counted_reservations: int
    uncounted_reservation_ids: list[str]
    uncounted_reservations: int
    uncounted_mib: int
    quota_mib: int
    remaining_mib: int
    over_mib: int
    over_quota: bool


@dataclass
class _NamespaceState:
    name: str
    quota_mib: int
    default_memory_mib: int
    default_version: int = 1
    # Real cluster usage from the latest applied snapshot.
    cluster_used_mib: int = 0
    # Last snapshot sequence accepted for this namespace (None before any).
    last_snapshot_seq: Optional[int] = None
    reservations: dict[str, Reservation] = field(default_factory=dict)
    # Active reservations listed by the latest snapshot.
    counted_ids: set[str] = field(default_factory=set)
    # Valid reservations not yet listed by the latest snapshot; maintained
    # incrementally so the balance never needs a per-reservation scan.
    uncounted_ids: set[str] = field(default_factory=set)
    # Released reservations whose usage is still inside cluster_used_mib
    # until the next snapshot replaces that figure.
    pending_cluster_update_ids: set[str] = field(default_factory=set)
    # Incrementally maintained aggregates: no per-reservation scans needed.
    active_count: int = 0
    uncounted_mib: int = 0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @property
    def uncounted_count(self) -> int:
        return len(self.uncounted_ids)

    @property
    def remaining_mib(self) -> int:
        """Balance: quota minus cluster usage minus uncounted reservations."""
        return self.quota_mib - self.cluster_used_mib - self.uncounted_mib

    @property
    def used_mib(self) -> int:
        """Total usage currently deducted from the quota."""
        return self.cluster_used_mib + self.uncounted_mib

    @property
    def over_mib(self) -> int:
        return max(0, -self.remaining_mib)


class ReservationStore:
    """Holds namespaces, reservations and snapshots in process memory.

    Each namespace has its own :class:`asyncio.Lock`, so a batch contending
    in one namespace never blocks reservations in another namespace.
    Reservations, withdrawals, default changes and snapshot replacement all
    take that lock, so each one is accounted against a single consistent view
    of cluster usage and reservation records.
    """

    def __init__(self, namespaces: dict[str, tuple[int, int]]):
        """``namespaces`` maps name -> (quota_mib, default_memory_mib)."""
        self._namespaces: dict[str, _NamespaceState] = {
            name: _NamespaceState(name=name, quota_mib=quota, default_memory_mib=default_mib)
            for name, (quota, default_mib) in namespaces.items()
        }
        # Global index so a release does not need the namespace in the request.
        self._reservation_index: dict[str, str] = {}

    def list_namespaces(self) -> list[str]:
        return sorted(self._namespaces)

    def _state(self, namespace: str) -> _NamespaceState:
        state = self._namespaces.get(namespace)
        if state is None:
            raise UnknownNamespaceError(namespace)
        return state

    async def reserve(self, namespace: str, pods: list[PodSpec]) -> Reservation:
        """Reserve one whole batch atomically or reject it entirely.

        All pods are priced with the same version of the namespace default
        that is current while the namespace lock is held. The balance check
        uses the aggregates, never a scan over reservations.
        """
        state = self._state(namespace)
        async with state.lock:
            default_mib = state.default_memory_mib
            default_version = state.default_version
            pod_usages = [pod.usage_mib(default_mib) for pod in pods]
            total = sum(pod_usages)
            remaining = state.remaining_mib
            if total > remaining:
                raise QuotaExceededError(
                    namespace, requested=total, remaining=remaining, quota=state.quota_mib
                )
            reservation_id = uuid.uuid4().hex
            reservation = Reservation(
                reservation_id=reservation_id,
                namespace=namespace,
                pod_count=len(pods),
                reserved_mib=total,
                default_memory_mib=default_mib,
                default_version=default_version,
                pod_usages_mib=pod_usages,
            )
            state.reservations[reservation_id] = reservation
            self._reservation_index[reservation_id] = namespace
            state.active_count += 1
            # A brand-new reservation cannot be part of the last snapshot, so
            # it is uncounted and is deducted from the balance right away.
            state.uncounted_ids.add(reservation_id)
            state.uncounted_mib += total
            reservation.remaining_after_mib = state.remaining_mib
            return reservation

    async def release(self, reservation_id: str) -> ReleaseOutcome | None:
        """Withdraw a reservation. Idempotent: a second release is a no-op.

        Withdrawing a reservation that is already counted by the latest
        snapshot only settles the reservation id: the cluster figure is left
        untouched until a newer snapshot replaces it. Withdrawing an uncounted
        reservation returns its MiB to the balance immediately.
        """
        namespace = self._reservation_index.get(reservation_id)
        if namespace is None:
            return None
        state = self._state(namespace)
        async with state.lock:
            reservation = state.reservations.get(reservation_id)
            if reservation is None:
                return None
            counted_at_release = reservation.reservation_id in state.counted_ids
            if reservation.released:
                return ReleaseOutcome(
                    reservation=reservation,
                    already_released=True,
                    released_mib=0,
                    remaining_mib=state.remaining_mib,
                    counted_when_released=reservation.released_from_snapshot,
                    pending_cluster_update=reservation.reservation_id
                    in state.pending_cluster_update_ids,
                )
            reservation.released = True
            reservation.counted_in_snapshot = False
            state.active_count -= 1
            if counted_at_release:
                state.counted_ids.discard(reservation_id)
                reservation.released_from_snapshot = True
                state.pending_cluster_update_ids.add(reservation_id)
                released_mib = 0
            else:
                state.uncounted_ids.discard(reservation_id)
                state.uncounted_mib -= reservation.reserved_mib
                released_mib = reservation.reserved_mib
            return ReleaseOutcome(
                reservation=reservation,
                already_released=False,
                released_mib=released_mib,
                remaining_mib=state.remaining_mib,
                counted_when_released=counted_at_release,
                pending_cluster_update=counted_at_release,
            )

    async def update_default(self, namespace: str, default_memory_mib: int) -> _NamespaceState:
        """Adjust the namespace default; bumps the default version."""
        state = self._state(namespace)
        async with state.lock:
            state.default_memory_mib = default_memory_mib
            state.default_version += 1
            return state

    async def reconcile(
        self,
        namespace: str,
        snapshot_seq: int,
        cluster_used_mib: int,
        counted_reservation_ids: Iterable[str],
    ) -> ReconcileOutcome:
        """Replace the namespace's accounting snapshot.

        A snapshot must be strictly newer than the last applied one; stale and
        duplicate snapshots are rejected before anything is mutated.

        For every still-valid reservation the snapshot lists, the reservation
        is treated as already present in ``cluster_used_mib`` and is no longer
        deducted separately. A reservation that was counted before but is
        missing from the new snapshot becomes uncounted again and is deducted.

        Over-quota snapshots are still recorded (the cluster is the source of
        truth) but no existing reservation is touched; the negative balance
        makes every later reservation fail until the cluster catches up.
        """
        state = self._state(namespace)
        async with state.lock:
            if (
                state.last_snapshot_seq is not None
                and snapshot_seq <= state.last_snapshot_seq
            ):
                raise StaleSnapshotError(namespace, snapshot_seq, state.last_snapshot_seq)

            requested_ids = list(dict.fromkeys(counted_reservation_ids))
            unknown = [
                rid
                for rid in requested_ids
                if rid not in state.reservations
                or state.reservations[rid].namespace != namespace
            ]
            if unknown:
                raise UnknownReservationIdsError(namespace, unknown)

            # Released reservations stay settled and are not counted as valid.
            ignored_released = sorted(
                rid for rid in requested_ids if state.reservations[rid].released
            )
            new_counted = {
                rid
                for rid in requested_ids
                if not state.reservations[rid].released
            }
            dropped = state.counted_ids - new_counted
            added = new_counted - state.counted_ids

            # Missing from the new snapshot -> deduct those still-valid
            # reservations again.
            for rid in dropped:
                reservation = state.reservations[rid]
                reservation.counted_in_snapshot = False
                state.uncounted_ids.add(rid)
                state.uncounted_mib += reservation.reserved_mib
            # Newly listed -> the cluster figure already covers them.
            for rid in added:
                reservation = state.reservations[rid]
                reservation.counted_in_snapshot = True
                state.uncounted_ids.discard(rid)
                state.uncounted_mib -= reservation.reserved_mib
            for rid in new_counted & state.counted_ids:
                state.reservations[rid].counted_in_snapshot = True

            previous_seq = state.last_snapshot_seq
            state.counted_ids = new_counted
            state.cluster_used_mib = cluster_used_mib
            state.last_snapshot_seq = snapshot_seq
            # The new cluster figure supersedes any release still awaiting a
            # snapshot update; report those as settled by this snapshot.
            settled_released = sorted(state.pending_cluster_update_ids)
            state.pending_cluster_update_ids.clear()

            return ReconcileOutcome(
                namespace=namespace,
                snapshot_seq=snapshot_seq,
                previous_snapshot_seq=previous_seq,
                cluster_used_mib=cluster_used_mib,
                counted_reservation_ids=sorted(new_counted),
                ignored_released_ids=ignored_released,
                settled_released_ids=settled_released,
                counted_reservations=len(new_counted),
                uncounted_reservation_ids=sorted(state.uncounted_ids),
                uncounted_reservations=state.uncounted_count,
                uncounted_mib=state.uncounted_mib,
                quota_mib=state.quota_mib,
                remaining_mib=state.remaining_mib,
                over_mib=state.over_mib,
                over_quota=state.over_mib > 0,
            )

    async def get_namespace_status(self, namespace: str) -> _NamespaceState:
        """Return the namespace state. Reads only O(1) aggregates."""
        return self._state(namespace)

    async def get_reservation(self, reservation_id: str) -> Reservation | None:
        namespace = self._reservation_index.get(reservation_id)
        if namespace is None:
            return None
        state = self._state(namespace)
        return state.reservations.get(reservation_id)
