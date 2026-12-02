"""FastAPI application: memory reservation rehearsal for batch Pod releases."""
from __future__ import annotations

from fastapi import FastAPI, HTTPException

from .models import (
    DefaultMemoryRequest,
    NamespaceStatus,
    ReconcileRequest,
    ReconcileResponse,
    ReleaseResponse,
    ReservationDetail,
    ReservationResponse,
    ReserveRequest,
)
from .store import (
    QuotaExceededError,
    ReservationStore,
    StaleSnapshotError,
    UnknownNamespaceError,
    UnknownReservationIdsError,
)

# Two built-in namespaces: name -> (quota MiB, default request MiB).
BUILTIN_NAMESPACES: dict[str, tuple[int, int]] = {
    "team-a": (1024, 128),
    "team-b": (512, 64),
}


def create_app(store: ReservationStore | None = None) -> FastAPI:
    app = FastAPI(
        title="Memory Reservation Rehearsal API",
        version="1.0.0",
        description=(
            "Reserve integer-MiB memory for batches of Pod manifests before a "
            "real Kubernetes rollout, so quota shortfalls are detected up front."
        ),
    )
    app.state.store = store or ReservationStore(BUILTIN_NAMESPACES)

    def _status_payload(state) -> NamespaceStatus:
        return NamespaceStatus(
            namespace=state.name,
            quota_mib=state.quota_mib,
            used_mib=state.used_mib,
            cluster_used_mib=state.cluster_used_mib,
            uncounted_mib=state.uncounted_mib,
            uncounted_reservations=state.uncounted_count,
            remaining_mib=state.remaining_mib,
            over_mib=state.over_mib,
            default_memory_mib=state.default_memory_mib,
            default_version=state.default_version,
            active_reservations=state.active_count,
            last_snapshot_seq=state.last_snapshot_seq,
        )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/namespaces", response_model=list[NamespaceStatus])
    async def list_namespaces() -> list[NamespaceStatus]:
        store = app.state.store
        return [
            _status_payload(await store.get_namespace_status(name))
            for name in store.list_namespaces()
        ]

    @app.get("/namespaces/{namespace}", response_model=NamespaceStatus)
    async def get_namespace(namespace: str) -> NamespaceStatus:
        try:
            state = await app.state.store.get_namespace_status(namespace)
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return _status_payload(state)

    @app.put("/namespaces/{namespace}/default-memory", response_model=NamespaceStatus)
    async def update_default(namespace: str, body: DefaultMemoryRequest) -> NamespaceStatus:
        try:
            state = await app.state.store.update_default(
                namespace, body.default_memory_mib
            )
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return _status_payload(state)

    @app.post("/reservations", response_model=ReservationResponse, status_code=201)
    async def create_reservation(body: ReserveRequest) -> ReservationResponse:
        try:
            reservation = await app.state.store.reserve(body.namespace, body.pods)
            state = await app.state.store.get_namespace_status(body.namespace)
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except QuotaExceededError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "quota_exceeded",
                    "namespace": exc.namespace,
                    "requested_mib": exc.requested,
                    "remaining_mib": exc.remaining,
                    "quota_mib": exc.quota,
                },
            ) from exc
        return ReservationResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            pod_count=reservation.pod_count,
            reserved_mib=reservation.reserved_mib,
            quota_mib=state.quota_mib,
            remaining_mib=reservation.remaining_after_mib,
            default_memory_mib=reservation.default_memory_mib,
            default_version=reservation.default_version,
        )

    @app.post(
        "/namespaces/{namespace}/reconcile",
        response_model=ReconcileResponse,
        responses={
            409: {"description": "stale or duplicate snapshot; nothing changed"},
            422: {"description": "snapshot names unknown reservations; nothing changed"},
        },
    )
    async def reconcile(namespace: str, body: ReconcileRequest) -> ReconcileResponse:
        try:
            outcome = await app.state.store.reconcile(
                namespace,
                snapshot_seq=body.snapshot_seq,
                cluster_used_mib=body.cluster_used_mib,
                counted_reservation_ids=body.counted_reservation_ids,
            )
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except StaleSnapshotError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "stale_snapshot",
                    "kind": exc.kind,
                    "namespace": exc.namespace,
                    "snapshot_seq": exc.snapshot_seq,
                    "last_snapshot_seq": exc.last_snapshot_seq,
                },
            ) from exc
        except UnknownReservationIdsError as exc:
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "unknown_reservation_ids",
                    "namespace": exc.namespace,
                    "reservation_ids": exc.reservation_ids,
                },
            ) from exc
        return ReconcileResponse(
            namespace=outcome.namespace,
            snapshot_seq=outcome.snapshot_seq,
            previous_snapshot_seq=outcome.previous_snapshot_seq,
            cluster_used_mib=outcome.cluster_used_mib,
            counted_reservation_ids=outcome.counted_reservation_ids,
            ignored_released_ids=outcome.ignored_released_ids,
            settled_released_ids=outcome.settled_released_ids,
            counted_reservations=outcome.counted_reservations,
            uncounted_reservation_ids=outcome.uncounted_reservation_ids,
            uncounted_reservations=outcome.uncounted_reservations,
            uncounted_mib=outcome.uncounted_mib,
            quota_mib=outcome.quota_mib,
            remaining_mib=outcome.remaining_mib,
            over_mib=outcome.over_mib,
            over_quota=outcome.over_quota,
        )

    @app.post("/reservations/{reservation_id}/release", response_model=ReleaseResponse)
    async def release_reservation(reservation_id: str) -> ReleaseResponse:
        store = app.state.store
        outcome = await store.release(reservation_id)
        if outcome is None:
            raise HTTPException(
                status_code=404,
                detail=f"reservation {reservation_id!r} not found",
            )
        reservation = outcome.reservation
        return ReleaseResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            released_mib=outcome.released_mib,
            remaining_mib=outcome.remaining_mib,
            already_released=outcome.already_released,
            counted_when_released=outcome.counted_when_released,
            pending_cluster_update=outcome.pending_cluster_update,
        )

    @app.get("/reservations/{reservation_id}", response_model=ReservationDetail)
    async def get_reservation(reservation_id: str) -> ReservationDetail:
        reservation = await app.state.store.get_reservation(reservation_id)
        if reservation is None:
            raise HTTPException(
                status_code=404,
                detail=f"reservation {reservation_id!r} not found",
            )
        return ReservationDetail(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            pod_count=reservation.pod_count,
            reserved_mib=reservation.reserved_mib,
            default_memory_mib=reservation.default_memory_mib,
            default_version=reservation.default_version,
            released=reservation.released,
            counted_in_snapshot=reservation.counted_in_snapshot,
            released_from_snapshot=reservation.released_from_snapshot,
        )

    return app


app = create_app()
