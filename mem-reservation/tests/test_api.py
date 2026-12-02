import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import create_app
from app.models import PodSpec
from app.store import QuotaExceededError, ReservationStore, StaleSnapshotError


@pytest.fixture
def client() -> AsyncClient:
    transport = ASGITransport(app=create_app())
    return AsyncClient(transport=transport, base_url="http://test")


@pytest.mark.asyncio
async def test_health_and_builtin_namespaces(client: AsyncClient):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}

    resp = await client.get("/namespaces")
    assert resp.status_code == 200
    by_name = {item["namespace"]: item for item in resp.json()}
    assert set(by_name) == {"team-a", "team-b"}
    assert by_name["team-a"]["quota_mib"] == 1024
    assert by_name["team-a"]["default_memory_mib"] == 128
    assert by_name["team-a"]["default_version"] == 1
    assert by_name["team-b"]["quota_mib"] == 512
    assert by_name["team-b"]["default_memory_mib"] == 64
    assert all(item["used_mib"] == 0 for item in by_name.values())


@pytest.mark.asyncio
async def test_reservation_applies_default_and_max_rule(client: AsyncClient):
    # Pod 1: no requests at all -> two app containers at default 128 MiB = 256.
    # Pod 2: app sum 100+100=200, init max 300 -> usage 300.
    # Pod 3: app sum 200, init containers 50 and 150 -> usage 200.
    payload = {
        "namespace": "team-a",
        "pods": [
            {"containers": [{"name": "c1"}, {"name": "c2"}]},
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 100}}},
                    {"name": "c2", "resources": {"requests": {"memory": "100Mi"}}},
                ],
                "initContainers": [
                    {"name": "i1", "resources": {"requests": {"memory": 300}}}
                ],
            },
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 200}}}
                ],
                "initContainers": [
                    {"name": "i1", "resources": {"requests": {"memory": 50}}},
                    {"name": "i2", "resources": {"requests": {"memory": 150}}},
                ],
            },
        ],
    }
    resp = await client.post("/reservations", json=payload)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["reserved_mib"] == 256 + 300 + 200
    assert body["pod_count"] == 3
    assert body["remaining_mib"] == 1024 - body["reserved_mib"]
    assert body["default_memory_mib"] == 128
    assert body["default_version"] == 1

    resp = await client.get(f"/reservations/{body['reservation_id']}")
    assert resp.status_code == 200
    assert resp.json()["released"] is False


@pytest.mark.asyncio
async def test_quota_exceeded_rejects_whole_batch_and_changes_nothing(client: AsyncClient):
    before = (await client.get("/namespaces/team-b")).json()

    # First pod alone fits, second does not: the whole batch must be rejected.
    payload = {
        "namespace": "team-b",
        "pods": [
            {"containers": [{"name": "c1", "resources": {"requests": {"memory": 100}}}]},
            {"containers": [{"name": "c1", "resources": {"requests": {"memory": 900}}}]},
        ],
    }
    resp = await client.post("/reservations", json=payload)
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["error"] == "quota_exceeded"
    assert detail["requested_mib"] == 1000
    assert detail["remaining_mib"] == 512

    after = (await client.get("/namespaces/team-b")).json()
    assert after == before


@pytest.mark.asyncio
async def test_release_is_idempotent_and_restores_quota(client: AsyncClient):
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-b",
            "pods": [
                {"containers": [{"name": "c1", "resources": {"requests": {"memory": 200}}}]},
            ],
        },
    )
    rid = resp.json()["reservation_id"]

    first = await client.post(f"/reservations/{rid}/release")
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["released_mib"] == 200
    assert first_body["already_released"] is False
    assert first_body["remaining_mib"] == 512

    second = await client.post(f"/reservations/{rid}/release")
    assert second.status_code == 200
    second_body = second.json()
    assert second_body["released_mib"] == 0
    assert second_body["already_released"] is True
    assert second_body["remaining_mib"] == 512

    detail = (await client.get(f"/reservations/{rid}")).json()
    assert detail["released"] is True


@pytest.mark.asyncio
async def test_default_update_versions_and_applies_to_future_batches(client: AsyncClient):
    resp = await client.put(
        "/namespaces/team-a/default-memory",
        json={"defaultMemoryMiB": 256},
    )
    assert resp.status_code == 200
    assert resp.json()["default_memory_mib"] == 256
    assert resp.json()["default_version"] == 2

    # A pod without explicit requests now costs 256 MiB under version 2.
    resp = await client.post(
        "/reservations",
        json={"namespace": "team-a", "pods": [{"containers": [{"name": "c1"}]}]},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["reserved_mib"] == 256
    assert body["default_version"] == 2
    assert body["default_memory_mib"] == 256


@pytest.mark.asyncio
async def test_default_change_mid_batch_prices_all_pods_with_one_version():
    store = ReservationStore({"ns": (10_000, 100)})
    pods = [PodSpec.model_validate({"containers": [{"name": "c"}]}) for _ in range(5)]

    async def flip_default() -> None:
        # Give reserve() a chance to enter its lock first.
        await asyncio.sleep(0.01)
        await store.update_default("ns", 200)

    async def reserve() -> int:
        reservation = await store.reserve("ns", pods)
        return reservation.reserved_mib

    reserved, _ = await asyncio.gather(reserve(), flip_default())
    # The batch is priced with exactly one default version: either all 100
    # or all 200, never a mix.
    assert reserved in (500, 1000)


@pytest.mark.asyncio
async def test_concurrent_batches_are_all_or_nothing(client: AsyncClient):
    # team-b quota = 512 MiB, default 64 MiB. Each batch requests 300 MiB,
    # so exactly one of two concurrent batches may succeed.
    payload = {
        "namespace": "team-b",
        "pods": [
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 300}}}
                ]
            }
        ],
    }

    async def submit():
        return await client.post("/reservations", json=payload)

    results = await asyncio.gather(submit(), submit())
    statuses = sorted(r.status_code for r in results)
    assert statuses == [201, 409]

    status = (await client.get("/namespaces/team-b")).json()
    assert status["used_mib"] == 300
    assert status["active_reservations"] == 1


@pytest.mark.asyncio
async def test_other_namespace_not_blocked_when_one_is_contended():
    store = ReservationStore({"a": (100, 50), "b": (100, 50)})
    started = asyncio.Event()

    async def hold_a():
        async with store._state("a").lock:  # noqa: SLF001 - deliberate contention
            started.set()
            await asyncio.sleep(0.1)

    async def reserve_b():
        await started.wait()
        return await store.reserve(
            "b", [PodSpec.model_validate({"containers": [{"name": "c"}]})]
        )

    _, reservation = await asyncio.gather(hold_a(), reserve_b())
    assert reservation.namespace == "b"
    assert reservation.reserved_mib == 50


@pytest.mark.asyncio
async def test_unknown_namespace_and_reservation_return_404(client: AsyncClient):
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "ghost",
            "pods": [{"containers": [{"name": "c1"}]}],
        },
    )
    assert resp.status_code == 404

    resp = await client.post("/reservations/nonexistent/release")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_validation_errors(client: AsyncClient):
    # Empty batch.
    resp = await client.post("/reservations", json={"namespace": "team-a", "pods": []})
    assert resp.status_code == 422

    # Pod without application containers.
    resp = await client.post(
        "/reservations",
        json={"namespace": "team-a", "pods": [{"containers": []}]},
    )
    assert resp.status_code == 422

    # Negative / malformed memory.
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-a",
            "pods": [
                {
                    "containers": [
                        {"name": "c1", "resources": {"requests": {"memory": -5}}}
                    ]
                }
            ],
        },
    )
    assert resp.status_code == 422

    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-a",
            "pods": [
                {
                    "containers": [
                        {"name": "c1", "resources": {"requests": {"memory": "8Gi"}}}
                    ]
                }
            ],
        },
    )
    assert resp.status_code == 422

    # Default memory cannot be negative.
    resp = await client.put(
        "/namespaces/team-a/default-memory", json={"defaultMemoryMiB": -1}
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_store_raises_quota_error_directly():
    store = ReservationStore({"ns": (100, 50)})
    pod = PodSpec.model_validate(
        {"containers": [{"name": "c", "resources": {"requests": {"memory": 101}}}]},
    )
    with pytest.raises(QuotaExceededError):
        await store.reserve("ns", [pod])
    assert (await store.get_namespace_status("ns")).used_mib == 0


# ---------------------------------------------------------------------------
# Reconciliation (snapshot) accounting
# ---------------------------------------------------------------------------


async def _reserve(client: AsyncClient, namespace: str, *mibs: int) -> str:
    resp = await client.post(
        "/reservations",
        json={
            "namespace": namespace,
            "pods": [
                {
                    "containers": [
                        {"name": f"c{i}", "resources": {"requests": {"memory": m}}}
                    ]
                }
                for i, m in enumerate(mibs)
            ],
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["reservation_id"]


async def _reconcile(client: AsyncClient, namespace: str, **body):
    return await client.post(f"/namespaces/{namespace}/reconcile", json=body)


@pytest.mark.asyncio
async def test_reconcile_counts_reservation_without_double_charging(client: AsyncClient):
    rid = await _reserve(client, "team-a", 300)

    before = (await client.get("/namespaces/team-a")).json()
    assert before["cluster_used_mib"] == 0
    assert before["uncounted_mib"] == 300
    assert before["uncounted_reservations"] == 1
    assert before["remaining_mib"] == 1024 - 300
    assert before["last_snapshot_seq"] is None

    resp = await _reconcile(
        client,
        "team-a",
        snapshotSeq=1,
        clusterUsedMiB=300,
        countedReservationIds=[rid],
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["snapshot_seq"] == 1
    assert body["previous_snapshot_seq"] is None
    assert body["cluster_used_mib"] == 300
    assert body["counted_reservation_ids"] == [rid]
    assert body["uncounted_reservation_ids"] == []
    assert body["remaining_mib"] == 1024 - 300
    assert body["over_quota"] is False

    after = (await client.get("/namespaces/team-a")).json()
    assert after["used_mib"] == 300
    assert after["cluster_used_mib"] == 300
    assert after["uncounted_mib"] == 0
    assert after["uncounted_reservations"] == 0
    assert after["remaining_mib"] == 1024 - 300
    assert after["last_snapshot_seq"] == 1

    detail = (await client.get(f"/reservations/{rid}")).json()
    assert detail["counted_in_snapshot"] is True


@pytest.mark.asyncio
async def test_reconcile_accepts_snake_case_fields(client: AsyncClient):
    rid = await _reserve(client, "team-b", 100)
    resp = await _reconcile(
        client,
        "team-b",
        snapshot_seq=1,
        cluster_used_mib=100,
        counted_reservation_ids=[rid],
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["counted_reservation_ids"] == [rid]


@pytest.mark.asyncio
async def test_duplicate_and_stale_snapshots_change_nothing(client: AsyncClient):
    rid_a = await _reserve(client, "team-a", 100)
    rid_b = await _reserve(client, "team-a", 200)
    resp = await _reconcile(
        client, "team-a", snapshotSeq=5, clusterUsedMiB=100, countedReservationIds=[rid_a]
    )
    assert resp.status_code == 200
    snapshot_state = (await client.get("/namespaces/team-a")).json()

    duplicate = await _reconcile(
        client, "team-a", snapshotSeq=5, clusterUsedMiB=999, countedReservationIds=[rid_b]
    )
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["kind"] == "duplicate"
    assert (await client.get("/namespaces/team-a")).json() == snapshot_state

    stale = await _reconcile(
        client, "team-a", snapshotSeq=4, clusterUsedMiB=999, countedReservationIds=[rid_b]
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["kind"] == "stale"
    assert (await client.get("/namespaces/team-a")).json() == snapshot_state


@pytest.mark.asyncio
async def test_new_snapshot_dropping_a_valid_reservation_charges_it_again(
    client: AsyncClient,
):
    rid_a = await _reserve(client, "team-a", 100)
    rid_b = await _reserve(client, "team-a", 200)
    await _reconcile(
        client,
        "team-a",
        snapshotSeq=1,
        clusterUsedMiB=300,
        countedReservationIds=[rid_a, rid_b],
    )
    assert (await client.get("/namespaces/team-a")).json()["remaining_mib"] == 724

    # The newer snapshot no longer accounts for rid_b (still valid).
    resp = await _reconcile(
        client,
        "team-a",
        snapshotSeq=2,
        clusterUsedMiB=100,
        countedReservationIds=[rid_a],
    )
    body = resp.json()
    assert body["uncounted_reservation_ids"] == [rid_b]
    assert body["uncounted_mib"] == 200
    assert body["cluster_used_mib"] == 100
    assert body["remaining_mib"] == 1024 - 100 - 200

    detail = (await client.get(f"/reservations/{rid_b}")).json()
    assert detail["released"] is False
    assert detail["counted_in_snapshot"] is False


@pytest.mark.asyncio
async def test_release_uncounted_returns_mib_immediately(client: AsyncClient):
    rid = await _reserve(client, "team-b", 200)
    resp = await client.post(f"/reservations/{rid}/release")
    assert resp.status_code == 200
    body = resp.json()
    assert body["released_mib"] == 200
    assert body["remaining_mib"] == 512
    assert body["counted_when_released"] is False
    assert body["pending_cluster_update"] is False


@pytest.mark.asyncio
async def test_release_counted_settles_id_and_waits_for_new_snapshot(client: AsyncClient):
    rid = await _reserve(client, "team-b", 200)
    await _reconcile(
        client, "team-b", snapshotSeq=1, clusterUsedMiB=200, countedReservationIds=[rid]
    )

    first = (await client.post(f"/reservations/{rid}/release")).json()
    assert first["released_mib"] == 0
    assert first["counted_when_released"] is True
    assert first["pending_cluster_update"] is True
    # Cluster usage still contains the batch: the balance must not move yet.
    assert first["remaining_mib"] == 512 - 200
    assert (await client.get("/namespaces/team-b")).json()["cluster_used_mib"] == 200

    detail = (await client.get(f"/reservations/{rid}")).json()
    assert detail["released"] is True
    assert detail["released_from_snapshot"] is True

    # Second release is idempotent and still reports the pending settlement.
    second = (await client.post(f"/reservations/{rid}/release")).json()
    assert second["already_released"] is True
    assert second["released_mib"] == 0
    assert second["pending_cluster_update"] is True

    # A newer snapshot with the dropped usage releases the quota.
    resp = await _reconcile(
        client, "team-b", snapshotSeq=2, clusterUsedMiB=0, countedReservationIds=[]
    )
    body = resp.json()
    assert body["ignored_released_ids"] == []
    assert body["settled_released_ids"] == [rid]
    assert body["remaining_mib"] == 512
    status = (await client.get("/namespaces/team-b")).json()
    assert status["remaining_mib"] == 512
    assert status["uncounted_mib"] == 0
    # Releasing again after the snapshot is still a harmless no-op.
    third = (await client.post(f"/reservations/{rid}/release")).json()
    assert third["pending_cluster_update"] is False
    assert third["remaining_mib"] == 512


@pytest.mark.asyncio
async def test_snapshot_cannot_revive_a_released_reservation(client: AsyncClient):
    rid = await _reserve(client, "team-a", 150)
    await client.post(f"/reservations/{rid}/release")
    resp = await _reconcile(
        client, "team-a", snapshotSeq=1, clusterUsedMiB=0, countedReservationIds=[rid]
    )
    body = resp.json()
    assert body["ignored_released_ids"] == [rid]
    assert body["counted_reservation_ids"] == []
    assert body["uncounted_reservation_ids"] == []
    assert body["remaining_mib"] == 1024


@pytest.mark.asyncio
async def test_snapshot_with_unknown_reservation_is_rejected_atomically(
    client: AsyncClient,
):
    rid = await _reserve(client, "team-a", 100)
    before = (await client.get("/namespaces/team-a")).json()
    resp = await _reconcile(
        client,
        "team-a",
        snapshotSeq=1,
        clusterUsedMiB=100,
        countedReservationIds=[rid, "no-such-id"],
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["reservation_ids"] == ["no-such-id"]
    # Sequence must not advance: the same seq is still usable afterwards.
    assert (await client.get("/namespaces/team-a")).json() == before
    ok = await _reconcile(
        client, "team-a", snapshotSeq=1, clusterUsedMiB=100, countedReservationIds=[rid]
    )
    assert ok.status_code == 200


@pytest.mark.asyncio
async def test_over_quota_snapshot_keeps_reservations_and_blocks_new_ones(
    client: AsyncClient,
):
    rid = await _reserve(client, "team-b", 400)
    resp = await _reconcile(
        client, "team-b", snapshotSeq=1, clusterUsedMiB=600, countedReservationIds=[]
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["over_quota"] is True
    # Cluster usage 600 + still-valid but uncounted reservation 400 > 512.
    assert body["over_mib"] == 600 + 400 - 512
    assert body["remaining_mib"] == 512 - 600 - 400
    # The original reservation is preserved.
    detail = (await client.get(f"/reservations/{rid}")).json()
    assert detail["released"] is False

    status = (await client.get("/namespaces/team-b")).json()
    assert status["active_reservations"] == 1
    assert status["over_mib"] == 600 + 400 - 512

    # No new reservation may be accepted while over quota.
    rejected = await client.post(
        "/reservations",
        json={
            "namespace": "team-b",
            "pods": [{"containers": [{"name": "c", "resources": {"requests": {"memory": 1}}}]}],
        },
    )
    assert rejected.status_code == 409
    assert rejected.json()["detail"]["remaining_mib"] == 512 - 600 - 400

    # A later snapshot that brings usage back under quota restores headroom.
    fixed = await _reconcile(
        client, "team-b", snapshotSeq=2, clusterUsedMiB=100, countedReservationIds=[rid]
    )
    assert fixed.json()["over_quota"] is False
    assert fixed.json()["remaining_mib"] == 512 - 100
    again = await client.post(
        "/reservations",
        json={
            "namespace": "team-b",
            "pods": [{"containers": [{"name": "c", "resources": {"requests": {"memory": 10}}}]}],
        },
    )
    assert again.status_code == 201


@pytest.mark.asyncio
async def test_namespace_status_reports_cluster_usage_and_balance(client: AsyncClient):
    rid = await _reserve(client, "team-a", 128)
    await _reconcile(
        client, "team-a", snapshotSeq=1, clusterUsedMiB=200, countedReservationIds=[rid]
    )
    new_rid = await _reserve(client, "team-a", 64)
    status = (await client.get("/namespaces/team-a")).json()
    assert status["quota_mib"] == 1024
    assert status["cluster_used_mib"] == 200
    assert status["uncounted_mib"] == 64
    assert status["uncounted_reservations"] == 1
    assert status["used_mib"] == 264
    assert status["remaining_mib"] == 1024 - 264
    assert status["active_reservations"] == 2
    assert status["last_snapshot_seq"] == 1
    assert new_rid != rid


@pytest.mark.asyncio
async def test_balance_and_reserve_do_not_scan_reservations():
    """Balance reads and new reservations must use the O(1) aggregates."""

    class NoScanDict(dict):
        def _boom(self, *args, **kwargs):
            raise AssertionError("reservation table scanned")

        def values(self):
            self._boom()

        def items(self):
            self._boom()

        def keys(self):
            self._boom()

        def __iter__(self):
            self._boom()

    store = ReservationStore({"ns": (10_000, 10)})
    state = store._state("ns")  # noqa: SLF001 - test of internal aggregate use
    original = state.reservations
    state.reservations = NoScanDict(original)

    pod = PodSpec.model_validate({"containers": [{"name": "c"}]})
    for _ in range(3):
        await store.reserve("ns", [pod])
        await store.get_namespace_status("ns")

    assert state.remaining_mib == 10_000 - 30
    assert state.active_count == 3
    assert state.uncounted_count == 3


@pytest.mark.asyncio
async def test_concurrent_snapshot_replace_withdrawal_and_reservation_stay_consistent():
    """Race reconcile/release/reserve; aggregates must match a brute-force view."""
    store = ReservationStore({"ns": (1000, 10)})
    pods = [PodSpec.model_validate({"containers": [{"name": "c"}]})]

    reservation_ids = [await _reserve_store(store, pods) for _ in range(4)]

    async def do_reserve() -> None:
        try:
            await store.reserve("ns", pods)
        except QuotaExceededError:
            pass

    async def do_release(index: int) -> None:
        outcome = await store.release(reservation_ids[index])
        assert outcome is not None

    async def do_snapshot(seq: int) -> None:
        try:
            await store.reconcile(
                "ns",
                snapshot_seq=seq,
                cluster_used_mib=seq * 10,
                counted_reservation_ids=reservation_ids[:seq % 3],
            )
        except StaleSnapshotError:
            # Concurrent tasks may reach the store out of sequence order; a
            # stale snapshot is rejected without touching the accounting.
            pass

    tasks = []
    for i, rid in enumerate(reservation_ids):
        tasks.append(do_release(i))
        tasks.append(do_snapshot(i + 1))
        tasks.append(do_reserve())
        tasks.append(do_snapshot(len(reservation_ids) + i + 1))
    await asyncio.gather(*tasks)

    state = store._state("ns")  # noqa: SLF001
    expected_uncounted = {
        rid
        for rid, reservation in state.reservations.items()
        if not reservation.released and rid not in state.counted_ids
    }
    assert state.uncounted_ids == expected_uncounted
    assert state.uncounted_mib == sum(
        state.reservations[rid].reserved_mib for rid in expected_uncounted
    )
    assert state.remaining_mib == state.quota_mib - state.cluster_used_mib - state.uncounted_mib
    assert state.uncounted_count == len(expected_uncounted)
    # Every snapshot sequence was applied at most once, in increasing order.
    assert state.last_snapshot_seq == 2 * len(reservation_ids)


async def _reserve_store(store: ReservationStore, pods: list[PodSpec]) -> str:
    reservation = await store.reserve("ns", pods)
    return reservation.reservation_id


@pytest.mark.asyncio
async def test_snapshot_rejects_reservation_from_another_namespace(client: AsyncClient):
    foreign = await _reserve(client, "team-b", 100)
    before = (await client.get("/namespaces/team-a")).json()
    resp = await _reconcile(
        client,
        "team-a",
        snapshotSeq=1,
        clusterUsedMiB=100,
        countedReservationIds=[foreign],
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["reservation_ids"] == [foreign]
    assert (await client.get("/namespaces/team-a")).json() == before


@pytest.mark.asyncio
async def test_reconcile_unknown_namespace_returns_404(client: AsyncClient):
    resp = await _reconcile(
        client, "ghost", snapshotSeq=1, clusterUsedMiB=0, countedReservationIds=[]
    )
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_reconcile_validation(client: AsyncClient):
    for body in (
        {"snapshotSeq": 0, "clusterUsedMiB": 0},
        {"snapshotSeq": 1, "clusterUsedMiB": -1},
        {"clusterUsedMiB": 0},
    ):
        resp = await _reconcile(client, "team-a", **body)
        assert resp.status_code == 422, body
