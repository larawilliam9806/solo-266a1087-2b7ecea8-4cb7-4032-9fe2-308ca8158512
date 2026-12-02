"""Pydantic models for the memory reservation rehearsal API.

Memory is reported as integer MiB. A request may be supplied either as a
plain integer (``128``) or as a Kubernetes-style string ending in ``Mi``
(``"128Mi"``). Both forms are normalised to ``int`` MiB.
"""
from __future__ import annotations

from typing import Annotated, Optional

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


def parse_memory_mib(value: object) -> Optional[int]:
    """Parse a memory request into integer MiB.

    Accepted shapes:
      * ``None`` / missing -> ``None`` (caller applies the namespace default)
      * positive integer (e.g. ``128``) -> ``128``
      * ``"128Mi"`` -> ``128``
      * ``"0"`` / ``0`` -> ``0`` (explicitly no request)
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("memory request must be an integer MiB value, not a boolean")
    if isinstance(value, int):
        amount = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("memory request string must not be empty")
        if text.endswith("Mi"):
            text = text[:-2].strip()
        try:
            amount = int(text)
        except ValueError as exc:
            raise ValueError(
                f"invalid memory request {value!r}: expected integer MiB, e.g. 128 or '128Mi'"
            ) from exc
    elif isinstance(value, float) and value.is_integer():
        amount = int(value)
    else:
        raise ValueError(
            f"invalid memory request {value!r}: expected integer MiB, e.g. 128 or '128Mi'"
        )
    if amount < 0:
        raise ValueError("memory request must be >= 0 MiB")
    return amount


# A validated, always-present memory value (integer MiB, never None).
MemoryMiB = Annotated[int, Field(ge=0)]


class ResourceRequirements(BaseModel):
    """Subset of Kubernetes V1ResourceRequirements we care about."""

    model_config = ConfigDict(extra="ignore")

    requests: Optional[dict[str, object]] = None

    @field_validator("requests", mode="before")
    @classmethod
    def _normalise_requests(cls, value: object) -> Optional[dict[str, object]]:
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError("resources.requests must be an object")
        if "memory" not in value:
            return value
        value = dict(value)
        value["memory"] = parse_memory_mib(value["memory"])
        return value

    @property
    def memory_mib(self) -> Optional[int]:
        if not self.requests:
            return None
        memory = self.requests.get("memory")
        return None if memory is None else int(memory)


class ContainerSpec(BaseModel):
    """Application container or init container (memory-related fields only)."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    name: str
    resources: Optional[ResourceRequirements] = None

    def effective_memory_mib(self, default_mib: int) -> int:
        """Return the request, falling back to the namespace default."""
        requested = self.resources.memory_mib if self.resources else None
        return default_mib if requested is None else requested


class PodSpec(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    containers: list[ContainerSpec]
    init_containers: list[ContainerSpec] = Field(
        default_factory=list, alias="initContainers"
    )

    @model_validator(mode="after")
    def _require_containers(self) -> "PodSpec":
        if not self.containers:
            raise ValueError("pod must contain at least one application container")
        return self

    def usage_mib(self, default_mib: int) -> int:
        """Pod usage = max(sum of app container requests, max init request).

        Containers without an explicit request use ``default_mib``. With no
        init containers, the maximum over an empty set is treated as 0, so
        the usage is simply the sum of the application container requests.
        """
        app_sum = sum(
            container.effective_memory_mib(default_mib)
            for container in self.containers
        )
        init_max = max(
            (
                container.effective_memory_mib(default_mib)
                for container in self.init_containers
            ),
            default=0,
        )
        return max(app_sum, init_max)


class ReserveRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    namespace: str = Field(min_length=1)
    pods: list[PodSpec] = Field(min_length=1)

    @field_validator("namespace")
    @classmethod
    def _strip_namespace(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("namespace must not be empty")
        return value


class DefaultMemoryRequest(BaseModel):
    default_memory_mib: Annotated[int, Field(ge=0, alias="defaultMemoryMiB")]

    model_config = ConfigDict(populate_by_name=True, extra="ignore")


def _alias(name: str, alias: str) -> AliasChoices:
    """Accept the documented camelCase name and the snake_case variant."""
    return AliasChoices(alias, name)


class ReconcileRequest(BaseModel):
    """Accounting snapshot submitted by the release engineer.

    ``snapshot_seq`` orders snapshots. ``cluster_used_mib`` is the quota the
    cluster already accounts for. ``counted_reservation_ids`` lists the
    reservations whose whole batch is already inside that figure.

    Both the documented camelCase names and snake_case names are accepted.
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    snapshot_seq: Annotated[
        int, Field(ge=1, validation_alias=_alias("snapshot_seq", "snapshotSeq"))
    ]
    cluster_used_mib: Annotated[
        int, Field(ge=0, validation_alias=_alias("cluster_used_mib", "clusterUsedMiB"))
    ]
    counted_reservation_ids: Annotated[
        list[str],
        Field(
            default_factory=list,
            validation_alias=_alias(
                "counted_reservation_ids", "countedReservationIds"
            ),
        ),
    ]

    @field_validator("counted_reservation_ids")
    @classmethod
    def _clean_ids(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for item in value:
            if not isinstance(item, str) or not item.strip():
                raise ValueError("reservation ids must be non-empty strings")
            cleaned.append(item.strip())
        return cleaned


class ReconcileResponse(BaseModel):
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


class ReservationResponse(BaseModel):
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    quota_mib: int
    remaining_mib: int
    default_memory_mib: int
    default_version: int


class ReleaseResponse(BaseModel):
    reservation_id: str
    namespace: str
    released_mib: int
    remaining_mib: int
    already_released: bool
    # True when the withdrawal was settled against snapshot-counted usage.
    counted_when_released: bool
    pending_cluster_update: bool


class ReservationDetail(BaseModel):
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    default_memory_mib: int
    default_version: int
    released: bool
    counted_in_snapshot: bool
    released_from_snapshot: bool


class NamespaceStatus(BaseModel):
    namespace: str
    quota_mib: int
    # usage = cluster_used_mib + uncounted_mib (kept for backwards compat).
    used_mib: int
    cluster_used_mib: int
    uncounted_mib: int
    uncounted_reservations: int
    remaining_mib: int
    over_mib: int
    default_memory_mib: int
    default_version: int
    active_reservations: int
    last_snapshot_seq: Optional[int]
