from __future__ import annotations

from collections.abc import Iterable, Sized
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

START_CURSOR = "__start__"


class ResourceKind(StrEnum):
    DATASET = "datasets"
    EXPERIMENT = "experiments"
    LOGS = "logs"


class ExtractionMode(StrEnum):
    AUTO = "auto"
    API = "api"
    BULK = "bulk"


@dataclass(frozen=True)
class ExtractionPlan:
    transport: str
    description: str
    fingerprint: str


@dataclass(frozen=True)
class CatalogItem:
    """A source resource that can be migrated independently."""

    kind: ResourceKind
    id: str
    name: str
    source_project_id: str | None = None
    source_project_name: str | None = None
    description: str | None = None
    created_at: datetime | None = None
    context: dict[str, Any] = field(default_factory=dict)
    tags: tuple[str, ...] = ()
    """Tags carried by the source object itself rather than by any of its rows.

    These have no event to ride along with, so the engine applies them to the
    destination object once it exists. Kinds whose Braintrust counterpart has no
    tag list, such as logs, are ignored.
    """

    @property
    def checkpoint_key(self) -> str:
        return f"{self.kind.value}:{self.id}"


@dataclass(frozen=True)
class Catalog:
    items: tuple[CatalogItem, ...]

    def of_kind(self, kind: ResourceKind) -> list[CatalogItem]:
        return [item for item in self.items if item.kind is kind]


@dataclass(frozen=True)
class Page:
    """One source page, including the opaque position needed to resume it."""

    cursor: str
    next_cursor: str | None
    items: Iterable[Any]
    number: int
    total: int | None = None
    source_count: int | None = None

    @property
    def count(self) -> int:
        """Number of source records represented by this page.

        Mapped pages can expand one source record into several Braintrust events,
        so progress is deliberately based on the source page rather than consuming
        the mapped iterable.
        """
        if self.source_count is not None:
            return self.source_count
        if isinstance(self.items, Sized):
            return len(self.items)
        raise TypeError("lazy pages must provide source_count")


@dataclass(frozen=True)
class Window:
    start: datetime | None = None
    end: datetime | None = None
    tags: tuple[str, ...] = ()
    has_error: bool | None = None
    raw_filter: str | None = None


@dataclass(frozen=True)
class Route:
    destination_project: str
    kind: ResourceKind | None = None
    source_project: str | None = None
    source_name: str | None = None
    destination_name: str | None = None

    def matches(self, item: CatalogItem) -> bool:
        return (
            (self.kind is None or self.kind is item.kind)
            and (self.source_project is None or self.source_project == item.source_project_name)
            and (self.source_name is None or self.source_name == item.name)
        )


@dataclass
class Selection:
    resources: set[ResourceKind]
    projects: set[str] | None = None
    datasets: set[str] | None = None
    experiments: set[str] | None = None
    window: Window = field(default_factory=Window)
    routes: tuple[Route, ...] = ()
    default_destination_project: str | None = None
    extraction_mode: ExtractionMode = ExtractionMode.AUTO
    dry_run: bool = False

    def selected(self, item: CatalogItem) -> bool:
        if item.kind not in self.resources:
            return False
        if (
            self.projects is not None
            and item.source_project_name is not None
            and item.source_project_name not in self.projects
        ):
            return False
        if item.kind is ResourceKind.DATASET:
            return self.datasets is None or item.name in self.datasets
        if item.kind is ResourceKind.EXPERIMENT:
            if self.experiments is not None and item.name not in self.experiments:
                return False
            created = item.created_at
            return created is None or (
                (self.window.start is None or created >= self.window.start)
                and (self.window.end is None or created < self.window.end)
            )
        return True

    def destination(self, item: CatalogItem, source_name: str) -> tuple[str, str]:
        for route in self.routes:
            if route.matches(item):
                return route.destination_project, route.destination_name or item.name
        project = (
            self.default_destination_project or item.source_project_name or f"{source_name} import"
        )
        return project, item.name
