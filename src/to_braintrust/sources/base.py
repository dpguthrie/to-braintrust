from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from typing import ClassVar

from to_braintrust.models import (
    Catalog,
    CatalogItem,
    ExtractionMode,
    ExtractionPlan,
    Page,
    ResourceKind,
    Window,
)


class SourceConnector(ABC):
    """The complete extension point for a source platform.

    A connector owns authentication, discovery, pagination, and mapping into
    Braintrust event dictionaries. The shared engine owns selection, routing,
    staging, upload, concurrency, and checkpointing.
    """

    id: ClassVar[str]
    display_name: ClassVar[str]
    default_page_size: ClassVar[int]
    maximum_page_size: ClassVar[int]

    async def prepare_extraction(
        self,
        items: list[CatalogItem],
        mode: ExtractionMode,
    ) -> dict[str, ExtractionPlan]:
        if mode is ExtractionMode.BULK:
            raise RuntimeError(f"{self.display_name} does not support bulk extraction")
        plans = {item.checkpoint_key: ExtractionPlan("api", "REST API", "api:v1") for item in items}
        self.extraction_plans = plans
        return plans

    def extraction_plan(self, item: CatalogItem) -> ExtractionPlan:
        plans = getattr(self, "extraction_plans", {})
        return plans.get(
            item.checkpoint_key,
            ExtractionPlan("api", "REST API", "api:v1"),
        )

    @abstractmethod
    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        """Discover only the requested datasets, experiments, and log projects."""

    @abstractmethod
    def pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        """Yield mapped Braintrust events from an opaque source cursor.

        Event iterables should be lazy and provide Page.source_count so the
        shared pipeline can report progress without materializing them.
        """

    async def close(self) -> None:
        return None


class ConnectorRegistry:
    def __init__(self) -> None:
        self._connectors: dict[str, type[SourceConnector]] = {}

    def register(self, connector: type[SourceConnector]) -> type[SourceConnector]:
        if connector.id in self._connectors:
            raise ValueError(f"Duplicate source connector: {connector.id}")
        self._connectors[connector.id] = connector
        return connector

    def get(self, source_id: str) -> type[SourceConnector]:
        try:
            return self._connectors[source_id]
        except KeyError as exc:
            available = ", ".join(sorted(self._connectors))
            raise ValueError(f"Unknown source {source_id!r}; choose one of: {available}") from exc

    def ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._connectors))


registry = ConnectorRegistry()
