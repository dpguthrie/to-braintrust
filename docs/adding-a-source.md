# Adding a source connector

A source connector is the only platform-specific layer in `to-braintrust`.
The shared engine handles selection, routing, bounded resource concurrency,
rolling NDJSON, `bt sync`, retries for REST connectors, and checkpoints.

## Contract

Create `src/to_braintrust/sources/acme.py`:

```python
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from to_braintrust.config import Settings
from to_braintrust.models import Catalog, CatalogItem, Page, ResourceKind, Window
from to_braintrust.source_mapping import dataset_event
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.sources.http import HttpSource


@registry.register
class AcmeConnector(SourceConnector):
    id = "acme"
    display_name = "Acme"
    default_page_size = 500
    maximum_page_size = 500

    def __init__(
        self,
        settings: Settings,
        *,
        page_size: int,
        request_workers: int,
        on_retry: Any = None,
        state_dir: Path | None = None,
    ) -> None:
        del state_dir
        self.page_size = min(page_size, self.maximum_page_size)
        self.http = HttpSource(
            base_url=settings.acme_url,
            headers={"Authorization": f"Bearer {settings.acme_api_key}"},
            timeout=settings.timeout_seconds,
            attempts=settings.retry_attempts,
            workers=request_workers,
            on_retry=on_retry,
        )

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        items = []
        if ResourceKind.DATASET in resources:
            response = await self.http.request("GET", "/datasets")
            if not isinstance(response, dict):
                raise RuntimeError("Acme returned an invalid dataset response")
            items.extend(
                CatalogItem(
                    ResourceKind.DATASET,
                    str(raw["id"]),
                    str(raw["name"]),
                )
                for raw in response["data"]
            )
        return Catalog(tuple(items))

    async def pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        del window
        current = None if cursor in {None, "__start__"} else cursor
        page_number = 1
        while True:
            response = await self.http.request(
                "GET",
                f"/datasets/{item.id}/items",
                params={
                    "limit": self.page_size,
                    **({"cursor": current} if current else {}),
                },
            )
            if not isinstance(response, dict):
                raise RuntimeError("Acme returned an invalid item response")
            source_items = response["data"]
            next_cursor = response.get("next_cursor")
            yield Page(
                cursor=current or "__start__",
                next_cursor=next_cursor,
                # Keep mapping lazy: do not construct a transformed page list.
                items=(
                    dataset_event(
                        self.id,
                        raw["id"],
                        input=raw["input"],
                        expected=raw.get("expected"),
                        metadata=raw.get("metadata"),
                    )
                    for raw in source_items
                ),
                number=page_number,
                source_count=len(source_items),
            )
            if not next_cursor:
                return
            current = next_cursor
            page_number += 1

    async def close(self) -> None:
        await self.http.close()
```

Import the connector in `src/to_braintrust/sources/__init__.py`, add its
credentials and endpoint to `Settings`, and add a fixture-based connector test.
Registration makes it available to the CLI; no migration-engine branch is
needed. Add the new variables to `.env.example` and the support table in the
README as part of the same change.

## Connector checklist

- Discover only the resource kinds requested by `catalog(resources)`.
- Use the largest documented source page size, but cap each endpoint at its
  own maximum.
- Treat source cursors as opaque. Never derive or alter a cursor returned by
  the source.
- Normalize the initial `__start__` sentinel before sending a request.
- Pass the inclusive start and exclusive end window to log APIs. Apply any
  unsupported tag or error filters while mapping.
- Yield mapped events lazily and set `source_count`; never retain a complete
  resource or transformed page in memory.
- Use stable, source-qualified IDs so replay remains idempotent.
- Preserve source IDs and fields that do not have a Braintrust equivalent
  under source-namespaced metadata.
- Map values in `[0, 1]` to scores and other numeric measurements to metrics.
- Test catalog discovery, pagination, cursor resume, hierarchy, timing,
  inputs/outputs, scores, metrics, and empty pages with recorded fixtures.

If experiment rows reference dataset examples by ID, use `JsonLookup` for a
disk-backed join. Key the lookup by dataset version when the source exposes
versioned experiment snapshots.
