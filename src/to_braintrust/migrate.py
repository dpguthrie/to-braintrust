from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from to_braintrust.checkpoint import Checkpoint
from to_braintrust.config import parse_datetime
from to_braintrust.models import CatalogItem, ResourceKind, Selection
from to_braintrust.pipeline import END_CURSOR, Partition, run_partitioned
from to_braintrust.progress import MigrationProgress
from to_braintrust.sources.base import SourceConnector
from to_braintrust.tuning import RuntimeTuning
from to_braintrust.util import isoformat


class Migrator:
    def __init__(
        self,
        source: SourceConnector,
        target: Any,
        checkpoint: Checkpoint,
        tuning: RuntimeTuning | None = None,
        progress: MigrationProgress | None = None,
    ) -> None:
        self.source = source
        self.target = target
        self.checkpoint = checkpoint
        self.tuning = tuning or RuntimeTuning.conservative()
        self.progress = progress or MigrationProgress()

    async def run(self, selection: Selection) -> None:
        if (
            selection.window.end is None
            and {
                ResourceKind.EXPERIMENT,
                ResourceKind.LOGS,
            }
            & selection.resources
        ):
            saved_end = self.checkpoint.value("implicit_end")
            end = parse_datetime(saved_end) if saved_end else datetime.now(UTC)
            selection.window = selection.window.__class__(
                start=selection.window.start,
                end=end,
                tags=selection.window.tags,
                has_error=selection.window.has_error,
                raw_filter=selection.window.raw_filter,
            )
            if not selection.dry_run and not saved_end:
                self.checkpoint.set_value("implicit_end", isoformat(end))
            self.progress.message(f"Snapshot end: {isoformat(end)}")

        catalog = await self.source.catalog(selection.resources)
        selected = [item for item in catalog.items if selection.selected(item)]
        self._validate_projects(catalog.items, selection)
        self.progress.message(
            f"Selected {len(selected)} resource(s) from {self.source.display_name}"
        )
        if selection.dry_run:
            self._inventory(selected, selection)
            return

        await self.target.check()
        project_targets = await self._prepare_projects(selected, selection)

        datasets = [item for item in selected if item.kind is ResourceKind.DATASET]
        logs = [item for item in selected if item.kind is ResourceKind.LOGS]
        experiments = [item for item in selected if item.kind is ResourceKind.EXPERIMENT]

        resource_slots = asyncio.Semaphore(self.tuning.resource_workers)

        async def migrate(item: CatalogItem) -> None:
            async with resource_slots:
                await self._migrate_item(item, selection, project_targets)

        async def migrate_all(items: list[CatalogItem]) -> None:
            await asyncio.gather(*(migrate(item) for item in items))

        async def datasets_then_experiments() -> None:
            # Dataset rows and lookup caches must exist before dependent
            # experiment results, while unrelated logs can continue in parallel.
            await migrate_all(datasets)
            await migrate_all(experiments)

        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(datasets_then_experiments())
                tasks.create_task(migrate_all(logs))
        except* Exception as errors:
            # Preserve the source or upload error instead of exposing nested
            # TaskGroup details in the user-facing CLI.
            raise errors.exceptions[0] from None

    async def _prepare_projects(
        self,
        items: list[CatalogItem],
        selection: Selection,
    ) -> dict[str, str]:
        names = {selection.destination(item, self.source.display_name)[0] for item in items}
        targets = {}
        for name in sorted(names):
            target_id = self.checkpoint.target("project", name)
            if not target_id:
                target_id = await self.target.create_project(name, None)
                self.checkpoint.set_target("project", name, target_id)
            targets[name] = target_id
        return targets

    async def _migrate_item(
        self,
        item: CatalogItem,
        selection: Selection,
        project_targets: dict[str, str],
    ) -> None:
        destination_project, destination_name = selection.destination(
            item, self.source.display_name
        )
        stream_key = _stream_key(
            item,
            destination_project,
            destination_name,
            selection,
        )
        if self.checkpoint.completed(stream_key):
            self.progress.checkpointed(f"{item.kind.value} {item.name}")
            return
        self.checkpoint.bind_page_size(stream_key, self.tuning.page_size)

        target_project = project_targets[destination_project]
        target_key = f"{item.kind.value}:{item.id}:{destination_project}:{destination_name}"
        target_id = self.checkpoint.target(item.kind.value, target_key)
        if not target_id:
            if item.kind is ResourceKind.DATASET:
                target_id = await self.target.create_dataset(
                    target_project, destination_name, item.description
                )
            elif item.kind is ResourceKind.EXPERIMENT:
                target_id = await self.target.create_experiment(
                    target_project, destination_name, item.description
                )
            else:
                target_id = target_project
            self.checkpoint.set_target(item.kind.value, target_key, target_id)

        task = self.progress.start(
            f"{item.kind.value.removesuffix('s')} · {item.name} → {destination_project}"
        )
        partition_number = 0

        async def transform(events: Iterable[Any]) -> Iterable[dict[str, Any]]:
            return (event for event in events)

        async def upload(partition: Partition) -> None:
            nonlocal partition_number
            partition_number += 1
            self.progress.uploading(
                task,
                events=partition.event_count,
                partition=partition_number,
            )
            method = {
                ResourceKind.DATASET: self.target.insert_dataset,
                ResourceKind.EXPERIMENT: self.target.insert_experiment,
                ResourceKind.LOGS: self.target.insert_logs,
            }[item.kind]
            await method(target_id, partition.path, partition_key=partition.key)

        cursor = self.checkpoint.cursor(stream_key)
        pages = (
            _empty_pages()
            if cursor == END_CURSOR
            else self.source.pages(item, window=selection.window, cursor=cursor)
        )
        count, partitions = await run_partitioned(
            stream_key=stream_key,
            pages=self._observed_pages(task, pages),
            transform=transform,
            upload=upload,
            checkpoint=self.checkpoint,
            tuning=self.tuning,
        )
        self.progress.complete(task, items=count, partitions=partitions)

    async def _observed_pages(self, task: Any, pages: Any) -> Any:
        async for page in pages:
            self.progress.page(
                task,
                page=page.number,
                items=page.count,
                total=page.total,
            )
            yield page

    def _inventory(self, items: list[CatalogItem], selection: Selection) -> None:
        for item in items:
            project, name = selection.destination(item, self.source.display_name)
            self.progress.message(f"  {item.kind.value}: {item.name} → {project}/{name}")

    def _validate_projects(
        self,
        items: tuple[CatalogItem, ...],
        selection: Selection,
    ) -> None:
        if not selection.projects:
            return
        found = {item.source_project_name for item in items if item.source_project_name is not None}
        missing = selection.projects - found
        if missing:
            raise RuntimeError(
                f"{self.source.display_name} projects not found: {', '.join(sorted(missing))}"
            )


async def _empty_pages() -> Any:
    if False:
        yield None


def _stream_key(
    item: CatalogItem,
    destination_project: str,
    destination_name: str,
    selection: Selection,
) -> str:
    scope: dict[str, Any] = {
        "destination_project": destination_project,
        "destination_name": destination_name,
    }
    if item.kind in {ResourceKind.EXPERIMENT, ResourceKind.LOGS}:
        scope["window"] = {
            "start": isoformat(selection.window.start),
            "end": isoformat(selection.window.end),
            "tags": selection.window.tags,
            "has_error": selection.window.has_error,
            "filter": selection.window.raw_filter,
        }
    encoded = json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(encoded).hexdigest()[:16]
    return f"{item.checkpoint_key}:{digest}"
