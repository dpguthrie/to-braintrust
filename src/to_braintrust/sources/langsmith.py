from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import Any

from to_braintrust.config import Settings, parse_datetime
from to_braintrust.lookup import JsonLookup
from to_braintrust.models import (
    START_CURSOR,
    Catalog,
    CatalogItem,
    Page,
    ResourceKind,
    Window,
)
from to_braintrust.source_mapping import dataset_event, score_span_events, span_event
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.sources.http import HttpSource
from to_braintrust.util import compact, isoformat

RUN_SELECT = [
    "completion_cost",
    "completion_tokens",
    "end_time",
    "error",
    "extra",
    "feedback_stats",
    "first_token_time",
    "id",
    "inputs",
    "name",
    "outputs",
    "parent_run_id",
    "prompt_cost",
    "prompt_tokens",
    "reference_example_id",
    "run_type",
    "start_time",
    "tags",
    "total_cost",
    "total_tokens",
    "trace_id",
]


@registry.register
class LangSmithConnector(SourceConnector):
    id = "langsmith"
    display_name = "LangSmith"
    default_page_size = 100
    maximum_page_size = 100

    def __init__(
        self,
        settings: Settings,
        *,
        page_size: int,
        request_workers: int,
        on_retry: Any = None,
        state_dir: Path | None = None,
    ) -> None:
        if not settings.langsmith_api_key:
            raise ValueError("LangSmith requires LANGSMITH_API_KEY")
        headers = {"x-api-key": settings.langsmith_api_key}
        if settings.langsmith_workspace_id:
            headers["x-tenant-id"] = settings.langsmith_workspace_id
        self.http = HttpSource(
            base_url=settings.langsmith_endpoint,
            headers=headers,
            timeout=settings.timeout_seconds,
            attempts=settings.retry_attempts,
            workers=request_workers,
            on_retry=on_retry,
        )
        self.page_size = min(page_size, self.maximum_page_size)
        self.lookup = JsonLookup(
            (state_dir or Path(".to-braintrust/langsmith")) / "source-cache.sqlite",
            self.id,
        )
        self.cache_locks: dict[str, asyncio.Lock] = {}

    async def close(self) -> None:
        try:
            await self.http.close()
        finally:
            self.lookup.close()

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        items = []
        if {ResourceKind.LOGS, ResourceKind.EXPERIMENT} & resources:
            async for project in self._offset_items("/api/v1/sessions"):
                project_id = str(project["id"])
                name = str(project.get("name") or project_id)
                reference_dataset = project.get("reference_dataset_id")
                if reference_dataset and ResourceKind.EXPERIMENT in resources:
                    items.append(
                        CatalogItem(
                            ResourceKind.EXPERIMENT,
                            project_id,
                            name,
                            None,
                            None,
                            project.get("description"),
                            parse_datetime(project.get("start_time") or project.get("created_at")),
                            {"dataset_id": str(reference_dataset)},
                        )
                    )
                elif not reference_dataset and ResourceKind.LOGS in resources:
                    items.append(
                        CatalogItem(
                            ResourceKind.LOGS,
                            project_id,
                            name,
                            project_id,
                            name,
                            project.get("description"),
                        )
                    )
        if ResourceKind.DATASET in resources:
            async for dataset in self._offset_items("/api/v1/datasets"):
                items.append(
                    CatalogItem(
                        ResourceKind.DATASET,
                        str(dataset["id"]),
                        str(dataset["name"]),
                        description=dataset.get("description"),
                        created_at=parse_datetime(dataset.get("created_at")),
                    )
                )
        return Catalog(tuple(items))

    async def pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        if item.kind is ResourceKind.DATASET:
            if cursor in {None, START_CURSOR}:
                self.lookup.clear(item.id)
            completed = False
            async for page in self._offset_pages(
                "/api/v1/examples",
                cursor=cursor,
                params={"dataset": item.id, "inline_s3_urls": "true"},
            ):
                examples = _normalize_items(page.items, _normalize_example)
                self.lookup.put(item.id, examples)
                yield _map_page(
                    page,
                    (
                        dataset_event(
                            self.id,
                            raw["id"],
                            input=raw["input"],
                            expected=raw.get("expected"),
                            metadata=raw.get("metadata"),
                            created_at=raw.get("created_at"),
                        )
                        for raw in examples
                    ),
                )
                completed = page.next_cursor is None
            if completed:
                self.lookup.mark_completed(item.id)
            return

        dataset_id = (
            str(item.context["dataset_id"]) if item.kind is ResourceKind.EXPERIMENT else None
        )
        if dataset_id:
            await self._ensure_dataset_cache(dataset_id)

        body = compact(
            {
                "session": [item.id],
                "start_time": isoformat(window.start),
                "end_time": isoformat(window.end),
                "filter": _run_filter(window),
                "error": window.has_error,
                "select": RUN_SELECT,
                "limit": self.page_size,
                "cursor": cursor,
            }
        )
        page_number = 1
        current = None if cursor == START_CURSOR else cursor
        if current is None:
            body.pop("cursor", None)
        else:
            body["cursor"] = current
        while True:
            response = await self.http.request(
                "POST",
                "/api/v1/runs/query",
                json=body,
            )
            runs = response.get("runs") or []
            next_cursor = (response.get("cursors") or {}).get("next")
            events = (
                event
                for raw in runs
                if _before_end(raw.get("start_time"), window)
                for event in _run_events(
                    raw,
                    experiment=item.kind is ResourceKind.EXPERIMENT,
                    example=(
                        self.lookup.get(dataset_id, raw.get("reference_example_id"))
                        if dataset_id and raw.get("reference_example_id")
                        else None
                    ),
                )
            )
            yield Page(
                current or START_CURSOR,
                str(next_cursor) if next_cursor else None,
                events,
                page_number,
                source_count=len(runs),
            )
            if not next_cursor:
                return
            current = str(next_cursor)
            body["cursor"] = current
            page_number += 1

    async def _ensure_dataset_cache(self, dataset_id: str) -> None:
        locks = getattr(self, "cache_locks", None)
        if locks is None:
            locks = self.cache_locks = {}
        async with locks.setdefault(dataset_id, asyncio.Lock()):
            if self.lookup.completed(dataset_id):
                return
            self.lookup.clear(dataset_id)
            async for page in self._offset_pages(
                "/api/v1/examples",
                cursor=None,
                params={"dataset": dataset_id, "inline_s3_urls": "true"},
            ):
                self.lookup.put(
                    dataset_id,
                    _normalize_items(page.items, _normalize_example),
                )
            self.lookup.mark_completed(dataset_id)

    async def _offset_items(self, path: str) -> AsyncIterator[dict[str, Any]]:
        async for page in self._offset_pages(path, cursor=None):
            for item in page.items:
                yield item

    async def _offset_pages(
        self,
        path: str,
        *,
        cursor: str | None,
        params: dict[str, Any] | None = None,
    ) -> AsyncIterator[Page]:
        offset = int(cursor or 0)
        number = offset // self.page_size + 1
        while True:
            response = await self.http.request(
                "GET",
                path,
                params={
                    **(params or {}),
                    "offset": offset,
                    "limit": self.page_size,
                },
            )
            items = list(response) if isinstance(response, list) else response.get("data", [])
            next_offset = offset + len(items)
            has_more = len(items) == self.page_size
            yield Page(
                str(offset),
                str(next_offset) if has_more else None,
                items,
                number,
            )
            if not has_more:
                return
            offset = next_offset
            number += 1


def _run_events(
    raw: dict[str, Any],
    *,
    experiment: bool,
    example: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    trace_id = str(raw.get("trace_id") or raw["id"])
    run_id = str(raw["id"])
    is_root = not raw.get("parent_run_id")
    feedback = raw.get("feedback_stats") or {}
    scores = {}
    feedback_metrics = {}
    for name, stats in feedback.items():
        value = stats.get("avg") if isinstance(stats, dict) else stats
        if isinstance(value, int | float):
            if 0 <= value <= 1:
                scores[str(name)] = value
            else:
                feedback_metrics[str(name)] = value
    metrics = compact(
        {
            "prompt_tokens": raw.get("prompt_tokens"),
            "completion_tokens": raw.get("completion_tokens"),
            "tokens": raw.get("total_tokens"),
            "prompt_cost": raw.get("prompt_cost"),
            "completion_cost": raw.get("completion_cost"),
            "estimated_cost": raw.get("total_cost"),
            "time_to_first_token": _elapsed_seconds(
                raw.get("start_time"),
                raw.get("first_token_time"),
            ),
            **feedback_metrics,
        }
    )
    extra = raw.get("extra") or {}
    extra_metadata = extra.get("metadata") or {}
    invocation_params = extra.get("invocation_params") or {}
    metadata = {
        **extra_metadata,
        "model": extra_metadata.get("ls_model_name") or invocation_params.get("model"),
        "tags": raw.get("tags"),
        "reference_example_id": raw.get("reference_example_id"),
        "feedback_stats": feedback,
        "langsmith_run_id": run_id,
        "langsmith": {"extra": extra},
    }
    root = span_event(
        "langsmith",
        trace_id=trace_id,
        span_id=trace_id if is_root else run_id,
        parent_span_id=raw.get("parent_run_id"),
        name=str(raw.get("name") or "LangSmith run"),
        span_type="eval" if experiment and is_root else str(raw.get("run_type") or "task"),
        input=raw.get("inputs") or (example or {}).get("input"),
        output=raw.get("outputs"),
        expected=(example or {}).get("expected"),
        error=raw.get("error"),
        start=raw.get("start_time"),
        end=raw.get("end_time"),
        metrics=metrics,
        metadata=metadata,
    )
    if experiment and is_root:
        return [
            root,
            *score_span_events(
                "langsmith",
                root,
                scores,
                score_metadata={
                    str(name): stats for name, stats in feedback.items() if isinstance(stats, dict)
                },
            ),
        ]
    if scores:
        root["scores"] = scores
    return [root]


def _normalize_example(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(raw["id"]),
        "input": raw.get("inputs"),
        "expected": raw.get("outputs"),
        "metadata": {
            **(raw.get("metadata") or {}),
            "langsmith_example_id": str(raw["id"]),
            "source_run_id": raw.get("source_run_id"),
            "modified_at": raw.get("modified_at"),
        },
        "created_at": raw.get("created_at"),
    }


def _before_end(value: Any, window: Window) -> bool:
    parsed = parse_datetime(value)
    return parsed is None or window.end is None or parsed < window.end


def _elapsed_seconds(start: Any, end: Any) -> float | None:
    start_at = parse_datetime(start)
    end_at = parse_datetime(end)
    if start_at is None or end_at is None:
        return None
    return max(0.0, (end_at - start_at).total_seconds())


def _run_filter(window: Window) -> str | None:
    clauses = [f"has(tags, {json.dumps(tag)})" for tag in window.tags]
    if window.raw_filter:
        clauses.append(window.raw_filter)
    if not clauses:
        return None
    if len(clauses) == 1:
        return clauses[0]
    return f"and({', '.join(clauses)})"


def _map_page(page: Page, items: Iterable[dict[str, Any]]) -> Page:
    return Page(
        page.cursor,
        page.next_cursor,
        items,
        page.number,
        page.total,
        source_count=page.count,
    )


def _normalize_items(
    items: Iterable[dict[str, Any]],
    normalize: Any,
) -> list[dict[str, Any]]:
    normalized = items if isinstance(items, list) else list(items)
    for index, raw in enumerate(normalized):
        normalized[index] = normalize(raw)
    return normalized
