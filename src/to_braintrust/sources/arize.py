from __future__ import annotations

import asyncio
import math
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
from to_braintrust.source_mapping import (
    dataset_event,
    experiment_event,
    score_span_events,
    span_event,
)
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.sources.http import HttpSource
from to_braintrust.util import compact, isoformat

EARLIEST_SPAN_TIME = "1970-01-01T00:00:00Z"


@registry.register
class ArizeConnector(SourceConnector):
    id = "arize"
    display_name = "Arize"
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
        if not settings.arize_api_key:
            raise ValueError("Arize requires ARIZE_API_KEY")
        self.http = HttpSource(
            base_url=settings.arize_url,
            headers={"Authorization": f"Bearer {settings.arize_api_key}"},
            timeout=settings.timeout_seconds,
            attempts=settings.retry_attempts,
            workers=request_workers,
            on_retry=on_retry,
        )
        self.page_size = min(page_size, self.maximum_page_size)
        self.lookup = JsonLookup(
            (state_dir or Path(".to-braintrust/arize")) / "source-cache.sqlite",
            self.id,
        )
        self.cache_locks: dict[str, asyncio.Lock] = {}

    async def close(self) -> None:
        try:
            await self.http.close()
        finally:
            self.lookup.close()

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        spaces = {
            str(space["id"]): space async for space in self._all_items("/v2/spaces", "spaces")
        }
        datasets = (
            [dataset async for dataset in self._all_items("/v2/datasets", "datasets")]
            if {ResourceKind.DATASET, ResourceKind.EXPERIMENT} & resources
            else []
        )
        dataset_space = {
            str(dataset["id"]): str(dataset.get("space_id") or dataset.get("spaceId") or "")
            for dataset in datasets
        }
        items = []
        if ResourceKind.LOGS in resources:
            for project in [item async for item in self._all_items("/v2/projects", "projects")]:
                space_id = str(project.get("space_id") or project.get("spaceId") or "")
                space_name = str(spaces.get(space_id, {}).get("name") or project.get("name"))
                items.append(
                    CatalogItem(
                        ResourceKind.LOGS,
                        str(project["id"]),
                        str(project["name"]),
                        str(project["id"]),
                        str(project["name"]),
                        context={"space_id": space_id, "space_name": space_name},
                    )
                )
        if ResourceKind.DATASET in resources:
            for dataset in datasets:
                space_id = dataset_space[str(dataset["id"])]
                space_name = str(spaces.get(space_id, {}).get("name") or "Arize")
                items.append(
                    CatalogItem(
                        ResourceKind.DATASET,
                        str(dataset["id"]),
                        str(dataset["name"]),
                        space_id or None,
                        space_name,
                        dataset.get("description"),
                        parse_datetime(dataset.get("created_at")),
                        {"dataset_version_id": dataset.get("latest_version_id")},
                    )
                )
        if ResourceKind.EXPERIMENT in resources:
            async for experiment in self._all_items("/v2/experiments", "experiments"):
                dataset_id = str(experiment["dataset_id"])
                space_id = dataset_space.get(dataset_id, "")
                space_name = str(spaces.get(space_id, {}).get("name") or "Arize")
                items.append(
                    CatalogItem(
                        ResourceKind.EXPERIMENT,
                        str(experiment["id"]),
                        str(experiment["name"]),
                        space_id or None,
                        space_name,
                        created_at=parse_datetime(experiment.get("created_at")),
                        context={
                            "dataset_id": dataset_id,
                            "dataset_version_id": experiment.get("dataset_version_id"),
                        },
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
            cache_key = _dataset_cache_key(
                item.id,
                item.context.get("dataset_version_id"),
            )
            if cursor in {None, START_CURSOR}:
                self.lookup.clear(cache_key)
            completed = False
            async for page in self._cursor_pages(
                f"/v2/datasets/{item.id}/examples",
                "examples",
                cursor=cursor,
                params={
                    "dataset_version_id": item.context.get("dataset_version_id"),
                },
            ):
                normalized = _normalize_items(page.items, _normalize_example)
                self.lookup.put(cache_key, normalized)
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
                        for raw in normalized
                    ),
                )
                completed = page.next_cursor is None
            if completed:
                self.lookup.mark_completed(cache_key)
            return
        if item.kind is ResourceKind.EXPERIMENT:
            dataset_id = str(item.context["dataset_id"])
            dataset_version_id = item.context.get("dataset_version_id")
            cache_key = _dataset_cache_key(dataset_id, dataset_version_id)
            await self._ensure_dataset_cache(
                dataset_id,
                dataset_version_id,
            )
            async for page in self._cursor_pages(
                f"/v2/experiments/{item.id}/runs",
                "experiment_runs",
                cursor=cursor,
            ):
                yield _map_page(
                    page,
                    (
                        event
                        for raw in page.items
                        if _in_window(
                            raw.get("start_time") or raw.get("created_at"),
                            window,
                        )
                        for event in _experiment(
                            raw,
                            self.lookup.get(cache_key, raw.get("example_id")),
                        )
                    ),
                )
            return

        if window.tags:
            raise RuntimeError(
                "Arize does not expose a portable tag filter through --tags. "
                "Use --filter with an Arize span expression instead."
            )
        body = compact(
            {
                "project_id": item.id,
                "start_time": isoformat(window.start) or EARLIEST_SPAN_TIME,
                "end_time": isoformat(window.end),
                "filter": _span_filter(window),
            }
        )
        async for page in self._cursor_pages(
            "/v2/spans",
            "spans",
            cursor=cursor,
            method="POST",
            body=body,
        ):
            yield _map_page(page, _span_page_events(page.items))

    async def _ensure_dataset_cache(
        self,
        dataset_id: str,
        dataset_version_id: Any,
    ) -> None:
        cache_key = _dataset_cache_key(dataset_id, dataset_version_id)
        locks = getattr(self, "cache_locks", None)
        if locks is None:
            locks = self.cache_locks = {}
        async with locks.setdefault(cache_key, asyncio.Lock()):
            if self.lookup.completed(cache_key):
                return
            self.lookup.clear(cache_key)
            async for page in self._cursor_pages(
                f"/v2/datasets/{dataset_id}/examples",
                "examples",
                cursor=None,
                params={"dataset_version_id": dataset_version_id},
            ):
                self.lookup.put(
                    cache_key,
                    _normalize_items(page.items, _normalize_example),
                )
            self.lookup.mark_completed(cache_key)

    async def _all_items(
        self,
        path: str,
        key: str,
    ) -> AsyncIterator[dict[str, Any]]:
        async for page in self._cursor_pages(path, key, cursor=None):
            for item in page.items:
                yield item

    async def _cursor_pages(
        self,
        path: str,
        key: str,
        *,
        cursor: str | None,
        params: dict[str, Any] | None = None,
        method: str = "GET",
        body: dict[str, Any] | None = None,
    ) -> AsyncIterator[Page]:
        current = None if cursor == START_CURSOR else cursor
        number = 1
        while True:
            query = {
                **(params or {}),
                "limit": self.page_size,
                **({"cursor": current} if current else {}),
            }
            response = await self.http.request(method, path, params=query, json=body)
            items = response.get(key) or []
            pagination = response.get("pagination") or {}
            next_cursor = pagination.get("next_cursor") or pagination.get("nextCursor")
            yield Page(
                current or START_CURSOR,
                str(next_cursor) if next_cursor else None,
                items,
                number,
            )
            if not next_cursor:
                return
            current = str(next_cursor)
            number += 1


def _experiment(
    raw: dict[str, Any],
    example: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    annotations = raw.get("annotations") or []
    scores = _measurement_values(
        raw.get("scores"),
        raw.get("evaluations"),
        annotations,
    )
    scores.update(
        _categorical_measurements(
            raw.get("scores"),
            raw.get("evaluations"),
            annotations,
        )
    )
    score_metadata = _measurement_metadata(
        raw.get("scores"),
        raw.get("evaluations"),
        annotations,
    )
    root = experiment_event(
        "arize",
        raw["id"],
        input=_first_present(raw.get("input"), raw.get("inputs"), (example or {}).get("input")),
        output=_first_present(raw.get("output"), raw.get("outputs")),
        expected=_first_present(
            raw.get("expected_output"),
            raw.get("expected"),
            (example or {}).get("expected"),
        ),
        metadata={
            **(raw.get("metadata") or {}),
            "model": raw.get("model"),
            "arize": {
                "example_id": raw.get("example_id"),
                "latency_ms": raw.get("latency_ms"),
                "evaluations": raw.get("evaluations"),
                "annotations": annotations,
            },
        },
        metrics={
            "latency": (
                raw["latency_ms"] / 1000 if isinstance(raw.get("latency_ms"), int | float) else None
            )
        },
        start=raw.get("start_time") or raw.get("created_at"),
        end=raw.get("end_time"),
        error=raw.get("error"),
    )
    return [
        root,
        *score_span_events(
            "arize",
            root,
            scores,
            score_metadata=score_metadata,
        ),
    ]


def _normalize_example(raw: dict[str, Any]) -> dict[str, Any]:
    input_keys = ("input", "inputs", "prompt", "question")
    expected_keys = (
        "expected",
        "expected_output",
        "output",
        "outputs",
        "answer",
        "label",
        "target",
    )
    input_value = next(
        (raw[key] for key in input_keys if key in raw and raw[key] is not None),
        None,
    )
    expected = next(
        (raw[key] for key in expected_keys if key in raw and raw[key] is not None),
        None,
    )
    reserved = {
        "id",
        "created_at",
        "updated_at",
        "metadata",
        *input_keys,
        *expected_keys,
    }
    remaining = {key: value for key, value in raw.items() if key not in reserved}
    if input_value is None:
        input_value = remaining or {"arize_example_id": raw["id"]}
        remaining = {}
    return compact(
        {
            "id": str(raw["id"]),
            "input": input_value,
            "expected": expected,
            "metadata": {
                **(raw.get("metadata") or {}),
                "arize_example_id": raw["id"],
                "arize_created_at": raw.get("created_at"),
                "arize_updated_at": raw.get("updated_at"),
                "extra_fields": remaining or None,
            },
            "created_at": raw.get("created_at"),
        }
    )


def _span(raw: dict[str, Any]) -> dict[str, Any]:
    context = raw.get("context") or {}
    attributes = raw.get("attributes") or {}
    trace_id = context.get("trace_id") or raw.get("trace_id")
    span_id = context.get("span_id") or raw.get("span_id")
    input_value = _first_present(
        raw.get("input"),
        attributes.get("input.value"),
        attributes.get("llm.input_messages"),
    )
    output = _first_present(
        raw.get("output"),
        attributes.get("output.value"),
        attributes.get("llm.output_messages"),
    )
    measurements = _measurement_values(
        raw.get("evaluations"),
        raw.get("annotations"),
    )
    feedback_scores = {name: value for name, value in measurements.items() if 0 <= value <= 1}
    feedback_metrics = {name: value for name, value in measurements.items() if not 0 <= value <= 1}
    metrics = {
        "prompt_tokens": attributes.get("llm.token_count.prompt"),
        "completion_tokens": attributes.get("llm.token_count.completion"),
        "tokens": attributes.get("llm.token_count.total"),
        "estimated_cost": attributes.get("llm.cost.total"),
        **feedback_metrics,
    }
    error = (
        raw.get("status_message") if str(raw.get("status_code", "")).upper() == "ERROR" else None
    )
    return span_event(
        "arize",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=raw.get("parent_id"),
        name=str(raw.get("name") or "Arize span"),
        span_type=str(raw.get("kind") or "task"),
        input=input_value,
        output=output,
        error=error,
        start=raw.get("start_time"),
        end=raw.get("end_time"),
        metrics=metrics,
        scores=feedback_scores,
        metadata={
            "model": attributes.get("llm.model_name"),
            "attributes": attributes,
            "status_code": raw.get("status_code"),
            "evaluations": raw.get("evaluations"),
            "annotations": raw.get("annotations"),
        },
    )


def _measurement_values(*collections: Any) -> dict[str, float]:
    values: dict[str, float] = {}
    for collection in collections:
        if isinstance(collection, dict):
            candidates = (
                (str(name), raw.get("score", raw.get("value")) if isinstance(raw, dict) else raw)
                for name, raw in collection.items()
            )
        elif isinstance(collection, list):
            candidates = (
                (
                    str(raw.get("name")),
                    raw.get("score", raw.get("value")),
                )
                for raw in collection
                if isinstance(raw, dict) and raw.get("name") is not None
            )
        else:
            continue
        for name, raw in candidates:
            if isinstance(raw, bool | int | float) and math.isfinite(float(raw)):
                values[name] = float(raw)
    return values


def _measurement_metadata(*collections: Any) -> dict[str, dict[str, Any]]:
    details: dict[str, dict[str, Any]] = {}
    for collection in collections:
        if isinstance(collection, dict):
            candidates = (
                (str(name), raw) for name, raw in collection.items() if isinstance(raw, dict)
            )
        elif isinstance(collection, list):
            candidates = (
                (str(raw.get("name")), raw)
                for raw in collection
                if isinstance(raw, dict) and raw.get("name") is not None
            )
        else:
            continue
        for name, raw in candidates:
            metadata = {
                str(key): value
                for key, value in raw.items()
                if key not in {"name", "score", "value"} and value is not None
            }
            if metadata:
                details[name] = metadata
    return details


def _categorical_measurements(*collections: Any) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for collection in collections:
        if isinstance(collection, dict):
            candidates = (
                (str(name), raw) for name, raw in collection.items() if isinstance(raw, dict)
            )
        elif isinstance(collection, list):
            candidates = (
                (str(raw.get("name")), raw)
                for raw in collection
                if isinstance(raw, dict) and raw.get("name") is not None
            )
        else:
            continue
        for name, raw in candidates:
            numeric = raw.get("score", raw.get("value"))
            if isinstance(numeric, bool | int | float):
                continue
            categorical = raw.get("label")
            if categorical is None:
                categorical = raw.get("text")
            if categorical is not None:
                values[name] = categorical
    return values


def _first_present(*values: Any) -> Any:
    return next((value for value in values if value is not None), None)


def _in_window(value: Any, window: Window) -> bool:
    parsed = parse_datetime(value)
    return parsed is None or (
        (window.start is None or parsed >= window.start)
        and (window.end is None or parsed < window.end)
    )


def _span_filter(window: Window) -> str | None:
    status = (
        "status_code = 'ERROR'"
        if window.has_error is True
        else "status_code != 'ERROR'"
        if window.has_error is False
        else None
    )
    if window.raw_filter and status:
        return f"({window.raw_filter}) AND {status}"
    return window.raw_filter or status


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


def _span_page_events(
    items: Iterable[dict[str, Any]],
) -> Iterable[dict[str, Any]]:
    seen: set[str] = set()
    for raw in items:
        context = raw.get("context") or {}
        trace_id = str(context.get("trace_id") or raw.get("trace_id"))
        if trace_id not in seen:
            seen.add(trace_id)
            # Arize's span-list API does not provide a trace envelope. Omitting
            # synthetic timing avoids deriving a bogus root duration from one
            # arbitrary child or source page.
            yield span_event(
                "arize",
                trace_id=trace_id,
                span_id=trace_id,
                name="Arize trace",
                metadata={"arize": {"synthetic_root": True}},
            )
        yield _span(raw)


def _dataset_cache_key(dataset_id: str, version_id: Any) -> str:
    return f"{dataset_id}@{version_id or 'latest'}"
