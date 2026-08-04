from __future__ import annotations

import asyncio
import hashlib
import json
import math
from collections.abc import AsyncIterator, Iterable
from datetime import UTC, datetime
from importlib import import_module, util
from pathlib import Path
from typing import Any

from to_braintrust.config import Settings, parse_datetime
from to_braintrust.exports import parquet_available, parquet_pages
from to_braintrust.lookup import JsonLookup
from to_braintrust.models import (
    START_CURSOR,
    Catalog,
    CatalogItem,
    ExtractionMode,
    ExtractionPlan,
    Page,
    ResourceKind,
    Window,
)
from to_braintrust.source_mapping import (
    dataset_event,
    dataset_origin,
    experiment_event,
    score_span_events,
    span_event,
    tag_list,
)
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.sources.http import HttpSource
from to_braintrust.util import compact, isoformat

EARLIEST_SPAN_TIME = "1970-01-01T00:00:00Z"
ARIZE_PUBLIC_API_URL = "https://api.arize.com"
ARIZE_FLIGHT_FINGERPRINT = "arize-flight-parquet:v1"
LIST_SPACES_MAX_PAGE_SIZE = 100
LIST_PROJECTS_MAX_PAGE_SIZE = 100
LIST_DATASETS_MAX_PAGE_SIZE = 100
LIST_EXPERIMENTS_MAX_PAGE_SIZE = 100
LIST_SPANS_MAX_PAGE_SIZE = 500
LIST_DATASET_EXAMPLES_MAX_PAGE_SIZE = 500
LIST_EXPERIMENT_RUNS_MAX_PAGE_SIZE = 500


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
        self.api_key = settings.arize_api_key
        self.arize_url = settings.arize_url
        self.state_dir = state_dir or Path(".to-braintrust/arize")
        self.lookup = JsonLookup(
            self.state_dir / "source-cache.sqlite",
            self.id,
        )
        self.cache_locks: dict[str, asyncio.Lock] = {}

    async def prepare_extraction(
        self,
        items: list[CatalogItem],
        mode: ExtractionMode,
    ) -> dict[str, ExtractionPlan]:
        bulk_ready = _flight_dependencies_available() and self.arize_url == ARIZE_PUBLIC_API_URL
        unsupported = [item for item in items if item.kind is not ResourceKind.LOGS]
        if mode is ExtractionMode.BULK and unsupported:
            kinds = ", ".join(sorted({item.kind.value for item in unsupported}))
            raise RuntimeError(
                "Arize bulk extraction is currently complete for logs only; "
                f"use --extract api when migrating {kinds}."
            )
        if mode is ExtractionMode.BULK and not bulk_ready:
            reason = (
                "custom ARIZE_URL values are not supported by the Arize Flight SDK"
                if self.arize_url != ARIZE_PUBLIC_API_URL
                else "the installed package is missing its Arize/Parquet dependencies"
            )
            raise RuntimeError(f"Arize bulk extraction is unavailable: {reason}.")

        plans = {}
        for item in items:
            use_flight = (
                item.kind is ResourceKind.LOGS and bulk_ready and mode is not ExtractionMode.API
            )
            plans[item.checkpoint_key] = (
                ExtractionPlan(
                    "flight",
                    "Arrow Flight → Parquet",
                    ARIZE_FLIGHT_FINGERPRINT,
                )
                if use_flight
                else ExtractionPlan("api", "REST API", "api:v1")
            )
        self.extraction_plans = plans
        return plans

    async def close(self) -> None:
        try:
            await self.http.close()
        finally:
            self.lookup.close()

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        spaces = {
            str(space["id"]): space
            async for space in self._all_items(
                "/v2/spaces",
                "spaces",
                maximum_page_size=LIST_SPACES_MAX_PAGE_SIZE,
            )
        }
        datasets = (
            [
                dataset
                async for dataset in self._all_items(
                    "/v2/datasets",
                    "datasets",
                    maximum_page_size=LIST_DATASETS_MAX_PAGE_SIZE,
                )
            ]
            if {ResourceKind.DATASET, ResourceKind.EXPERIMENT} & resources
            else []
        )
        dataset_space = {
            str(dataset["id"]): str(dataset.get("space_id") or dataset.get("spaceId") or "")
            for dataset in datasets
        }
        items = []
        if ResourceKind.LOGS in resources:
            for project in [
                item
                async for item in self._all_items(
                    "/v2/projects",
                    "projects",
                    maximum_page_size=LIST_PROJECTS_MAX_PAGE_SIZE,
                )
            ]:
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
            async for experiment in self._all_items(
                "/v2/experiments",
                "experiments",
                maximum_page_size=LIST_EXPERIMENTS_MAX_PAGE_SIZE,
            ):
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
                maximum_page_size=LIST_DATASET_EXAMPLES_MAX_PAGE_SIZE,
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
                maximum_page_size=LIST_EXPERIMENT_RUNS_MAX_PAGE_SIZE,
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
        if self.extraction_plan(item).transport == "flight":
            async for page in self._flight_span_pages(item, window=window, cursor=cursor):
                yield page
            return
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
            maximum_page_size=LIST_SPANS_MAX_PAGE_SIZE,
            method="POST",
            body=body,
        ):
            yield _map_page(page, _span_page_events(page.items))

    async def _flight_span_pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        if not item.context.get("space_id"):
            raise RuntimeError(
                f"Arize project {item.name!r} has no space ID in the catalog response; "
                "retry with --extract api."
            )
        start = window.start or parse_datetime(EARLIEST_SPAN_TIME)
        end = window.end or datetime.now(UTC)
        path = self._flight_cache_path(item, window)
        empty = path.with_suffix(".empty")
        if empty.exists():
            return
        if not path.exists():
            exported = await self._export_spans_to_parquet(
                path,
                space_id=str(item.context["space_id"]),
                project_name=item.name,
                start=start,
                end=end,
                where=_span_filter(window) or "",
            )
            if not exported:
                empty.touch()
                return
        async for page in parquet_pages(path, cursor=cursor, page_size=self.page_size):
            normalized = (
                raw
                for raw in (_normalize_flight_span(row) for row in page.items)
                if _in_window(raw.get("start_time"), window)
            )
            yield _map_page(page, _span_page_events(normalized))

    def _flight_cache_path(self, item: CatalogItem, window: Window) -> Path:
        identity = json.dumps(
            {
                "project": item.id,
                "space": item.context.get("space_id"),
                "start": isoformat(window.start) or EARLIEST_SPAN_TIME,
                "end": isoformat(window.end),
                "filter": _span_filter(window),
                "schema": ARIZE_FLIGHT_FINGERPRINT,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        digest = hashlib.sha256(identity).hexdigest()[:20]
        return self.state_dir / "exports" / f"logs-{digest}.parquet"

    async def _export_spans_to_parquet(
        self,
        path: Path,
        *,
        space_id: str,
        project_name: str,
        start: datetime,
        end: datetime,
        where: str,
    ) -> bool:
        arize = import_module("arize")
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_suffix(".partial.parquet")
        partial.unlink(missing_ok=True)

        def export() -> None:
            client = arize.ArizeClient(api_key=self.api_key, max_past_years=100)
            client.spans.export_to_parquet(
                path=str(partial),
                space_id=space_id,
                project_name=project_name,
                start_time=start,
                end_time=end,
                where=where,
                # The Flight service caps stream chunks at 5,000 rows.
                stream_chunk_size=min(max(self.page_size, 1_000), 5_000),
            )

        try:
            await asyncio.to_thread(export)
            if not partial.exists():
                return False
            partial.replace(path)
            return True
        except BaseException:
            partial.unlink(missing_ok=True)
            raise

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
                maximum_page_size=LIST_DATASET_EXAMPLES_MAX_PAGE_SIZE,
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
        *,
        maximum_page_size: int,
    ) -> AsyncIterator[dict[str, Any]]:
        async for page in self._cursor_pages(
            path,
            key,
            cursor=None,
            maximum_page_size=maximum_page_size,
        ):
            for item in page.items:
                yield item

    async def _cursor_pages(
        self,
        path: str,
        key: str,
        *,
        cursor: str | None,
        maximum_page_size: int,
        params: dict[str, Any] | None = None,
        method: str = "GET",
        body: dict[str, Any] | None = None,
    ) -> AsyncIterator[Page]:
        current = None if cursor == START_CURSOR else cursor
        number = 1
        while True:
            query = {
                **(params or {}),
                "limit": min(self.page_size, maximum_page_size),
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
        origin=dataset_origin("arize", raw.get("example_id")),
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
        tags=_span_tags(attributes),
        metadata={
            "model": attributes.get("llm.model_name"),
            "attributes": attributes,
            "status_code": raw.get("status_code"),
            "evaluations": raw.get("evaluations"),
            "annotations": raw.get("annotations"),
        },
    )


def _span_tags(attributes: dict[str, Any]) -> Any:
    """Read OpenInference span tags, whichever shape Arize returns them in.

    `tag.tags` arrives JSON-encoded, and Arize surfaces nested attributes both
    flattened and nested depending on the endpoint and export format.
    """
    nested = attributes.get("tag")
    return tag_list(
        attributes.get("tag.tags"),
        attributes.get("attributes.tag.tags"),
        nested.get("tags") if isinstance(nested, dict) else None,
    )


def _flight_dependencies_available() -> bool:
    return util.find_spec("arize") is not None and parquet_available()


def _normalize_flight_span(row: dict[str, Any]) -> dict[str, Any]:
    """Convert Arize's flattened Flight columns to the REST span shape."""
    attributes = dict(row.get("attributes") or {})
    evaluations: dict[str, dict[str, Any]] = {}
    annotations: dict[str, dict[str, Any]] = {}
    for key, value in row.items():
        if value is None:
            continue
        if key.startswith("attributes."):
            attributes[key.removeprefix("attributes.")] = value
        elif key.startswith("eval."):
            _put_measurement_column(evaluations, key.removeprefix("eval."), value)
        elif key.startswith("annotation."):
            _put_measurement_column(annotations, key.removeprefix("annotation."), value)

    for key in ("input.value", "output.value", "llm.input_messages", "llm.output_messages"):
        if key in attributes:
            attributes[key] = _parse_export_value(attributes[key])

    return compact(
        {
            "context": {
                "trace_id": _row_value(row, "context.trace_id", "trace_id"),
                "span_id": _row_value(row, "context.span_id", "span_id"),
            },
            "parent_id": _row_value(row, "parent_id", "parent_span_id", "span.parent_id"),
            "name": _row_value(row, "name", "span.name"),
            "kind": _row_value(row, "kind", "span_kind", "span.kind"),
            "status_code": _row_value(row, "status_code", "span.status_code"),
            "status_message": _row_value(row, "status_message", "span.status_message"),
            "start_time": _parse_export_time(_row_value(row, "start_time", "span.start_time")),
            "end_time": _parse_export_time(_row_value(row, "end_time", "span.end_time")),
            "attributes": attributes,
            "evaluations": evaluations or None,
            "annotations": annotations or None,
        }
    )


def _put_measurement_column(
    measurements: dict[str, dict[str, Any]],
    column: str,
    value: Any,
) -> None:
    name, separator, field = column.rpartition(".")
    if not separator:
        measurements.setdefault(column, {})["value"] = value
        return
    measurements.setdefault(name, {})[field] = value


def _row_value(row: dict[str, Any], *keys: str) -> Any:
    return next((row[key] for key in keys if row.get(key) is not None), None)


def _parse_export_value(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return value


def _parse_export_time(value: Any) -> Any:
    if not isinstance(value, int | float):
        return value
    magnitude = abs(value)
    divisor = (
        1_000_000_000
        if magnitude >= 100_000_000_000_000_000
        else 1_000_000
        if magnitude >= 100_000_000_000_000
        else 1_000
        if magnitude >= 100_000_000_000
        else 1
    )
    return datetime.fromtimestamp(value / divisor, tz=UTC)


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
