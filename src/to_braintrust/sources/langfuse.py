from __future__ import annotations

import base64
import json
import math
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import Any

import httpx

from to_braintrust.config import Settings, parse_datetime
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

EARLIEST_EXPERIMENT_TIME = "1970-01-01T00:00:00Z"
EXPERIMENT_PAGE_SIZE = 100


@registry.register
class LangfuseConnector(SourceConnector):
    id = "langfuse"
    display_name = "Langfuse"
    default_page_size = 1000
    maximum_page_size = 1000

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
        if not settings.langfuse_public_key or not settings.langfuse_secret_key:
            raise ValueError("Langfuse requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY")
        token = base64.b64encode(
            f"{settings.langfuse_public_key}:{settings.langfuse_secret_key}".encode()
        ).decode()
        self.http = HttpSource(
            base_url=settings.langfuse_base_url,
            headers={"Authorization": f"Basic {token}"},
            timeout=settings.timeout_seconds,
            attempts=settings.retry_attempts,
            workers=request_workers,
            on_retry=on_retry,
        )
        self.page_size = min(page_size, self.maximum_page_size)
        self.project_id: str | None = None
        self.project_name: str | None = None

    async def close(self) -> None:
        await self.http.close()

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        projects_response = await self.http.request("GET", "/api/public/projects")
        projects = _items(projects_response, "data", "projects")
        if projects:
            project = projects[0]
            self.project_id = str(project.get("id") or "langfuse-project")
            self.project_name = str(project.get("name") or "Langfuse")
        else:
            self.project_id = "langfuse-project"
            self.project_name = "Langfuse"

        items = []
        if ResourceKind.LOGS in resources:
            items.append(
                CatalogItem(
                    ResourceKind.LOGS,
                    self.project_id,
                    self.project_name,
                    self.project_id,
                    self.project_name,
                )
            )
        if ResourceKind.DATASET in resources:
            async for raw in self._all_page_items("/api/public/v2/datasets"):
                items.append(
                    CatalogItem(
                        ResourceKind.DATASET,
                        str(raw["id"]),
                        str(raw["name"]),
                        self.project_id,
                        self.project_name,
                        raw.get("description"),
                        context={"dataset_name": raw["name"]},
                    )
                )
        if ResourceKind.EXPERIMENT in resources:
            try:
                async for raw in self._all_cursor_items(
                    "/api/public/experiments",
                    params={
                        "fromStartTime": EARLIEST_EXPERIMENT_TIME,
                        # Catalog discovery needs only identity and dataset
                        # linkage; scores are fetched with the selected items.
                        "fields": "core",
                    },
                    limit=EXPERIMENT_PAGE_SIZE,
                ):
                    items.append(
                        CatalogItem(
                            ResourceKind.EXPERIMENT,
                            str(raw["id"]),
                            str(raw.get("name") or raw["id"]),
                            self.project_id,
                            self.project_name,
                            raw.get("description"),
                            parse_datetime(raw.get("startTime") or raw.get("createdAt")),
                            {"dataset_id": raw.get("datasetId")},
                        )
                    )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    raise
                raise RuntimeError(
                    "Langfuse experiment migration requires Langfuse v4's "
                    "bulk Experiments API. On self-hosted v3, select only "
                    "--resources datasets,logs or upgrade the instance."
                ) from exc
        return Catalog(tuple(items))

    async def pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        if item.kind is ResourceKind.DATASET:
            async for page in self._numbered_pages(
                "/api/public/dataset-items",
                cursor=cursor,
                params={"datasetName": item.context.get("dataset_name") or item.name},
            ):
                yield _map_page(
                    page,
                    (
                        dataset_event(
                            self.id,
                            raw["id"],
                            input=raw.get("input"),
                            expected=raw.get("expectedOutput"),
                            metadata=raw.get("metadata"),
                            created_at=raw.get("createdAt"),
                        )
                        for raw in page.items
                    ),
                )
            return
        if item.kind is ResourceKind.EXPERIMENT:
            async for page in self._cursor_pages(
                "/api/public/experiment-items",
                cursor=cursor,
                params={
                    "experimentId": item.id,
                    "fields": ("core,dataset,io,metadata,itemMetadata,experimentMetadata,scores"),
                    "scoreLimit": 50,
                    "fromStartTime": isoformat(window.start) or EARLIEST_EXPERIMENT_TIME,
                    "toStartTime": isoformat(window.end),
                },
                limit=EXPERIMENT_PAGE_SIZE,
            ):
                yield _map_page(
                    page,
                    (event for raw in page.items for event in _experiment(raw)),
                )
            return

        async for page in self._log_pages(cursor=cursor, window=window):
            yield page

    async def _log_pages(
        self,
        *,
        cursor: str | None,
        window: Window,
    ) -> AsyncIterator[Page]:
        phase, phase_cursor = _phase_cursor(cursor)
        page_number = 1
        if phase == "observations":
            async for page in self._observation_pages(
                cursor=phase_cursor,
                window=window,
            ):
                next_cursor = (
                    f"observations:{page.next_cursor}" if page.next_cursor else "scores:__start__"
                )
                yield Page(
                    f"observations:{page.cursor}",
                    next_cursor,
                    _observation_page_events(page.items, window),
                    page_number,
                    page.total,
                    source_count=page.count,
                )
                page_number += 1
            phase_cursor = None

        params = compact(
            {
                "fromTimestamp": isoformat(window.start),
                "toTimestamp": isoformat(window.end),
            }
        )
        try:
            async for page in self._cursor_pages(
                "/api/public/v3/scores",
                cursor=phase_cursor,
                params={**params, "fields": "details,subject"},
                limit=100,
            ):
                yield Page(
                    f"scores:{page.cursor}",
                    f"scores:{page.next_cursor}" if page.next_cursor else None,
                    (event for raw in page.items if (event := _score(raw)) is not None),
                    page_number,
                    page.total,
                    source_count=page.count,
                )
                page_number += 1
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 404:
                raise

    async def _observation_pages(
        self,
        *,
        cursor: str | None,
        window: Window,
    ) -> AsyncIterator[Page]:
        params = compact(
            {
                "fields": ("core,basic,time,io,metadata,model,usage,prompt,metrics,trace_context"),
                "fromStartTime": isoformat(window.start),
                "toStartTime": isoformat(window.end),
                "filter": window.raw_filter,
            }
        )
        try:
            async for page in self._cursor_pages(
                "/api/public/v2/observations",
                cursor=cursor,
                params=params,
            ):
                yield page
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 404:
                raise
            # Langfuse v3 self-hosted compatibility.
            unsupported = []
            if window.tags:
                unsupported.append("--tags")
            if window.raw_filter:
                unsupported.append("--filter")
            if unsupported:
                raise RuntimeError(
                    f"Langfuse {' and '.join(unsupported)} log filtering requires "
                    "the v2 Observations API available in Langfuse v4. Remove "
                    "the filter or upgrade the instance."
                ) from exc
            async for page in self._numbered_pages(
                "/api/public/observations",
                cursor=cursor,
                # The v1 endpoint returns complete observations and does not
                # accept v2 field groups.
                params={name: value for name, value in params.items() if name != "fields"},
            ):
                yield page

    async def _all_page_items(self, path: str) -> AsyncIterator[dict[str, Any]]:
        async for page in self._numbered_pages(path, cursor=None):
            for item in page.items:
                yield item

    async def _all_cursor_items(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        async for page in self._cursor_pages(
            path,
            cursor=None,
            params=params,
            limit=limit,
        ):
            for item in page.items:
                yield item

    async def _numbered_pages(
        self,
        path: str,
        *,
        cursor: str | None,
        params: dict[str, Any] | None = None,
    ) -> AsyncIterator[Page]:
        page_number = int(1 if cursor in {None, START_CURSOR} else cursor)
        while True:
            response = await self.http.request(
                "GET",
                path,
                params={
                    **(params or {}),
                    "page": page_number,
                    # Langfuse's numbered v1/dataset endpoints cap pages at 100.
                    "limit": min(self.page_size, 100),
                },
            )
            data = _items(response, "data", "items")
            meta = _meta(response)
            raw_total_pages = meta.get("totalPages") or meta.get("total_pages")
            total_pages = int(raw_total_pages) if raw_total_pages is not None else None
            has_more = (
                page_number < total_pages
                if total_pages is not None
                else len(data) == min(self.page_size, 100)
            )
            yield Page(
                str(page_number),
                str(page_number + 1) if has_more else None,
                data,
                page_number,
                _integer(meta.get("totalItems") or meta.get("total_items")),
            )
            if not has_more:
                return
            page_number += 1

    async def _cursor_pages(
        self,
        path: str,
        *,
        cursor: str | None,
        params: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[Page]:
        current = None if cursor == START_CURSOR else cursor
        number = 1
        while True:
            response = await self.http.request(
                "GET",
                path,
                params={
                    **(params or {}),
                    "limit": limit or self.page_size,
                    **({"cursor": current} if current else {}),
                },
            )
            data = _items(response, "data", "items", "observations")
            meta = _meta(response)
            next_cursor = meta.get("cursor") or meta.get("nextCursor") or meta.get("next_cursor")
            yield Page(
                current or START_CURSOR,
                str(next_cursor) if next_cursor else None,
                data,
                number,
                _integer(meta.get("totalItems") or meta.get("total_items")),
            )
            if not next_cursor:
                return
            current = str(next_cursor)
            number += 1


def _experiment(raw: dict[str, Any]) -> list[dict[str, Any]]:
    scores, score_metadata = _score_values(raw.get("scores"))
    root = experiment_event(
        "langfuse",
        raw["id"],
        input=_parse_json(raw.get("input")),
        output=_parse_json(raw.get("output")),
        expected=_parse_json(raw.get("expectedOutput")),
        metadata={
            **(raw.get("metadata") or {}),
            "langfuse": {
                "trace_id": raw.get("traceId"),
                "experiment_id": raw.get("experimentId"),
                "experiment_name": raw.get("experimentName"),
                "experiment_item_id": raw.get("experimentItemId"),
                "experiment_dataset_id": raw.get("experimentDatasetId"),
                "experiment_item_version": raw.get("experimentItemVersion"),
                "environment": raw.get("environment"),
                "level": raw.get("level"),
                "item_metadata": raw.get("experimentItemMetadata"),
                "experiment_metadata": raw.get("experimentMetadata"),
                "experiment_description": raw.get("experimentDescription"),
            },
        },
        start=raw.get("startTime"),
        end=raw.get("endTime"),
        error=raw.get("error")
        or (
            raw.get("statusMessage") or "Langfuse experiment item level ERROR"
            if str(raw.get("level", "")).upper() == "ERROR"
            else None
        ),
    )
    return [
        root,
        *score_span_events(
            "langfuse",
            root,
            scores,
            score_metadata=score_metadata,
        ),
    ]


def _observation(raw: dict[str, Any], trace_id: str) -> dict[str, Any]:
    usage = (
        raw.get("usageDetails")
        or raw.get("usage")
        or compact(
            {
                "input": raw.get("inputUsage"),
                "output": raw.get("outputUsage"),
                "total": raw.get("totalUsage"),
            }
        )
    )
    cost = raw.get("costDetails") or {}
    metrics = _usage_metrics(usage)
    input_cost = _number(cost.get("input", raw.get("inputCost")))
    output_cost = _number(cost.get("output", raw.get("outputCost")))
    total_cost = _number(cost.get("total", raw.get("totalCost")))
    if input_cost is not None:
        metrics["prompt_cost"] = input_cost
    if output_cost is not None:
        metrics["completion_cost"] = output_cost
    if total_cost is not None:
        metrics["estimated_cost"] = total_cost
    latency = _number(raw.get("latency"))
    time_to_first_token = _number(raw.get("timeToFirstToken"))
    if latency is not None:
        metrics["latency"] = latency
    if time_to_first_token is not None:
        metrics["time_to_first_token"] = time_to_first_token
    return span_event(
        "langfuse",
        trace_id=trace_id,
        span_id=raw["id"],
        parent_span_id=raw.get("parentObservationId"),
        name=str(raw.get("name") or raw.get("type") or "Langfuse observation"),
        span_type=str(raw.get("type") or "task"),
        input=_parse_json(raw.get("input")),
        output=_parse_json(raw.get("output")),
        error=raw.get("statusMessage") if str(raw.get("level", "")).upper() == "ERROR" else None,
        start=raw.get("startTime"),
        end=raw.get("endTime"),
        metrics=metrics,
        metadata={
            "model": raw.get("providedModelName") or raw.get("model"),
            "model_parameters": raw.get("modelParameters"),
            "level": raw.get("level"),
            "environment": raw.get("environment"),
            "version": raw.get("version"),
            "user_id": raw.get("userId"),
            "session_id": raw.get("sessionId"),
            "tags": raw.get("tags"),
            "release": raw.get("release"),
            "prompt_id": raw.get("promptId"),
            "prompt_name": raw.get("promptName"),
            "prompt_version": raw.get("promptVersion"),
            **(raw.get("metadata") or {}),
        },
    )


def _items(response: Any, *keys: str) -> list[dict[str, Any]]:
    if isinstance(response, list):
        return list(response)
    for key in keys:
        value = response.get(key)
        if isinstance(value, list):
            return value
    return []


def _meta(response: Any) -> dict[str, Any]:
    if not isinstance(response, dict):
        return {}
    return response.get("meta") or response.get("pagination") or {}


def _integer(value: Any) -> int | None:
    return int(value) if value is not None else None


def _map_page(page: Page, items: Iterable[dict[str, Any]]) -> Page:
    return Page(
        page.cursor,
        page.next_cursor,
        items,
        page.number,
        page.total,
        source_count=page.count,
    )


def _observation_page_events(
    items: Iterable[dict[str, Any]],
    window: Window,
) -> Iterable[dict[str, Any]]:
    seen: set[str] = set()
    for raw in items:
        if not _selected_observation(raw, window):
            continue
        trace_id = str(raw.get("traceId") or raw.get("trace_id") or raw["id"])
        if trace_id not in seen:
            seen.add(trace_id)
            # The observations endpoint has no authoritative trace envelope.
            # Child timing remains exact; synthetic roots intentionally omit it.
            yield span_event(
                "langfuse",
                trace_id=trace_id,
                span_id=trace_id,
                name=str(raw.get("traceName") or "Langfuse trace"),
                metadata={
                    "tags": raw.get("tags"),
                    "release": raw.get("release"),
                    "user_id": raw.get("userId"),
                    "session_id": raw.get("sessionId"),
                    "langfuse": {"synthetic_root": True},
                },
            )
        yield _observation(raw, trace_id)


def _selected_observation(raw: dict[str, Any], window: Window) -> bool:
    has_error = str(raw.get("level", "")).upper() == "ERROR"
    if window.has_error is not None and has_error is not window.has_error:
        return False
    if window.tags:
        tags = set(raw.get("tags") or (raw.get("metadata") or {}).get("tags") or ())
        if not set(window.tags) <= tags:
            return False
    return True


def _phase_cursor(cursor: str | None) -> tuple[str, str | None]:
    if not cursor:
        return "observations", None
    phase, _, value = cursor.partition(":")
    return phase, None if value == "__start__" else value


def _usage_metrics(usage: dict[str, Any]) -> dict[str, Any]:
    metrics = {
        str(name): number for name, value in usage.items() if (number := _number(value)) is not None
    }
    prompt = usage.get(
        "prompt_tokens",
        usage.get("input_tokens", usage.get("input")),
    )
    completion = usage.get(
        "completion_tokens",
        usage.get("output_tokens", usage.get("output")),
    )
    total = usage.get("total_tokens", usage.get("total"))
    if prompt is not None:
        metrics["prompt_tokens"] = prompt
    if completion is not None:
        metrics["completion_tokens"] = completion
    if total is not None:
        metrics["tokens"] = total
    elif isinstance(prompt, int | float) and isinstance(completion, int | float):
        metrics["tokens"] = prompt + completion
    return metrics


def _score(raw: dict[str, Any]) -> dict[str, Any] | None:
    subject = raw.get("subject") or {}
    subject_kind = str(subject.get("kind") or "").lower()
    if subject_kind == "observation":
        trace_id = subject.get("traceId")
        parent_span_id = subject.get("id")
    elif subject_kind == "trace":
        trace_id = subject.get("id")
        parent_span_id = None
    else:
        # Experiment scores are migrated with experiment items. Session scores
        # do not have a Braintrust trace destination.
        return None
    name = raw.get("name")
    value = raw.get("value")
    number = _number(value)
    if isinstance(value, bool):
        number = float(value)
    if not trace_id or not name:
        return None
    score_id = raw.get("id") or f"{trace_id}:{name}"
    event = span_event(
        "langfuse",
        trace_id=trace_id,
        span_id=f"score:{score_id}",
        parent_span_id=parent_span_id,
        name=str(name),
        span_type="score",
        output={"value": value},
        scores=({str(name): number} if number is not None and 0 <= number <= 1 else None),
        metrics=({str(name): number} if number is not None and not 0 <= number <= 1 else None),
        start=raw.get("timestamp") or raw.get("createdAt"),
        metadata={
            "comment": raw.get("comment"),
            "data_type": raw.get("dataType"),
            "source": raw.get("source"),
            "score_metadata": raw.get("metadata"),
            "subject": subject,
        },
    )
    event["span_attributes"] = {
        "name": str(name),
        "type": "score",
        "purpose": "scorer",
    }
    return event


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _score_values(value: Any) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    scores: dict[str, Any] = {}
    metadata: dict[str, dict[str, Any]] = {}
    if isinstance(value, list):
        candidates = (
            (str(item.get("name")), item)
            for item in value
            if isinstance(item, dict) and item.get("name") is not None
        )
    elif isinstance(value, dict):
        candidates = (
            (
                str(name),
                item if isinstance(item, dict) else {"value": item},
            )
            for name, item in value.items()
        )
    else:
        return scores, metadata
    for name, item in candidates:
        scores[name] = item.get("value", item.get("score"))
        details = {
            str(key): raw
            for key, raw in item.items()
            if key not in {"name", "value", "score"} and raw is not None
        }
        if details:
            metadata[name] = details
    return scores, metadata


def _parse_json(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value
