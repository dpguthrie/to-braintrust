from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import shutil
from collections import OrderedDict
from collections.abc import AsyncIterator, Iterable
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from to_braintrust.config import Settings, parse_datetime
from to_braintrust.exports import parquet_dataset_pages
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

# Not the Unix epoch: Langfuse fails to bind a zero millisecond value to its
# ClickHouse DateTime64(3) parameter and answers 500, which would take out
# experiment discovery entirely. One day later is equally far before any real
# data and binds cleanly.
EARLIEST_EXPERIMENT_TIME = "1970-01-02T00:00:00Z"
EXPERIMENT_PAGE_SIZE = 100
LANGFUSE_BLOB_FINGERPRINT = "langfuse-blob-manifests:v1"
LANGFUSE_REQUIRED_EXPORT_GROUPS = {
    "core",
    "basic",
    "time",
    "io",
    "metadata",
    "model",
    "usage",
    "metrics",
    "trace_context",
}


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
        self.state_dir = state_dir or Path(".to-braintrust/langfuse")
        self.blob_export_uri = settings.langfuse_blob_export_uri
        self.project_id: str | None = None
        self.project_name: str | None = None

    async def prepare_extraction(
        self,
        items: list[CatalogItem],
        mode: ExtractionMode,
    ) -> dict[str, ExtractionPlan]:
        unsupported = [item for item in items if item.kind is not ResourceKind.LOGS]
        if mode is ExtractionMode.BULK and unsupported:
            kinds = ", ".join(sorted({item.kind.value for item in unsupported}))
            raise RuntimeError(
                "Langfuse blob export does not contain complete dataset or experiment "
                f"records; use --extract api when migrating {kinds}."
            )

        integration = None
        if mode is not ExtractionMode.API and any(item.kind is ResourceKind.LOGS for item in items):
            try:
                integration = await self._blob_integration()
                if integration and not await asyncio.to_thread(
                    _can_read_blob_integration, integration
                ):
                    integration = None
            except Exception:
                if mode is ExtractionMode.BULK:
                    raise
                integration = None
        if mode is ExtractionMode.BULK and integration is None:
            raise RuntimeError(
                "Langfuse bulk extraction requires an enabled Parquet enriched-observation "
                "export and local list/read access to its blob prefix."
            )

        self.blob_integration = integration
        plans = {}
        for item in items:
            use_blob = item.kind is ResourceKind.LOGS and integration is not None
            plans[item.checkpoint_key] = (
                ExtractionPlan(
                    "blob",
                    "blob manifests + API gap fill",
                    LANGFUSE_BLOB_FINGERPRINT,
                )
                if use_blob
                else ExtractionPlan("api", "REST API", "api:v1")
            )
        self.extraction_plans = plans
        return plans

    async def _blob_integration(self) -> dict[str, Any] | None:
        if self.blob_export_uri:
            return {
                "projectId": self.project_id,
                "rootUri": self.blob_export_uri,
                "enabled": True,
                "fileType": "PARQUET",
                "exportSource": "OBSERVATIONS_V2",
                "exportFieldGroups": sorted(LANGFUSE_REQUIRED_EXPORT_GROUPS),
                "createdAt": "2026-04-01T00:00:00Z",
            }
        response = await self.http.request("GET", "/api/public/integrations/blob-storage")
        integrations = _items(response, "data", "integrations")
        candidates = [
            integration
            for integration in integrations
            if str(integration.get("projectId")) == str(self.project_id)
            and _supported_blob_integration(integration)
        ]
        return candidates[0] if len(candidates) == 1 else None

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

        if self.extraction_plan(item).transport == "blob":
            async for page in self._blob_log_pages(item, cursor=cursor, window=window):
                yield page
            return
        async for page in self._log_pages(cursor=cursor, window=window):
            yield page

    async def _log_pages(
        self,
        *,
        cursor: str | None,
        window: Window,
        roots: _TraceRoots | None = None,
    ) -> AsyncIterator[Page]:
        roots = roots if roots is not None else _TraceRoots()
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
                    _observation_page_events(page.items, window, roots),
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

    async def _blob_log_pages(
        self,
        item: CatalogItem,
        *,
        cursor: str | None,
        window: Window,
    ) -> AsyncIterator[Page]:
        integration = getattr(self, "blob_integration", None)
        if not integration:
            raise RuntimeError("Langfuse blob integration was not prepared")
        if window.raw_filter:
            async for page in self._log_pages(cursor=cursor, window=window):
                yield page
            return

        export_dir = self._blob_export_dir(item, window)
        bundle = await asyncio.to_thread(
            _prepare_blob_bundle,
            integration,
            item.id,
            window,
            export_dir,
        )
        coverage_start = bundle.get("coverage_start")
        coverage_end = bundle.get("coverage_end")
        observations = bundle.get("observations") or []
        scores = bundle.get("scores") or []
        phases: list[tuple[str, Any]] = []
        if coverage_start is None or coverage_end is None:
            phases.append(("api", window))
        else:
            if window.start is None or window.start < coverage_start:
                phases.append(
                    (
                        "head",
                        Window(
                            window.start,
                            coverage_start,
                            window.tags,
                            window.has_error,
                        ),
                    )
                )
            if observations:
                phases.append(("observations", observations))
            if scores:
                phases.append(("scores", scores))
            if window.end is None or coverage_end < window.end:
                phases.append(
                    (
                        "tail",
                        Window(
                            coverage_end,
                            window.end,
                            window.tags,
                            window.has_error,
                        ),
                    )
                )

        phase_name, nested_cursor = _decode_blob_cursor(cursor)
        start_index = next(
            (index for index, (name, _) in enumerate(phases) if name == phase_name),
            0,
        )
        page_number = 1
        legacy_milliseconds = _legacy_blob_milliseconds(integration)
        roots = _TraceRoots()
        for index in range(start_index, len(phases)):
            name, payload = phases[index]
            current_cursor = nested_cursor if index == start_index else None
            next_phase = phases[index + 1][0] if index + 1 < len(phases) else None
            if name in {"api", "head", "tail"}:
                pages = self._log_pages(cursor=current_cursor, window=payload, roots=roots)
            else:
                parquet = parquet_dataset_pages(
                    payload,
                    cursor=current_cursor,
                    page_size=self.page_size,
                )
                if name == "observations":
                    pages = (
                        _map_page(
                            page,
                            _observation_page_events(
                                (
                                    _normalize_blob_observation(row, legacy_milliseconds)
                                    for row in page.items
                                ),
                                window,
                                roots,
                            ),
                        )
                        async for page in parquet
                    )
                else:
                    pages = (
                        _map_page(
                            page,
                            (
                                event
                                for row in page.items
                                if (event := _blob_score_event(row, window)) is not None
                            ),
                        )
                        async for page in parquet
                    )
            async for page in pages:
                next_cursor = (
                    _encode_blob_cursor(name, page.next_cursor)
                    if page.next_cursor
                    else _encode_blob_cursor(next_phase, None)
                    if next_phase
                    else None
                )
                yield Page(
                    _encode_blob_cursor(name, page.cursor),
                    next_cursor,
                    page.items,
                    page_number,
                    page.total,
                    source_count=page.count,
                )
                page_number += 1
            nested_cursor = None

    def _blob_export_dir(self, item: CatalogItem, window: Window) -> Path:
        identity = json.dumps(
            {
                "project": item.id,
                "start": isoformat(window.start),
                "end": isoformat(window.end),
                "tags": window.tags,
                "has_error": window.has_error,
                "schema": LANGFUSE_BLOB_FINGERPRINT,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        digest = hashlib.sha256(identity).hexdigest()[:20]
        return self.state_dir / "exports" / f"logs-{digest}"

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
        # `experimentItemId` is the dataset item, not the experiment item's own
        # row; `id` is the observation id.
        origin=dataset_origin("langfuse", raw.get("experimentItemId")),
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


class _TraceRoots:
    """Remember, per trace, which synthetic-root fields have been written.

    Langfuse only guarantees trace attributes (name, tags, user, session,
    release) on the observation where the app set them. Python SDK v3's
    `update_trace`, for example, writes them onto a single span, and that span
    rarely arrives first. Roots are therefore written as merges: the first
    sighting creates the root, and later observations that carry a field the
    root still lacks add just that field. Fields never repeat, so traces whose
    SDK copies attributes onto every observation still get one root row.

    Bounded so memory stays flat on large projects. Langfuse returns a trace's
    observations close together, so evicting old traces costs nothing in
    practice; an evicted trace seen again only re-sends its placeholder root.
    """

    def __init__(self, limit: int = 200_000) -> None:
        self.limit = limit
        self._written: OrderedDict[str, set[str]] = OrderedDict()

    def get(self, trace_id: str) -> set[str] | None:
        written = self._written.get(trace_id)
        if written is not None:
            self._written.move_to_end(trace_id)
        return written

    def add(self, trace_id: str, fields: set[str]) -> None:
        self._written[trace_id] = fields
        if len(self._written) > self.limit:
            self._written.popitem(last=False)


def _trace_fields(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        name: value
        for name, value in {
            "name": raw.get("traceName"),
            "tags": tag_list(raw.get("tags")),
            "release": raw.get("release"),
            "user_id": raw.get("userId"),
            "session_id": raw.get("sessionId"),
        }.items()
        if value not in (None, "")
    }


def _root_event(trace_id: str, fields: dict[str, Any], *, placeholder: bool) -> dict[str, Any]:
    # The observations endpoint has no authoritative trace envelope.
    # Child timing remains exact; synthetic roots intentionally omit it.
    event = span_event(
        "langfuse",
        trace_id=trace_id,
        span_id=trace_id,
        name=str(fields.get("name") or "Langfuse trace"),
        # Langfuse tags belong to the trace, so they land once on the root
        # rather than being repeated on every span in the trace.
        tags=fields.get("tags"),
        metadata={
            "release": fields.get("release"),
            "user_id": fields.get("user_id"),
            "session_id": fields.get("session_id"),
            "langfuse": {"synthetic_root": True},
        },
    )
    if not placeholder and "name" not in fields:
        # Never overwrite a real trace name with the placeholder.
        del event["span_attributes"]["name"]
    event["_is_merge"] = True
    return event


def _observation_page_events(
    items: Iterable[dict[str, Any]],
    window: Window,
    roots: _TraceRoots | None = None,
) -> Iterable[dict[str, Any]]:
    roots = roots if roots is not None else _TraceRoots()
    for raw in items:
        if not _selected_observation(raw, window):
            continue
        trace_id = str(raw.get("traceId") or raw.get("trace_id") or raw["id"])
        fields = _trace_fields(raw)
        written = roots.get(trace_id)
        if written is None:
            roots.add(trace_id, set(fields))
            yield _root_event(trace_id, fields, placeholder=True)
        else:
            missing = {name: value for name, value in fields.items() if name not in written}
            if missing:
                written.update(missing)
                yield _root_event(trace_id, missing, placeholder=False)
        yield _observation(raw, trace_id)


def _selected_observation(raw: dict[str, Any], window: Window) -> bool:
    started = parse_datetime(raw.get("startTime") or raw.get("start_time"))
    if started is not None and (
        (window.start is not None and started < window.start)
        or (window.end is not None and started >= window.end)
    ):
        return False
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


def _encode_blob_cursor(phase: str | None, cursor: str | None) -> str:
    return f"lfb1:{phase}:{cursor or START_CURSOR}"


def _decode_blob_cursor(cursor: str | None) -> tuple[str, str | None]:
    if cursor in {None, START_CURSOR}:
        return "", None
    try:
        prefix, phase, nested = str(cursor).split(":", 2)
        if prefix != "lfb1" or not phase:
            raise ValueError
        return phase, None if nested == START_CURSOR else nested
    except ValueError as exc:
        raise RuntimeError(f"Invalid Langfuse blob cursor: {cursor!r}") from exc


def _supported_blob_integration(integration: dict[str, Any]) -> bool:
    groups = set(integration.get("exportFieldGroups") or [])
    return (
        integration.get("enabled") is True
        and str(integration.get("fileType") or "").upper() == "PARQUET"
        and str(integration.get("exportSource") or "").upper()
        in {"OBSERVATIONS_V2", "LEGACY_TRACES_AND_ENRICHED_OBSERVATIONS"}
        and (not groups or groups >= LANGFUSE_REQUIRED_EXPORT_GROUPS)
    )


def _can_read_blob_integration(integration: dict[str, Any]) -> bool:
    try:
        filesystem, root, _ = _blob_filesystem(integration)
        fs = import_module("pyarrow.fs")
        project_id = str(integration["projectId"])
        manifest_root = f"{root.rstrip('/')}/{project_id}/manifests"
        filesystem.get_file_info(fs.FileSelector(manifest_root, recursive=False))
        return True
    except Exception:
        return False


def _prepare_blob_bundle(
    integration: dict[str, Any],
    project_id: str,
    window: Window,
    local_dir: Path,
) -> dict[str, Any]:
    filesystem, root, anchor = _blob_filesystem(integration)
    fs = import_module("pyarrow.fs")
    manifest_root = f"{root.rstrip('/')}/{project_id}/manifests"
    manifest_infos = filesystem.get_file_info(fs.FileSelector(manifest_root, recursive=False))
    manifests = []
    for info in manifest_infos:
        if info.type != fs.FileType.File or not info.path.endswith(".json"):
            continue
        with filesystem.open_input_file(info.path) as source:
            manifest = json.loads(source.read().decode())
        minimum, maximum = _manifest_window(manifest)
        if minimum is None or maximum is None or not _windows_overlap(minimum, maximum, window):
            continue
        manifests.append((minimum, maximum, manifest))

    if not manifests:
        return {"observations": [], "scores": []}
    local_dir.mkdir(parents=True, exist_ok=True)
    table_paths: dict[str, list[Path]] = {"observations": [], "scores": []}
    seen_keys = set()
    for _, _, manifest in sorted(manifests, key=lambda item: item[0]):
        for file in manifest.get("files") or []:
            table = str(file.get("table") or "").lower()
            if table not in {"observations_v2", "scores"}:
                continue
            if str(file.get("format") or "parquet").lower() != "parquet":
                continue
            key = str(file.get("key") or "")
            if not key or key in seen_keys:
                continue
            seen_keys.add(key)
            remote_path = _resolve_blob_key(key, root, anchor)
            digest = hashlib.sha256(key.encode()).hexdigest()[:24]
            local_path = local_dir / f"{table}-{digest}.parquet"
            if not local_path.exists():
                partial = local_path.with_suffix(".partial")
                partial.unlink(missing_ok=True)
                with (
                    filesystem.open_input_file(remote_path) as source,
                    partial.open("wb") as output,
                ):
                    shutil.copyfileobj(source, output, length=8 * 1024 * 1024)
                partial.replace(local_path)
            bucket = "observations" if table == "observations_v2" else "scores"
            table_paths[bucket].append(local_path)
    return {
        **table_paths,
        "coverage_start": min(item[0] for item in manifests),
        "coverage_end": max(item[1] for item in manifests),
    }


def _blob_filesystem(integration: dict[str, Any]) -> tuple[Any, str, str]:
    fs = import_module("pyarrow.fs")
    root_uri = integration.get("rootUri")
    if root_uri:
        filesystem, root = fs.FileSystem.from_uri(str(root_uri))
        parsed = urlparse(str(root_uri))
        return filesystem, root.rstrip("/"), parsed.netloc

    kind = str(integration.get("type") or "").upper()
    if kind not in {"S3", "S3_COMPATIBLE"}:
        raise RuntimeError(
            "Automatic Langfuse blob reads currently support S3-compatible exports; "
            "set LANGFUSE_BLOB_EXPORT_URI for another locally accessible filesystem."
        )
    bucket = str(integration.get("bucketName") or "")
    prefix = str(integration.get("prefix") or "").strip("/")
    if not bucket:
        raise RuntimeError("Langfuse blob integration has no bucketName")
    options: dict[str, Any] = {"region": integration.get("region") or None}
    endpoint = integration.get("endpoint")
    if endpoint:
        parsed = urlparse(str(endpoint))
        options["endpoint_override"] = parsed.netloc + parsed.path.rstrip("/")
        options["scheme"] = parsed.scheme or "https"
    if integration.get("forcePathStyle"):
        options["force_virtual_addressing"] = False
    filesystem = fs.S3FileSystem(
        **{key: value for key, value in options.items() if value is not None}
    )
    root = "/".join(part for part in (bucket, prefix) if part)
    return filesystem, root, bucket


def _resolve_blob_key(key: str, root: str, anchor: str) -> str:
    normalized = key.lstrip("/")
    if normalized.startswith(f"{anchor}/") or normalized == anchor:
        return normalized
    if root.startswith("/"):
        return normalized if key.startswith("/") else f"{root.rstrip('/')}/{normalized}"
    return f"{anchor}/{normalized}" if anchor else normalized


def _manifest_window(manifest: dict[str, Any]) -> tuple[datetime | None, datetime | None]:
    window = manifest.get("window") or {}
    return parse_datetime(window.get("minTimestamp")), parse_datetime(window.get("maxTimestamp"))


def _windows_overlap(start: datetime, end: datetime, requested: Window) -> bool:
    return (requested.start is None or end >= requested.start) and (
        requested.end is None or start < requested.end
    )


def _legacy_blob_milliseconds(integration: dict[str, Any]) -> bool:
    created = parse_datetime(integration.get("createdAt"))
    return created is not None and created < datetime(2026, 4, 1, tzinfo=UTC)


def _normalize_blob_observation(
    row: dict[str, Any],
    legacy_milliseconds: bool,
) -> dict[str, Any]:
    latency = _number(row.get("latency"))
    first_token = _number(row.get("time_to_first_token"))
    if legacy_milliseconds:
        latency = latency / 1000 if latency is not None else None
        first_token = first_token / 1000 if first_token is not None else None
    return compact(
        {
            "id": row.get("id"),
            "traceId": row.get("trace_id"),
            "parentObservationId": row.get("parent_observation_id"),
            "name": row.get("name"),
            "type": row.get("type"),
            "startTime": row.get("start_time"),
            "endTime": row.get("end_time"),
            "level": row.get("level"),
            "statusMessage": row.get("status_message"),
            "input": row.get("input"),
            "output": row.get("output"),
            "metadata": _parse_json(row.get("metadata")) or {},
            "providedModelName": row.get("provided_model_name"),
            "modelParameters": _parse_json(row.get("model_parameters")),
            "usageDetails": _parse_json(row.get("usage_details")) or {},
            "costDetails": _parse_json(row.get("cost_details")) or {},
            "totalCost": row.get("total_cost"),
            "latency": latency,
            "timeToFirstToken": first_token,
            "environment": row.get("environment"),
            "version": row.get("version"),
            "userId": row.get("user_id"),
            "sessionId": row.get("session_id"),
            "traceName": row.get("trace_name"),
            "tags": row.get("tags"),
            "release": row.get("release"),
            "promptId": row.get("prompt_id"),
            "promptName": row.get("prompt_name"),
            "promptVersion": row.get("prompt_version"),
        }
    )


def _normalize_blob_score(row: dict[str, Any]) -> dict[str, Any]:
    dataset_run_id = row.get("dataset_run_id")
    observation_id = row.get("observation_id")
    trace_id = row.get("trace_id")
    if dataset_run_id:
        subject = {"kind": "dataset_run", "id": dataset_run_id}
    elif observation_id:
        subject = {"kind": "observation", "id": observation_id, "traceId": trace_id}
    else:
        subject = {"kind": "trace", "id": trace_id}
    value = (
        row.get("string_value")
        if str(row.get("data_type")).upper()
        in {
            "CATEGORICAL",
            "TEXT",
        }
        else row.get("value")
    )
    return compact(
        {
            "id": row.get("id"),
            "name": row.get("name"),
            "value": value,
            "timestamp": row.get("timestamp") or row.get("created_at"),
            "comment": row.get("comment"),
            "dataType": row.get("data_type"),
            "source": row.get("source"),
            "subject": subject,
        }
    )


def _blob_score_event(row: dict[str, Any], window: Window) -> dict[str, Any] | None:
    normalized = _normalize_blob_score(row)
    timestamp = parse_datetime(normalized.get("timestamp"))
    if timestamp is not None and (
        (window.start is not None and timestamp < window.start)
        or (window.end is not None and timestamp >= window.end)
    ):
        return None
    return _score(normalized)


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
