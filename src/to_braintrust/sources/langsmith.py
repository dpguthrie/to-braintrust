from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import shutil
from collections.abc import AsyncIterator, Iterable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from to_braintrust.config import Settings, parse_datetime
from to_braintrust.exports import parquet_dataset_pages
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
    score_span_events,
    span_event,
    tag_list,
)
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.sources.http import HttpSource, SlidingWindowRateLimiter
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

RUN_WINDOW = timedelta(days=7)
WINDOW_CURSOR_PREFIX = "lsw1:"
LANGSMITH_BULK_FINGERPRINT = "langsmith-bulk-parquet:v1"
BULK_EXPORT_TERMINAL_STATUSES = {"COMPLETED", "FAILED", "CANCELLED", "TIMEDOUT"}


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
        self.state_dir = state_dir or Path(".to-braintrust/langsmith")
        self.bulk_destination_id = settings.langsmith_bulk_export_destination_id
        self.lookup = JsonLookup(
            self.state_dir / "source-cache.sqlite",
            self.id,
        )
        self.cache_locks: dict[str, asyncio.Lock] = {}
        self.run_query_limiter = SlidingWindowRateLimiter(10, 10)
        self.large_run_query_limiter = SlidingWindowRateLimiter(3, 10)

    async def prepare_extraction(
        self,
        items: list[CatalogItem],
        mode: ExtractionMode,
    ) -> dict[str, ExtractionPlan]:
        exportable = [item for item in items if item.kind is not ResourceKind.DATASET]
        destination = None
        if mode is not ExtractionMode.API and exportable:
            try:
                destination = await self._select_bulk_destination()
                if destination and not await asyncio.to_thread(_can_read_destination, destination):
                    destination = None
            except Exception:
                if mode is ExtractionMode.BULK:
                    raise
                destination = None
        if mode is ExtractionMode.BULK:
            if any(item.kind is ResourceKind.DATASET for item in items):
                raise RuntimeError(
                    "LangSmith bulk export contains runs, not dataset examples; "
                    "use --extract api when datasets are selected."
                )
            if destination is None:
                raise RuntimeError(
                    "LangSmith bulk extraction requires one configured export destination "
                    "and local list/read access to its S3-compatible bucket."
                )

        self.bulk_destination = destination
        plans = {}
        for item in items:
            use_bulk = item.kind is not ResourceKind.DATASET and destination is not None
            plans[item.checkpoint_key] = (
                ExtractionPlan(
                    "bulk",
                    "managed export → Parquet",
                    LANGSMITH_BULK_FINGERPRINT,
                )
                if use_bulk
                else ExtractionPlan("api", "REST API", "api:v1")
            )
        self.extraction_plans = plans
        return plans

    async def _select_bulk_destination(self) -> dict[str, Any] | None:
        response = await self.http.request("GET", "/api/v1/bulk-exports/destinations")
        destinations = (
            response
            if isinstance(response, list)
            else response.get("data") or response.get("destinations") or []
        )
        if self.bulk_destination_id:
            return next(
                (
                    destination
                    for destination in destinations
                    if str(destination.get("id")) == self.bulk_destination_id
                ),
                None,
            )
        return destinations[0] if len(destinations) == 1 else None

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
                            parse_datetime(project.get("start_time") or project.get("created_at")),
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
                            tags=raw.get("tags"),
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

        if self.extraction_plan(item).transport == "bulk":
            async for page in self._bulk_run_pages(item, window=window, cursor=cursor):
                yield page
            return

        start = _effective_start(window.start, item.created_at)
        if start is not None and window.end is not None:
            if start >= window.end:
                return
            async for page in self._windowed_run_pages(
                item,
                window=window,
                start=start,
                end=window.end,
                cursor=cursor,
            ):
                yield page
            return

        # Raw cursors from earlier releases intentionally stay on the original
        # unsliced query so an in-progress checkpoint remains resumable.
        async for page in self._legacy_run_pages(item, window=window, cursor=cursor):
            yield page

    async def _bulk_run_pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        destination = getattr(self, "bulk_destination", None)
        if not destination:
            raise RuntimeError("LangSmith bulk destination was not prepared")
        start = _effective_start(window.start, item.created_at) or datetime(1970, 1, 1, tzinfo=UTC)
        end = window.end or datetime.now(UTC)
        export_dir = self._bulk_export_dir(item, window, start, end)
        export_id = await self._ensure_bulk_export(
            export_dir,
            destination_id=str(destination["id"]),
            session_id=item.id,
            start=start,
            end=end,
            filter_expression=_run_filter(window),
        )
        paths = await asyncio.to_thread(
            _download_export_files,
            destination,
            export_id,
            export_dir / "files",
        )
        dataset_id = (
            str(item.context["dataset_id"]) if item.kind is ResourceKind.EXPERIMENT else None
        )
        async for page in parquet_dataset_pages(paths, cursor=cursor, page_size=self.page_size):
            runs = (
                raw
                for raw in (_normalize_export_run(row) for row in page.items)
                if _bulk_run_matches(raw, window, start, end)
            )
            yield _map_page(
                page,
                self._run_page_events(
                    runs,
                    item=item,
                    dataset_id=dataset_id,
                    start=start,
                    end=end,
                ),
            )

    def _bulk_export_dir(
        self,
        item: CatalogItem,
        window: Window,
        start: datetime,
        end: datetime,
    ) -> Path:
        identity = json.dumps(
            {
                "session": item.id,
                "start": isoformat(start),
                "end": isoformat(end),
                "filter": _run_filter(window),
                "schema": LANGSMITH_BULK_FINGERPRINT,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        digest = hashlib.sha256(identity).hexdigest()[:20]
        return self.state_dir / "exports" / f"runs-{digest}"

    async def _ensure_bulk_export(
        self,
        export_dir: Path,
        *,
        destination_id: str,
        session_id: str,
        start: datetime,
        end: datetime,
        filter_expression: str | None,
    ) -> str:
        marker = export_dir / "job.json"
        export_dir.mkdir(parents=True, exist_ok=True)
        if marker.exists():
            export_id = str(json.loads(marker.read_text())["id"])
        else:
            response = await self.http.request(
                "POST",
                "/api/v1/bulk-exports",
                json=compact(
                    {
                        "bulk_export_destination_id": destination_id,
                        "session_id": session_id,
                        "start_time": isoformat(start),
                        "end_time": isoformat(end),
                        "filter": filter_expression,
                        "format_version": "v2_beta",
                        "compression": "zstandard",
                    }
                ),
            )
            export_id = str(response["id"])
            marker.write_text(json.dumps({"id": export_id}) + "\n")

        delay = 2.0
        while True:
            status = await self.http.request("GET", f"/api/v1/bulk-exports/{export_id}")
            state = str(status.get("status") or "").upper()
            if state == "COMPLETED":
                return export_id
            if state in BULK_EXPORT_TERMINAL_STATUSES:
                detail = status.get("error") or status.get("error_message") or state
                raise RuntimeError(f"LangSmith bulk export {export_id} failed: {detail}")
            await asyncio.sleep(delay)
            delay = min(delay * 1.5, 30.0)

    async def _windowed_run_pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        start: Any,
        end: Any,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        decoded = _decode_window_cursor(cursor)
        if decoded is None and cursor not in {None, START_CURSOR}:
            async for page in self._legacy_run_pages(item, window=window, cursor=cursor):
                yield page
            return

        slice_start, api_cursor = decoded or (start, None)
        if slice_start < start:
            slice_start = start
        page_number = 1
        dataset_id = (
            str(item.context["dataset_id"]) if item.kind is ResourceKind.EXPERIMENT else None
        )
        while slice_start < end:
            slice_end = min(slice_start + RUN_WINDOW, end)
            body = self._run_query_body(item, window, slice_start, slice_end, api_cursor)
            while True:
                response = await self._query_runs(body, large_window=False)
                runs = response.get("runs") or []
                next_api_cursor = (response.get("cursors") or {}).get("next")
                next_slice = slice_end if slice_end < end else None
                next_cursor = (
                    _encode_window_cursor(slice_start, str(next_api_cursor))
                    if next_api_cursor
                    else _encode_window_cursor(next_slice, None)
                    if next_slice is not None
                    else None
                )
                events = self._run_page_events(
                    runs,
                    item=item,
                    dataset_id=dataset_id,
                    start=slice_start,
                    end=slice_end,
                )
                yield Page(
                    _encode_window_cursor(slice_start, api_cursor),
                    next_cursor,
                    events,
                    page_number,
                    source_count=len(runs),
                )
                page_number += 1
                if not next_api_cursor:
                    break
                api_cursor = str(next_api_cursor)
                body["cursor"] = api_cursor
            slice_start = slice_end
            api_cursor = None

    async def _legacy_run_pages(
        self,
        item: CatalogItem,
        *,
        window: Window,
        cursor: str | None,
    ) -> AsyncIterator[Page]:
        current = None if cursor in {None, START_CURSOR} else cursor
        body = self._run_query_body(item, window, window.start, window.end, current)
        dataset_id = (
            str(item.context["dataset_id"]) if item.kind is ResourceKind.EXPERIMENT else None
        )
        page_number = 1
        while True:
            response = await self._query_runs(body, large_window=True)
            runs = response.get("runs") or []
            next_cursor = (response.get("cursors") or {}).get("next")
            yield Page(
                current or START_CURSOR,
                str(next_cursor) if next_cursor else None,
                self._run_page_events(
                    runs,
                    item=item,
                    dataset_id=dataset_id,
                    start=window.start,
                    end=window.end,
                ),
                page_number,
                source_count=len(runs),
            )
            if not next_cursor:
                return
            current = str(next_cursor)
            body["cursor"] = current
            page_number += 1

    def _run_query_body(
        self,
        item: CatalogItem,
        window: Window,
        start: Any,
        end: Any,
        cursor: str | None,
    ) -> dict[str, Any]:
        return compact(
            {
                "session": [item.id],
                "start_time": isoformat(start),
                "end_time": isoformat(end),
                "filter": _run_filter(window),
                "error": window.has_error,
                "select": RUN_SELECT,
                "limit": self.page_size,
                "cursor": cursor,
            }
        )

    async def _query_runs(
        self,
        body: dict[str, Any],
        *,
        large_window: bool,
    ) -> dict[str, Any]:
        limiter = getattr(self, "run_query_limiter", None)
        if limiter is None:
            limiter = self.run_query_limiter = SlidingWindowRateLimiter(10, 10)
        await limiter.acquire()
        if large_window:
            large_limiter = getattr(self, "large_run_query_limiter", None)
            if large_limiter is None:
                large_limiter = self.large_run_query_limiter = SlidingWindowRateLimiter(3, 10)
            await large_limiter.acquire()
        response = await self.http.request("POST", "/api/v1/runs/query", json=body)
        if not isinstance(response, dict):
            raise TypeError("LangSmith run query returned a non-object response")
        return response

    def _run_page_events(
        self,
        runs: Iterable[dict[str, Any]],
        *,
        item: CatalogItem,
        dataset_id: str | None,
        start: Any,
        end: Any,
    ) -> Iterable[dict[str, Any]]:
        return (
            event
            for raw in runs
            if _in_window(raw.get("start_time"), start, end)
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
        # Every LangSmith run carries its own tags, so unlike Langfuse these
        # stay on the span that was actually tagged. An experiment's root span
        # also inherits its dataset row's tags, matching how Braintrust's own
        # eval framework puts the dataset row's tags on the eval span.
        tags=tag_list(
            raw.get("tags"),
            (example or {}).get("tags") if experiment and is_root else None,
        ),
        origin=(
            dataset_origin("langsmith", raw.get("reference_example_id"))
            if experiment and is_root
            else None
        ),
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
    metadata = raw.get("metadata") or {}
    return {
        "id": str(raw["id"]),
        "input": raw.get("inputs"),
        "expected": raw.get("outputs"),
        "metadata": {
            **metadata,
            "langsmith_example_id": str(raw["id"]),
            "source_run_id": raw.get("source_run_id"),
            "modified_at": raw.get("modified_at"),
        },
        # LangSmith has no tag list on examples; splits are its row-cohort
        # concept and read back through the example's metadata.
        "tags": metadata.get("dataset_split"),
        "created_at": raw.get("created_at"),
    }


def _normalize_export_run(row: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(row)
    for key in ("inputs", "outputs", "extra", "events", "feedback_stats"):
        normalized[key] = _parse_export_json(normalized.get(key))
    tags = _parse_export_json(normalized.get("tags"))
    normalized["tags"] = tags if isinstance(tags, list) else []
    for key in ("id", "trace_id", "parent_run_id", "reference_example_id"):
        if normalized.get(key) is not None:
            normalized[key] = str(normalized[key])
    for key in (
        "total_cost",
        "prompt_cost",
        "completion_cost",
        "total_tokens",
        "prompt_tokens",
        "completion_tokens",
    ):
        value = normalized.get(key)
        if value is not None and not isinstance(value, int | float):
            with suppress(TypeError, ValueError):
                normalized[key] = float(value)
    return normalized


def _parse_export_json(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return value


def _bulk_run_matches(
    raw: dict[str, Any],
    window: Window,
    start: datetime,
    end: datetime,
) -> bool:
    if not _in_window(raw.get("start_time"), start, end):
        return False
    if window.has_error is not None and bool(raw.get("error")) is not window.has_error:
        return False
    return not window.tags or set(window.tags).issubset(set(raw.get("tags") or []))


def _can_read_destination(destination: dict[str, Any]) -> bool:
    try:
        filesystem, root = _destination_filesystem(destination)
        fs = import_module("pyarrow.fs")
        filesystem.get_file_info(fs.FileSelector(root, recursive=False))
        return True
    except Exception:
        return False


def _download_export_files(
    destination: dict[str, Any],
    export_id: str,
    local_dir: Path,
) -> list[Path]:
    completed = local_dir / ".complete"
    if completed.exists():
        paths = sorted(local_dir.glob("*.parquet"))
        if paths:
            return paths

    filesystem, root = _destination_filesystem(destination)
    fs = import_module("pyarrow.fs")
    remote_root = f"{root.rstrip('/')}/export_id={export_id}"
    infos = filesystem.get_file_info(fs.FileSelector(remote_root, recursive=True))
    remote_paths = sorted(
        info.path
        for info in infos
        if info.type == fs.FileType.File and info.path.endswith(".parquet")
    )
    if not remote_paths:
        raise RuntimeError(
            f"LangSmith export {export_id} completed but no Parquet files were found "
            f"under {remote_root!r}."
        )

    local_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    for index, remote_path in enumerate(remote_paths):
        local_path = local_dir / f"{index:06d}.parquet"
        partial = local_path.with_suffix(".partial")
        partial.unlink(missing_ok=True)
        with filesystem.open_input_file(remote_path) as source, partial.open("wb") as output:
            shutil.copyfileobj(source, output, length=8 * 1024 * 1024)
        partial.replace(local_path)
        paths.append(local_path)
    completed.write_text(f"{export_id}\n")
    return paths


def _destination_filesystem(destination: dict[str, Any]) -> tuple[Any, str]:
    config = destination.get("config") or {}
    if isinstance(config, str):
        config = json.loads(config)
    bucket = str(config.get("bucket_name") or "")
    if not bucket:
        raise RuntimeError("LangSmith bulk destination has no bucket_name")
    prefix = str(config.get("prefix") or "").strip("/")
    endpoint_url = config.get("endpoint_url")
    options = {"region": config.get("region") or None}
    if endpoint_url:
        parsed = urlparse(str(endpoint_url))
        options["endpoint_override"] = parsed.netloc + parsed.path.rstrip("/")
        options["scheme"] = parsed.scheme or "https"
    filesystem = import_module("pyarrow.fs").S3FileSystem(
        **{key: value for key, value in options.items() if value is not None}
    )
    include_bucket = config.get("include_bucket_in_prefix", True)
    root = "/".join(part for part in (bucket if include_bucket else "", prefix) if part)
    return filesystem, root


def _effective_start(
    requested: datetime | None,
    created_at: datetime | None,
) -> datetime | None:
    if requested is None:
        return created_at
    if created_at is None:
        return requested
    return max(requested, created_at)


def _encode_window_cursor(start: datetime, cursor: str | None) -> str:
    payload = json.dumps(
        {"start": isoformat(start), "cursor": cursor},
        separators=(",", ":"),
    ).encode()
    encoded = base64.urlsafe_b64encode(payload).decode().rstrip("=")
    return f"{WINDOW_CURSOR_PREFIX}{encoded}"


def _decode_window_cursor(cursor: str | None) -> tuple[datetime, str | None] | None:
    if cursor in {None, START_CURSOR} or not cursor.startswith(WINDOW_CURSOR_PREFIX):
        return None
    encoded = cursor.removeprefix(WINDOW_CURSOR_PREFIX)
    try:
        payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode())
        start = parse_datetime(payload["start"])
        if start is None:
            raise ValueError("missing window start")
        api_cursor = payload.get("cursor")
        return start, str(api_cursor) if api_cursor is not None else None
    except (binascii.Error, KeyError, TypeError, ValueError, UnicodeDecodeError) as exc:
        raise ValueError("Invalid LangSmith checkpoint cursor") from exc


def _in_window(value: Any, start: datetime | None, end: datetime | None) -> bool:
    parsed = parse_datetime(value)
    return parsed is None or ((start is None or parsed >= start) and (end is None or parsed < end))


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
