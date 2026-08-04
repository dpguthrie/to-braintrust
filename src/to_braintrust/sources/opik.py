from __future__ import annotations

from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import Any

from to_braintrust.config import Settings, parse_datetime
from to_braintrust.mapping import dataset_event, experiment_events, span_event, trace_event
from to_braintrust.models import (
    START_CURSOR,
    Catalog,
    CatalogItem,
    Page,
    ResourceKind,
    Window,
)
from to_braintrust.opik_source import OpikSource
from to_braintrust.source_mapping import tag_list
from to_braintrust.sources.base import SourceConnector, registry
from to_braintrust.util import as_dict


@registry.register
class OpikConnector(SourceConnector):
    id = "opik"
    display_name = "Opik"
    default_page_size = 2000
    maximum_page_size = 2000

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
        self.source = OpikSource(
            settings,
            page_size=page_size,
            request_workers=request_workers,
            on_retry=on_retry,
        )

    async def catalog(self, resources: set[ResourceKind]) -> Catalog:
        items = []
        for project in await self.source.projects():
            raw_project = as_dict(project)
            project_id = str(raw_project["id"])
            project_name = str(raw_project["name"])
            if ResourceKind.LOGS in resources:
                items.append(
                    CatalogItem(
                        ResourceKind.LOGS,
                        project_id,
                        project_name,
                        project_id,
                        project_name,
                        raw_project.get("description"),
                    )
                )
            if ResourceKind.DATASET in resources:
                for dataset in await self.source.datasets(project_id):
                    raw = as_dict(dataset)
                    items.append(
                        CatalogItem(
                            ResourceKind.DATASET,
                            str(raw["id"]),
                            str(raw["name"]),
                            project_id,
                            project_name,
                            raw.get("description"),
                        )
                    )
            if ResourceKind.EXPERIMENT in resources:
                for experiment in await self.source.experiments(project_id):
                    raw = as_dict(experiment)
                    items.append(
                        CatalogItem(
                            ResourceKind.EXPERIMENT,
                            str(raw["id"]),
                            str(raw["name"]),
                            project_id,
                            project_name,
                            raw.get("description"),
                            parse_datetime(raw.get("created_at")),
                            {"dataset_id": raw.get("dataset_id")},
                            # Opik tags datasets' experiments but not datasets
                            # themselves, so only experiments contribute here.
                            tuple(tag_list(raw.get("tags")) or ()),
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
            start_page = int(1 if cursor in {None, START_CURSOR} else cursor)
            async for page in self.source.dataset_item_pages(item.id, start_page=start_page):
                yield _mapped(page, (dataset_event(raw) for raw in page.items))
            return
        if item.kind is ResourceKind.EXPERIMENT:
            start_page = int(1 if cursor in {None, START_CURSOR} else cursor)
            dataset_id = item.context.get("dataset_id")
            if not dataset_id:
                raise RuntimeError(f"Opik experiment {item.name!r} has no dataset_id")
            async for page in self.source.experiment_item_pages(
                item.id, str(dataset_id), start_page=start_page
            ):
                yield _mapped(
                    page,
                    (
                        event
                        for raw in page.items
                        if _in_range(_experiment_time(raw), window)
                        for event in experiment_events(raw)
                    ),
                )
            return

        if window.raw_filter:
            raise RuntimeError(
                "Opik does not support --filter for log migration; use "
                "--tags, --errors-only, --success-only, or remove the filter."
            )
        trace_start_page, phase, span_start_page = _log_cursor(cursor)
        async for trace_page in self.source.trace_pages(
            item.name,
            start=window.start,
            end=window.end,
            start_page=trace_start_page,
        ):
            traces = [
                trace
                for trace in trace_page.items
                if _in_range(as_dict(trace).get("start_time"), window)
                and _selected_trace(trace, window)
            ]
            trace_ids = {str(as_dict(trace)["id"]) for trace in traces}
            next_trace_cursor = (
                _root_cursor(int(trace_page.next_cursor)) if trace_page.next_cursor else None
            )
            if phase == "roots":
                yield Page(
                    cursor=_root_cursor(trace_page.number),
                    next_cursor=_span_cursor(trace_page.number, 1),
                    items=(
                        trace_event(
                            trace,
                            include_aggregate_metrics=True,
                        )
                        for trace in traces
                    ),
                    number=trace_page.number,
                    total=trace_page.total,
                    source_count=len(traces),
                )
                span_start_page = 1

            if not trace_ids:
                yield Page(
                    cursor=_span_cursor(trace_page.number, span_start_page),
                    next_cursor=next_trace_cursor,
                    items=[],
                    number=span_start_page,
                    source_count=0,
                )
                phase = "roots"
                span_start_page = 1
                continue

            saw_span_page = False
            async for span_page in self.source.span_pages_for_traces(
                item.name,
                trace_ids=trace_ids,
                start=window.start,
                end=window.end,
                start_page=span_start_page,
            ):
                saw_span_page = True
                next_cursor = (
                    _span_cursor(
                        trace_page.number,
                        int(span_page.next_cursor),
                    )
                    if span_page.next_cursor
                    else next_trace_cursor
                )
                yield Page(
                    cursor=_span_cursor(trace_page.number, span_page.number),
                    next_cursor=next_cursor,
                    items=_span_events(span_page.items, trace_ids),
                    number=span_page.number,
                    total=span_page.total,
                    source_count=span_page.count,
                )
            if not saw_span_page:
                yield Page(
                    cursor=_span_cursor(trace_page.number, span_start_page),
                    next_cursor=next_trace_cursor,
                    items=[],
                    number=span_start_page,
                    source_count=0,
                )
            phase = "roots"
            span_start_page = 1


def _mapped(page: Page, events: Iterable[dict[str, Any]]) -> Page:
    return Page(
        cursor=page.cursor,
        next_cursor=page.next_cursor,
        items=events,
        number=page.number,
        total=page.total,
        source_count=page.count,
    )


def _span_events(
    spans: Iterable[Any],
    trace_ids: set[str],
) -> Iterable[dict[str, Any]]:
    for span in spans:
        raw = as_dict(span)
        trace_id = str(raw.get("trace_id"))
        if trace_id in trace_ids:
            yield span_event(trace_id, span)


def _in_range(value: Any, window: Window) -> bool:
    parsed = parse_datetime(value)
    return parsed is None or (
        (window.start is None or parsed >= window.start)
        and (window.end is None or parsed < window.end)
    )


def _experiment_time(item: Any) -> Any:
    raw = as_dict(item)
    return raw.get("start_time") or raw.get("created_at")


def _selected_trace(item: Any, window: Window) -> bool:
    raw = as_dict(item)
    if window.tags and not set(window.tags) <= set(raw.get("tags") or ()):
        return False
    has_error = bool(raw.get("error_info")) or str(raw.get("status") or "").upper() in {
        "ERROR",
        "FAILED",
    }
    return window.has_error is None or has_error is window.has_error


def _root_cursor(trace_page: int) -> str:
    return f"trace:{trace_page}:roots"


def _span_cursor(trace_page: int, span_page: int) -> str:
    return f"trace:{trace_page}:spans:{span_page}"


def _log_cursor(cursor: str | None) -> tuple[int, str, int]:
    if cursor in {None, START_CURSOR}:
        return 1, "roots", 1
    if cursor.isdigit():
        return int(cursor), "roots", 1
    parts = cursor.split(":")
    if len(parts) == 3 and parts[0] == "trace" and parts[2] == "roots":
        return int(parts[1]), "roots", 1
    if len(parts) == 4 and parts[0] == "trace" and parts[2] == "spans":
        return int(parts[1]), "spans", int(parts[3])
    raise ValueError(f"Invalid Opik log cursor: {cursor!r}")
