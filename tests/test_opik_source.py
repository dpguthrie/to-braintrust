import asyncio
from datetime import UTC, datetime

import pytest

from to_braintrust.models import CatalogItem, Page, ResourceKind, Window
from to_braintrust.opik_source import (
    AdaptiveRequestGate,
    OpikSource,
    _experiment_results,
    retry_delay,
    trace_id_range_filter,
)
from to_braintrust.sources.opik import OpikConnector, _selected_trace


async def test_page_stream_yields_pages_without_accumulating_results() -> None:
    source = object.__new__(OpikSource)
    source.page_size = 2
    source.request_options = {}
    requested = []

    def endpoint(*, page, size, request_options):
        del size, request_options
        requested.append(page)
        values = list(range((page - 1) * 2, min(page * 2, 5)))
        return {"content": values, "total": 5}

    async def call(function, /, *args, **kwargs):
        return function(*args, **kwargs)

    source._call = call
    pages = [page async for page in source._page_stream(endpoint)]

    assert [page.number for page in pages] == [1, 2, 3]
    assert [page.items for page in pages] == [[0, 1], [2, 3], [4]]
    assert [page.total for page in pages] == [5, 5, 5]
    assert requested == [1, 2, 3]


def test_experiment_result_flattening_is_lazy() -> None:
    consumed = 0

    def dataset_items():
        nonlocal consumed
        consumed += 1
        yield {
            "id": "dataset-item-1",
            "data": {"question": "Why?"},
            "tags": ["golden"],
            "experiment_items": [{"id": "result-1"}],
        }

    results = _experiment_results(dataset_items())

    assert consumed == 0
    assert next(iter(results)) == {
        "id": "result-1",
        "dataset_item_id": "dataset-item-1",
        "dataset_item_data": {
            "id": "dataset-item-1",
            "question": "Why?",
        },
        # Kept beside the data rather than inside it, so tags never leak into
        # the Braintrust input.
        "dataset_item_tags": ["golden"],
    }
    assert consumed == 1


def test_retry_delay_honors_opik_rate_limit_reset() -> None:
    error = RuntimeError("rate limited")
    error.headers = {
        "ratelimit-reset": "53",
        "opik-get-spans-remaining-limit-ttl-millis": "53907",
    }

    assert retry_delay(error, 1, jitter=False) == pytest.approx(54.157)


def test_trace_id_range_filter_bounds_uuid7_chunk() -> None:
    filters = trace_id_range_filter(
        {
            "019faf70-0022-7646-9a92-3119a9b5cba7",
            "019faf82-9f1a-705e-9a46-459d4c52fbc6",
        }
    )

    assert filters is not None
    assert "trace_id" in filters
    assert trace_id_range_filter({"custom-trace-id"}) is None


async def test_call_retries_through_shared_adaptive_gate(monkeypatch) -> None:
    class RateLimited(RuntimeError):
        def __init__(self) -> None:
            self.status_code = 429
            self.headers = {"ratelimit-reset": "0"}

    source = object.__new__(OpikSource)
    source.retry_attempts = 3
    source.request_slots = asyncio.Semaphore(2)
    source.request_gate = AdaptiveRequestGate()
    retries = []
    source.on_retry = lambda **details: retries.append(details)
    attempts = 0

    def endpoint():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RateLimited
        return "ok"

    monkeypatch.setattr("to_braintrust.opik_source.retry_delay", lambda *_: 0.001)

    assert await source._call(endpoint) == "ok"
    assert attempts == 2
    assert retries[0]["attempt"] == 2


async def test_span_pages_bulk_export_omits_trace_id_filter() -> None:
    source = object.__new__(OpikSource)
    captured = {}

    class Spans:
        get_spans_by_project = object()

    class RestClient:
        spans = Spans()

    class Client:
        rest_client = RestClient()

    source.client = Client()

    async def page_stream(function, /, *args, **kwargs):
        del function, args
        captured.update(kwargs)
        if False:
            yield

    source._page_stream = page_stream
    assert [
        page
        async for page in source.span_pages(
            "project",
            start=None,
            end=None,
        )
    ] == []
    assert captured["project_name"] == "project"
    assert "trace_id" not in captured


async def test_connector_does_not_send_start_sentinel_as_page_number() -> None:
    connector = object.__new__(OpikConnector)
    requested = []

    class Source:
        async def dataset_item_pages(self, dataset_id, *, start_page):
            requested.append((dataset_id, start_page))
            if False:
                yield

    connector.source = Source()
    item = CatalogItem(ResourceKind.DATASET, "dataset-1", "golden")

    assert [
        page
        async for page in connector.pages(
            item,
            window=Window(),
            cursor="__start__",
        )
    ] == []
    assert requested == [("dataset-1", 1)]


async def test_connector_catalog_carries_experiment_object_tags() -> None:
    connector = object.__new__(OpikConnector)

    class Source:
        async def projects(self):
            return [{"id": "p1", "name": "production"}]

        async def datasets(self, project_id):
            del project_id
            # Opik has no tag list on datasets, only on their experiments.
            return [{"id": "d1", "name": "golden"}]

        async def experiments(self, project_id):
            del project_id
            return [
                {"id": "e1", "name": "candidate", "tags": ["staging", "  ", "staging"]},
                {"id": "e2", "name": "untagged"},
            ]

    connector.source = Source()
    catalog = await connector.catalog({ResourceKind.DATASET, ResourceKind.EXPERIMENT})
    tags = {item.name: item.tags for item in catalog.items}

    assert tags == {"golden": (), "candidate": ("staging",), "untagged": ()}


async def test_connector_filters_experiment_rows_by_date_window() -> None:
    connector = object.__new__(OpikConnector)

    class Source:
        async def experiment_item_pages(self, experiment_id, dataset_id, *, start_page):
            del experiment_id, dataset_id, start_page
            yield Page(
                "1",
                None,
                [
                    {
                        "id": "before",
                        "created_at": "2025-12-31T23:59:59Z",
                        "dataset_item_data": {"question": "old"},
                    },
                    {
                        "id": "inside",
                        "created_at": "2026-01-15T00:00:00Z",
                        "dataset_item_data": {"question": "current"},
                    },
                    {
                        "id": "at-end",
                        "created_at": "2026-02-01T00:00:00Z",
                        "dataset_item_data": {"question": "new"},
                    },
                ],
                1,
                3,
            )

    connector.source = Source()
    item = CatalogItem(
        ResourceKind.EXPERIMENT,
        "experiment-1",
        "candidate",
        context={"dataset_id": "dataset-1"},
    )

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(
                start=datetime(2026, 1, 1, tzinfo=UTC),
                end=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            cursor=None,
        )
    ]

    assert [event["id"] for event in pages[0].items] == ["opik:experiment-item:inside"]


def test_opik_trace_selection_applies_tags_and_error_status() -> None:
    window = Window(tags=("production",), has_error=True)

    assert _selected_trace(
        {
            "tags": ["production", "important"],
            "error_info": {"message": "failed"},
        },
        window,
    )
    assert not _selected_trace(
        {
            "tags": ["production"],
            "status": "OK",
        },
        window,
    )
    assert not _selected_trace(
        {
            "tags": ["staging"],
            "status": "FAILED",
        },
        window,
    )


async def test_opik_rejects_unsupported_native_log_filter() -> None:
    connector = object.__new__(OpikConnector)
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")

    with pytest.raises(RuntimeError, match="does not support --filter"):
        async for _ in connector.pages(
            item,
            window=Window(raw_filter="custom = true"),
            cursor=None,
        ):
            pass


async def test_connector_streams_bulk_span_pages_with_composite_resume_cursor() -> None:
    connector = object.__new__(OpikConnector)
    calls = []

    class Source:
        async def trace_pages(self, project_name, *, start, end, start_page):
            del project_name, start, end
            calls.append(("traces", start_page))
            if start_page <= 1:
                yield Page(
                    "1",
                    "2",
                    [{"id": "trace-1", "name": "first"}],
                    1,
                    2,
                )
            yield Page(
                "2",
                None,
                [{"id": "trace-2", "name": "second"}],
                2,
                2,
            )

        async def span_pages_for_traces(
            self,
            project_name,
            *,
            trace_ids,
            start,
            end,
            start_page,
        ):
            del project_name, start, end
            trace_id = next(iter(trace_ids))
            calls.append(("spans", trace_id, start_page))
            if trace_id == "trace-1":
                if start_page <= 1:
                    yield Page(
                        "1",
                        "2",
                        [{"id": "span-1", "trace_id": trace_id}],
                        1,
                        2,
                    )
                yield Page(
                    "2",
                    None,
                    [{"id": "span-2", "trace_id": trace_id}],
                    2,
                    2,
                )

    connector.source = Source()
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(),
            cursor="trace:1:spans:2",
        )
    ]

    assert [page.cursor for page in pages] == [
        "trace:1:spans:2",
        "trace:2:roots",
        "trace:2:spans:1",
    ]
    assert next(iter(pages[0].items))["id"] == "opik:span:span-2"
    assert pages[0].next_cursor == "trace:2:roots"
    assert calls == [
        ("traces", 1),
        ("spans", "trace-1", 2),
        ("spans", "trace-2", 1),
    ]
