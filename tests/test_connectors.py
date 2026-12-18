import copy
from datetime import UTC, datetime

from to_braintrust.config import Settings
from to_braintrust.models import CatalogItem, ExtractionMode, ResourceKind, Window
from to_braintrust.sources import registry
from to_braintrust.sources.arize import (
    ARIZE_FLIGHT_FINGERPRINT,
    ArizeConnector,
    _normalize_flight_span,
    _span_filter,
)
from to_braintrust.sources.langfuse import (
    LANGFUSE_BLOB_FINGERPRINT,
    LangfuseConnector,
    _normalize_blob_observation,
    _normalize_blob_score,
    _observation_page_events,
    _prepare_blob_bundle,
    _TraceRoots,
)
from to_braintrust.sources.langsmith import (
    LANGSMITH_BULK_FINGERPRINT,
    LangSmithConnector,
    _decode_window_cursor,
    _encode_window_cursor,
    _normalize_export_run,
)


class FakeHttp:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    async def request(self, method, path, **kwargs):
        self.calls.append((method, path, copy.deepcopy(kwargs)))
        return self.responses.pop(0)

    async def close(self):
        return None


def test_registry_exposes_all_sources() -> None:
    assert registry.ids() == ("arize", "langfuse", "langsmith", "opik")


async def test_langfuse_dataset_and_observations_are_mapped() -> None:
    connector = object.__new__(LangfuseConnector)
    connector.page_size = 100
    connector.project_id = "lf-project"
    connector.project_name = "Langfuse project"
    connector.http = FakeHttp(
        [
            {
                "data": [
                    {
                        "id": "item-1",
                        "input": {"question": "Why?"},
                        "expectedOutput": {"answer": "Because"},
                        "metadata": {"split": "test"},
                    }
                ],
                "meta": {"totalPages": 1, "totalItems": 1},
            },
            {
                "data": [
                    {
                        "id": "obs-1",
                        "traceId": "trace-1",
                        "name": "chat",
                        "type": "GENERATION",
                        "input": '{"prompt":"hello"}',
                        "output": '{"text":"world"}',
                        "startTime": "2026-01-01T00:00:00Z",
                        "endTime": "2026-01-01T00:00:01Z",
                        "traceName": "support-agent",
                        "tags": ["production"],
                        "usageDetails": {"input_tokens": 3, "output_tokens": 2},
                        "latency": 1,
                        "timeToFirstToken": 0.2,
                    }
                ],
                "meta": {},
            },
            {
                "data": [
                    {
                        "id": "score-1",
                        "name": "correct",
                        "value": 1,
                        "comment": "Looks good",
                        "subject": {
                            "kind": "observation",
                            "id": "obs-1",
                            "traceId": "trace-1",
                        },
                    }
                ],
                "meta": {},
            },
        ]
    )
    dataset = CatalogItem(
        ResourceKind.DATASET,
        "dataset-1",
        "golden",
        context={"dataset_name": "golden"},
    )
    dataset_pages = [page async for page in connector.pages(dataset, window=Window(), cursor=None)]
    assert not isinstance(dataset_pages[0].items, list)
    assert dataset_pages[0].count == 1
    dataset_items = list(dataset_pages[0].items)
    assert dataset_items[0]["input"] == {"question": "Why?"}
    assert dataset_items[0]["expected"] == {"answer": "Because"}

    logs = CatalogItem(ResourceKind.LOGS, "lf-project", "Langfuse project")
    log_pages = [
        page
        async for page in connector.pages(
            logs,
            window=Window(
                start=datetime(2026, 1, 1, tzinfo=UTC),
                end=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            cursor="observations:__start__",
        )
    ]
    root, observation = list(log_pages[0].items)
    assert root["is_root"] is True
    assert observation["root_span_id"] == "langfuse:trace:trace-1"
    assert observation["span_attributes"]["type"] == "llm"
    assert observation["metrics"]["input_tokens"] == 3
    assert observation["metrics"]["latency"] == 1
    assert observation["metrics"]["time_to_first_token"] == 0.2
    assert observation["input"] == {"prompt": "hello"}
    # Langfuse only denormalizes the trace's tags onto each observation, so they
    # land once on the root instead of being repeated on every span.
    assert root["tags"] == ["production"]
    assert "tags" not in root["metadata"]
    assert "tags" not in observation
    assert "tags" not in observation["metadata"]
    score = next(iter(log_pages[1].items))
    assert score["span_attributes"]["purpose"] == "scorer"
    assert score["scores"] == {"correct": 1.0}
    observation_call = connector.http.calls[1]
    assert "io" in observation_call[2]["params"]["fields"]
    assert observation_call[2]["params"]["fromStartTime"] is not None
    assert observation_call[2]["params"]["toStartTime"] is not None
    assert "fromTimestamp" not in observation_call[2]["params"]
    assert "cursor" not in observation_call[2]["params"]
    score_call = connector.http.calls[2]
    assert score_call[2]["params"]["limit"] == 100
    assert score_call[2]["params"]["fields"] == "details,subject"


async def test_langfuse_auto_uses_readable_enriched_blob_export(monkeypatch, tmp_path) -> None:
    connector = object.__new__(LangfuseConnector)
    connector.project_id = "project-1"
    connector.blob_export_uri = None
    connector.state_dir = tmp_path
    connector.http = FakeHttp(
        [
            {
                "data": [
                    {
                        "id": "integration-1",
                        "projectId": "project-1",
                        "enabled": True,
                        "fileType": "PARQUET",
                        "exportSource": "OBSERVATIONS_V2",
                        "exportFieldGroups": [],
                    }
                ]
            }
        ]
    )
    monkeypatch.setattr(
        "to_braintrust.sources.langfuse._can_read_blob_integration",
        lambda integration: True,
    )
    logs = CatalogItem(ResourceKind.LOGS, "project-1", "Support")

    plans = await connector.prepare_extraction([logs], ExtractionMode.AUTO)

    assert plans[logs.checkpoint_key].transport == "blob"
    assert plans[logs.checkpoint_key].fingerprint == LANGFUSE_BLOB_FINGERPRINT


def test_langfuse_blob_rows_normalize_to_api_shapes() -> None:
    observation = _normalize_blob_observation(
        {
            "id": "observation-1",
            "trace_id": "trace-1",
            "parent_observation_id": "parent-1",
            "start_time": "2026-01-01 00:00:00.000000",
            "input": '{"prompt":"hi"}',
            "metadata": '{"split":"test"}',
            "usage_details": '{"input":2,"output":3}',
            "latency": 500,
        },
        legacy_milliseconds=True,
    )
    score = _normalize_blob_score(
        {
            "id": "score-1",
            "trace_id": "trace-1",
            "observation_id": "observation-1",
            "name": "quality",
            "data_type": "CATEGORICAL",
            "value": 0,
            "string_value": "great",
        }
    )

    assert observation["traceId"] == "trace-1"
    assert observation["metadata"] == {"split": "test"}
    assert observation["usageDetails"] == {"input": 2, "output": 3}
    assert observation["latency"] == 0.5
    assert score["value"] == "great"
    assert score["subject"] == {
        "kind": "observation",
        "id": "observation-1",
        "traceId": "trace-1",
    }


def test_langfuse_manifest_bundle_uses_manifest_file_keys(tmp_path) -> None:
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    root = tmp_path / "blob"
    observations = root / "project-1" / "observations_v2" / "part.parquet"
    scores = root / "project-1" / "scores" / "part.parquet"
    manifests = root / "project-1" / "manifests"
    observations.parent.mkdir(parents=True)
    scores.parent.mkdir(parents=True)
    manifests.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{"id": "observation-1"}]), observations)
    pq.write_table(pa.Table.from_pylist([{"id": "score-1"}]), scores)
    (manifests / "20260101.json").write_text(
        json.dumps(
            {
                "window": {
                    "minTimestamp": "2026-01-01T00:00:00Z",
                    "maxTimestamp": "2026-01-02T00:00:00Z",
                },
                "files": [
                    {
                        "key": "project-1/observations_v2/part.parquet",
                        "table": "observations_v2",
                        "format": "parquet",
                    },
                    {
                        "key": "project-1/scores/part.parquet",
                        "table": "scores",
                        "format": "parquet",
                    },
                ],
            }
        )
    )

    bundle = _prepare_blob_bundle(
        {"rootUri": root.as_uri(), "projectId": "project-1"},
        "project-1",
        Window(
            start=datetime(2026, 1, 1, tzinfo=UTC),
            end=datetime(2026, 1, 3, tzinfo=UTC),
        ),
        tmp_path / "local",
    )

    assert len(bundle["observations"]) == 1
    assert len(bundle["scores"]) == 1


async def test_langfuse_catalog_uses_required_experiment_window_and_cursor() -> None:
    connector = object.__new__(LangfuseConnector)
    connector.page_size = 1000
    connector.project_id = None
    connector.project_name = None
    connector.http = FakeHttp(
        [
            {"data": [{"id": "project-1", "name": "Support"}]},
            {
                "data": [
                    {
                        "id": "experiment-1",
                        "name": "candidate",
                        "datasetId": "dataset-1",
                        "startTime": "2026-01-01T00:00:00Z",
                    }
                ],
                "meta": {"cursor": "next-experiment"},
            },
            {"data": [], "meta": {}},
        ]
    )

    catalog = await connector.catalog({ResourceKind.EXPERIMENT})

    assert catalog.items[0].name == "candidate"
    assert catalog.items[0].source_project_name == "Support"
    assert catalog.items[0].kind is ResourceKind.EXPERIMENT
    first_experiment_call = connector.http.calls[1]
    assert first_experiment_call[2]["params"]["fromStartTime"].startswith("1970-")
    assert first_experiment_call[2]["params"]["limit"] == 100
    assert first_experiment_call[2]["params"]["fields"] == "core"
    second_experiment_call = connector.http.calls[2]
    assert second_experiment_call[2]["params"]["cursor"] == "next-experiment"


async def test_langfuse_experiment_items_preserve_io_scores_and_metrics() -> None:
    connector = object.__new__(LangfuseConnector)
    connector.page_size = 1000
    connector.http = FakeHttp(
        [
            {
                "data": [
                    {
                        # `id` is the observation id; `experimentItemId` is the
                        # dataset item, confirmed against Langfuse Cloud v4.
                        "id": "run-1",
                        "experimentItemId": "dataset-item-1",
                        "input": '{"question":"Why?"}',
                        "output": '{"answer":"Because"}',
                        "expectedOutput": '{"answer":"Because"}',
                        "startTime": "2026-01-01T00:00:00Z",
                        "endTime": "2026-01-01T00:00:01Z",
                        "scores": [
                            {
                                "name": "correct",
                                "value": 1,
                                "comment": "Exact match",
                                "source": "EVAL",
                            },
                            {"name": "quality", "value": 4},
                            {
                                "name": "sentiment",
                                "value": "positive",
                                "comment": "Friendly response",
                            },
                        ],
                    }
                ],
                "meta": {},
            }
        ]
    )
    experiment = CatalogItem(ResourceKind.EXPERIMENT, "experiment-1", "candidate")

    pages = [
        page
        async for page in connector.pages(
            experiment,
            window=Window(
                start=datetime(2026, 1, 1, tzinfo=UTC),
                end=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            cursor="__start__",
        )
    ]

    root, correct, quality, sentiment = list(pages[0].items)
    assert root["input"] == {"question": "Why?"}
    assert root["output"] == {"answer": "Because"}
    assert root["expected"] == {"answer": "Because"}
    assert correct["scores"] == {"correct": 1.0}
    assert correct["metadata"]["langfuse"]["comment"] == "Exact match"
    assert correct["metadata"]["langfuse"]["source"] == "EVAL"
    assert quality["metrics"] == {"quality": 4.0}
    assert sentiment["output"] == {"value": "positive"}
    assert "scores" not in sentiment
    assert sentiment["metadata"]["langfuse"]["mapped_as"] == "categorical"
    assert sentiment["metadata"]["langfuse"]["comment"] == "Friendly response"
    assert root["origin"] == {
        "object_type": "dataset",
        "id": "langfuse:dataset-item:dataset-item-1",
    }
    params = connector.http.calls[0][2]["params"]
    assert params["fromStartTime"] == "2026-01-01T00:00:00Z"
    assert params["toStartTime"] == "2026-02-01T00:00:00Z"
    assert params["limit"] == 100
    assert params["scoreLimit"] == 50
    assert "itemMetadata" in params["fields"]


async def test_langsmith_cursor_and_run_hierarchy_are_preserved(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            {
                "runs": [
                    {
                        "id": "root-run",
                        "trace_id": "root-run",
                        "name": "agent",
                        "run_type": "chain",
                        "inputs": {"question": "hello"},
                        "outputs": {"answer": "world"},
                        "start_time": "2026-01-01T00:00:00Z",
                        "end_time": "2026-01-01T00:00:01Z",
                        "first_token_time": "2026-01-01T00:00:00.250Z",
                        "extra": {
                            "metadata": {"ls_model_name": "gpt-4o"},
                            "invocation_params": {"temperature": 0.2},
                        },
                        "feedback_stats": {"correct": {"avg": 1, "count": 3}},
                        "tags": ["production", "  regression  ", ""],
                    },
                    {
                        "id": "child-run",
                        "trace_id": "root-run",
                        "parent_run_id": "root-run",
                        "name": "model",
                        "run_type": "llm",
                        "start_time": "2026-01-01T00:00:00Z",
                        "tags": ["retrieval"],
                    },
                ],
                "cursors": {"next": "opaque-next"},
            },
            {"runs": [], "cursors": {}},
        ]
    )
    item = CatalogItem(
        ResourceKind.LOGS,
        "project-1",
        "production",
        "project-1",
        "production",
    )

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(end=datetime(2026, 2, 1, tzinfo=UTC)),
            cursor="__start__",
        )
    ]

    assert pages[0].next_cursor == "opaque-next"
    first_page_items = list(pages[0].items)
    assert first_page_items[0]["scores"] == {"correct": 1.0}
    assert first_page_items[0]["metrics"]["time_to_first_token"] == 0.25
    assert first_page_items[0]["metadata"]["model"] == "gpt-4o"
    assert first_page_items[0]["metadata"]["langsmith"]["extra"]["invocation_params"] == {
        "temperature": 0.2
    }
    assert first_page_items[1]["span_parents"] == ["langsmith:trace:root-run"]
    assert first_page_items[1]["span_attributes"]["type"] == "llm"
    # Each LangSmith run carries its own tags, so they stay on their own span.
    assert first_page_items[0]["tags"] == ["production", "regression"]
    assert first_page_items[1]["tags"] == ["retrieval"]
    assert "tags" not in first_page_items[0]["metadata"]
    assert connector.http.calls[0][2]["json"]["end_time"] == "2026-02-01T00:00:00Z"
    assert "cursor" not in connector.http.calls[0][2]["json"]


async def test_langsmith_auto_uses_readable_managed_export(monkeypatch, tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.http = FakeHttp(
        [
            {
                "data": [
                    {
                        "id": "destination-1",
                        "config": {"bucket_name": "exports", "prefix": "langsmith"},
                    }
                ]
            }
        ]
    )
    connector.bulk_destination_id = None
    connector.state_dir = tmp_path
    monkeypatch.setattr(
        "to_braintrust.sources.langsmith._can_read_destination",
        lambda destination: True,
    )
    logs = CatalogItem(ResourceKind.LOGS, "project-1", "Support")

    plans = await connector.prepare_extraction([logs], ExtractionMode.AUTO)

    assert plans[logs.checkpoint_key].transport == "bulk"
    assert plans[logs.checkpoint_key].fingerprint == LANGSMITH_BULK_FINGERPRINT


async def test_langsmith_auto_falls_back_without_export_destination(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.http = FakeHttp([{"data": []}])
    connector.bulk_destination_id = None
    connector.state_dir = tmp_path
    logs = CatalogItem(ResourceKind.LOGS, "project-1", "Support")

    plans = await connector.prepare_extraction([logs], ExtractionMode.AUTO)

    assert plans[logs.checkpoint_key].transport == "api"


def test_langsmith_parquet_rows_normalize_json_and_identifiers() -> None:
    row = _normalize_export_run(
        {
            "id": 123,
            "trace_id": 456,
            "inputs": '{"question":"why"}',
            "outputs": '{"answer":"because"}',
            "extra": '{"metadata":{"model":"test"}}',
            "feedback_stats": '{"correct":{"avg":1}}',
            "tags": '["production"]',
        }
    )

    assert row["id"] == "123"
    assert row["trace_id"] == "456"
    assert row["inputs"] == {"question": "why"}
    assert row["feedback_stats"] == {"correct": {"avg": 1}}
    assert row["tags"] == ["production"]


async def test_langsmith_automatically_slices_run_queries_into_weeks(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            {"runs": [], "cursors": {}},
            {"runs": [], "cursors": {}},
            {"runs": [], "cursors": {}},
        ]
    )
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")
    window = Window(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 16, tzinfo=UTC),
    )

    pages = [page async for page in connector.pages(item, window=window, cursor=None)]

    bodies = [call[2]["json"] for call in connector.http.calls]
    assert [(body["start_time"], body["end_time"]) for body in bodies] == [
        ("2026-01-01T00:00:00Z", "2026-01-08T00:00:00Z"),
        ("2026-01-08T00:00:00Z", "2026-01-15T00:00:00Z"),
        ("2026-01-15T00:00:00Z", "2026-01-16T00:00:00Z"),
    ]
    assert [page.number for page in pages] == [1, 2, 3]
    assert _decode_window_cursor(pages[0].next_cursor) == (
        datetime(2026, 1, 8, tzinfo=UTC),
        None,
    )
    assert pages[-1].next_cursor is None


async def test_langsmith_window_cursor_resumes_api_page_and_next_week(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            {"runs": [], "cursors": {}},
            {"runs": [], "cursors": {}},
        ]
    )
    start = datetime(2026, 1, 1, tzinfo=UTC)
    resume_cursor = _encode_window_cursor(start, "opaque-page")
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(start=start, end=datetime(2026, 1, 9, tzinfo=UTC)),
            cursor=resume_cursor,
        )
    ]

    first_body = connector.http.calls[0][2]["json"]
    assert first_body["start_time"] == "2026-01-01T00:00:00Z"
    assert first_body["end_time"] == "2026-01-08T00:00:00Z"
    assert first_body["cursor"] == "opaque-page"
    assert pages[0].cursor == resume_cursor
    assert _decode_window_cursor(pages[0].next_cursor) == (
        datetime(2026, 1, 8, tzinfo=UTC),
        None,
    )
    assert "cursor" not in connector.http.calls[1][2]["json"]


async def test_langsmith_paginates_within_a_week_without_boundary_duplicates(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            {
                "runs": [
                    {
                        "id": "boundary-run",
                        "start_time": "2026-01-08T00:00:00Z",
                    }
                ],
                "cursors": {"next": "next-page"},
            },
            {"runs": [], "cursors": {}},
            {"runs": [], "cursors": {}},
        ]
    )
    start = datetime(2026, 1, 1, tzinfo=UTC)
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(start=start, end=datetime(2026, 1, 9, tzinfo=UTC)),
            cursor=None,
        )
    ]

    assert list(pages[0].items) == []
    assert _decode_window_cursor(pages[0].next_cursor) == (start, "next-page")
    assert connector.http.calls[1][2]["json"]["cursor"] == "next-page"
    assert connector.http.calls[1][2]["json"]["end_time"] == "2026-01-08T00:00:00Z"
    assert connector.http.calls[2][2]["json"]["start_time"] == "2026-01-08T00:00:00Z"


async def test_langsmith_raw_checkpoint_cursor_keeps_legacy_query(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp([{"runs": [], "cursors": {}}])
    item = CatalogItem(ResourceKind.LOGS, "project-1", "production")

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(
                start=datetime(2026, 1, 1, tzinfo=UTC),
                end=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            cursor="old-opaque-cursor",
        )
    ]

    body = connector.http.calls[0][2]["json"]
    assert body["start_time"] == "2026-01-01T00:00:00Z"
    assert body["end_time"] == "2026-02-01T00:00:00Z"
    assert body["cursor"] == "old-opaque-cursor"
    assert pages[0].cursor == "old-opaque-cursor"


async def test_langsmith_log_catalog_preserves_project_start_time() -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    connector.http = FakeHttp(
        [
            [
                {
                    "id": "project-1",
                    "name": "production",
                    "start_time": "2026-01-02T03:04:05Z",
                }
            ]
        ]
    )

    catalog = await connector.catalog({ResourceKind.LOGS})

    assert catalog.items[0].created_at == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def test_langsmith_combines_tag_and_raw_filters() -> None:
    from to_braintrust.sources.langsmith import _run_filter

    assert (
        _run_filter(
            Window(
                tags=("production", "agent"),
                raw_filter="gt(latency, 2)",
            )
        )
        == 'and(has(tags, "production"), has(tags, "agent"), gt(latency, 2))'
    )


async def test_langsmith_experiment_uses_disk_backed_dataset_lookup(tmp_path) -> None:
    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            [
                {
                    "id": "example-1",
                    "inputs": {"question": "What is 2+2?"},
                    "outputs": {"answer": "4"},
                    "metadata": {"split": "test", "dataset_split": ["regression"]},
                }
            ],
            {
                "runs": [
                    {
                        "id": "run-1",
                        "trace_id": "run-1",
                        "name": "candidate",
                        "inputs": {"question": "What is 2+2?"},
                        "outputs": {"answer": "4"},
                        "reference_example_id": "example-1",
                        "feedback_stats": {"correct": {"avg": 1, "count": 3}},
                        "tags": ["candidate-v2"],
                    }
                ],
                "cursors": {},
            },
        ]
    )
    experiment = CatalogItem(
        ResourceKind.EXPERIMENT,
        "experiment-1",
        "candidate",
        context={"dataset_id": "dataset-1"},
    )

    pages = [
        page
        async for page in connector.pages(
            experiment,
            window=Window(),
            cursor=None,
        )
    ]

    root, score = pages[0].items
    assert root["input"] == {"question": "What is 2+2?"}
    assert root["expected"] == {"answer": "4"}
    assert root["metadata"]["langsmith_run_id"] == "run-1"
    assert score["scores"] == {"correct": 1.0}
    assert score["metadata"]["langsmith"]["count"] == 3
    # The run's own tags merge with the splits of the dataset row it evaluated.
    assert root["tags"] == ["candidate-v2", "regression"]
    # The eval root references its dataset row; the scorer child does not.
    assert root["origin"] == {
        "object_type": "dataset",
        "id": "langsmith:dataset-item:example-1",
    }
    assert "origin" not in score
    assert connector.lookup.completed("dataset-1")


async def test_langsmith_dataset_splits_become_record_tags(tmp_path) -> None:
    from to_braintrust.lookup import JsonLookup

    connector = object.__new__(LangSmithConnector)
    connector.page_size = 100
    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "langsmith")
    connector.http = FakeHttp(
        [
            [
                {
                    "id": "example-1",
                    "inputs": {"question": "What is 2+2?"},
                    "outputs": {"answer": "4"},
                    "metadata": {"dataset_split": ["test", "regression"]},
                },
                {
                    "id": "example-2",
                    "inputs": {"question": "What is 3+3?"},
                    "metadata": {"owner": "eval-team"},
                },
            ],
        ]
    )
    dataset = CatalogItem(ResourceKind.DATASET, "dataset-1", "golden")

    pages = [page async for page in connector.pages(dataset, window=Window(), cursor=None)]

    split, unsplit = list(pages[0].items)
    # Splits are LangSmith's row-cohort concept and its closest thing to tags.
    assert split["tags"] == ["test", "regression"]
    assert split["metadata"]["dataset_split"] == ["test", "regression"]
    # An example outside any split stays untagged.
    assert "tags" not in unsplit


async def test_arize_uses_documented_catalog_page_limits() -> None:
    connector = object.__new__(ArizeConnector)
    connector.page_size = 500
    connector.http = FakeHttp(
        [
            {
                "spaces": [{"id": "space-1", "name": "Production"}],
                "pagination": {"has_more": False},
            },
            {
                "datasets": [
                    {
                        "id": "dataset-1",
                        "name": "Cases",
                        "space_id": "space-1",
                    }
                ],
                "pagination": {"has_more": False},
            },
            {
                "projects": [
                    {
                        "id": "project-1",
                        "name": "Assistant",
                        "space_id": "space-1",
                    }
                ],
                "pagination": {"has_more": False},
            },
            {
                "experiments": [
                    {
                        "id": "experiment-1",
                        "name": "Candidate",
                        "dataset_id": "dataset-1",
                    }
                ],
                "pagination": {"has_more": False},
            },
        ]
    )

    await connector.catalog(set(ResourceKind))

    assert {path: options["params"]["limit"] for _, path, options in connector.http.calls} == {
        "/v2/spaces": 100,
        "/v2/datasets": 100,
        "/v2/projects": 100,
        "/v2/experiments": 100,
    }


async def test_arize_auto_uses_flight_only_for_logs(monkeypatch, tmp_path) -> None:
    connector = object.__new__(ArizeConnector)
    connector.arize_url = "https://api.arize.com"
    connector.state_dir = tmp_path
    monkeypatch.setattr(
        "to_braintrust.sources.arize._flight_dependencies_available",
        lambda: True,
    )
    logs = CatalogItem(ResourceKind.LOGS, "project-1", "Support")
    dataset = CatalogItem(ResourceKind.DATASET, "dataset-1", "Golden")

    plans = await connector.prepare_extraction([logs, dataset], ExtractionMode.AUTO)

    assert plans[logs.checkpoint_key].transport == "flight"
    assert plans[logs.checkpoint_key].fingerprint == ARIZE_FLIGHT_FINGERPRINT
    assert plans[dataset.checkpoint_key].transport == "api"


async def test_arize_explicit_bulk_rejects_incomplete_resources(monkeypatch, tmp_path) -> None:
    connector = object.__new__(ArizeConnector)
    connector.arize_url = "https://api.arize.com"
    connector.state_dir = tmp_path
    monkeypatch.setattr(
        "to_braintrust.sources.arize._flight_dependencies_available",
        lambda: True,
    )
    dataset = CatalogItem(ResourceKind.DATASET, "dataset-1", "Golden")

    import pytest

    with pytest.raises(RuntimeError, match="complete for logs only"):
        await connector.prepare_extraction([dataset], ExtractionMode.BULK)


def test_arize_flight_rows_are_normalized_to_rest_shape() -> None:
    normalized = _normalize_flight_span(
        {
            "context.trace_id": "trace-1",
            "context.span_id": "span-1",
            "parent_span_id": "parent-1",
            "span.name": "model",
            "span.kind": "LLM",
            "span.status_code": "ERROR",
            "span.status_message": "bad response",
            "span.start_time": 1_767_225_600_000_000_000,
            "span.end_time": 1_767_225_601_000_000_000,
            "attributes.input.value": '{"prompt":"hello"}',
            "attributes.llm.token_count.total": 5,
            "eval.correct.score": 1.0,
            "eval.correct.label": "pass",
            "annotation.quality.score": 4,
            "annotation.quality.explanation": "reviewed",
        }
    )

    assert normalized["context"] == {"trace_id": "trace-1", "span_id": "span-1"}
    assert normalized["parent_id"] == "parent-1"
    assert normalized["name"] == "model"
    assert normalized["kind"] == "LLM"
    assert normalized["start_time"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert normalized["attributes"]["input.value"] == {"prompt": "hello"}
    assert normalized["attributes"]["llm.token_count.total"] == 5
    assert normalized["evaluations"]["correct"] == {"score": 1.0, "label": "pass"}
    assert normalized["annotations"]["quality"] == {
        "score": 4,
        "explanation": "reviewed",
    }


async def test_arize_span_mapping_and_cursor_pagination() -> None:
    connector = object.__new__(ArizeConnector)
    connector.page_size = 500
    connector.http = FakeHttp(
        [
            {
                "spans": [
                    {
                        "name": "llm.chat",
                        "context": {"trace_id": "trace-1", "span_id": "span-1"},
                        "kind": "LLM",
                        "status_code": "OK",
                        "start_time": "2026-01-01T00:00:00Z",
                        "end_time": "2026-01-01T00:00:01Z",
                        "attributes": {
                            "input.value": {"prompt": "hi"},
                            "output.value": {"text": "hello"},
                            "llm.token_count.prompt": 4,
                            # OpenInference encodes `tag.tags` as a JSON string.
                            "tag.tags": '["shopping","travel"]',
                        },
                        "evaluations": {"correct": {"score": 0.8}},
                        "annotations": [
                            {
                                "name": "quality",
                                "score": 4,
                                "label": "excellent",
                            }
                        ],
                    }
                ],
                "pagination": {"next_cursor": "next-1", "has_more": True},
            },
            {"spans": [], "pagination": {"has_more": False}},
        ]
    )
    item = CatalogItem(
        ResourceKind.LOGS,
        "project-1",
        "Arize project",
        "project-1",
        "Arize project",
    )

    pages = [
        page
        async for page in connector.pages(
            item,
            window=Window(),
            cursor="__start__",
        )
    ]

    assert pages[0].next_cursor == "next-1"
    first_page_items = list(pages[0].items)
    assert first_page_items[0]["is_root"] is True
    assert first_page_items[0]["span_attributes"]["name"] == "Arize trace"
    assert first_page_items[1]["span_attributes"]["type"] == "llm"
    assert first_page_items[1]["metrics"]["prompt_tokens"] == 4
    assert first_page_items[1]["scores"]["correct"] == 0.8
    assert first_page_items[1]["metrics"]["quality"] == 4
    assert first_page_items[1]["metadata"]["annotations"][0]["label"] == "excellent"
    # Arize tags each span individually, and its span list has no trace envelope
    # to hold them, so the synthetic root stays untagged.
    assert first_page_items[1]["tags"] == ["shopping", "travel"]
    assert "tags" not in first_page_items[0]
    assert connector.http.calls[0][2]["json"]["start_time"].startswith("1970-")
    assert connector.http.calls[0][2]["params"]["limit"] == 500
    assert "cursor" not in connector.http.calls[0][2]["params"]


def test_arize_combines_native_and_status_filters() -> None:
    assert (
        _span_filter(
            Window(
                raw_filter="latency_ms > 1000",
                has_error=True,
            )
        )
        == "(latency_ms > 1000) AND status_code = 'ERROR'"
    )
    assert _span_filter(Window(has_error=False)) == "status_code != 'ERROR'"


async def test_arize_rejects_ambiguous_tag_filter() -> None:
    connector = object.__new__(ArizeConnector)
    item = CatalogItem(ResourceKind.LOGS, "project-1", "Arize project")

    try:
        async for _ in connector.pages(
            item,
            window=Window(tags=("production",)),
            cursor=None,
        ):
            pass
    except RuntimeError as exc:
        assert "Use --filter" in str(exc)
    else:
        raise AssertionError("Arize --tags should fail instead of being ignored")


async def test_arize_experiment_uses_disk_backed_dataset_lookup(tmp_path) -> None:
    connector = object.__new__(ArizeConnector)
    connector.page_size = 500
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "arize")
    connector.http = FakeHttp(
        [
            {
                "examples": [
                    {
                        "id": "example-1",
                        "question": "What is 2+2?",
                        "answer": "4",
                    }
                ],
                "pagination": {"has_more": False},
            },
            {
                "experiment_runs": [
                    {
                        "id": "run-1",
                        "example_id": "example-1",
                        "output": "4",
                        "latency_ms": 120,
                        "model": "gpt-4o",
                        "evaluations": {"correct": {"score": 1}},
                        "annotations": [
                            {
                                "name": "quality",
                                "score": 4,
                                "label": "great",
                                "text": "Reviewed",
                            },
                            {
                                "name": "review",
                                "label": "approved",
                                "text": "Human approved",
                            },
                        ],
                    }
                ],
                "pagination": {"has_more": False},
            },
        ]
    )
    experiment = CatalogItem(
        ResourceKind.EXPERIMENT,
        "experiment-1",
        "candidate",
        context={
            "dataset_id": "dataset-1",
            "dataset_version_id": "version-1",
        },
    )

    pages = [
        page
        async for page in connector.pages(
            experiment,
            window=Window(),
            cursor=None,
        )
    ]

    root, score, annotation, review = pages[0].items
    assert root["input"] == "What is 2+2?"
    assert root["expected"] == "4"
    assert root["origin"] == {
        "object_type": "dataset",
        "id": "arize:dataset-item:example-1",
    }
    assert root["metrics"]["latency"] == 0.12
    assert root["metadata"]["model"] == "gpt-4o"
    assert score["scores"] == {"correct": 1.0}
    assert annotation["metrics"] == {"quality": 4.0}
    assert annotation["metadata"]["arize"]["mapped_as"] == "metric"
    assert annotation["metadata"]["arize"]["label"] == "great"
    assert annotation["metadata"]["arize"]["text"] == "Reviewed"
    assert review["output"] == {"value": "approved"}
    assert review["metadata"]["arize"]["mapped_as"] == "categorical"
    assert review["metadata"]["arize"]["text"] == "Human approved"
    assert connector.lookup.completed("dataset-1@version-1")
    assert [call[2]["params"]["limit"] for call in connector.http.calls] == [500, 500]


async def test_arize_experiment_rows_respect_date_window(tmp_path) -> None:
    connector = object.__new__(ArizeConnector)
    connector.page_size = 500
    from to_braintrust.lookup import JsonLookup

    connector.lookup = JsonLookup(tmp_path / "source-cache.sqlite", "arize")
    connector.http = FakeHttp(
        [
            {
                "examples": [],
                "pagination": {"has_more": False},
            },
            {
                "experiment_runs": [
                    {
                        "id": "before",
                        "created_at": "2025-12-31T23:59:59Z",
                        "output": "old",
                    },
                    {
                        "id": "inside",
                        "created_at": "2026-01-15T00:00:00Z",
                        "output": "current",
                    },
                    {
                        "id": "at-end",
                        "created_at": "2026-02-01T00:00:00Z",
                        "output": "new",
                    },
                ],
                "pagination": {"has_more": False},
            },
        ]
    )
    experiment = CatalogItem(
        ResourceKind.EXPERIMENT,
        "experiment-1",
        "candidate",
        context={"dataset_id": "dataset-1"},
    )

    pages = [
        page
        async for page in connector.pages(
            experiment,
            window=Window(
                start=datetime(2026, 1, 1, tzinfo=UTC),
                end=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            cursor=None,
        )
    ]

    assert [event["id"] for event in pages[0].items] == ["arize:experiment-item:inside"]


def test_connector_credentials_are_source_specific() -> None:
    settings = Settings.model_construct(
        langfuse_public_key=None,
        langfuse_secret_key=None,
    )
    try:
        LangfuseConnector(settings, page_size=100, request_workers=1)
    except ValueError as exc:
        assert "LANGFUSE_PUBLIC_KEY" in str(exc)
    else:
        raise AssertionError("missing Langfuse credentials should fail")


def test_langfuse_root_takes_trace_attributes_from_any_observation() -> None:
    # Langfuse Python SDK v3's `update_trace` sets trace attributes on one span
    # only. Here a child arrives first, on an earlier page, and the span that
    # carries the attributes arrives later. The root must still get them.
    roots = _TraceRoots()
    child = {
        "id": "obs-child",
        "traceId": "trace-1",
        "parentObservationId": "obs-turn",
        "name": "retrieve",
        "startTime": "2026-01-01T00:00:01Z",
    }
    turn = {
        "id": "obs-turn",
        "traceId": "trace-1",
        "name": "meal-plan-turn",
        "startTime": "2026-01-01T00:00:00Z",
        "traceName": "meal-plan-turn",
        "tags": ["production", "web"],
        "userId": "user-7",
        "sessionId": "session-3",
        "release": "2026.01",
    }
    first_page = list(_observation_page_events([child], Window(), roots))
    second_page = list(_observation_page_events([turn, dict(turn, id="obs-llm")], Window(), roots))

    root, child_event = first_page
    assert root["id"] == "langfuse:trace:trace-1"
    assert root["is_root"] is True
    assert root["_is_merge"] is True
    assert root["span_attributes"]["name"] == "Langfuse trace"
    assert "tags" not in root
    assert child_event["root_span_id"] == root["id"]

    # The update carries only what the root lacked, as a merge, and the
    # attributes are not repeated for the next observation that has them.
    update, turn_event, llm_event = second_page
    assert update["id"] == root["id"]
    assert update["_is_merge"] is True
    assert update["span_attributes"]["name"] == "meal-plan-turn"
    assert update["tags"] == ["production", "web"]
    assert update["metadata"]["user_id"] == "user-7"
    assert update["metadata"]["session_id"] == "session-3"
    assert update["metadata"]["release"] == "2026.01"
    assert turn_event["id"] == "langfuse:span:obs-turn"
    assert llm_event["id"] == "langfuse:span:obs-llm"


def test_langfuse_root_update_never_restores_placeholder_name() -> None:
    roots = _TraceRoots()
    named = {"id": "obs-1", "traceId": "trace-1", "traceName": "agent"}
    tagged = {"id": "obs-2", "traceId": "trace-1", "tags": ["beta"]}
    root, _, update, _ = list(_observation_page_events([named, tagged], Window(), roots))
    assert root["span_attributes"]["name"] == "agent"
    assert update["tags"] == ["beta"]
    assert "name" not in update["span_attributes"]


def test_langfuse_trace_roots_are_bounded() -> None:
    roots = _TraceRoots(limit=2)
    for trace_id in ("a", "b", "c"):
        roots.add(trace_id, set())
    assert roots.get("a") is None
    assert roots.get("c") == set()
