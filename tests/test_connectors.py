import copy
from datetime import UTC, datetime

from to_braintrust.config import Settings
from to_braintrust.models import CatalogItem, ResourceKind, Window
from to_braintrust.sources import registry
from to_braintrust.sources.arize import ArizeConnector, _span_filter
from to_braintrust.sources.langfuse import LangfuseConnector
from to_braintrust.sources.langsmith import LangSmithConnector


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
    assert root["metadata"]["tags"] == ["production"]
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
                        "id": "run-1",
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
                    },
                    {
                        "id": "child-run",
                        "trace_id": "root-run",
                        "parent_run_id": "root-run",
                        "name": "model",
                        "run_type": "llm",
                        "start_time": "2026-01-01T00:00:00Z",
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
    assert connector.http.calls[0][2]["json"]["end_time"] == "2026-02-01T00:00:00Z"
    assert "cursor" not in connector.http.calls[0][2]["json"]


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
                    "metadata": {"split": "test"},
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
    assert connector.lookup.completed("dataset-1")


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
    assert connector.http.calls[0][2]["json"]["start_time"].startswith("1970-")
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
