from to_braintrust.source_mapping import (
    dataset_event,
    dataset_origin,
    experiment_event,
    normalize_span_type,
    span_event,
    tag_list,
)


def test_tag_list_normalizes_every_shape_sources_return() -> None:
    # Opik and LangSmith return a JSON array.
    assert tag_list(["production", "regression"]) == ["production", "regression"]
    # Arize's OpenInference `tag.tags` attribute is a JSON-encoded string.
    assert tag_list('["batch","nightly"]') == ["batch", "nightly"]
    # A bare string is a single tag, not a character sequence.
    assert tag_list("production") == ["production"]
    # Blanks are dropped and repeats collapse, because Braintrust rejects
    # duplicate tags on one row.
    assert tag_list(["  production  ", "", None, "production"]) == ["production"]
    # Several sources can contribute to one span's tag list.
    assert tag_list(["a"], '["b"]', ("c",)) == ["a", "b", "c"]
    # Nothing to tag stays absent rather than becoming an empty list.
    assert tag_list(None) is None
    assert tag_list([]) is None
    assert tag_list("[]") is None
    assert tag_list({"not": "a tag list"}) is None
    # Malformed JSON is kept verbatim instead of being silently dropped.
    assert tag_list('["unterminated') == ['["unterminated']
    # Non-string scalars are coerced rather than discarded.
    assert tag_list([1, True]) == ["1"]


def test_every_event_builder_emits_native_tags() -> None:
    dataset = dataset_event("langsmith", "item-1", input={"x": 1}, tags=["train"])
    assert dataset["tags"] == ["train"]
    assert "tags" not in dataset_event("langsmith", "item-2", input={"x": 1})

    span = span_event("arize", trace_id="t", span_id="s", name="s", tags='["batch"]')
    assert span["tags"] == ["batch"]
    assert "tags" not in span_event("arize", trace_id="t", span_id="s2", name="s")

    experiment = experiment_event(
        "arize", "run-1", input={"x": 1}, output={"y": 2}, tags=["baseline"]
    )
    assert experiment["tags"] == ["baseline"]
    assert "tags" not in experiment_event("arize", "run-2", input={"x": 1}, output={"y": 2})


def test_dataset_origin_names_the_row_but_leaves_the_object_to_the_engine() -> None:
    # The id must match what dataset_event produced for the same source row, or
    # Braintrust cannot resolve the reference.
    row = dataset_event("langsmith", "example-1", input={"x": 1})
    origin = dataset_origin("langsmith", "example-1")
    assert origin == {"object_type": "dataset", "id": "langsmith:dataset-item:example-1"}
    assert origin["id"] == row["id"]
    # `object_id` is the destination dataset's Braintrust ID, which only the
    # engine knows, so the connector must not invent one.
    assert "object_id" not in origin
    assert dataset_origin("langsmith", None) is None


def test_experiment_builders_emit_origin_only_when_a_dataset_row_is_known() -> None:
    linked = experiment_event(
        "arize", "run-1", input={"x": 1}, output={"y": 2}, origin=dataset_origin("arize", "ex-1")
    )
    assert linked["origin"] == {"object_type": "dataset", "id": "arize:dataset-item:ex-1"}
    assert "origin" not in experiment_event("arize", "run-2", input={"x": 1}, output={"y": 2})

    span = span_event(
        "langsmith",
        trace_id="t",
        span_id="t",
        name="eval",
        origin=dataset_origin("langsmith", "ex-1"),
    )
    assert span["origin"]["id"] == "langsmith:dataset-item:ex-1"
    assert "origin" not in span_event("langsmith", trace_id="t", span_id="s", name="child")


def test_evaluating_span_types_map_to_a_braintrust_span_type() -> None:
    mapped = {value: normalize_span_type(value) for value in ("guardrail", "evaluator", "score")}
    assert mapped == {"guardrail": "function", "evaluator": "function", "score": "function"}
    assert normalize_span_type("retriever") == "tool"
    assert normalize_span_type("generation") == "llm"
    assert normalize_span_type(None) == "task"
    assert normalize_span_type("something-new") == "task"
