from __future__ import annotations

import math
from datetime import datetime
from typing import Any

from to_braintrust.util import compact, isoformat, jsonable, unix_seconds


def source_id(source: str, kind: str, value: Any) -> str:
    return f"{source}:{kind}:{value}"


def dataset_event(
    source: str,
    item_id: Any,
    *,
    input: Any,
    expected: Any = None,
    metadata: dict[str, Any] | None = None,
    created_at: Any = None,
) -> dict[str, Any]:
    metadata = jsonable(metadata) or {}
    source_metadata = metadata.get(source) if isinstance(metadata.get(source), dict) else {}
    return compact(
        {
            "id": source_id(source, "dataset-item", item_id),
            "input": jsonable(input),
            "expected": jsonable(expected),
            "metadata": {
                **metadata,
                source: {**source_metadata, "item_id": str(item_id)},
            },
            "created": isoformat(created_at),
        }
    )


def span_event(
    source: str,
    *,
    trace_id: Any,
    span_id: Any,
    parent_span_id: Any = None,
    name: str,
    span_type: str = "task",
    input: Any = None,
    output: Any = None,
    expected: Any = None,
    error: Any = None,
    start: Any = None,
    end: Any = None,
    metrics: dict[str, Any] | None = None,
    scores: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    root_id = source_id(source, "trace", trace_id)
    event_id = root_id if str(span_id) == str(trace_id) else source_id(source, "span", span_id)
    parent_id = (
        source_id(source, "span", parent_span_id)
        if parent_span_id and str(parent_span_id) != str(trace_id)
        else root_id
    )
    is_root = event_id == root_id
    timing = compact({"start": _seconds(start), "end": _seconds(end)})
    metadata = jsonable(metadata) or {}
    source_metadata = metadata.get(source) if isinstance(metadata.get(source), dict) else {}
    return compact(
        {
            "id": event_id,
            "span_id": event_id,
            "root_span_id": root_id,
            "span_parents": [] if is_root else [parent_id],
            "is_root": is_root,
            "span_attributes": {"name": name, "type": normalize_span_type(span_type)},
            "input": jsonable(input),
            "output": jsonable(output),
            "expected": jsonable(expected),
            "error": jsonable(error),
            "metrics": {**timing, **numeric_values(metrics or {})},
            "scores": numeric_values(scores or {}, score_only=True) or None,
            "metadata": {
                **metadata,
                source: {
                    **source_metadata,
                    "trace_id": str(trace_id),
                    "span_id": str(span_id),
                    "parent_span_id": str(parent_span_id) if parent_span_id else None,
                },
            },
            "created": isoformat(start),
        }
    )


def experiment_event(
    source: str,
    item_id: Any,
    *,
    input: Any,
    output: Any,
    expected: Any = None,
    metadata: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
    start: Any = None,
    end: Any = None,
    error: Any = None,
) -> dict[str, Any]:
    event_id = source_id(source, "experiment-item", item_id)
    metadata = jsonable(metadata) or {}
    source_metadata = metadata.get(source) if isinstance(metadata.get(source), dict) else {}
    return compact(
        {
            "id": event_id,
            "span_id": event_id,
            "root_span_id": event_id,
            "span_parents": [],
            "is_root": True,
            "span_attributes": {"name": "eval", "type": "eval"},
            "input": jsonable(input),
            "output": jsonable(output),
            "expected": jsonable(expected),
            "error": jsonable(error),
            "metrics": {
                **compact({"start": _seconds(start), "end": _seconds(end)}),
                **numeric_values(metrics or {}),
            },
            "metadata": {
                **metadata,
                source: {**source_metadata, "item_id": str(item_id)},
            },
            "created": isoformat(start),
        }
    )


def score_span_events(
    source: str,
    root: dict[str, Any],
    scores: dict[str, Any] | None,
    *,
    score_metadata: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    raw_scores = jsonable(scores or {})
    root_id = root["root_span_id"]
    scorer_input = compact(
        {
            "input": root.get("input"),
            "output": root.get("output"),
            "expected": root.get("expected"),
            "metadata": root.get("metadata"),
        }
    )
    events = []
    for raw_name, raw_value in raw_scores.items():
        name = str(raw_name)
        value = numeric_values({name: raw_value}).get(name)
        is_score = value is not None and 0 <= value <= 1
        is_metric = value is not None and not is_score
        mapped_as = "score" if is_score else "metric" if is_metric else "categorical"
        events.append(
            compact(
                {
                    "id": source_id(source, "experiment-score", f"{root_id}:{name}"),
                    "span_id": source_id(source, "experiment-score", f"{root_id}:{name}"),
                    "root_span_id": root_id,
                    "span_parents": [root_id],
                    "is_root": False,
                    "span_attributes": {
                        "name": name,
                        "type": "score",
                        "purpose": "scorer",
                    },
                    "input": scorer_input,
                    "output": {"score": value} if value is not None else {"value": raw_value},
                    "scores": {name: value} if is_score else None,
                    "metrics": {name: value} if is_metric else None,
                    "metadata": {
                        source: {
                            "score_name": name,
                            "mapped_as": mapped_as,
                            **jsonable((score_metadata or {}).get(name, {})),
                        }
                    },
                    "created": root.get("created"),
                }
            )
        )
    return events


def normalize_span_type(value: str | None) -> str:
    value = str(value or "").lower()
    if value in {"eval", "evaluation"}:
        return "eval"
    if value in {"llm", "generation", "chat_model"}:
        return "llm"
    if value in {"tool", "retriever", "retrieval"}:
        return "tool"
    if value in {"guardrail", "evaluator", "classifier", "score"}:
        return "classifier"
    return "task"


def numeric_values(values: dict[str, Any], *, score_only: bool = False) -> dict[str, float]:
    output = {}
    for key, value in values.items():
        if isinstance(value, (bool, int, float)):
            number = float(value)
        else:
            continue
        if not math.isfinite(number):
            continue
        if not score_only or 0 <= number <= 1:
            output[str(key)] = number
    return output


def _seconds(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, int | float):
        number = float(value)
        return number / 1000 if number > 10_000_000_000 else number
    if isinstance(value, datetime):
        return value.timestamp()
    return unix_seconds(value)
