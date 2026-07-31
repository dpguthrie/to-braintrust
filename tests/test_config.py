from datetime import UTC
from pathlib import Path

import pytest

from to_braintrust.config import (
    Settings,
    config_routes,
    load_config,
    parse_csv,
    parse_datetime,
    parse_resources,
)
from to_braintrust.models import ResourceKind


def test_parse_csv_and_resources() -> None:
    assert parse_csv(" alpha, beta,alpha ") == {"alpha", "beta"}
    assert parse_resources("datasets,logs") == {
        ResourceKind.DATASET,
        ResourceKind.LOGS,
    }
    assert parse_resources("all") == set(ResourceKind)


def test_parse_datetime_normalizes_utc() -> None:
    parsed = parse_datetime("2026-01-02T03:04:05")
    assert parsed.tzinfo == UTC
    assert parsed.isoformat() == "2026-01-02T03:04:05+00:00"


def test_invalid_resource_is_clear() -> None:
    with pytest.raises(ValueError, match="Resources must be"):
        parse_resources("prompts")


def test_example_config_parses_selection_and_ordered_routes() -> None:
    config = load_config(Path("migration.example.toml"))
    routes = config_routes(config)

    assert config["source"] == "langfuse"
    assert set(config["selection"]["resources"]) == {
        "datasets",
        "experiments",
        "logs",
    }
    assert [route.kind for route in routes] == [
        ResourceKind.LOGS,
        ResourceKind.DATASET,
        ResourceKind.EXPERIMENT,
    ]
    assert routes[1].destination_name == "golden"


def test_standard_bt_api_url_alias_is_supported(monkeypatch) -> None:
    monkeypatch.setenv("BRAINTRUST_API_URL", "https://braintrust.internal/")

    assert Settings().braintrust_url == "https://braintrust.internal"
