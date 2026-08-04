from __future__ import annotations

import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from to_braintrust.models import ResourceKind, Route

MAX_PAGE_SIZE = 2000
Resource = ResourceKind


def parse_datetime(value: str | datetime | None) -> datetime | None:
    if value is None or isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def parse_csv(value: str | None) -> set[str] | None:
    if not value:
        return None
    values = {item.strip() for item in value.split(",") if item.strip()}
    return values or None


def parse_resources(value: str | list[str]) -> set[ResourceKind]:
    names = parse_csv(value) if isinstance(value, str) else set(value)
    names = names or {"all"}
    if "all" in names:
        return set(ResourceKind)
    try:
        return {ResourceKind(name) for name in names}
    except ValueError as exc:
        allowed = ", ".join(resource.value for resource in ResourceKind)
        raise ValueError(
            f"Resources must be 'all' or a comma-separated subset of: {allowed}"
        ) from exc


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    braintrust_url: str = Field(
        "https://api.braintrust.dev",
        validation_alias=AliasChoices("BRAINTRUST_URL", "BRAINTRUST_API_URL"),
    )
    braintrust_api_key: str | None = None

    opik_url: str = "https://www.comet.com/opik/api"
    opik_api_key: str | None = None
    opik_workspace: str | None = None

    langfuse_base_url: str = "https://cloud.langfuse.com"
    langfuse_public_key: str | None = None
    langfuse_secret_key: str | None = None
    langfuse_blob_export_uri: str | None = None

    langsmith_endpoint: str = "https://api.smith.langchain.com"
    langsmith_api_key: str | None = None
    langsmith_workspace_id: str | None = None
    langsmith_bulk_export_destination_id: str | None = None

    arize_url: str = "https://api.arize.com"
    arize_api_key: str | None = None

    timeout_seconds: float = Field(60.0, alias="TO_BRAINTRUST_TIMEOUT_SECONDS", gt=0)
    retry_attempts: int = Field(8, alias="TO_BRAINTRUST_RETRY_ATTEMPTS", ge=1)
    page_size: int | None = Field(None, alias="TO_BRAINTRUST_PAGE_SIZE", ge=1)
    partition_bytes: int | None = Field(None, alias="TO_BRAINTRUST_PARTITION_BYTES", ge=1024 * 1024)
    resource_workers: int | None = Field(None, alias="TO_BRAINTRUST_RESOURCE_WORKERS", ge=1, le=64)
    buffered_partitions: int | None = Field(
        None, alias="TO_BRAINTRUST_BUFFERED_PARTITIONS", ge=1, le=8
    )
    upload_processes: int | None = Field(None, alias="TO_BRAINTRUST_UPLOAD_PROCESSES", ge=1, le=16)
    bt_workers: int | None = Field(None, alias="TO_BRAINTRUST_BT_WORKERS", ge=1, le=64)

    @field_validator(
        "opik_url",
        "braintrust_url",
        "langfuse_base_url",
        "langsmith_endpoint",
        "arize_url",
    )
    @classmethod
    def strip_trailing_slash(cls, value: str) -> str:
        return value.rstrip("/")


def load_config(path: Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    with path.open("rb") as config_file:
        return tomllib.load(config_file)


def config_routes(data: dict[str, Any]) -> tuple[Route, ...]:
    routes = []
    for raw in data.get("routes", []):
        kind = raw.get("resource")
        routes.append(
            Route(
                destination_project=raw["destination_project"],
                kind=ResourceKind(kind) if kind else None,
                source_project=raw.get("source_project"),
                source_name=raw.get("source_name"),
                destination_name=raw.get("destination_name"),
            )
        )
    return tuple(routes)
