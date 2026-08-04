from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Annotated, Any

import httpx
import typer

from to_braintrust.bt_sync_target import BtSyncTarget
from to_braintrust.checkpoint import Checkpoint
from to_braintrust.config import (
    Settings,
    config_routes,
    load_config,
    parse_csv,
    parse_datetime,
    parse_resources,
)
from to_braintrust.migrate import Migrator
from to_braintrust.models import ExtractionMode, Selection, Window
from to_braintrust.progress import RichMigrationProgress
from to_braintrust.sources import registry
from to_braintrust.tuning import RuntimeTuning

SOURCE_HELP = f"Source platform: {', '.join(registry.ids())}."

app = typer.Typer(
    no_args_is_help=True,
    pretty_exceptions_enable=False,
    add_completion=False,
)


@app.command()
def main(
    source: Annotated[
        str | None,
        typer.Argument(help=SOURCE_HELP),
    ] = None,
    config: Annotated[
        Path | None,
        typer.Option(help="Optional TOML file for reusable selection and routing."),
    ] = None,
    projects: Annotated[
        str | None, typer.Option(help="Comma-separated source project/space names.")
    ] = None,
    resources: Annotated[
        str | None,
        typer.Option(help="all, or a comma-separated list: datasets,experiments,logs."),
    ] = None,
    datasets: Annotated[
        str | None, typer.Option(help="Optional comma-separated dataset names.")
    ] = None,
    experiments: Annotated[
        str | None, typer.Option(help="Optional comma-separated experiment names.")
    ] = None,
    start: Annotated[
        str | None, typer.Option(help="Inclusive ISO-8601 start for experiments and logs.")
    ] = None,
    end: Annotated[
        str | None, typer.Option(help="Exclusive ISO-8601 end for experiments and logs.")
    ] = None,
    tags: Annotated[str | None, typer.Option(help="Optional comma-separated log tags.")] = None,
    has_error: Annotated[
        bool | None,
        typer.Option(
            "--errors-only/--success-only",
            help="Restrict logs to failed or successful source spans.",
        ),
    ] = None,
    raw_filter: Annotated[
        str | None,
        typer.Option("--filter", help="Optional source-native log filter expression."),
    ] = None,
    destination_project: Annotated[
        str | None,
        typer.Option(help="Send all selected resources to one Braintrust project."),
    ] = None,
    state_dir: Annotated[
        Path | None, typer.Option(help="Directory for resumable migration state.")
    ] = None,
    resume: Annotated[
        bool, typer.Option("--resume/--no-resume", help="Resume completed resources.")
    ] = True,
    extract: Annotated[
        ExtractionMode | None,
        typer.Option(help="Extraction transport: auto, api, or bulk."),
    ] = None,
    dry_run: Annotated[
        bool, typer.Option(help="Show selected routes without writing to Braintrust.")
    ] = False,
) -> None:
    """Migrate datasets, experiments, and logs into Braintrust."""
    try:
        file_data = load_config(config)
        source_id = source or file_data.get("source")
        if not source_id:
            raise ValueError("Provide a source argument or set source in the config file")
        connector_type = registry.get(str(source_id).lower())
        selection_data = file_data.get("selection") or {}
        start_at = parse_datetime(start or selection_data.get("start"))
        end_at = parse_datetime(end or selection_data.get("end"))
        if start_at and end_at and start_at >= end_at:
            raise ValueError("--start must be before --end")
        selection = Selection(
            resources=parse_resources(resources or selection_data.get("resources") or "all"),
            projects=parse_csv(projects)
            if projects is not None
            else _string_set(selection_data.get("projects")),
            datasets=parse_csv(datasets)
            if datasets is not None
            else _string_set(selection_data.get("datasets")),
            experiments=parse_csv(experiments)
            if experiments is not None
            else _string_set(selection_data.get("experiments")),
            window=Window(
                start=start_at,
                end=end_at,
                tags=tuple(
                    sorted(
                        parse_csv(tags)
                        if tags is not None
                        else _string_set(selection_data.get("tags")) or ()
                    )
                ),
                has_error=(has_error if has_error is not None else selection_data.get("has_error")),
                raw_filter=raw_filter or selection_data.get("filter"),
            ),
            routes=config_routes(file_data),
            default_destination_project=destination_project
            or selection_data.get("destination_project"),
            extraction_mode=ExtractionMode(extract or selection_data.get("extract") or "auto"),
            dry_run=dry_run,
        )
        settings = Settings()
        resolved_state_dir = state_dir or Path(".to-braintrust") / connector_type.id
    except (KeyError, TypeError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    try:
        asyncio.run(
            _run(
                connector_type,
                settings,
                selection,
                resolved_state_dir,
                resume,
            )
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except (RuntimeError, httpx.HTTPError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from exc


async def _run(
    connector_type: Any,
    settings: Settings,
    selection: Selection,
    state_dir: Path,
    resume: bool,
) -> None:
    if not resume:
        cache_path = state_dir / "source-cache.sqlite"
        for path in (
            cache_path,
            cache_path.with_name(f"{cache_path.name}-wal"),
            cache_path.with_name(f"{cache_path.name}-shm"),
        ):
            path.unlink(missing_ok=True)
    tuning = RuntimeTuning.detect(
        state_dir,
        settings,
        default_page_size=connector_type.default_page_size,
        maximum_page_size=connector_type.maximum_page_size,
    )
    target = BtSyncTarget(state_dir, settings, tuning, fresh=not resume)
    checkpoint = Checkpoint(state_dir / "checkpoint.json", resume=resume)
    checkpoint_source = checkpoint.value("source")
    if checkpoint_source and checkpoint_source != connector_type.id:
        raise ValueError(
            f"State directory belongs to {checkpoint_source!r}, not "
            f"{connector_type.id!r}; choose another --state-dir"
        )
    if not checkpoint_source:
        checkpoint.set_value("source", connector_type.id)
    typer.echo(
        f"Source: {connector_type.display_name}\n"
        "Runtime: automatic "
        f"({tuning.resource_workers} resource workers, "
        f"{tuning.upload_processes} upload slot(s), "
        f"{tuning.page_size:,}-record pages, "
        f"{tuning.partition_bytes // (1024 * 1024)} MiB partitions)"
    )
    if connector_type.id == "langsmith":
        typer.echo("LangSmith export: automatic 7-day windows with proactive API pacing")
    with RichMigrationProgress() as progress:
        source = connector_type(
            settings,
            page_size=tuning.page_size,
            request_workers=tuning.resource_workers,
            on_retry=progress.retry,
            state_dir=state_dir,
        )
        try:
            await Migrator(source, target, checkpoint, tuning, progress).run(selection)
        finally:
            await source.close()
            await target.close()


def _string_set(value: Any) -> set[str] | None:
    if value is None:
        return None
    if isinstance(value, str):
        return parse_csv(value)
    return {str(item) for item in value}


if __name__ == "__main__":
    app()
