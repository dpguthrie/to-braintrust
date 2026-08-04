import asyncio
import json
from datetime import UTC, datetime

from to_braintrust.checkpoint import Checkpoint
from to_braintrust.migrate import Migrator, _stream_key
from to_braintrust.models import (
    Catalog,
    CatalogItem,
    Page,
    ResourceKind,
    Route,
    Selection,
    Window,
)
from to_braintrust.sources.base import SourceConnector
from to_braintrust.tuning import RuntimeTuning


class FakeSource(SourceConnector):
    id = "fake"
    display_name = "Fake"
    default_page_size = 100
    maximum_page_size = 100

    def __init__(self) -> None:
        self.calls = []

    async def catalog(self, resources):
        del resources
        return Catalog(
            (
                CatalogItem(
                    ResourceKind.LOGS,
                    "project-1",
                    "production",
                    "project-1",
                    "production",
                ),
                CatalogItem(
                    ResourceKind.DATASET,
                    "dataset-1",
                    "golden",
                    "project-1",
                    "production",
                ),
                CatalogItem(
                    ResourceKind.EXPERIMENT,
                    "experiment-1",
                    "candidate",
                    "project-1",
                    "production",
                    created_at=datetime(2026, 2, 1, tzinfo=UTC),
                    context={"dataset_id": "dataset-1"},
                    tags=("baseline",),
                ),
            )
        )

    async def pages(self, item, *, window, cursor):
        self.calls.append((item.id, cursor, window.start, window.end))
        event = {"id": f"{item.id}:event", "input": {"source": item.id}}
        if item.kind is ResourceKind.EXPERIMENT:
            event["origin"] = {
                "object_type": "dataset",
                "id": "fake:dataset-item:row",
            }
        yield Page(cursor or "__start__", None, [event], 1, 1)


class FakeTarget:
    def __init__(self):
        self.projects = []
        self.datasets = []
        self.experiments = []
        self.logs = []
        self.tagged = []

    async def check(self):
        return None

    async def apply_tags(self, target_id, tags):
        self.tagged.append((target_id, tags))

    async def resolve_object_id(self, handle):
        return f"bt-uuid:{handle}" if handle.startswith("dataset:") else None

    async def create_project(self, name, description):
        del description
        self.projects.append(name)
        return f"project:{name}"

    async def create_dataset(self, project_id, name, description):
        del description
        return f"dataset:{project_id}:{name}"

    async def create_experiment(self, project_id, name, description):
        del description
        return f"experiment:{project_id}:{name}"

    async def insert_dataset(self, target_id, path, *, partition_key=None):
        del partition_key
        self.datasets.append((target_id, _events(path)))

    async def insert_experiment(self, target_id, path, *, partition_key=None):
        del partition_key
        self.experiments.append((target_id, _events(path)))

    async def insert_logs(self, target_id, path, *, partition_key=None):
        del partition_key
        self.logs.append((target_id, _events(path)))


def _events(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


async def test_migrator_routes_resources_and_resumes(tmp_path) -> None:
    source, target = FakeSource(), FakeTarget()
    checkpoint = Checkpoint(tmp_path / "checkpoint.json")
    selection = Selection(
        resources=set(ResourceKind),
        projects={"production"},
        window=Window(start=datetime(2026, 1, 1, tzinfo=UTC)),
        routes=(
            Route(
                kind=ResourceKind.DATASET,
                source_name="golden",
                destination_project="Evaluation",
                destination_name="support-golden",
            ),
        ),
    )
    migrator = Migrator(
        source,
        target,
        checkpoint,
        RuntimeTuning.conservative(),
    )

    await migrator.run(selection)
    await migrator.run(selection)

    assert set(target.projects) == {"Evaluation", "production"}
    assert len(target.datasets) == 1
    assert target.datasets[0][0].endswith(":Evaluation:support-golden")
    assert len(target.experiments) == 1
    assert len(target.logs) == 1
    assert len(source.calls) == 3
    # Object tags live outside the row stream, so the second run reapplies them
    # even though its rows are already checkpointed. Untagged resources and logs
    # never reach the target.
    assert target.tagged == [
        ("experiment:project:production:candidate", ["baseline"]),
        ("experiment:project:production:candidate", ["baseline"]),
    ]
    # The engine completes the connector's partial origin with the Braintrust ID
    # of the dataset the rows actually landed in.
    assert target.experiments[0][1][0]["origin"] == {
        "object_type": "dataset",
        "id": "fake:dataset-item:row",
        "object_id": "bt-uuid:dataset:project:Evaluation:support-golden",
    }
    completed = checkpoint.data["completed"]
    assert any(key.startswith("datasets:dataset-1:") for key in completed)
    assert any(key.startswith("experiments:experiment-1:") for key in completed)


async def test_experiment_origin_is_dropped_when_its_dataset_is_not_migrated(tmp_path) -> None:
    source, target = FakeSource(), FakeTarget()

    await Migrator(
        source,
        target,
        Checkpoint(tmp_path / "checkpoint.json"),
        RuntimeTuning.conservative(),
    ).run(Selection(resources={ResourceKind.EXPERIMENT}))

    # A reference whose object cannot be resolved would point at nothing, so the
    # row ships without one rather than with a dangling origin.
    assert len(target.experiments) == 1
    assert "origin" not in target.experiments[0][1][0]


async def test_resource_worker_limit_is_global_and_datasets_precede_experiments(
    tmp_path,
) -> None:
    class ObservedTarget(FakeTarget):
        def __init__(self):
            super().__init__()
            self.active = 0
            self.maximum = 0
            self.order = []

        async def _observe(self, kind, target_id, path):
            self.active += 1
            self.maximum = max(self.maximum, self.active)
            self.order.append(f"{kind}:start")
            await asyncio.sleep(0.01)
            self.order.append(f"{kind}:end")
            self.active -= 1
            getattr(self, kind).append((target_id, _events(path)))

        async def insert_dataset(self, target_id, path, *, partition_key=None):
            del partition_key
            await self._observe("datasets", target_id, path)

        async def insert_experiment(self, target_id, path, *, partition_key=None):
            del partition_key
            await self._observe("experiments", target_id, path)

        async def insert_logs(self, target_id, path, *, partition_key=None):
            del partition_key
            await self._observe("logs", target_id, path)

    target = ObservedTarget()
    tuning = RuntimeTuning(
        page_size=100,
        partition_bytes=1024 * 1024,
        resource_workers=1,
        buffered_partitions=1,
        upload_processes=1,
        bt_workers=1,
    )
    await Migrator(
        FakeSource(),
        target,
        Checkpoint(tmp_path / "checkpoint.json"),
        tuning,
    ).run(Selection(resources=set(ResourceKind)))

    assert target.maximum == 1
    assert target.order.index("datasets:end") < target.order.index("experiments:start")


async def test_implicit_end_reuses_checkpoint_snapshot(tmp_path) -> None:
    source, target = FakeSource(), FakeTarget()
    checkpoint = Checkpoint(tmp_path / "checkpoint.json")
    checkpoint.set_value("implicit_end", "2026-03-01T12:00:00Z")
    selection = Selection(
        resources={ResourceKind.LOGS},
        window=Window(),
    )

    await Migrator(
        source,
        target,
        checkpoint,
        RuntimeTuning.conservative(),
    ).run(selection)

    assert selection.window.end == datetime(2026, 3, 1, 12, tzinfo=UTC)
    assert source.calls[0][3] == selection.window.end


def test_global_resources_are_not_removed_by_project_filter() -> None:
    selection = Selection(
        resources={ResourceKind.DATASET},
        projects={"production"},
    )
    global_dataset = CatalogItem(ResourceKind.DATASET, "d1", "global")

    assert selection.selected(global_dataset)


def test_checkpoint_scope_changes_with_route_and_log_filters() -> None:
    item = CatalogItem(ResourceKind.LOGS, "p1", "production")
    base = Selection(
        resources={ResourceKind.LOGS},
        window=Window(tags=("production",)),
    )
    filtered = Selection(
        resources={ResourceKind.LOGS},
        window=Window(tags=("production",), has_error=True),
    )

    assert _stream_key(item, "A", "production", base) != _stream_key(
        item,
        "B",
        "production",
        base,
    )
    assert _stream_key(item, "A", "production", base) != _stream_key(
        item,
        "A",
        "production",
        filtered,
    )
