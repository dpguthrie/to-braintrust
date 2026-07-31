import asyncio

import pytest

from to_braintrust.bt_sync_target import BtSyncTarget
from to_braintrust.config import Settings
from to_braintrust.tuning import RuntimeTuning


def settings() -> Settings:
    return Settings(
        braintrust_url="https://api.example.test",
        braintrust_api_key="test-key",
    )


def test_handle_survives_checkpoint_round_trip(tmp_path) -> None:
    first = BtSyncTarget(tmp_path, settings())
    project = first._handle("project_logs", "source project", "source project")
    dataset = first._handle("dataset", "source project", "golden set")

    restored = BtSyncTarget(tmp_path, settings())
    assert restored._decode(project) == (
        "project_logs",
        "source project",
        "source project",
    )
    assert restored._decode(dataset) == ("dataset", "source project", "golden set")


async def test_each_partition_gets_independent_bt_sync_state(tmp_path, monkeypatch) -> None:
    commands = []

    class Process:
        returncode = 0

        async def communicate(self):
            return b"Push complete", None

    environments = []

    async def create_process(*args, **kwargs):
        commands.append(args)
        environments.append(kwargs["env"])
        return Process()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
    target = BtSyncTarget(
        tmp_path,
        settings(),
        RuntimeTuning.conservative(),
        fresh=True,
    )
    dataset = target._handle("dataset", "project", "dataset")
    first = tmp_path / "first.ndjson"
    second = tmp_path / "second.ndjson"
    first.write_bytes(b'{"id":"one"}\n')
    second.write_bytes(b'{"id":"two"}\n')

    await target.insert_dataset(dataset, first, partition_key="pages:1-2")
    await target.insert_dataset(dataset, second, partition_key="pages:3-4")

    roots = [command[command.index("--root") + 1] for command in commands]
    assert len(commands) == 2
    assert len(set(roots)) == 2
    assert all("--no-input" in command for command in commands)
    assert all("--fresh" in command for command in commands)
    assert all(env["BRAINTRUST_API_KEY"] == "test-key" for env in environments)
    assert all(env is not None for env in environments)
    assert list(target.stage_dir.glob("*.ndjson")) == []


async def test_cancelled_upload_stops_bt_process_and_keeps_staged_partition(
    tmp_path,
    monkeypatch,
) -> None:
    class Process:
        returncode = None
        terminated = False

        async def communicate(self):
            raise asyncio.CancelledError

        def terminate(self):
            self.terminated = True

        async def wait(self):
            self.returncode = -15
            return self.returncode

    process = Process()

    async def create_process(*args, **kwargs):
        del args, kwargs
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
    target = BtSyncTarget(
        tmp_path,
        settings(),
        RuntimeTuning.conservative(),
    )
    dataset = target._handle("dataset", "project", "dataset")
    partition = tmp_path / "partition.ndjson"
    partition.write_bytes(b'{"id":"one"}\n')

    with pytest.raises(asyncio.CancelledError):
        await target.insert_dataset(dataset, partition, partition_key="page:1")

    assert process.terminated
    assert len(list(target.stage_dir.glob("*.ndjson"))) == 1
