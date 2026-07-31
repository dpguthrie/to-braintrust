from to_braintrust.config import Settings
from to_braintrust.tuning import RuntimeTuning


def test_automatic_page_size_uses_opik_maximum(tmp_path) -> None:
    tuning = RuntimeTuning.detect(tmp_path, Settings())

    assert tuning.page_size == 2000


def test_support_overrides_do_not_require_cli_flags(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TO_BRAINTRUST_PAGE_SIZE", "123")
    monkeypatch.setenv("TO_BRAINTRUST_PARTITION_BYTES", str(32 * 1024 * 1024))
    monkeypatch.setenv("TO_BRAINTRUST_RESOURCE_WORKERS", "3")
    monkeypatch.setenv("TO_BRAINTRUST_UPLOAD_PROCESSES", "2")
    monkeypatch.setenv("TO_BRAINTRUST_BT_WORKERS", "5")

    tuning = RuntimeTuning.detect(tmp_path, Settings())

    assert tuning.page_size == 123
    assert tuning.partition_bytes == 32 * 1024 * 1024
    assert tuning.resource_workers == 3
    assert tuning.upload_processes == 2
    assert tuning.bt_workers == 5


def test_connector_maximum_caps_page_override(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TO_BRAINTRUST_PAGE_SIZE", "5000")

    tuning = RuntimeTuning.detect(
        tmp_path,
        Settings(),
        default_page_size=100,
        maximum_page_size=100,
    )

    assert tuning.page_size == 100


def test_explicit_small_partition_target_is_honored(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TO_BRAINTRUST_PARTITION_BYTES", str(2 * 1024 * 1024))

    tuning = RuntimeTuning.detect(tmp_path, Settings())

    assert tuning.partition_bytes == 2 * 1024 * 1024
