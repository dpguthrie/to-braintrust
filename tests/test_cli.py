from typer.testing import CliRunner

from to_braintrust.cli import app


def test_migration_is_the_top_level_bt_only_command() -> None:
    result = CliRunner().invoke(app, ["--help"])

    assert result.exit_code == 0
    assert "Usage:" in result.output
    assert "[OPTIONS]" in result.output
    assert "--projects" in result.output
    assert "--extract" in result.output
    assert "Commands" not in result.output
    assert "--writer" not in result.output


def test_unknown_source_is_rejected() -> None:
    result = CliRunner().invoke(app, ["migrate"])

    assert result.exit_code != 0
    assert "unknown source" in result.output.lower()
