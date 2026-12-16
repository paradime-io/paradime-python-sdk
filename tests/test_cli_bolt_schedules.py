import sys
from types import SimpleNamespace

import pytest
from cli_runner import separate_streams

from paradime.cli import bolt
from paradime.cli.cli import cli


class Schedules:
    def list_schedules(self, **kwargs):
        return SimpleNamespace(schedules=[SimpleNamespace(name="nightly", slug="nightly-run")])

    def list_all_schedule_names(self):
        return []

    def list_environments(self):
        return []

    def create_schedule_slugs(self, *args, **kwargs):
        pytest.fail("An existing schedule should not need a slug")


@pytest.fixture
def schedule_file(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(bolt, "get_cli_client_or_exit", lambda: SimpleNamespace(bolt=Schedules()))
    return tmp_path / "paradime_schedules.yml"


@pytest.mark.parametrize(
    "action,cron,status,message",
    [
        ("verify", "0 0 * * *", 0, "All schedules verified."),
        ("verify", "bad", 1, "Schedule 'bad' is not a valid cron schedule."),
        ("verify", None, 1, "No schedules found"),
        ("migrate", "0 0 * * *", 0, "Migrated 1 file(s) to v3 format."),
        ("migrate", "bad", 0, "Migrated 1 file(s) to v3 format."),
    ],
)
def test_schedule_commands(schedule_file, action, cron, status, message):
    if cron is not None:
        schedule_file.write_text(
            f"schedules:\n  - name: nightly\n    schedule: '{cron}'\n"
            "    environment: production\n    commands: [dbt run]\n"
        )
    result = separate_streams().invoke(cli, ["bolt", action, "--path", str(schedule_file)])
    assert result.exit_code == status, result.output
    assert "Paradime CLI v" in result.stdout
    assert message in result.stdout, result.stdout
    assert not result.stderr
    if action == "migrate":
        rewritten = schedule_file.read_text()
        assert "slug: nightly-run" in rewritten
        assert cron in rewritten


@pytest.mark.parametrize(
    "action,dependency",
    [("verify", "schedule"), ("verify", "yaml_rewriter"), ("migrate", "yaml_rewriter")],
)
def test_schedule_imports_precede_version_output(schedule_file, monkeypatch, action, dependency):
    monkeypatch.setitem(sys.modules, f"paradime.core.bolt.{dependency}", None)
    result = separate_streams().invoke(cli, ["bolt", action, "--path", str(schedule_file)])
    assert isinstance(result.exception, ModuleNotFoundError)
    assert result.exit_code == 1
    assert result.output == ""
