import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from paradime.cli import cli as cli_module
from paradime.client import api_client as api_client_module


class FakeResponse:
    status_code = 200
    ok = True
    headers: dict = {}
    text = ""

    def raise_for_status(self) -> None:
        pass

    def json(self) -> Any:
        return {"data": {"triggerBoltRun": {"runId": 7}}}


@pytest.fixture(autouse=True)
def cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(cli_module, "get_credentials_path", lambda: tmp_path / "credentials")
    monkeypatch.setattr(cli_module, "check_for_new_version", lambda: None)
    monkeypatch.setenv("PARADIME_DISABLE_VERSION_CHECK", "1")
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://api.example.test/api/v1/t/graphql")
    monkeypatch.setenv("PARADIME_API_SECRET", "prdm_wsp_secret")
    monkeypatch.setattr(api_client_module.requests, "post", lambda **kwargs: FakeResponse())


@pytest.fixture
def at_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_module, "_stderr_is_terminal", lambda: True)


@pytest.mark.usefixtures("at_a_terminal")
def test_the_welcome_panel_goes_to_stderr() -> None:
    result = CliRunner().invoke(cli_module.cli, ["bolt", "run", "daily", "--json"])

    assert result.exit_code == 0, result.output
    assert "Paradime CLI" in result.stderr
    assert "Paradime CLI" not in result.stdout


def test_json_output_on_stdout_is_only_json() -> None:
    result = CliRunner().invoke(cli_module.cli, ["bolt", "run", "daily", "--json"])

    assert json.loads(result.stdout) == {
        "run_id": 7,
        "url": "https://app.paradime.io/bolt/run_id/7",
    }


def test_no_welcome_panel_when_stderr_is_not_a_terminal() -> None:
    # Bolt, CI and scripts: stderr is captured, so the panel would only add noise to logs.
    result = CliRunner().invoke(cli_module.cli, ["bolt", "run", "daily"])

    assert result.exit_code == 0, result.output
    assert "Getting started" not in result.stderr
    assert "Getting started" not in result.stdout


@pytest.mark.usefixtures("at_a_terminal")
def test_paradime_no_welcome_hides_the_panel_at_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PARADIME_NO_WELCOME", "1")

    result = CliRunner().invoke(cli_module.cli, ["version"])

    assert result.exit_code == 0, result.output
    assert "Getting started" not in result.stderr
