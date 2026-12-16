import os

import pytest
from click.testing import CliRunner

from paradime.cli.cli import cli
from paradime.client import paradime_cli_client as client

PERSONAL = ("API_SECRET", "API_KEY", "API_ENDPOINT", "WORKSPACE_UID", "PARADIME_API_SECRET")


@pytest.fixture
def saved_credentials(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    for key in (*PERSONAL, "PARADIME_RUN_TOKEN", "PYTHON_DOTENV_DISABLED"):
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)
    path = tmp_path / ".paradime" / "credentials"
    path.parent.mkdir()
    path.write_text("".join(f"{key}=personal\n" for key in PERSONAL))
    return path


@pytest.mark.parametrize(
    "settings",
    [
        {"PARADIME_RUN_TOKEN": "scoped"},
        {"PARADIME_RUN_TOKEN": "", "PYTHON_DOTENV_DISABLED": "0"},
        *[{"PYTHON_DOTENV_DISABLED": value} for value in ("1", "TrUe", "t", "YES", "Y", "on")],
    ],
)
def test_personal_credentials_stay_out_of_scoped_runs(saved_credentials, monkeypatch, settings):
    calls = []

    def legacy_load_dotenv(dotenv_path):
        calls.append(dotenv_path)
        for line in dotenv_path.read_text().splitlines():
            key, value = line.split("=", 1)
            os.environ.setdefault(key, value)

    for key, value in settings.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(client, "load_dotenv", legacy_load_dotenv)
    result = CliRunner().invoke(cli, ["version"])
    assert result.exit_code == 0, result.output
    assert not set(PERSONAL).intersection(os.environ)
    assert not calls
    assert all(os.environ[key] == value for key, value in settings.items())


@pytest.mark.parametrize("key", ["PARADIME_RUN_TOKEN", "PYTHON_DOTENV_DISABLED"])
def test_scoped_status_does_not_read_saved_login(saved_credentials, monkeypatch, key):
    monkeypatch.setenv(key, "1")

    def forbidden(*args, **kwargs):
        pytest.fail("Scoped status read the personal file")

    monkeypatch.setattr(client, "dotenv_values", forbidden)
    result = CliRunner().invoke(cli, ["auth", "status"])
    assert result.exit_code == 1 and "No saved credentials" in result.stderr


@pytest.mark.parametrize("disabled", [None, "", "0", "false", "no"])
def test_normal_login_loading_preserves_environment(saved_credentials, monkeypatch, disabled):
    if disabled is not None:
        monkeypatch.setenv("PYTHON_DOTENV_DISABLED", disabled)
    monkeypatch.setenv("API_ENDPOINT", "explicit")
    result = CliRunner().invoke(cli, ["version"])
    assert result.exit_code == 0, result.output
    assert os.environ["API_ENDPOINT"] == "explicit"
    assert os.environ["API_SECRET"] == "personal"
    assert client.saved_login_exists()
