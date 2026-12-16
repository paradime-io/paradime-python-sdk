import os

import pytest
from click.testing import CliRunner

from paradime.cli.cli import cli
from paradime.client import paradime_cli_client as client

PERSONAL = ("API_SECRET", "API_KEY", "API_ENDPOINT", "WORKSPACE_UID", "PARADIME_API_SECRET")


@pytest.fixture
def saved_credentials(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    for key in (
        *PERSONAL,
        "PARADIME_RUN_TOKEN",
        "PARADIME_RUN_TOKEN_FILE",
        "PYTHON_DOTENV_DISABLED",
    ):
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
        *[{"PYTHON_DOTENV_DISABLED": value} for value in ("1", "TrUe", "t", "YES", "Y")],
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


@pytest.mark.parametrize(
    "key", ["PARADIME_RUN_TOKEN", "PARADIME_RUN_TOKEN_FILE", "PYTHON_DOTENV_DISABLED"]
)
def test_scoped_login_status_and_overwrite_check(saved_credentials, monkeypatch, key):
    monkeypatch.setenv(key, "1")
    before = saved_credentials.read_bytes()
    assert client.saved_login_exists()
    result = CliRunner().invoke(cli, ["auth", "status"])
    assert result.exit_code == 0 and result.stdout == "SDK credentials saved.\n"
    declined = CliRunner().invoke(cli, ["login"], input="n\n")
    assert declined.exit_code == 1
    assert "overwrite existing credentials" in declined.stdout
    assert saved_credentials.read_bytes() == before
    assert not set(PERSONAL).intersection(os.environ)


@pytest.mark.parametrize("disabled", [None, "", "0", "false", "no", "on", " 1", "true "])
def test_normal_login_loading_preserves_environment(saved_credentials, monkeypatch, disabled):
    if disabled is not None:
        monkeypatch.setenv("PYTHON_DOTENV_DISABLED", disabled)
    monkeypatch.setenv("API_ENDPOINT", "explicit")
    result = CliRunner().invoke(cli, ["version"])
    assert result.exit_code == 0, result.output
    assert os.environ["API_ENDPOINT"] == "explicit"
    assert os.environ["API_SECRET"] == "personal"
    assert client.saved_login_exists()


@pytest.mark.parametrize("token", ["", "scoped"])
def test_scoped_missing_secret_explains_run_credentials(
    saved_credentials, monkeypatch, caplog, token
):
    monkeypatch.setenv("PARADIME_RUN_TOKEN", token)
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    result = CliRunner().invoke(cli, ["dinoai"], input="")
    assert result.exit_code == 4
    assert "PARADIME_API_SECRET" in caplog.text
    assert "saved login is not used in a run-token environment" in caplog.text
    assert "paradime login" not in caplog.text


def test_unscoped_missing_secret_keeps_login_hint(saved_credentials, monkeypatch, caplog):
    saved_credentials.unlink()
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    result = CliRunner().invoke(cli, ["dinoai"], input="")
    assert result.exit_code == 1
    assert "paradime login" in caplog.text


@pytest.mark.parametrize("state", ["readable", "empty", "missing", "unreadable", "empty-variable"])
def test_run_token_file_blocks_personal_login(
    saved_credentials, tmp_path, monkeypatch, caplog, state
):
    token_file = tmp_path / "run-token"
    if state not in ("missing", "empty-variable"):
        token_file.write_text("" if state == "empty" else "turn-token")
        token_file.chmod(0 if state == "unreadable" else 0o600)
    path = "" if state == "empty-variable" else str(token_file)
    monkeypatch.setenv("PARADIME_RUN_TOKEN_FILE", path)
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")

    def forbidden(*args, **kwargs):
        pytest.fail("A scoped command must not load personal credentials")

    monkeypatch.setattr(client, "load_dotenv", forbidden)
    result = CliRunner().invoke(cli, ["dinoai"], input="")
    assert result.exit_code == 4
    assert "PARADIME_API_SECRET" in caplog.text
    assert "saved login is not used in a run-token environment" in caplog.text
    assert "paradime login" not in caplog.text
    assert "turn-token" not in result.output + caplog.text
    assert not set(PERSONAL).intersection(os.environ)
    assert os.environ["PARADIME_RUN_TOKEN_FILE"] == path
    assert "PARADIME_RUN_TOKEN" not in os.environ


@pytest.mark.parametrize("scope", [None, "PARADIME_RUN_TOKEN", "PARADIME_RUN_TOKEN_FILE"])
@pytest.mark.parametrize(
    "args", ["bolt run daily", "admin workspaces list", "catalog refresh", "auth status"]
)
def test_missing_credentials_exit(saved_credentials, monkeypatch, scope, args):
    saved_credentials.unlink()
    for key in ("PARADIME_API_ENDPOINT", "PARADIME_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    env = {scope: ""} if scope else {}
    result = CliRunner().invoke(cli, args.split(), env=env)
    assert result.exit_code == (4 if scope else 1), result.output


def test_scoped_legacy_secret_without_key(saved_credentials, monkeypatch):
    monkeypatch.setenv("PARADIME_RUN_TOKEN", "token")
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    monkeypatch.setenv("PARADIME_API_SECRET", "legacy")
    monkeypatch.delenv("PARADIME_API_KEY", raising=False)
    assert CliRunner().invoke(cli, ["dinoai"]).exit_code == 4
    assert CliRunner().invoke(cli, ["bolt", "run"]).exit_code == 2


@pytest.mark.parametrize("scope", [None, "PARADIME_RUN_TOKEN", "PARADIME_RUN_TOKEN_FILE"])
@pytest.mark.parametrize("status", [401, 403, 500])
@pytest.mark.parametrize("command", ["bolt run daily", "catalog refresh", "admin workspaces list"])
def test_rejected_credentials(saved_credentials, monkeypatch, caplog, scope, status, command):
    import requests

    saved_credentials.unlink()
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    monkeypatch.setenv("PARADIME_API_SECRET", "prdm_wsp_test")
    response = requests.Response()
    response.status_code = status
    response._content = b'{"errors":[{"message":"refused"}]}'
    monkeypatch.setattr(requests, "post", lambda **kwargs: response)
    result = CliRunner().invoke(cli, command.split(), env={scope: "token"} if scope else {})
    rejected = scope is not None and status in (401, 403)
    assert result.exit_code == (4 if rejected else 1), result.output
    assert ("saved login is not used in a run-token environment" in caplog.text) == rejected
    if rejected:
        assert "refused" not in result.output + caplog.text
