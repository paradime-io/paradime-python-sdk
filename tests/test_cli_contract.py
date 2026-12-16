import os
import sys
from importlib.metadata import version
from pathlib import Path

import pytest
from click.testing import CliRunner

from paradime import version_check
from paradime.cli.cli import cli
from paradime.cli.run import run


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    for key in list(os.environ):
        if key.startswith("PARADIME_") or key in (
            "CI",
            "API_KEY",
            "API_SECRET",
            "API_ENDPOINT",
            "WORKSPACE_UID",
        ):
            monkeypatch.delenv(key)
    monkeypatch.setattr(version_check, "_get_latest_version", lambda: "999.0")
    monkeypatch.setattr(version_check, "_already_checked_this_process", False)


def invoke(*args, **kwargs):
    return CliRunner().invoke(cli, args, **kwargs)


def test_version_help_and_no_banner():
    result = invoke("--version")
    assert result.exit_code == 0 and version("paradime-io") in result.stdout
    assert invoke("version").stderr == ""
    help_text = invoke("--help").stdout
    assert all(f"  {name} " in help_text for name in ("login", "version", "integration", "auth"))
    assert "  run " not in help_text


def test_all_integration_handlers():
    for name, old in run.commands.items():
        tool = old.callback.__module__.split(".")[-1].replace("_", "-")
        action = name.removeprefix(tool + "-")
        new = cli.commands["integration"].commands[tool].commands[action]
        assert new is old
        for args in [("integration", tool, action), ("run", name)]:
            assert invoke(*args, "--help").exit_code == 0


@pytest.mark.parametrize(
    "group,name,verb",
    [
        ("admin", "usage", "show"),
        ("admin", "setup-status", "show"),
        ("bolt", "artifact", "download"),
    ],
)
def test_bare_and_explicit_verbs(group, name, verb, monkeypatch):
    cmd = cli.commands[group].commands[name].commands[verb]
    calls = []
    monkeypatch.setattr(cmd, "callback", lambda **kwargs: calls.append(kwargs))
    options = {
        "usage": ["--from", "2026-01-01", "--to", "2026-02-01"],
        "artifact": ["--slug", "download"],
        "setup-status": ["--workspace", "show"],
    }[name]
    for words in ([], [verb]):
        result = invoke(group, name, *words, *options)
        assert result.exit_code == 0, result.output
    assert len(calls) == 2 and calls[0] == calls[1]


@pytest.mark.parametrize("words", [("auth", "login")])
def test_private_credentials_and_logout(tmp_path, words):
    file = tmp_path / ".paradime/credentials"
    mask = os.umask(0)
    try:
        for existing in (False, True):
            if existing:
                file.chmod(0o644)
            result = invoke(
                *words,
                "--with-token",
                "--endpoint",
                "https://example.test",
                "--yes",
                input="prdm_wsp_secret\n",
            )
            assert result.exit_code == 0, result.output
            assert file.stat().st_mode & 0o777 == 0o600
            assert "API_SECRET=prdm_wsp_secret" in file.read_text()
            assert "prdm_wsp_secret" not in result.output
    finally:
        os.umask(mask)
    status = invoke("auth", "status")
    assert status.exit_code == 0 and "prdm_wsp_secret" not in status.output
    assert invoke("auth", "logout", "--yes").exit_code == 0 and not file.exists()
    assert invoke("auth", "status").exit_code != 0


@pytest.mark.parametrize(
    "args,flag",
    [
        (["auth", "login"], "--with-token"),
        (["auth", "login", "--with-token"], "--endpoint"),
        (["dinoai"], "--message"),
    ],
)
def test_noninteractive_errors(args, flag):
    result = invoke(*args, input="prdm_wsp_fake\n" if "--with-token" in args else "")
    assert result.exit_code == 2 and flag in result.stderr, result.output
    assert "Aborted" not in result.output


@pytest.mark.parametrize(
    "key",
    ["CI", "PARADIME_NO_UPDATE_CHECK", "PARADIME_DISABLE_VERSION_CHECK", "PARADIME_OUTPUT", None],
)
def test_update_gate(monkeypatch, key):
    monkeypatch.setenv("NO_COLOR", "1")
    if key:
        monkeypatch.setenv(key, "json" if key == "PARADIME_OUTPUT" else "1")
    with CliRunner().isolation() as streams:
        monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
        monkeypatch.setattr(sys.stderr, "isatty", lambda: True)
        version_check.check_for_new_version()
        sys.stderr.flush()
        assert not streams[0].getvalue()
        error = streams[1].getvalue()
        assert (b"999.0" in error) == (key is None)
        assert b"\x1b" not in error


def test_update_silent_off_terminal(capsys):
    version_check.check_for_new_version()
    assert capsys.readouterr().err == ""


def test_json_blocks_terminal_notices_even_from_client(terminal, monkeypatch):
    handler = cli.commands["admin"].commands["setup-status"].commands["show"]
    monkeypatch.setattr(handler, "callback", lambda **kwargs: version_check.check_for_new_version())
    result = invoke("admin", "setup-status", "show", "--json")
    assert result.exit_code == 0 and not result.output
    assert not version_check._already_checked_this_process


def test_only_one_terminal_never_prompts(monkeypatch):
    import click.testing

    monkeypatch.setattr(
        click.testing._NamedTextIOWrapper, "isatty", lambda stream: stream.name == "<stdin>"
    )
    (Path(os.environ["HOME"]) / ".paradime").mkdir()
    (Path(os.environ["HOME"]) / ".paradime/credentials").touch()
    result = invoke("auth", "logout", input="y\n")
    assert result.exit_code == 2 and "--yes" in result.stderr


def test_failed_replacement_keeps_original_and_cleans_temporary(tmp_path, monkeypatch):
    from pathlib import Path

    file = tmp_path / ".paradime/credentials"
    file.parent.mkdir()
    file.write_text("old")

    def refuse(self, target):
        assert self.stat().st_mode & 0o777 == 0o600
        raise PermissionError("blocked")

    monkeypatch.setattr(Path, "replace", refuse)
    result = invoke(
        "auth", "login", "--with-token", "--yes", "--endpoint", "example", input="prdm_wsp_test\n"
    )
    assert result.exit_code == 1 and file.read_text() == "old"
    assert list(file.parent.iterdir()) == [file]


def test_legacy_pair_and_overwrite_confirmation(tmp_path):
    args = ["auth", "login", "--with-token", "--endpoint", "example"]
    result = invoke(*args, input="secret\nkey\n")
    assert result.exit_code == 0
    file = tmp_path / ".paradime/credentials"
    expected = "API_ENDPOINT=example\nAPI_KEY=key\nAPI_SECRET=secret\n"
    assert file.read_text() == expected
    for command in (args, ["auth", "logout"]):
        result = invoke(*command, input="yes\n")
        assert result.exit_code == 2 and "--yes" in result.stderr
        assert file.read_text() == expected


def test_piped_login(tmp_path):
    file = tmp_path / ".paradime/credentials"
    result = invoke("login", input="secret\nkey\nendpoint\n")
    assert result.exit_code == 0 and "Enter API Key" in result.stdout
    assert file.read_text() == "API_ENDPOINT=endpoint\nAPI_KEY=key\nAPI_SECRET=secret\n"
    assert file.stat().st_mode & 0o777 == 0o600
    assert invoke("login", input="n\n").exit_code == 1
    assert invoke("login", input="y\nprdm_cmp_token\nuid\nendpoint\n").exit_code == 0
    assert "WORKSPACE_UID=uid" in file.read_text()
