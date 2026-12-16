import json
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import click
import pytest
from cli_runner import separate_streams
from packaging.version import Version

from paradime.cli import cli as entry

COMMAND = "__paradime-metadata"
NOUNS = ["admin", "auth", "bolt", "catalog", "dinoai", "integration"]


def assert_metadata(stdout, nouns):
    assert len(stdout.splitlines()) == 1
    assert json.loads(stdout) == {
        "contract_version": "1.0",
        "program": "paradime-sdk",
        "version": version("paradime-io"),
        "commands": nouns,
    }


def test_metadata_release_floor():
    assert Version(version("paradime-io")) >= Version("6.14.0")


def test_hidden_metadata_follows_click_without_login_or_updates(monkeypatch, terminal):
    def forbidden(*args, **kwargs):
        pytest.fail("Metadata must not load credentials or check for updates")

    monkeypatch.setattr(entry, "get_credentials_path", forbidden)
    monkeypatch.setattr(entry, "load_credentials", forbidden)
    monkeypatch.setattr(entry, "check_for_new_version", forbidden)
    monkeypatch.setitem(entry.cli.commands, "reports", click.Group("reports"))
    runner = separate_streams()
    assert COMMAND not in runner.invoke(entry.cli, ["--help"]).stdout
    result = runner.invoke(entry.cli, [COMMAND])
    assert result.exit_code == 0, result.output
    assert not result.stderr
    assert_metadata(result.stdout, [*NOUNS, "reports"])


@pytest.mark.parametrize("module", [True, False], ids=["module", "console"])
def test_offline_metadata_never_probes(tmp_path, module):
    native = tmp_path / "native"
    native.write_text(f"#!{sys.executable}\nraise SystemExit(99)\n")
    native.chmod(0o755)
    credentials = tmp_path / ".paradime" / "credentials"
    credentials.parent.mkdir()
    credentials.touch()
    (tmp_path / "sitecustomize.py").write_text(
        """import os
import sys

def guard(event, args):
    if event in ("socket.connect", "socket.getaddrinfo", "subprocess.Popen", "os.exec"):
        os._exit(91)
    if event == "open" and str(args[0]).endswith("/credentials"):
        os._exit(92)

sys.addaudithook(guard)
"""
    )
    command = (
        [sys.executable, "-P", "-m", "paradime"]
        if module
        else [str(Path(sys.executable).with_name("paradime"))]
    )
    result = subprocess.run(
        [*command, COMMAND],
        env={"HOME": str(tmp_path), "PYTHONPATH": str(tmp_path), "PARADIME_NATIVE": str(native)},
        cwd=tmp_path,
        text=True,
        capture_output=True,
        timeout=5,
    )
    assert result.returncode == 0, result.stderr
    assert not result.stderr
    assert_metadata(result.stdout, NOUNS)
