import sys
from types import SimpleNamespace

import click
import pytest
from click.testing import CliRunner

from paradime.cli import dinoai
from paradime.cli.cli import cli


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    monkeypatch.setenv("PARADIME_API_SECRET", "prdm_wsp_test")


def interrupt(*args, **kwargs):
    raise KeyboardInterrupt


@pytest.mark.parametrize("path", [None, "", "1", "paradime", "/opt/bin/paradime"])
def test_interrupt_exit(monkeypatch, path):
    monkeypatch.setattr(cli.commands["version"], "callback", interrupt)
    result = CliRunner().invoke(cli, ["version"], env={"PARADIME_CLI": path})
    routed = path == "/opt/bin/paradime"
    assert result.exit_code == (130 if routed else 1)
    assert ("Aborted!" in result.stderr) == (not routed)


@pytest.mark.parametrize("error", [EOFError, click.Abort])
def test_abort_without_interrupt(monkeypatch, error):
    def abort():
        raise error

    monkeypatch.setattr(cli.commands["version"], "callback", abort)
    result = CliRunner().invoke(cli, ["version"], env={"PARADIME_CLI": "/bin/paradime"})
    assert result.exit_code == 1 and "Aborted!" in result.stderr


def test_click_prompt_interrupt(monkeypatch):
    monkeypatch.setattr(click.testing._NamedTextIOWrapper, "readline", interrupt)
    monkeypatch.setattr(cli.commands["version"], "callback", lambda: click.confirm("Proceed?"))
    result = CliRunner().invoke(cli, ["version"], env={"PARADIME_CLI": "/bin/paradime"})
    assert result.exit_code == 130


@pytest.mark.parametrize("path", [None, "/bin/paradime"])
@pytest.mark.parametrize("stage", ["prompt", "poll"])
def test_dinoai_interrupt(monkeypatch, path, stage):
    if stage == "prompt":
        monkeypatch.setattr(
            click.testing._NamedTextIOWrapper, "isatty", lambda stream: stream is sys.stdin
        )
        monkeypatch.setattr(dinoai.PromptSession, "prompt", interrupt)
    else:
        result = SimpleNamespace(agent_session_id="abc", warning=None)
        client = SimpleNamespace(dinoai_agents=SimpleNamespace(trigger_run=lambda **kwargs: result))
        monkeypatch.setattr(dinoai, "get_cli_client_or_exit", lambda: client)
        monkeypatch.setattr(dinoai._StepFeed, "read", interrupt)
    args = ["dinoai"] if stage == "prompt" else ["dinoai", "--message", "hello"]
    invocation = CliRunner().invoke(cli, args, env={"PARADIME_CLI": path})
    assert invocation.exit_code == (130 if path else 0), invocation.exception
