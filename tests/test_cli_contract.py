import errno
import os
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import pytest
from cli_runner import separate_streams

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
    return separate_streams().invoke(cli, args, **kwargs)


def test_version_help_and_no_banner():
    result = invoke("--version")
    assert result.exit_code == 0 and version("paradime-io") in result.stdout
    assert invoke("version").stderr == ""
    help_text = invoke("--help").stdout
    assert all(f"  {name} " in help_text for name in ("login", "version", "integration", "auth"))
    assert "  run " not in help_text
    assert "Manage agent sessions (needs paradime-ctl)." in help_text


def test_all_integration_handlers():
    for name, old in run.commands.items():
        tool = old.callback.__module__.split(".")[-1].replace("_", "-")
        group = cli.commands["integration"].commands[tool]
        matches = [(key,) for key, cmd in group.commands.items() if cmd is old]
        matches.extend(
            (key, verb)
            for key, cmd in group.commands.items()
            for verb, child in getattr(cmd, "commands", {}).items()
            if child is old
        )
        assert len(matches) == 1
        for args in [("integration", tool, *matches[0]), ("run", name)]:
            assert invoke(*args, "--help").exit_code == 0


@pytest.mark.parametrize(
    "path",
    [
        "adf pipeline trigger",
        "matillion pipeline run",
        "hightouch sync-sequence run",
        "power-bi dataset list",
        "aws-glue job trigger",
    ],
)
def test_nested_actions(path):
    result = invoke("integration", *path.split(), "--help")
    assert result.exit_code == 0 and f"integration {path} " in result.stdout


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
    legacy = cli.commands[group].commands[name].legacy_command
    assert legacy.callback is cmd.callback and legacy.hidden
    for target in (cmd, legacy):
        monkeypatch.setattr(target, "callback", lambda **kwargs: calls.append(kwargs))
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
                file.chmod(0o640)
                inode = file.stat().st_ino
            result = invoke(
                *words,
                "--with-token",
                "--endpoint",
                "https://example.test",
                "--yes",
                input="prdm_wsp_secret\n",
            )
            assert result.exit_code == 0, result.output
            assert file.stat().st_mode & 0o777 == (0o640 if existing else 0o600)
            if existing:
                assert file.stat().st_ino == inode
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
    with separate_streams().isolation() as streams:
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
    file.chmod(0o444)

    def refuse(self, target):
        assert self.stat().st_mode & 0o777 == 0o444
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


@pytest.mark.parametrize(
    "command,expected",
    [("power-bi-refresh", "sales: OK"), ("sftp-get", "Downloaded 1"), ("sftp-put", "Uploaded 1")],
)
def test_integration_streams(monkeypatch, command, expected):
    from types import SimpleNamespace

    from paradime.cli.integrations import power_bi, sftp

    monkeypatch.setattr(
        power_bi,
        "trigger_power_bi_refreshes",
        lambda **kw: [SimpleNamespace(dataset_name="sales", status="OK", is_failure=False)],
    )
    monkeypatch.setattr(sftp, "_build_connection", lambda **kw: SimpleNamespace(host="host"))
    monkeypatch.setattr(sftp, "get_files", lambda *args, **kw: ["file"])
    monkeypatch.setattr(sftp, "put_files", lambda *args, **kw: ["file"])
    args = ["--host", "host", "--user", "u", "--remote-path", "/"]
    if command == "power-bi-refresh":
        args = "--client-id c --tenant-id t --client-secret s --group-id g --dataset-names sales".split()
    elif command == "sftp-put":
        args += ["--local-pattern", "file"]
    result = invoke("run", command, *args)
    assert result.exit_code == 0, result.exception
    assert expected in result.stdout and not result.stderr
    assert ("Power BI" if command == "power-bi-refresh" else "SFTP") in result.stdout


def test_artifact_streams(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from paradime.cli import bolt

    client = SimpleNamespace(
        timeout=1, bolt=SimpleNamespace(get_latest_artifact_url=lambda **kw: "url")
    )
    monkeypatch.setattr(bolt, "get_cli_client_or_exit", lambda: client)
    monkeypatch.setattr(bolt, "download", lambda *args, **kw: SimpleNamespace(text="content"))
    result = invoke("bolt", "artifact", "--slug", "daily", "--output-path", str(tmp_path))
    assert result.exit_code == 0, result.output
    assert (
        "Downloading" in result.stdout and "Artifact saved" in result.stdout and not result.stderr
    )


def test_empty_dinoai_pipe_needs_credentials(caplog):
    result = invoke("dinoai", input="")
    assert result.exit_code == 1
    assert "PARADIME_API_ENDPOINT environment variable is not set!" in caplog.text


def test_empty_dinoai_pipe(monkeypatch):
    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    monkeypatch.setenv("PARADIME_API_SECRET", "prdm_wsp_test")
    result = invoke("dinoai", input="")
    assert result.exit_code == 0 and not result.stdout


def test_dinoai_prompts_with_redirected_stderr(monkeypatch):
    import click.testing

    from paradime.cli import dinoai

    prompts = []

    class Session:
        def __init__(self, history):
            pass

        def prompt(self, label):
            assert sys.stdin.isatty() and not sys.stderr.isatty()
            prompts.append(label)
            raise EOFError

    monkeypatch.setenv("PARADIME_API_ENDPOINT", "https://example.test")
    monkeypatch.setenv("PARADIME_API_SECRET", "prdm_wsp_test")
    monkeypatch.setattr(
        click.testing._NamedTextIOWrapper, "isatty", lambda stream: stream is sys.stdin
    )
    monkeypatch.setattr(dinoai, "PromptSession", Session)
    result = invoke("dinoai")
    assert result.exit_code == 0, result.exception
    assert prompts == ["> "]


def test_base_help():
    import json

    for path, text in json.loads(Path(__file__).with_name("legacy_help.json").read_text()).items():
        result = invoke(*path.split(), "--help", terminal_width=80)
        assert result.exit_code == 0 and result.stdout == text and not result.stderr


def test_bare_help():
    result = invoke()
    assert result.exit_code == 0 and result.stdout == invoke("--help").stdout and not result.stderr


def test_hidden_terminal_token(monkeypatch, terminal, tmp_path):
    import getpass

    monkeypatch.setattr(getpass, "getpass", lambda prompt: "prdm_wsp_hidden")
    result = invoke("auth", "login", "--with-token", "--endpoint", "example")
    assert result.exit_code == 0 and "prdm_wsp_hidden" not in result.output
    assert "API_SECRET=prdm_wsp_hidden" in (tmp_path / ".paradime/credentials").read_text()


@pytest.mark.parametrize(
    "extra,expected", [([], "from-pipe"), (["--workspace", "explicit"], "explicit")]
)
def test_company_workspace_line(tmp_path, extra, expected):
    result = invoke(
        "auth",
        "login",
        "--endpoint",
        "example",
        "--with-token",
        *extra,
        input="prdm_cmp_test\nfrom-pipe\n",
    )
    assert result.exit_code == 0
    assert f"WORKSPACE_UID={expected}\n" in (tmp_path / ".paradime/credentials").read_text()


@pytest.mark.parametrize("exists", [True, False])
def test_legacy_login_preserves_symlink(tmp_path, monkeypatch, exists):
    link = tmp_path / ".paradime/credentials"
    link.parent.mkdir()
    target = tmp_path / "shared" / "login"
    target.parent.mkdir()
    link.symlink_to("../shared/login")
    if exists:
        target.write_text("old")
        target.chmod(0o640)
        inode = target.stat().st_ino
    original = Path.replace

    def replace(source, destination):
        assert source.parent == target.parent
        assert destination == target
        assert source.stat().st_mode & 0o777 == 0o600
        return original(source, destination)

    monkeypatch.setattr(Path, "replace", replace)
    result = invoke("login", input=("y\n" if exists else "") + "prdm_wsp_test\nendpoint\n")
    assert result.exit_code == 0, result.exception
    assert link.is_symlink() and link.resolve() == target
    assert target.read_text() == "API_ENDPOINT=endpoint\nAPI_SECRET=prdm_wsp_test\n"
    assert target.stat().st_mode & 0o777 == (0o640 if exists else 0o600)
    if exists:
        assert target.stat().st_ino == inode


@pytest.mark.parametrize("writable", [True, False])
def test_legacy_login_bound_file(tmp_path, monkeypatch, writable):

    path = tmp_path / ".paradime/credentials"
    path.parent.mkdir()
    path.write_text("old" * 100)
    path.chmod(0o640 if writable else 0o444)
    inode = path.stat().st_ino

    def busy(source, target):
        assert not writable
        raise OSError(errno.EBUSY, "mounted")

    monkeypatch.setattr(Path, "replace", busy)
    original = os.open

    def open_file(name, flags, *args, **kwargs):
        if name == path and not writable:
            raise PermissionError("read only")
        return original(name, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_file)
    result = invoke("login", input="y\nprdm_wsp_test\nendpoint\n")
    assert result.exit_code == (0 if writable else 1)
    assert path.stat().st_ino == inode
    assert list(path.parent.iterdir()) == [path]
    if writable:
        assert path.read_text() == "API_ENDPOINT=endpoint\nAPI_SECRET=prdm_wsp_test\n"
        assert path.stat().st_mode & 0o777 == 0o640
    else:
        assert isinstance(result.exception, SystemExit)
        assert "read only" in result.stderr and "Traceback" not in result.output
        assert path.read_text() == "old" * 100


@pytest.mark.parametrize("error", [errno.EROFS, errno.EACCES])
@pytest.mark.parametrize("linked", [False, True])
def test_login_without_writable_temp_directory(tmp_path, monkeypatch, error, linked):
    credentials = tmp_path / ".paradime/credentials"
    credentials.parent.mkdir()
    target = tmp_path / "mounted" if linked else credentials
    if linked:
        credentials.symlink_to(target)
    target.write_text("old" * 100)
    target.chmod(0o640)
    inode = target.stat().st_ino
    original = os.open
    attempts = []

    def restricted_open(path, flags, *args, **kwargs):
        if flags & os.O_EXCL and flags & os.O_CREAT:
            attempts.append(path)
            raise OSError(error, os.strerror(error))
        return original(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", restricted_open)
    result = invoke("login", input="y\nprdm_wsp_new\nendpoint\n")
    assert len(attempts) == 1 and attempts[0].parent == target.parent
    assert result.exit_code == 0, result.output
    assert credentials.is_symlink() == linked
    assert target.stat().st_mode & 0o777 == 0o640
    assert target.stat().st_ino == inode
    assert target.read_text() == "API_ENDPOINT=endpoint\nAPI_SECRET=prdm_wsp_new\n"


def test_login_cannot_fall_back_to_creating_an_unprotected_file(tmp_path, monkeypatch):
    original = os.open

    def restricted_open(path, flags, *args, **kwargs):
        if flags & os.O_EXCL:
            raise OSError(errno.EROFS, "read only")
        return original(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", restricted_open)
    result = invoke("login", input="prdm_wsp_test\nendpoint\n")
    assert result.exit_code == 1 and "read only" in result.stderr
    assert not (tmp_path / ".paradime/credentials").exists()


def piped_login(answers):
    return subprocess.run(
        [sys.executable, "-P", "-m", "paradime", "login"],
        input=answers.encode(),
        capture_output=True,
        timeout=8,
        start_new_session=True,
    )


@pytest.mark.parametrize(
    "answers,expected",
    [
        ("prdm_wsp_x\r\nendpoint\r\n", "API_SECRET=prdm_wsp_x\n"),
        ("prdm_cmp_x\r\nuid\r\nendpoint\r\n", "API_SECRET=prdm_cmp_x\nWORKSPACE_UID=uid\n"),
        ("prdm_cmp_x\r\n\r\nendpoint\r\n", "API_SECRET=prdm_cmp_x\n"),
        ("secret\r\nkey\r\nendpoint\r\n", "API_KEY=key\nAPI_SECRET=secret\n"),
    ],
)
def test_legacy_login_accepts_crlf(tmp_path, answers, expected):
    result = piped_login(answers)
    assert result.returncode == 0, result.stderr
    assert (tmp_path / ".paradime/credentials").read_bytes() == (
        "API_ENDPOINT=endpoint\n" + expected
    ).encode()


def test_legacy_login_rejects_embedded_carriage_return(tmp_path):
    result = piped_login("prdm_wsp_bad\rvalue\r\nendpoint\r\n")
    assert result.returncode == 1 and b"single lines" in result.stderr
    assert not (tmp_path / ".paradime/credentials").exists()
