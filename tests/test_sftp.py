from __future__ import annotations

import io
import stat
from contextlib import contextmanager
from datetime import date
from typing import Dict, Iterator, List, Optional

import paramiko
import pytest
from click.testing import CliRunner

from paradime.cli.run import run
from paradime.core.scripts import sftp as sftp_mod
from paradime.core.scripts.sftp import (
    AUTH_KEY_PAIR,
    SftpConnection,
    SftpFileNotFoundError,
    _load_private_key,
    _parse_host_key,
    get_files,
    list_remote_files,
    put_files,
    render_pattern,
    wait_for_files,
)

CONN = SftpConnection(host="sftp.example.com", username="paradime", password="secret")


class FakeSFTP:
    """In-memory stand-in for paramiko.SFTPClient."""

    def __init__(self, files: Dict[str, Dict[str, bytes]]):
        self.files = files  # {directory: {name: content}}

    def listdir_attr(self, path: str) -> List[paramiko.SFTPAttributes]:
        if path not in self.files:
            raise FileNotFoundError(path)
        entries = []
        for name, content in self.files[path].items():
            attr = paramiko.SFTPAttributes()
            attr.filename = name
            attr.st_size = len(content)
            attr.st_mtime = 1_765_000_000
            attr.st_mode = stat.S_IFREG | 0o644
            entries.append(attr)
        sub = paramiko.SFTPAttributes()
        sub.filename = "archive"
        sub.st_mode = stat.S_IFDIR | 0o755
        sub.st_size = 0
        sub.st_mtime = 0
        entries.append(sub)
        return entries

    def get(self, remote: str, local: str) -> None:
        directory, name = remote.rsplit("/", 1)
        with open(local, "wb") as f:
            f.write(self.files[directory][name])

    def put(self, local: str, remote: str, confirm: bool = True) -> paramiko.SFTPAttributes:
        directory, name = remote.rsplit("/", 1)
        with open(local, "rb") as f:
            self.files.setdefault(directory, {})[name] = f.read()
        attr = paramiko.SFTPAttributes()
        attr.st_size = len(self.files[directory][name])
        return attr


def _patch_server(monkeypatch: pytest.MonkeyPatch, states: List[Dict[str, Dict[str, bytes]]]):
    """Each open_sftp call sees the next server state (the last one repeats)."""
    calls = {"n": 0}

    @contextmanager
    def fake_open(conn: SftpConnection, quiet: bool = False) -> Iterator[FakeSFTP]:
        i = min(calls["n"], len(states) - 1)
        calls["n"] += 1
        yield FakeSFTP(states[i])

    monkeypatch.setattr(sftp_mod, "open_sftp", fake_open)
    return calls


# --- patterns -----------------------------------------------------------------


def test_render_pattern_default_and_custom_formats() -> None:
    d = date(2026, 12, 7)
    assert render_pattern("members_{date}.csv", d) == "members_20261207.csv"
    assert render_pattern("members_{date:%Y-%m-%d}_*.csv", d) == "members_2026-12-07_*.csv"
    assert render_pattern("static.csv", d) == "static.csv"


def test_list_remote_files_matches_pattern_and_skips_directories() -> None:
    fake = FakeSFTP({"/in": {"a_1.csv": b"x", "a_2.csv": b"yy", "b.txt": b"z"}})
    files = list_remote_files(fake, "/in", "a_*.csv")  # type: ignore[arg-type]
    assert [f.name for f in files] == ["a_1.csv", "a_2.csv"]
    assert files[1].size == 2
    assert files[0].path == "/in/a_1.csv"
    assert "archive" not in [f.name for f in list_remote_files(fake, "/in")]  # type: ignore


# --- waiting for files -------------------------------------------------------------------


def test_wait_for_files_retries_until_the_file_arrives(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch_server(
        monkeypatch, [{"/in": {}}, {"/in": {}}, {"/in": {"m_20261207.csv": b"id\n1\n"}}]
    )
    sleeps: List[float] = []
    files = wait_for_files(
        CONN,
        remote_path="/in",
        pattern="m_20261207.csv",
        max_attempts=5,
        interval_seconds=300,
        sleep=sleeps.append,
    )
    assert [f.name for f in files] == ["m_20261207.csv"]
    assert calls["n"] == 3
    assert sleeps == [300, 300]


def test_wait_for_files_fails_after_max_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_server(monkeypatch, [{"/in": {}}])
    sleeps: List[float] = []
    with pytest.raises(SftpFileNotFoundError, match="after 5 attempt"):
        wait_for_files(
            CONN,
            remote_path="/in",
            pattern="m_*.csv",
            max_attempts=5,
            interval_seconds=300,
            sleep=sleeps.append,
        )
    assert sleeps == [300] * 4  # no wait after the last attempt


def test_wait_for_files_survives_connection_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    @contextmanager
    def flaky_open(conn: SftpConnection, quiet: bool = False) -> Iterator[FakeSFTP]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("Connection reset by peer")
        yield FakeSFTP({"/in": {"m.csv": b"1"}})

    monkeypatch.setattr(sftp_mod, "open_sftp", flaky_open)
    files = wait_for_files(
        CONN, remote_path="/in", pattern="m.csv", max_attempts=2, sleep=lambda s: None
    )
    assert len(files) == 1


def test_wait_for_files_reports_last_connection_error(monkeypatch: pytest.MonkeyPatch) -> None:
    @contextmanager
    def broken_open(conn: SftpConnection, quiet: bool = False) -> Iterator[FakeSFTP]:
        raise OSError("No route to host")
        yield  # pragma: no cover

    monkeypatch.setattr(sftp_mod, "open_sftp", broken_open)
    with pytest.raises(SftpFileNotFoundError, match="No route to host"):
        wait_for_files(CONN, remote_path="/in", pattern="*", max_attempts=2, sleep=lambda s: None)


def test_wait_for_files_needs_min_files(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_server(monkeypatch, [{"/in": {"a.csv": b"1"}}, {"/in": {"a.csv": b"1", "b.csv": b"2"}}])
    files = wait_for_files(
        CONN,
        remote_path="/in",
        pattern="*.csv",
        max_attempts=2,
        min_files=2,
        sleep=lambda s: None,
    )
    assert len(files) == 2


# --- get / put ------------------------------------------------------------------


def test_get_files_downloads_matching_files(monkeypatch, tmp_path) -> None:
    _patch_server(monkeypatch, [{"/in": {"m_1.csv": b"id\n1\n", "other.csv": b"no"}}])
    results = get_files(CONN, remote_path="/in", pattern="m_*.csv", local_dir=str(tmp_path / "out"))
    assert [r["file"] for r in results] == ["m_1.csv"]
    assert (tmp_path / "out" / "m_1.csv").read_bytes() == b"id\n1\n"
    assert results[0]["bytes"] == "5"


def test_get_files_fails_when_nothing_matches(monkeypatch, tmp_path) -> None:
    _patch_server(monkeypatch, [{"/in": {}}])
    with pytest.raises(SftpFileNotFoundError):
        get_files(CONN, remote_path="/in", pattern="m_*.csv", local_dir=str(tmp_path))


def test_get_files_allow_empty(monkeypatch, tmp_path) -> None:
    _patch_server(monkeypatch, [{"/in": {}}])
    assert (
        get_files(CONN, remote_path="/in", pattern="*", local_dir=str(tmp_path), allow_empty=True)
        == []
    )


def test_put_files_uploads_and_respects_no_overwrite(monkeypatch, tmp_path) -> None:
    server = {"/out": {"exists.csv": b"old"}}
    _patch_server(monkeypatch, [server])
    (tmp_path / "new.csv").write_bytes(b"new")
    results = put_files(CONN, local_pattern=str(tmp_path / "*.csv"), remote_path="/out")
    assert results[0]["remote_path"] == "/out/new.csv"
    assert server["/out"]["new.csv"] == b"new"

    (tmp_path / "exists.csv").write_bytes(b"newer")
    with pytest.raises(FileExistsError):
        put_files(
            CONN,
            local_pattern=str(tmp_path / "exists.csv"),
            remote_path="/out",
            overwrite=False,
        )
    assert server["/out"]["exists.csv"] == b"old"


def test_put_files_needs_a_local_file(tmp_path) -> None:
    with pytest.raises(FileNotFoundError):
        put_files(CONN, local_pattern=str(tmp_path / "*.csv"), remote_path="/out")


# --- keys -----------------------------------------------------------------------


def _rsa_pem(passphrase: Optional[str] = None) -> str:
    key = paramiko.RSAKey.generate(2048)
    buf = io.StringIO()
    key.write_private_key(buf, password=passphrase)
    return buf.getvalue()


def test_load_private_key_plain_encrypted_and_escaped_newlines() -> None:
    pem = _rsa_pem()
    assert isinstance(_load_private_key(pem, None), paramiko.RSAKey)
    assert isinstance(_load_private_key(pem.replace("\n", "\\n"), None), paramiko.RSAKey)

    encrypted = _rsa_pem("hunter2")
    assert isinstance(_load_private_key(encrypted, "hunter2"), paramiko.RSAKey)
    with pytest.raises(ValueError, match="encrypted"):
        _load_private_key(encrypted, None)


def test_load_private_key_rejects_non_pem() -> None:
    with pytest.raises(ValueError, match="PEM"):
        _load_private_key("not a key", None)


def test_parse_host_key_accepts_keyscan_and_known_hosts_lines() -> None:
    key = paramiko.RSAKey.generate(1024)
    line = f"ssh-rsa {key.get_base64()}"
    assert _parse_host_key(line).asbytes() == key.asbytes()
    assert _parse_host_key(f"sftp.example.com {line} comment").asbytes() == key.asbytes()
    with pytest.raises(ValueError):
        _parse_host_key("garbage")


def test_key_pair_connection_needs_a_key() -> None:
    conn = SftpConnection(host="h", username="u", auth_type=AUTH_KEY_PAIR)
    with pytest.raises(ValueError, match="private key"):
        with sftp_mod.open_sftp(conn):
            pass  # pragma: no cover


# --- CLI ------------------------------------------------------------------------


def test_cli_get_reads_env_vars_and_renders_date(monkeypatch, tmp_path) -> None:
    seen = {}

    def fake_get_files(conn, **kwargs):
        seen["conn"] = conn
        seen.update(kwargs)
        return []

    monkeypatch.setattr("paradime.cli.integrations.sftp.get_files", fake_get_files)
    result = CliRunner().invoke(
        run,
        [
            "sftp-get",
            "--remote-path",
            "/in",
            "--file-pattern",
            "m_{date}.csv",
            "--date",
            "2026-12-07",
            "--local-dir",
            str(tmp_path),
            "--max-attempts",
            "5",
            "--interval",
            "300",
        ],
        env={"SFTP_HOST": "h", "SFTP_USER": "u", "SFTP_PASSWORD": "p"},
    )
    assert result.exit_code == 0, result.output
    assert seen["pattern"] == "m_20261207.csv"
    assert seen["max_attempts"] == 5 and seen["interval_seconds"] == 300
    assert seen["conn"].host == "h" and seen["conn"].port == 22


def test_cli_requires_host() -> None:
    unset = {k: None for k in ("SFTP_HOST", "SFTP_USER", "SFTP_PASSWORD")}
    result = CliRunner().invoke(run, ["sftp-list-files", "--remote-path", "/in"], env=unset)
    assert result.exit_code != 0
    assert "--host" in result.output


def test_commands_are_registered() -> None:
    for name in ("sftp-get", "sftp-put", "sftp-list-files"):
        assert name in run.commands
    assert "sftp-sensor" not in run.commands


# --- fixes from the end-to-end run -----------------------------------------------


def test_one_attempt_message_has_no_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_server(monkeypatch, [{"/in": {}}])
    with pytest.raises(SftpFileNotFoundError) as e:
        wait_for_files(CONN, remote_path="/in", pattern="x.csv", sleep=lambda s: None)
    assert str(e.value) == "No file matching x.csv in /in."


def test_no_overwrite_uploads_nothing_when_any_file_clashes(monkeypatch, tmp_path) -> None:
    server = {"/out": {"b.csv": b"old"}}
    _patch_server(monkeypatch, [server])
    (tmp_path / "a.csv").write_bytes(b"a")
    (tmp_path / "b.csv").write_bytes(b"b")
    with pytest.raises(FileExistsError, match="Nothing was uploaded"):
        put_files(CONN, local_pattern=str(tmp_path / "*.csv"), remote_path="/out", overwrite=False)
    assert server["/out"] == {"b.csv": b"old"}  # a.csv was not uploaded either


def test_cli_json_output_is_pure_json(monkeypatch, tmp_path) -> None:
    import json

    _patch_server(monkeypatch, [{"/in": {}}, {"/in": {"m.csv": b"1\n"}}])
    monkeypatch.setattr(sftp_mod.time, "sleep", lambda s: None)
    result = CliRunner().invoke(
        run,
        [
            "sftp-get",
            "--remote-path",
            "/in",
            "--file-pattern",
            "m.csv",
            "--local-dir",
            str(tmp_path),
            "--max-attempts",
            "3",
            "--interval",
            "0",
            "--json",
        ],
        env={"SFTP_HOST": "h", "SFTP_USER": "u", "SFTP_PASSWORD": "p"},
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["success"] is True
    assert payload["files"][0]["file"] == "m.csv"
