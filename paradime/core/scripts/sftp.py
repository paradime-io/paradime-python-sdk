from __future__ import annotations

import base64
import fnmatch
import glob
import io
import logging
import os
import posixpath
import re
import stat
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Callable, Dict, Generator, List, Optional

from paradime.cli import console

if TYPE_CHECKING:  # pragma: no cover
    import paramiko

AUTH_USERNAME_PASSWORD = "USERNAME_PASSWORD"
AUTH_KEY_PAIR = "KEY_PAIR"
AUTH_TYPES = (AUTH_USERNAME_PASSWORD, AUTH_KEY_PAIR)

# Older servers only accept the SHA-1 "ssh-rsa" signature. Turning off the
# SHA-2 variants makes the client fall back to it.
_LEGACY_DISABLED_ALGORITHMS = {"pubkeys": ["rsa-sha2-512", "rsa-sha2-256"]}

# paramiko logs every connect and auth step at INFO; keep Bolt logs to our own lines.
logging.getLogger("paramiko").setLevel(logging.WARNING)


def _say(quiet: bool, log: Callable[[str], None], message: str) -> None:
    """Human-readable progress. Skipped in quiet (--json) mode, so stdout stays pure JSON."""
    if not quiet:
        log(message)


_DATE_TOKEN = re.compile(r"\{date(?::([^}]*))?\}")


@dataclass(frozen=True)
class SftpConnection:
    host: str
    username: str
    auth_type: str = AUTH_USERNAME_PASSWORD
    port: int = 22
    password: Optional[str] = None
    private_key: Optional[str] = None
    private_key_passphrase: Optional[str] = None
    host_key: Optional[str] = None
    legacy_server_compatibility: bool = False
    timeout_seconds: int = 30


@dataclass(frozen=True)
class RemoteFile:
    name: str
    path: str
    size: int
    modified: datetime


class SftpFileNotFoundError(Exception):
    """No remote file matched the pattern within the allowed attempts."""


def render_pattern(pattern: str, on_date: Optional[date] = None) -> str:
    """Replace ``{date}`` (YYYYMMDD) or ``{date:<strftime>}`` tokens in a file pattern."""
    the_date = on_date or datetime.now(timezone.utc).date()

    def _sub(match: re.Match) -> str:
        fmt = match.group(1) or "%Y%m%d"
        return the_date.strftime(fmt)

    return _DATE_TOKEN.sub(_sub, pattern)


def _load_private_key(key_text: str, passphrase: Optional[str]) -> "paramiko.PKey":
    import paramiko

    text = key_text.strip().replace("\\n", "\n")
    if "-----BEGIN" not in text:
        raise ValueError(
            "The private key must be in PEM format, including the "
            "-----BEGIN ...----- and -----END ...----- lines."
        )
    errors = []
    for key_class in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return key_class.from_private_key(io.StringIO(text + "\n"), password=passphrase)
        except paramiko.PasswordRequiredException as e:
            raise ValueError("The private key is encrypted. Set a private key passphrase.") from e
        except (paramiko.SSHException, ValueError) as e:
            errors.append(f"{key_class.__name__}: {e}")
    raise ValueError("Could not read the private key. " + "; ".join(errors))


def _parse_host_key(host_key: str) -> "paramiko.PKey":
    import paramiko

    # Accept "<type> <key>" or a known_hosts line "<host> <type> <key> [comment]".
    parts = host_key.split()
    for i, part in enumerate(parts[:-1]):
        if part.startswith(("ssh-", "ecdsa-")):
            return paramiko.PKey.from_type_string(part, base64.b64decode(parts[i + 1]))
    raise ValueError("The host key must look like 'ssh-ed25519 AAAA…', as printed by ssh-keyscan.")


def _fingerprint(key: "paramiko.PKey") -> str:
    import hashlib

    digest = hashlib.sha256(key.asbytes()).digest()
    return "SHA256:" + base64.b64encode(digest).decode().rstrip("=")


@contextmanager
def open_sftp(
    conn: SftpConnection, quiet: bool = False
) -> Generator["paramiko.SFTPClient", None, None]:
    """Open an SFTP session, verifying the server's host key when one is given."""
    import paramiko

    if conn.auth_type not in AUTH_TYPES:
        raise ValueError(
            f"Unknown authentication type {conn.auth_type!r}. Use one of {AUTH_TYPES}."
        )

    pkey = None
    password = None
    if conn.auth_type == AUTH_KEY_PAIR:
        if not conn.private_key:
            raise ValueError("Key pair authentication needs a private key.")
        pkey = _load_private_key(conn.private_key, conn.private_key_passphrase)
    else:
        if not conn.password:
            raise ValueError("Username and password authentication needs a password.")
        password = conn.password

    transport = paramiko.Transport(
        (conn.host, conn.port),
        disabled_algorithms=(
            _LEGACY_DISABLED_ALGORITHMS if conn.legacy_server_compatibility else None
        ),
    )
    transport.banner_timeout = conn.timeout_seconds
    try:
        transport.start_client(timeout=conn.timeout_seconds)
        server_key = transport.get_remote_server_key()
        if conn.host_key:
            expected = _parse_host_key(conn.host_key)
            if server_key.get_name() != expected.get_name() or server_key.asbytes() != (
                expected.asbytes()
            ):
                raise paramiko.SSHException(
                    f"Host key for {conn.host} does not match. Server presented "
                    f"{server_key.get_name()} {_fingerprint(server_key)}."
                )
        else:
            warn = console.err_console.print if quiet else console.warning
            warn(
                f"No host key set; accepting {server_key.get_name()} {_fingerprint(server_key)} "
                f"for {conn.host}. Set a host key to verify the server."
            )

        if pkey is not None:
            transport.auth_publickey(conn.username, pkey)
        elif password is not None:
            transport.auth_password(conn.username, password)

        sftp = paramiko.SFTPClient.from_transport(transport)
        if sftp is None:
            raise paramiko.SSHException("The server refused to open an SFTP session.")
        channel = sftp.get_channel()
        if channel is not None:
            channel.settimeout(conn.timeout_seconds)
        try:
            yield sftp
        finally:
            sftp.close()
    finally:
        transport.close()


def list_remote_files(
    sftp: "paramiko.SFTPClient", remote_path: str, pattern: str = "*"
) -> List[RemoteFile]:
    """List regular files in ``remote_path`` whose names match the glob ``pattern``."""
    files = []
    for entry in sftp.listdir_attr(remote_path):
        if entry.st_mode is not None and not stat.S_ISREG(entry.st_mode):
            continue
        if not fnmatch.fnmatchcase(entry.filename, pattern):
            continue
        files.append(
            RemoteFile(
                name=entry.filename,
                path=posixpath.join(remote_path, entry.filename),
                size=entry.st_size or 0,
                modified=datetime.fromtimestamp(entry.st_mtime or 0, tz=timezone.utc),
            )
        )
    return sorted(files, key=lambda f: f.name)


def wait_for_files(
    conn: SftpConnection,
    *,
    remote_path: str,
    pattern: str,
    max_attempts: int = 1,
    interval_seconds: int = 60,
    min_files: int = 1,
    sleep: Callable[[float], None] = time.sleep,
    quiet: bool = False,
) -> List[RemoteFile]:
    """
    Check for files matching ``pattern`` until at least ``min_files`` are found.

    Checks up to ``max_attempts`` times, ``interval_seconds`` apart, opening a
    fresh connection each time so a dropped session doesn't end the wait.
    Raises SftpFileNotFoundError when the attempts run out.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")

    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            with open_sftp(conn, quiet=quiet) as sftp:
                files = list_remote_files(sftp, remote_path, pattern)
            last_error = None
            if len(files) >= min_files:
                _say(
                    quiet,
                    console.success,
                    f"Found {len(files)} file(s) matching {pattern} in {remote_path} "
                    f"(attempt {attempt}/{max_attempts}).",
                )
                return files
            _say(
                quiet,
                console.info,
                f"Attempt {attempt}/{max_attempts}: {len(files)} file(s) matching {pattern} "
                f"in {remote_path}, need {min_files}.",
            )
        except (OSError, EOFError) as e:
            last_error = e
            _say(
                quiet,
                console.warning,
                f"Attempt {attempt}/{max_attempts}: could not check {remote_path}: {e}",
            )
        if attempt < max_attempts:
            _say(quiet, console.info, f"Waiting {interval_seconds}s before the next check…")
            sleep(interval_seconds)

    if max_attempts == 1:
        message = f"No file matching {pattern} in {remote_path}."
    else:
        message = (
            f"No file matching {pattern} in {remote_path} after {max_attempts} attempts, "
            f"{interval_seconds}s apart."
        )
    if last_error is not None:
        message += f" Last error: {last_error}"
    raise SftpFileNotFoundError(message)


def get_files(
    conn: SftpConnection,
    *,
    remote_path: str,
    pattern: str,
    local_dir: str,
    max_attempts: int = 1,
    interval_seconds: int = 60,
    allow_empty: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    quiet: bool = False,
) -> List[Dict[str, str]]:
    """Download every file matching ``pattern`` from ``remote_path`` into ``local_dir``."""
    try:
        files = wait_for_files(
            conn,
            remote_path=remote_path,
            pattern=pattern,
            max_attempts=max_attempts,
            interval_seconds=interval_seconds,
            sleep=sleep,
            quiet=quiet,
        )
    except SftpFileNotFoundError:
        if allow_empty:
            _say(
                quiet,
                console.warning,
                f"No file matching {pattern} in {remote_path}; nothing to download.",
            )
            return []
        raise

    os.makedirs(local_dir, exist_ok=True)
    results = []
    with open_sftp(conn, quiet=quiet) as sftp:
        for f in files:
            local_path = os.path.join(local_dir, f.name)
            sftp.get(f.path, local_path)
            size = os.path.getsize(local_path)
            if size != f.size:
                raise IOError(
                    f"Downloaded {f.name} is {size} bytes but the server reported {f.size}."
                )
            results.append(
                {
                    "file": f.name,
                    "remote_path": f.path,
                    "local_path": local_path,
                    "bytes": str(size),
                }
            )

    if not quiet:
        console.table(
            columns=["File", "Bytes", "Saved to"],
            rows=[(r["file"], r["bytes"], r["local_path"]) for r in results],
        )
    return results


def put_files(
    conn: SftpConnection,
    *,
    local_pattern: str,
    remote_path: str,
    overwrite: bool = True,
    quiet: bool = False,
) -> List[Dict[str, str]]:
    """Upload every local file matching the glob ``local_pattern`` into ``remote_path``."""
    local_files = sorted(p for p in glob.glob(local_pattern) if os.path.isfile(p))
    if not local_files:
        raise FileNotFoundError(f"No local file matches {local_pattern}.")

    results = []
    with open_sftp(conn, quiet=quiet) as sftp:
        if not overwrite:
            # Check every file first, so a clash doesn't leave a partial upload behind.
            existing = {f.name for f in list_remote_files(sftp, remote_path)}
            clashes = [os.path.basename(p) for p in local_files if os.path.basename(p) in existing]
            if clashes:
                raise FileExistsError(
                    f"Already in {remote_path}: {', '.join(clashes)}. Nothing was uploaded."
                )
        for local_path in local_files:
            name = os.path.basename(local_path)
            remote_file = posixpath.join(remote_path, name)
            attrs = sftp.put(local_path, remote_file, confirm=True)
            results.append(
                {
                    "file": name,
                    "local_path": local_path,
                    "remote_path": remote_file,
                    "bytes": str(attrs.st_size if attrs.st_size is not None else ""),
                }
            )

    if not quiet:
        console.table(
            columns=["File", "Bytes", "Uploaded to"],
            rows=[(r["file"], r["bytes"], r["remote_path"]) for r in results],
        )
    return results
