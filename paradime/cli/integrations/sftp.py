from __future__ import annotations

import sys
from datetime import date, datetime
from typing import Any, Callable, Optional

import click

from paradime.cli import console
from paradime.cli.utils import env_click_option
from paradime.core.scripts.sftp import (
    AUTH_TYPES,
    AUTH_USERNAME_PASSWORD,
    SftpConnection,
    SftpFileNotFoundError,
    get_files,
    list_remote_files,
    open_sftp,
    put_files,
    render_pattern,
)


def _connection_options(func: Callable) -> Callable:
    """Connection options shared by every SFTP command."""
    options = [
        env_click_option("host", "SFTP_HOST", help="SFTP server hostname or IP address."),
        env_click_option(
            "port", "SFTP_PORT", type=int, default=22, required=False, help="SFTP server port."
        ),
        env_click_option("user", "SFTP_USER", help="Username to log in with."),
        env_click_option(
            "auth-type",
            "SFTP_AUTH_TYPE",
            type=click.Choice(AUTH_TYPES, case_sensitive=False),
            default=AUTH_USERNAME_PASSWORD,
            required=False,
            help="How to log in: USERNAME_PASSWORD or KEY_PAIR.",
        ),
        env_click_option(
            "password",
            "SFTP_PASSWORD",
            required=False,
            help="Password, for USERNAME_PASSWORD authentication.",
        ),
        env_click_option(
            "private-key",
            "SFTP_PRIVATE_KEY",
            required=False,
            help="Private key in PEM format, including the BEGIN and END lines, for KEY_PAIR "
            "authentication.",
        ),
        env_click_option(
            "private-key-passphrase",
            "SFTP_PRIVATE_KEY_PASSPHRASE",
            required=False,
            help="Passphrase, if the private key is encrypted.",
        ),
        env_click_option(
            "host-key",
            "SFTP_HOST_KEY",
            required=False,
            help="The server's public host key, e.g. 'ssh-ed25519 AAAA…' from ssh-keyscan. "
            "When set, the connection fails if the server presents a different key.",
        ),
        click.option(
            "--legacy-server-compatibility/--no-legacy-server-compatibility",
            envvar="SFTP_LEGACY_SERVER_COMPATIBILITY",
            default=False,
            help="Use compatibility mode for older servers that only accept ssh-rsa "
            "signatures.\n\n [env: SFTP_LEGACY_SERVER_COMPATIBILITY]",
        ),
    ]
    for option in reversed(options):
        func = option(func)
    return func


def _build_connection(**kwargs: Any) -> SftpConnection:
    missing = [
        f"--{name} ({env})"
        for name, env, key in (("host", "SFTP_HOST", "host"), ("user", "SFTP_USER", "user"))
        if not kwargs.get(key)
    ]
    if missing:
        raise click.UsageError(f"Missing {', '.join(missing)}.")
    return SftpConnection(
        host=kwargs["host"],
        port=kwargs["port"],
        username=kwargs["user"],
        auth_type=kwargs["auth_type"].upper(),
        password=kwargs["password"],
        private_key=kwargs["private_key"],
        private_key_passphrase=kwargs["private_key_passphrase"],
        host_key=kwargs["host_key"],
        legacy_server_compatibility=kwargs["legacy_server_compatibility"],
    )


def _pattern_options(func: Callable) -> Callable:
    options = [
        click.option(
            "--remote-path",
            envvar="SFTP_REMOTE_PATH",
            required=True,
            help="Directory on the server.\n\n [env: SFTP_REMOTE_PATH]",
        ),
        click.option(
            "--file-pattern",
            envvar="SFTP_FILE_PATTERN",
            default="*",
            show_default=True,
            help="Glob for file names. {date} becomes the date as YYYYMMDD; "
            "{date:%Y-%m-%d} uses your own format.\n\n [env: SFTP_FILE_PATTERN]",
        ),
        click.option(
            "--date",
            "on_date",
            envvar="SFTP_DATE",
            type=click.DateTime(formats=["%Y-%m-%d"]),
            default=None,
            help="Date used for {date} in the pattern, as YYYY-MM-DD. Defaults to today (UTC)."
            "\n\n [env: SFTP_DATE]",
        ),
    ]
    for option in reversed(options):
        func = option(func)
    return func


def _wait_options(*, default_attempts: int) -> Callable[[Callable], Callable]:
    """--max-attempts and --interval, with a per-command default for attempts."""
    options = [
        click.option(
            "--max-attempts",
            envvar="SFTP_MAX_ATTEMPTS",
            type=click.IntRange(min=1),
            default=default_attempts,
            show_default=True,
            help="How many times to check for the file before failing.\n\n "
            "[env: SFTP_MAX_ATTEMPTS]",
        ),
        click.option(
            "--interval",
            "interval_seconds",
            envvar="SFTP_INTERVAL_SECONDS",
            type=click.IntRange(min=0),
            default=60,
            show_default=True,
            help="Seconds to wait between checks.\n\n [env: SFTP_INTERVAL_SECONDS]",
        ),
    ]

    def decorator(func: Callable) -> Callable:
        for option in reversed(options):
            func = option(func)
        return func

    return decorator


def _as_date(value: Optional[datetime]) -> Optional[date]:
    return value.date() if value else None


@click.command(context_settings=dict(max_content_width=160))
@_connection_options
@_pattern_options
@_wait_options(default_attempts=1)
@click.option(
    "--local-dir",
    envvar="SFTP_LOCAL_DIR",
    default="sftp_files",
    show_default=True,
    help="Local directory to save the files in.\n\n [env: SFTP_LOCAL_DIR]",
)
@click.option(
    "--allow-empty",
    is_flag=True,
    default=False,
    help="Succeed with nothing downloaded when no file matches, instead of failing.",
)
@click.option("--json", "json_output", is_flag=True, help="Output results as JSON.", default=False)
def sftp_get(
    remote_path: str,
    file_pattern: str,
    on_date: Optional[datetime],
    local_dir: str,
    allow_empty: bool,
    json_output: bool,
    max_attempts: int,
    interval_seconds: int,
    **conn_kwargs: Any,
) -> None:
    """
    Download files matching a pattern from an SFTP server.
    """
    conn = _build_connection(**conn_kwargs)
    pattern = render_pattern(file_pattern, _as_date(on_date))
    if not json_output:
        console.header(f"SFTP — {conn.host}", f"get {remote_path}/{pattern}")
    try:
        results = get_files(
            conn,
            remote_path=remote_path,
            pattern=pattern,
            local_dir=local_dir,
            max_attempts=max_attempts,
            interval_seconds=interval_seconds,
            allow_empty=allow_empty,
            quiet=json_output,
        )
    except Exception as e:
        _fail(e, json_output)
        return
    if json_output:
        console.json_out({"files": results, "success": True})
    else:
        console.success(f"Downloaded {len(results)} file(s) to {local_dir}.")


@click.command(context_settings=dict(max_content_width=160))
@_connection_options
@click.option(
    "--local-pattern",
    envvar="SFTP_LOCAL_PATTERN",
    required=True,
    help="Local file path or glob to upload, e.g. 'exports/*.csv'.\n\n [env: SFTP_LOCAL_PATTERN]",
)
@click.option(
    "--remote-path",
    envvar="SFTP_REMOTE_PATH",
    required=True,
    help="Directory on the server to upload into.\n\n [env: SFTP_REMOTE_PATH]",
)
@click.option(
    "--overwrite/--no-overwrite",
    default=True,
    help="Replace files that already exist on the server.",
)
@click.option("--json", "json_output", is_flag=True, help="Output results as JSON.", default=False)
def sftp_put(
    local_pattern: str,
    remote_path: str,
    overwrite: bool,
    json_output: bool,
    **conn_kwargs: Any,
) -> None:
    """
    Upload local files to an SFTP server.
    """
    conn = _build_connection(**conn_kwargs)
    if not json_output:
        console.header(f"SFTP — {conn.host}", f"put {local_pattern} → {remote_path}")
    try:
        results = put_files(
            conn,
            local_pattern=local_pattern,
            remote_path=remote_path,
            overwrite=overwrite,
            quiet=json_output,
        )
    except Exception as e:
        _fail(e, json_output)
        return
    if json_output:
        console.json_out({"files": results, "success": True})
    else:
        console.success(f"Uploaded {len(results)} file(s) to {remote_path}.")


@click.command(context_settings=dict(max_content_width=160))
@_connection_options
@_pattern_options
@click.option("--json", "json_output", is_flag=True, help="Output results as JSON.", default=False)
def sftp_list_files(
    remote_path: str,
    file_pattern: str,
    on_date: Optional[datetime],
    json_output: bool,
    **conn_kwargs: Any,
) -> None:
    """
    List files on an SFTP server. Useful to check the connection and the pattern.
    """
    conn = _build_connection(**conn_kwargs)
    pattern = render_pattern(file_pattern, _as_date(on_date))
    try:
        with open_sftp(conn, quiet=json_output) as sftp:
            files = list_remote_files(sftp, remote_path, pattern)
    except Exception as e:
        _fail(e, json_output)
        return
    if json_output:
        console.json_out(
            {
                "files": [
                    {"file": f.name, "bytes": f.size, "modified": f.modified.isoformat()}
                    for f in files
                ]
            }
        )
        return
    console.table(
        columns=["File", "Bytes", "Modified (UTC)"],
        rows=[(f.name, str(f.size), f.modified.strftime("%Y-%m-%d %H:%M:%S")) for f in files],
        title=f"{remote_path}/{pattern}",
        caption=f"{len(files)} file(s)",
    )


def _fail(e: Exception, json_output: bool) -> None:
    if json_output:
        console.json_out({"error": str(e), "success": False})
        sys.exit(1)
    if isinstance(e, SftpFileNotFoundError):
        console.error(str(e), exit_code=1)
    console.error(f"SFTP command failed: {e}", exit_code=1)
