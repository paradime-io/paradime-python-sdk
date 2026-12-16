import errno
import io
import logging
import os
import secrets
import stat
import sys
from pathlib import Path
from typing import Any, Iterator, List, Optional

import requests
from dotenv import dotenv_values, load_dotenv
from dotenv.parser import Binding, parse_stream

from paradime.client.paradime_client import Paradime

logger = logging.getLogger(__name__)


SCOPED_HINT = (
    "The saved login is not used in a run-token environment. "
    "Check the credentials supplied to this run."
)


class _CLIParadime(Paradime):
    def _post_gql(
        self, query: str, variables: dict[str, Any], headers: dict[str, str]
    ) -> requests.Response:
        response = super()._post_gql(query, variables, headers)
        if response.status_code in (401, 403) and in_scoped_run():
            logger.error(
                "The API rejected the run credentials (HTTP %s). %s",
                response.status_code,
                SCOPED_HINT,
            )
            sys.exit(credential_exit_code())
        return response


def get_credentials_path() -> Path:
    return Path.home() / ".paradime" / "credentials"


def get_cli_client_or_exit() -> Paradime:
    try:
        return get_cli_client()
    except ValueError as e:
        logger.error(e)
        sys.exit(credential_exit_code())


def get_cli_client() -> Paradime:
    """
    It is recommended to use `PARADIME_` prefixed environment variables to set the API credentials.
    The ones without the prefix are deprecated and present for backward compatibility only.

    `PARADIME_API_SECRET` may be a legacy API secret (used together with `PARADIME_API_KEY`)
    or a bearer token (workspace-level `prdm_wsp_...` or company-level `prdm_cmp_...`) — the
    right auth mechanism is detected automatically.
    """

    return _CLIParadime(
        api_endpoint=get_env_var_from_aliases(["PARADIME_API_ENDPOINT", "API_ENDPOINT"]),
        api_key=get_optional_env_var_from_aliases(["PARADIME_API_KEY", "API_KEY"]),
        api_secret=get_env_var_from_aliases(["PARADIME_API_SECRET", "API_SECRET"]),
        workspace_uid=get_optional_env_var_from_aliases(
            ["PARADIME_WORKSPACE_UID", "WORKSPACE_UID"]
        ),
    )


def get_env_var_from_aliases(
    env_var_aliases: List[str],
) -> str:
    """
    Go through the list of environment variable aliases and return the first one that is set.
    If none are set, raise an error.
    """

    value = get_optional_env_var_from_aliases(env_var_aliases)
    if value:
        return value

    if in_scoped_run():
        raise ValueError(f"{env_var_aliases[0]} environment variable is not set. " f"{SCOPED_HINT}")

    raise ValueError(
        f"{env_var_aliases[0]} environment variable is not set! To fix this either: \n"
        f" 1. Export the environment variable (export {env_var_aliases[0]}=...) or, \n"
        f" 2. Use the `paradime login` command to set the API credentials locally."
    )


def get_optional_env_var_from_aliases(
    env_var_aliases: List[str],
) -> Optional[str]:
    """
    Go through the list of environment variable aliases and return the first one that is set.
    If none are set, return None.
    """

    for env_var in env_var_aliases:
        value = os.getenv(env_var)
        if value:
            return value

    return None


def parse_env_input(content: str) -> Iterator[Binding]:
    return parse_stream(io.StringIO(content))


def in_scoped_run() -> bool:
    return "PARADIME_RUN_TOKEN" in os.environ or "PARADIME_RUN_TOKEN_FILE" in os.environ


def credential_exit_code() -> int:
    return 4 if in_scoped_run() else 1


def personal_credentials_enabled() -> bool:
    disabled = os.getenv("PYTHON_DOTENV_DISABLED", "").casefold()
    return not in_scoped_run() and disabled not in {"1", "true", "t", "yes", "y"}


def load_credentials(path: Path) -> None:
    if personal_credentials_enabled() and path.is_file():
        load_dotenv(dotenv_path=path)


def saved_login_exists() -> bool:
    path = get_credentials_path()
    if not path.is_file():
        return False
    values = dotenv_values(path, interpolate=False)
    return all(
        values.get(key) or values.get("PARADIME_" + key) for key in ("API_SECRET", "API_ENDPOINT")
    )


def save_credentials(path: Path, values: dict[str, str]) -> None:
    if any("\n" in value or "\r" in value for value in values.values()):
        raise ValueError("Credential fields must be single lines")
    content = "".join(f"{key}={value}\n" for key, value in values.items())
    path = path.resolve()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary_credentials = path.with_name(f".credentials-{secrets.token_hex(16)}")
    try:
        fd = os.open(temporary_credentials, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except OSError as exc:
        if exc.errno not in (errno.EROFS, errno.EACCES) or not path.is_file():
            raise
        _overwrite_existing(path, content)
        return
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(content)
        if path.is_file():
            mode = stat.S_IMODE(path.stat().st_mode)
            if mode & 0o222:
                _overwrite_existing(path, content)
                return
            temporary_credentials.chmod(mode)
        try:
            temporary_credentials.replace(path)
        except OSError as exc:
            if (
                exc.errno not in (errno.EBUSY, errno.EXDEV, errno.EACCES, errno.EPERM)
                or not path.is_file()
            ):
                raise
            _overwrite_existing(path, content)
    finally:
        temporary_credentials.unlink(missing_ok=True)


def _overwrite_existing(path: Path, content: str) -> None:
    fd = os.open(path, os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(fd, "w") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError("Expected a regular credentials file")
        stream.truncate(0)
        stream.write(content)
