import getpass
import sys
import warnings
from pathlib import Path

import click

from paradime.cli import console, prompts
from paradime.cli.version import print_version
from paradime.client.paradime_cli_client import (
    credential_exit_code,
    get_credentials_path,
    save_credentials,
    saved_login_exists,
)


@click.group()
def auth() -> None:
    """Manage saved SDK credentials."""


def secret_line(label: str) -> str:
    if not sys.stdin.isatty():
        return sys.stdin.readline().strip()
    if sys.stdin.isatty() and sys.stderr.isatty():
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            try:
                return getpass.getpass(label).strip()
            except getpass.GetPassWarning as exc:
                raise click.ClickException(
                    "Cannot hide terminal input. Pipe the token instead."
                ) from exc
    raise click.UsageError("Pipe --with-token input or use a terminal.")


@auth.command(name="login")
@click.option("--with-token", is_flag=True, help="Read a token or API secret from stdin.")
@click.option("--endpoint", help="API endpoint.")
@click.option("--workspace", help="Workspace UID for a company token.")
@click.option("--yes", is_flag=True, help="Overwrite existing credentials.")
def auth_login(with_token: bool, endpoint: str | None, workspace: str | None, yes: bool) -> None:
    """Set the API credentials for the Paradime CLI."""
    path = get_credentials_path()
    if path.exists() and not yes:
        prompts.confirm("Do you want to overwrite existing credentials?")
    if with_token:
        secret = secret_line("API token: ")
        if not secret:
            raise click.UsageError("--with-token requires a secret on stdin.")
    else:
        if sys.stdin.isatty() and sys.stderr.isatty():
            click.echo(
                "Generate API credentials at https://app.paradime.io/settings/current-workspace",
                err=True,
            )
        secret = prompts.request(
            "Enter API Secret (or API Token, e.g. one starting with 'prdm_wsp_' or 'prdm_cmp_')",
            "--with-token",
            secret=True,
        )
    fields = {}
    if secret.startswith("prdm_cmp_"):
        if workspace is None and with_token and not sys.stdin.isatty():
            workspace = sys.stdin.readline().strip()
        elif workspace is None:
            workspace = prompts.request(
                "Enter Workspace UID (needed for workspace-level commands; leave empty to skip)",
                "--workspace",
                default="",
            )
    elif not secret.startswith("prdm_wsp_"):
        if with_token:
            key = secret_line("API key: ")
            if not key:
                raise click.UsageError(
                    "Pass the legacy API key on the second line of --with-token input."
                )
        else:
            key = prompts.request("Enter API Key", "--with-token")
        fields["API_KEY"] = key
    fields["API_SECRET"] = secret
    if workspace:
        fields["WORKSPACE_UID"] = workspace
    endpoint = endpoint or prompts.request("Enter API Endpoint", "--endpoint")
    write_login(path, endpoint, fields)


def write_login(path: Path, endpoint: str, fields: dict[str, str]) -> None:
    try:
        save_credentials(path, {"API_ENDPOINT": endpoint, **fields})
    except (OSError, ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc
    console.success(f"Credentials written to '{path}'.")


@auth.command()
def status() -> None:
    """Report whether SDK credentials are saved locally."""
    if not saved_login_exists():
        error = click.ClickException("No saved credentials. Run paradime auth login.")
        error.exit_code = credential_exit_code()
        raise error
    click.echo("SDK credentials saved.")


@auth.command()
@click.option("--yes", is_flag=True, help="Remove the saved credentials without asking.")
def logout(yes: bool) -> None:
    """Remove saved SDK credentials without changing the environment."""
    path = get_credentials_path()
    if path.exists() and not yes:
        prompts.confirm("Remove saved credentials?")
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo("No saved SDK credentials remain.")


@click.command()
def login() -> None:
    """
    Set the API credentials for the Paradime CLI.
    """
    print_version()
    credentials_path = get_credentials_path()
    if credentials_path.exists():
        click.confirm(
            "Do you want to overwrite existing credentials?",
            abort=True,
        )

    console.url(
        "Generate API credentials",
        "https://app.paradime.io/settings/current-workspace",
    )

    api_secret = click.prompt(
        "Enter API Secret (or API Token, e.g. one starting with 'prdm_wsp_' or 'prdm_cmp_')",
        hide_input=True,
    ).removesuffix("\r")

    fields = {}

    if api_secret.startswith("prdm_wsp_") or api_secret.startswith("prdm_cmp_"):
        workspace_uid = ""
        if api_secret.startswith("prdm_cmp_"):
            workspace_uid = click.prompt(
                "Enter Workspace UID (needed for workspace-level commands; leave empty to skip)",
                default="",
                show_default=False,
            ).removesuffix("\r")

        fields["API_SECRET"] = api_secret
        if workspace_uid:
            fields["WORKSPACE_UID"] = workspace_uid
    else:
        api_key = click.prompt("Enter API Key").removesuffix("\r")
        fields["API_KEY"] = api_key
        fields["API_SECRET"] = api_secret

    api_endpoint = click.prompt("Enter API Endpoint").removesuffix("\r")
    write_login(credentials_path, api_endpoint, fields)
