import sys

import click

from paradime.cli import console, prompts
from paradime.client.paradime_cli_client import (
    get_credentials_path,
    save_credentials,
    saved_login_exists,
)


@click.group()
def auth() -> None:
    """Manage saved SDK credentials."""


@auth.command()
@click.option("--with-token", is_flag=True, help="Read a token or API secret from stdin.")
@click.option("--endpoint", help="API endpoint.")
@click.option("--workspace", help="Workspace UID for a company token.")
@click.option("--yes", is_flag=True, help="Overwrite existing credentials.")
def login(with_token: bool, endpoint: str | None, workspace: str | None, yes: bool) -> None:
    """Set the API credentials for the Paradime CLI."""
    path = get_credentials_path()
    if path.exists() and not yes:
        prompts.confirm("Do you want to overwrite existing credentials?")
    if with_token:
        secret = sys.stdin.readline().strip()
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
        if workspace is None and not with_token:
            workspace = prompts.request(
                "Enter Workspace UID (needed for workspace-level commands; leave empty to skip)",
                "--workspace",
                default="",
            )
    elif not secret.startswith("prdm_wsp_"):
        if with_token:
            key = sys.stdin.readline().strip()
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
    try:
        save_credentials(path, {"API_ENDPOINT": endpoint, **fields})
    except (OSError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc
    console.success(f"Credentials written to '{path}'.")


@auth.command()
def status() -> None:
    """Report whether SDK credentials are saved locally."""
    if not saved_login_exists():
        raise click.ClickException("No saved credentials. Run paradime auth login.")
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
