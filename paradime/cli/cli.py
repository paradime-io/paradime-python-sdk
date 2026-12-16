import json
import sys
from typing import Any

import click

from paradime.cli.admin import admin
from paradime.cli.bolt import bolt
from paradime.cli.catalog import catalog
from paradime.cli.contract import CONTRACT_VERSION, METADATA_COMMAND, launched_by_front_door
from paradime.cli.dinoai import dinoai
from paradime.cli.handover import agent
from paradime.cli.login import auth, login
from paradime.cli.run import integration_commands, run
from paradime.cli.utils import json_requested
from paradime.cli.version import version
from paradime.client.paradime_cli_client import get_credentials_path, load_credentials
from paradime.version import get_sdk_version
from paradime.version_check import check_for_new_version


class SDKGroup(click.Group):
    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except (KeyboardInterrupt, click.Abort) as exc:
            if isinstance(exc, click.Abort) and not isinstance(exc.__context__, KeyboardInterrupt):
                raise
            if launched_by_front_door():
                ctx.exit(130)
            raise

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        ctx.meta["json_output"] = "--json" in args or json_requested()
        return super().parse_args(ctx, args)


@click.group(cls=SDKGroup, invoke_without_command=True)
@click.version_option(package_name="paradime-io", prog_name="paradime")
@click.pass_context
def cli(ctx: click.Context) -> None:
    """Work seamlessly with Paradime from the command line."""
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())
        return
    if ctx.invoked_subcommand in ("agent", METADATA_COMMAND):
        return
    if ctx.invoked_subcommand not in ("auth", "login"):
        load_credentials(get_credentials_path())
    if sys.stdout.isatty() and sys.stderr.isatty() and not ctx.meta["json_output"]:
        check_for_new_version()


for command in (
    admin,
    agent,
    auth,
    bolt,
    catalog,
    dinoai,
    integration_commands(),
    login,
    run,
    version,
):
    cli.add_command(command)


@cli.command(name=METADATA_COMMAND, hidden=True)
def metadata() -> None:
    nouns = sorted(
        name
        for name, command in cli.commands.items()
        if not command.hidden and command not in (agent, login, version)
    )
    click.echo(
        json.dumps(
            {
                "contract_version": CONTRACT_VERSION,
                "program": "paradime-sdk",
                "version": get_sdk_version(),
                "commands": nouns,
            }
        )
    )
