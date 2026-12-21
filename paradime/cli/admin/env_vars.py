import io
import re
from typing import Any, Dict, Optional, TextIO, Tuple

import click
from dotenv.parser import parse_stream
from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

from paradime.apis.admin.environment_variables.types import EnvironmentVariableKind
from paradime.cli import console
from paradime.cli.admin import common

NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
VALUES_ON_COMMAND_LINE = (
    "Values are never taken from the command line, where shell history and process lists "
    "keep them. Pipe the value on stdin or pass --file."
)
KINDS = click.Choice(
    [EnvironmentVariableKind.CONFIG.value, EnvironmentVariableKind.SECRET.value],
    case_sensitive=False,
)


def _not_empty(ctx: click.Context, param: click.Parameter, value: Optional[str]) -> Optional[str]:
    if value is not None and not value.strip():
        raise click.BadParameter(
            "can't be empty; leave --environment out for the workspace's variables."
        )
    return value


environment_option = click.option(
    "--environment",
    "environment_slug",
    default=None,
    callback=_not_empty,
    help="An environment's slug, for its variables. Leave it out for the workspace's own.",
)


@click.group(name="env-vars")
def env_vars() -> None:
    """
    Manage environment variables of a workspace or one of its environments.

    A variable is a config, whose value is listed, or a secret, whose value is write-only.
    A variable that existed before kinds is unclassified until set-kind chooses its kind,
    or until the end of 31 January 2027 (UTC), when it becomes a secret.
    Values are read only from stdin or a file, never from the command line.
    """
    pass


@env_vars.command(name="list")
@environment_option
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def list_variables(
    environment_slug: Optional[str], workspace_uid: Optional[str], as_json: bool
) -> None:
    """
    List the variables. A config's value is shown; the value of a secret or of an
    unclassified variable is not.
    """
    common.print_models(
        common.get_admin().environment_variables.list(
            environment_slug=environment_slug, workspace_uid=workspace_uid
        ),
        columns=["Name", "Kind", "Value", "Secret", "Updated"],
        fields=["name", "kind", "value", "secret_name", "updated_at"],
        as_json=as_json,
    )


@env_vars.command(name="set")
@click.argument("name", required=False)
@click.option(
    "--file",
    "source",
    type=click.File("r"),
    default=None,
    help="Read from this file instead of stdin. With NAME, the file holds the value; without "
    "NAME, it holds NAME=VALUE lines (.env format).",
)
@click.option(
    "--replace",
    is_flag=True,
    help="Delete the variables of the scope not in the input. Only with NAME=VALUE lines.",
)
@click.option("--yes", is_flag=True, help="Confirm --replace without asking.")
@click.option(
    "--kind",
    type=KINDS,
    default=None,
    help="Make every variable of the input a CONFIG or a SECRET. Left out, a new variable is a "
    "secret and an existing one keeps its kind. Choose or change an existing variable's kind "
    "with set-kind.",
)
@environment_option
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def set_variables(
    name: Optional[str],
    source: Optional[TextIO],
    replace: bool,
    yes: bool,
    kind: Optional[str],
    environment_slug: Optional[str],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Set variables, from stdin or a file.

    \b
    With NAME, sets that variable to the whole input (one trailing newline dropped):
      printf '%s' "$TOKEN" | paradime admin env-vars set API_TOKEN
      paradime admin env-vars set API_TOKEN --file token.txt
    Without NAME, sets every NAME=VALUE line of the input (.env format):
      paradime admin env-vars set --file .env --environment production
    With --replace, the input's lines become the scope's only variables; pass --yes to
    confirm, or answer the prompt when the input is a --file.
    """
    if name is not None:
        _check_name(name)
        if replace:
            raise click.UsageError(
                "--replace would delete every variable but NAME. Use it with NAME=VALUE lines."
            )
    stream = source if source is not None else click.get_text_stream("stdin")
    if source is None and stream.isatty():
        raise click.UsageError(VALUES_ON_COMMAND_LINE)
    content = stream.read()
    variables = {name: _single_value(content)} if name is not None else _dotenv(content)
    if not variables:
        raise click.UsageError("The input holds no variables.")
    if replace and not yes:
        if source is None or not _stdin_is_terminal():
            raise click.UsageError(
                "--replace deletes every variable of the scope not in the input. "
                "Pass --yes to confirm."
            )
        click.confirm(
            f"Delete every variable of the scope except {', '.join(sorted(variables))}?",
            abort=True,
        )

    result = common.get_admin().environment_variables.set(
        variables,
        environment_slug=environment_slug,
        replace=replace,
        workspace_uid=workspace_uid,
        **({"kind": EnvironmentVariableKind(kind.upper())} if kind else {}),
    )
    if as_json:
        console.json_out(common.to_json(result))
        return
    changed = ", ".join(result.changed_names) if result.changed_names else "nothing"
    console.success(f"Changed {changed}. The scope holds {result.total_count} variables.")


def _stdin_is_terminal() -> bool:
    return click.get_text_stream("stdin").isatty()


def _check_name(name: str) -> None:
    if "=" in name:
        raise click.UsageError(VALUES_ON_COMMAND_LINE)
    if not NAME_PATTERN.match(name):
        raise click.UsageError(
            f"{name!r} is not a variable name: a letter or _, then letters, digits and _."
        )


def _single_value(content: str) -> str:
    for ending in ("\r\n", "\n"):
        if content.endswith(ending):
            return content[: -len(ending)]
    return content


def _dotenv(content: str) -> Dict[str, str]:
    variables: Dict[str, str] = {}
    missing = []
    for binding in parse_stream(io.StringIO(content)):
        if binding.error:
            raise click.UsageError(
                f"Line {binding.original.line} is not NAME=VALUE: "
                f"{binding.original.string.strip()!r}. Nothing was sent."
            )
        if binding.key is None:
            continue
        _check_name(binding.key)
        if binding.value is None:
            missing.append(binding.key)
        else:
            variables[binding.key] = binding.value
    if missing:
        raise click.UsageError(f"No value for {', '.join(missing)}: write NAME=VALUE.")
    return variables


@env_vars.command()
@click.argument("names", nargs=-1, required=True)
@environment_option
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def delete(
    names: Tuple[str, ...],
    environment_slug: Optional[str],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Delete variables. Names that don't exist are ignored.
    """
    deleted = common.get_admin().environment_variables.delete(
        list(names), environment_slug=environment_slug, workspace_uid=workspace_uid
    )
    if as_json:
        console.json_out({"deletedNames": deleted})
        return
    console.success(f"Deleted {', '.join(deleted) if deleted else 'nothing'}.")


@env_vars.command()
@click.argument("name")
@click.argument("new_name")
@environment_option
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def rename(
    name: str,
    new_name: str,
    environment_slug: Optional[str],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Rename a variable.
    """
    variable = common.get_admin().environment_variables.rename(
        name, new_name, environment_slug=environment_slug, workspace_uid=workspace_uid
    )
    if as_json:
        console.json_out(common.to_json(variable))
        return
    console.success(f"Renamed {name} to {variable.name}.")


@env_vars.command(name="set-kind")
@click.argument("name")
@click.argument("kind", type=KINDS)
@click.option(
    "--values",
    "values",
    type=click.File("r"),
    default=None,
    help="A YAML or JSON file of new values, `-` for stdin: `workspace: VALUE` and "
    "`environments: {SLUG: VALUE}`. Needed for a switch from SECRET to CONFIG, with a value "
    "for the workspace and for each environment that holds the variable.",
)
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def set_kind(
    name: str,
    kind: str,
    values: Optional[TextIO],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Make a variable a config or a secret, in every scope that holds it.

    \b
    An unclassified variable needs no values, for either kind:
      paradime admin env-vars set-kind DBT_TARGET CONFIG
    As a secret, its values can't be read again.
    A secret becomes a config only with its values entered again:
      paradime admin env-vars set-kind DBT_TARGET CONFIG --values values.yml
    A config becomes a secret with nothing else:
      paradime admin env-vars set-kind DBT_TARGET SECRET
    """
    _check_name(name)
    workspace_value, environment_values = _scope_values(values)
    result = common.get_admin().environment_variables.set_kind(
        name,
        EnvironmentVariableKind(kind.upper()),
        workspace_value=workspace_value,
        environment_values=environment_values,
        workspace_uid=workspace_uid,
    )
    if as_json:
        console.json_out(common.to_json(result))
        return
    console.success(f"{result.name} is a {result.kind.value.lower()}.")


def _scope_values(source: Optional[TextIO]) -> Tuple[Optional[str], Optional[Dict[str, str]]]:
    if source is None:
        return None, None
    try:
        data: Any = YAML(typ="safe").load(source.read())
    except YAMLError as e:
        raise click.UsageError(common.config_error(e).replace("--config", "--values"))
    shape = "--values must hold `workspace: VALUE` and/or `environments: {SLUG: VALUE}`."
    if not isinstance(data, dict) or not data or set(data) - {"workspace", "environments"}:
        raise click.UsageError(shape)
    workspace_value = data.get("workspace")
    environment_values = data.get("environments")
    if environment_values is not None and not isinstance(environment_values, dict):
        raise click.UsageError(shape)
    texts = [workspace_value, *(environment_values or {}).values()]
    if any(value is not None and not isinstance(value, str) for value in texts):
        raise click.UsageError("--values: every value must be text. Quote numbers and true/false.")
    return workspace_value, environment_values


@env_vars.command(deprecated=True)
@click.argument("name")
@environment_option
@common.workspace_option
@common.handle_admin_errors
def reveal(name: str, environment_slug: Optional[str], workspace_uid: Optional[str]) -> None:
    """
    Print the value of a config or of an unclassified variable. A secret's value is
    write-only, so this fails for a secret; `list` shows a config's value. Removed on
    2027-06-30. Needs the env_vars:reveal capability, and is audited.
    """
    value = common.get_admin().environment_variables.reveal(
        name, environment_slug=environment_slug, workspace_uid=workspace_uid
    )
    click.echo(value)
