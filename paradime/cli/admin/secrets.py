from typing import Any, Dict, Optional, Tuple, Type, cast

import click

from paradime.apis.admin.secrets.client import ConnectionSettings
from paradime.apis.admin.secrets.types import (
    AwsSecretManagerSettingsInput,
    AzureSecretManagerSettingsInput,
    GcpSecretManagerSettingsInput,
    SecretEnvironment,
    SecretEnvironmentKind,
    SecretManagerCloud,
    SecretStore,
)
from paradime.apis.admin.types import UNSET, AdminInputModel
from paradime.cli import console
from paradime.cli.admin import common
from paradime.tools.pydantic import ValidationError

CLOUD_CHOICE = click.Choice(
    [cloud.value for cloud in SecretManagerCloud if cloud != SecretManagerCloud.UNKNOWN],
    case_sensitive=False,
)
STORE_CHOICE = click.Choice(
    [
        store.value
        for store in SecretStore
        if store not in (SecretStore.UNKNOWN, SecretStore.PARADIME)
    ],
    case_sensitive=False,
)
SETTINGS_INPUTS: Dict[SecretManagerCloud, Type[AdminInputModel]] = {
    SecretManagerCloud.AWS: AwsSecretManagerSettingsInput,
    SecretManagerCloud.GCP: GcpSecretManagerSettingsInput,
    SecretManagerCloud.AZURE: AzureSecretManagerSettingsInput,
}
ENVIRONMENT_KINDS = {
    kind.value.lower(): kind
    for kind in SecretEnvironmentKind
    if kind != SecretEnvironmentKind.UNKNOWN
}
ENVIRONMENT_HELP = (
    "Where the secret may be used: bolt:<slug>, agent:<slug>, turbo-ci, development or radar. "
    "Repeat it for more than one."
)
CONNECTION_COLUMNS = ["Uid", "Name", "Cloud", "Status", "Secrets", "Last error"]
CONNECTION_FIELDS = ["uid", "name", "cloud", "status", "secret_count", "last_error"]


@click.group()
def secrets() -> None:
    """
    Manage a workspace's secrets and secret manager connections (Paradime Security Pack).

    A secret names a value in AWS, Google Cloud or Azure; its value is never read or shown.
    """
    pass


@secrets.command(name="list")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def list_secrets(workspace_uid: Optional[str], as_json: bool) -> None:
    """
    List the workspace's secrets. Values are never shown.
    """
    common.print_models(
        common.get_admin().secrets.list(workspace_uid=workspace_uid),
        columns=["Name", "Store", "Connection", "Locator", "Used by", "Last test error"],
        fields=["name", "store", "connection_name", "locator", "usage_count", "last_test_error"],
        as_json=as_json,
    )


@secrets.command()
@click.argument("name")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def get(name: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Show one secret and every place that references it.
    """
    secret = common.get_admin().secrets.get(name, workspace_uid=workspace_uid)
    if secret is None:
        raise click.ClickException(f"This workspace has no secret named {name}.")
    if as_json:
        console.json_out(common.to_json(secret))
        return
    for field, value in secret:
        if field == "environments":
            console.kv(field, ", ".join(_shown_environment(e) for e in value or []))
        elif field != "usages":
            console.kv(field, common.show(value))
    common.print_models(
        secret.usages or [],
        columns=["Kind", "Key", "Detail"],
        fields=["kind", "key", "detail"],
        as_json=False,
        title="Used by",
    )


@secrets.command()
@click.argument("name")
@click.option("--store", type=STORE_CHOICE, required=True, help="Where the value lives.")
@click.option(
    "--connection", "connection_uid", required=True, help="The uid of the connection to read with."
)
@click.option("--locator", required=True, help="Where the value is in the store.")
@click.option("--json-key", default=None, help="The key to take from a JSON value.")
@click.option("--description", default=None, help="What the secret is for.")
@click.option(
    "--environment",
    "environments",
    multiple=True,
    help=ENVIRONMENT_HELP + " Without one, the secret is usable nowhere.",
)
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def create(
    name: str,
    store: str,
    connection_uid: str,
    locator: str,
    json_key: Optional[str],
    description: Optional[str],
    environments: Tuple[str, ...],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Create a secret that a connection reads. Running it again returns the same secret.
    """
    secret = common.get_admin().secrets.create(
        name,
        SecretStore(store.upper()),
        connection_uid,
        locator,
        json_key=json_key,
        description=description,
        environments=[_environment(value) for value in environments] or None,
        workspace_uid=workspace_uid,
    )
    common.print_model(secret, as_json=as_json)


@secrets.command()
@click.argument("name")
@click.option("--store", type=STORE_CHOICE, default=None, help="Where the value lives.")
@click.option(
    "--connection", "connection_uid", default=None, help="The uid of the connection to read with."
)
@click.option("--locator", default=None, help="Where the value is in the store.")
@click.option("--json-key", default=None, help="The key to take from a JSON value; '' clears it.")
@click.option("--description", default=None, help="What the secret is for; '' clears it.")
@click.option(
    "--environment",
    "environments",
    multiple=True,
    help=ENVIRONMENT_HELP + " The ones given replace the stored list.",
)
@click.option(
    "--no-environments",
    is_flag=True,
    help="Make the secret usable nowhere.",
)
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def update(
    name: str,
    store: Optional[str],
    connection_uid: Optional[str],
    locator: Optional[str],
    json_key: Optional[str],
    description: Optional[str],
    environments: Tuple[str, ...],
    no_environments: bool,
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Change a secret. Settings left out keep their value.
    """
    if environments and no_environments:
        raise click.UsageError("Give --environment or --no-environments, not both.")
    secret = common.get_admin().secrets.update(
        name,
        store=SecretStore(store.upper()) if store is not None else UNSET,
        connection_uid=_given(connection_uid),
        locator=_given(locator),
        json_key=_given(json_key),
        description=_given(description),
        environments=(
            [_environment(value) for value in environments]
            if environments or no_environments
            else UNSET
        ),
        workspace_uid=workspace_uid,
    )
    common.print_model(secret, as_json=as_json)


def _given(value: Any) -> Any:
    return value if value is not None else UNSET


def _shown_environment(environment: SecretEnvironment) -> str:
    kind = environment.kind.value.lower().replace("_", "-")
    return f"{kind}:{environment.slug}" if environment.slug else kind


def _environment(value: str) -> SecretEnvironment:
    """
    Reads `--environment`: a kind, and for bolt and agent `:` and the environment's slug.
    """
    kind_name, _, slug = value.partition(":")
    kind = ENVIRONMENT_KINDS.get(kind_name.strip().lower().replace("-", "_"))
    if kind is None:
        raise click.BadParameter(
            f"{value!r} is not an environment. " + ENVIRONMENT_HELP, param_hint="--environment"
        )
    needs_slug = kind in (SecretEnvironmentKind.BOLT, SecretEnvironmentKind.AGENT)
    if needs_slug != bool(slug.strip()):
        raise click.BadParameter(
            f"{value!r}: bolt and agent take a slug, the other kinds take none. "
            + ENVIRONMENT_HELP,
            param_hint="--environment",
        )
    return SecretEnvironment(kind=kind, slug=slug.strip() or None)


@secrets.command()
@click.argument("name")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def test(name: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Read a secret's value once, to prove Paradime can. The value is not shown.
    """
    secret = common.get_admin().secrets.test(name, workspace_uid=workspace_uid)
    if as_json:
        console.json_out(common.to_json(secret))
        return
    console.success(f"Paradime read {secret.name}.")


@secrets.command()
@click.argument("name")
@click.confirmation_option(prompt="Delete this secret?")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def delete(name: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Delete a secret that nothing references. Deleting it again is not an error.
    """
    deleted = common.get_admin().secrets.delete(name, workspace_uid=workspace_uid)
    if as_json:
        console.json_out({"deletedName": deleted})
        return
    console.success(f"Deleted secret {deleted}.")


@secrets.group()
def connections() -> None:
    """
    Manage the connections Paradime signs in to AWS, Google Cloud and Azure with.
    """
    pass


@connections.command(name="list")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def list_connections(workspace_uid: Optional[str], as_json: bool) -> None:
    """
    List the workspace's secret manager connections.
    """
    common.print_models(
        common.get_admin().secrets.list_connections(workspace_uid=workspace_uid),
        columns=CONNECTION_COLUMNS,
        fields=CONNECTION_FIELDS,
        as_json=as_json,
    )


@connections.command(name="get")
@click.argument("uid")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def get_connection(uid: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Show one connection, with what to set up in the cloud for it.
    """
    connection = common.get_admin().secrets.get_connection(uid, workspace_uid=workspace_uid)
    if connection is None:
        raise click.ClickException(f"This workspace has no secret manager connection {uid}.")
    common.print_model(connection, as_json=as_json)


@connections.command(name="create")
@click.option("--name", required=True, help="The connection's name, unique in the workspace.")
@click.option("--cloud", type=CLOUD_CHOICE, required=True, help="The cloud it signs in to.")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def create_connection(name: str, cloud: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Create a connection. Running it again returns the same connection.

    It starts as PENDING. Set up the trust in the cloud with the setup it prints, save the
    settings with `update --set`, then run `test`.
    """
    connection = common.get_admin().secrets.create_connection(
        name, SecretManagerCloud(cloud.upper()), workspace_uid=workspace_uid
    )
    common.print_model(connection, as_json=as_json)


@connections.command(name="update")
@click.argument("uid")
@click.option("--name", default=None, help="A new name, unique in the workspace.")
@click.option(
    "--set",
    "settings",
    multiple=True,
    metavar="KEY=VALUE",
    help="A setting to change, such as role_arn=arn:aws:iam::123456789012:role/paradime. "
    "Repeat it for more settings. An empty value clears the setting. AWS: role_arn, region, "
    "account_id, kms_key_id. Google Cloud: project_number, pool_id, provider_id, "
    "service_account_email. Azure: tenant_id, client_id. Every cloud: test_locator.",
)
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def update_connection(
    uid: str,
    name: Optional[str],
    settings: Tuple[str, ...],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Rename a connection, or change the settings of one that is PENDING.
    """
    admin = common.get_admin()
    settings_input = None
    if settings:
        current = admin.secrets.get_connection(uid, workspace_uid=workspace_uid)
        if current is None:
            raise click.ClickException(f"This workspace has no secret manager connection {uid}.")
        settings_input = _settings_input(current.cloud, settings)
    connection = admin.secrets.update_connection(
        uid, name=_given(name), settings=settings_input, workspace_uid=workspace_uid
    )
    common.print_model(connection, as_json=as_json)


def _settings_input(cloud: SecretManagerCloud, settings: Tuple[str, ...]) -> ConnectionSettings:
    values: Dict[str, str] = {}
    for setting in settings:
        key, separator, value = setting.partition("=")
        if not separator or not key.strip():
            raise click.UsageError(f"--set takes KEY=VALUE, got {setting!r}.")
        values[key.strip()] = value
    input_class = SETTINGS_INPUTS.get(cloud)
    if input_class is None:
        raise click.UsageError(f"This CLI version does not know the cloud {cloud.value}.")
    try:
        return cast(ConnectionSettings, input_class(**values))
    except ValidationError:
        known = ", ".join(input_class.__fields__)
        raise click.UsageError(f"A {cloud.value} connection takes these settings: {known}.")


@connections.command(name="test")
@click.argument("uid")
@click.option(
    "--locator",
    default=None,
    help="A secret to read with the connection. Left out, the saved test_locator is read.",
)
@click.option(
    "--store",
    type=STORE_CHOICE,
    default=None,
    help="The store the locator is in. Left out, it is the cloud's default.",
)
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def test_connection(
    uid: str,
    locator: Optional[str],
    store: Optional[str],
    workspace_uid: Optional[str],
    as_json: bool,
) -> None:
    """
    Sign in with a connection and read its test secret. A pass makes it ACTIVE.
    """
    connection = common.get_admin().secrets.test_connection(
        uid,
        locator=locator,
        store=SecretStore(store.upper()) if store is not None else None,
        workspace_uid=workspace_uid,
    )
    if as_json:
        console.json_out(common.to_json(connection))
        return
    console.success(f"The test passed. {connection.name} is {common.show(connection.status)}.")


@connections.command(name="delete")
@click.argument("uid")
@click.confirmation_option(prompt="Delete this connection?")
@common.workspace_option
@common.json_option
@common.handle_admin_errors
def delete_connection(uid: str, workspace_uid: Optional[str], as_json: bool) -> None:
    """
    Delete a connection that no secret uses. Deleting it again is not an error.
    """
    deleted = common.get_admin().secrets.delete_connection(uid, workspace_uid=workspace_uid)
    if as_json:
        console.json_out({"deletedUid": deleted})
        return
    console.success(f"Deleted connection {deleted}.")
