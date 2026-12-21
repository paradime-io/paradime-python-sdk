from typing import Any, Dict, Iterator, List, Optional, Sequence, Type, Union

from paradime.apis.admin.secrets.types import (
    SECRET_DETAIL_FIELDS,
    SECRET_MANAGER_CONNECTION_FIELDS,
    SECRET_MANAGER_CONNECTION_LINKS,
    SECRET_MANAGER_CONNECTION_SETUP_FIELDS,
    SECRET_USAGE_FIELDS,
    AwsSecretManagerSettingsInput,
    AzureSecretManagerSettingsInput,
    CheckSecretManagerConnectionInput,
    CreateSecretInput,
    CreateSecretManagerConnectionInput,
    GcpSecretManagerSettingsInput,
    Secret,
    SecretEnvironment,
    SecretEnvironmentInput,
    SecretManagerCloud,
    SecretManagerConnection,
    SecretManagerConnectionSettingsInput,
    SecretManagerConnectionSetup,
    SecretStore,
    SecretUsage,
    UpdateSecretInput,
    UpdateSecretManagerConnectionInput,
)
from paradime.apis.admin.transport import AdminTransport
from paradime.apis.admin.types import (
    CONNECTION_FIELDS,
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    UNSET,
    AdminInputModel,
    Page,
    Settable,
    check_page_size,
    given,
    iterate_pages,
    parse_page,
    serialize_input,
)

ConnectionSettings = Union[
    SecretManagerConnectionSettingsInput,
    AwsSecretManagerSettingsInput,
    GcpSecretManagerSettingsInput,
    AzureSecretManagerSettingsInput,
]

SETTINGS_KEYS: Dict[Type[AdminInputModel], str] = {
    AwsSecretManagerSettingsInput: "aws",
    GcpSecretManagerSettingsInput: "gcp",
    AzureSecretManagerSettingsInput: "azure",
}


def _settings_input(settings: ConnectionSettings) -> SecretManagerConnectionSettingsInput:
    if isinstance(settings, SecretManagerConnectionSettingsInput):
        return settings
    key = SETTINGS_KEYS.get(type(settings))
    if key is None:
        raise TypeError(f"Unsupported settings: {type(settings).__name__}")
    return SecretManagerConnectionSettingsInput.parse_obj({key: settings})


class AdminSecretsClient:
    """
    A workspace's secret manager connections and secrets (Settings > Secrets).

    A connection lets Paradime sign in to one AWS account, Google Cloud project or Azure
    tenant with workload identity federation; it holds no credential. A secret names one
    value in that cloud's secret manager, and is referenced as `paradime://secrets/<name>`
    wherever Paradime accepts a secret value. No method reads or returns a secret's value.

    The methods need the **Secrets admin** capability group and the Paradime Security Pack.
    """

    def __init__(self, transport: AdminTransport) -> None:
        self.transport = transport

    def list_connections(
        self, *, workspace_uid: Optional[str] = None, page_size: int = DEFAULT_PAGE_SIZE
    ) -> Iterator[SecretManagerConnection]:
        """
        Iterates over the workspace's secret manager connections, ordered by name.

        Args:
            workspace_uid (str, optional): The workspace to read, for a company API key.
            page_size (int): How many connections to read per request, at most 500.

        Returns:
            Iterator[SecretManagerConnection]: The connections, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query adminSecretManagerConnections(
                $workspaceUid: String
                $first: Int
                $after: String
            ) {{
                workspace(workspaceUid: $workspaceUid) {{
                    secretManagerConnections(first: $first, after: $after) {{
                        edges {{
                            node {{
                                {SECRET_MANAGER_CONNECTION_FIELDS}
                            }}
                        }}
                        {CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[SecretManagerConnection]:
            response = self.transport.execute(
                query,
                {"workspaceUid": workspace_uid, "first": page_size, "after": after},
                workspace_uid=workspace_uid,
            )
            workspace = response["workspace"] or {}
            return parse_page(
                workspace.get("secretManagerConnections"), SecretManagerConnection.parse_obj
            )

        return iterate_pages(fetch_page)

    def get_connection(
        self, uid: str, *, workspace_uid: Optional[str] = None
    ) -> Optional[SecretManagerConnection]:
        """
        Reads one secret manager connection, with its `setup`.

        Args:
            uid (str): The connection's uid.
            workspace_uid (str, optional): The workspace to read, for a company API key.

        Returns:
            Optional[SecretManagerConnection]: The connection, or None when the workspace has
                none with this uid.
        """

        query = f"""
            query adminSecretManagerConnection($workspaceUid: String, $uid: String!) {{
                workspace(workspaceUid: $workspaceUid) {{
                    secretManagerConnection(uid: $uid) {{
                        {SECRET_MANAGER_CONNECTION_FIELDS}
                        {SECRET_MANAGER_CONNECTION_SETUP_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"workspaceUid": workspace_uid, "uid": uid}, workspace_uid=workspace_uid
        )
        connection = (response["workspace"] or {}).get("secretManagerConnection")
        return SecretManagerConnection.parse_obj(connection) if connection is not None else None

    def get_connection_setup(
        self, uid: str, *, workspace_uid: Optional[str] = None
    ) -> Optional[SecretManagerConnectionSetup]:
        """
        Reads what to set up in the cloud account for a connection: the issuer, subject and
        audience of the tokens Paradime signs in with, command line steps, and for AWS the
        role's trust policy and a permissions policy.

        Args:
            uid (str): The connection's uid.
            workspace_uid (str, optional): The workspace to read, for a company API key.

        Returns:
            Optional[SecretManagerConnectionSetup]: The setup, or None when the workspace has
                no connection with this uid.
        """

        connection = self.get_connection(uid, workspace_uid=workspace_uid)
        return connection.setup if connection is not None else None

    def create_connection(
        self, name: str, cloud: SecretManagerCloud, *, workspace_uid: Optional[str] = None
    ) -> SecretManagerConnection:
        """
        Creates a connection with status `PENDING`. Sending the same input again returns the
        same connection.

        Next: set up the trust in the cloud with the connection's `setup`, save the settings
        with `update_connection`, then run `test_connection`.

        Args:
            name (str): The connection's name, unique in the workspace.
            cloud (SecretManagerCloud): The cloud it signs in to.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            SecretManagerConnection: The new connection, or the existing one, with its `setup`.

        Raises:
            AdminConflictException: A connection of this name exists for another cloud.
        """

        query = f"""
            mutation adminCreateSecretManagerConnection(
                $input: CreateSecretManagerConnectionInput!
            ) {{
                createSecretManagerConnection(input: $input) {{
                    connection {{
                        {SECRET_MANAGER_CONNECTION_FIELDS}
                        {SECRET_MANAGER_CONNECTION_SETUP_FIELDS}
                    }}
                }}
            }}
        """

        connection_input = CreateSecretManagerConnectionInput(name=name, cloud=cloud)
        response = self.transport.execute(
            query,
            {"input": serialize_input(connection_input)},
            workspace_uid=workspace_uid,
            linked_fields=SECRET_MANAGER_CONNECTION_LINKS,
        )
        return SecretManagerConnection.parse_obj(
            response["createSecretManagerConnection"]["connection"]
        )

    def update_connection(
        self,
        uid: str,
        *,
        name: Settable[str] = UNSET,
        settings: Optional[ConnectionSettings] = None,
        workspace_uid: Optional[str] = None,
    ) -> SecretManagerConnection:
        """
        Renames a connection, or changes the settings of one that is `PENDING`. A setting left
        out keeps its value; an empty string clears it. Sending the same input again changes
        nothing.

        Args:
            uid (str): The uid of the connection to change.
            name (str, optional): A new name, unique in the workspace.
            settings: Settings to change: an `AwsSecretManagerSettingsInput`, a
                `GcpSecretManagerSettingsInput` or an `AzureSecretManagerSettingsInput`, of
                the connection's cloud.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            SecretManagerConnection: The connection, as changed.

        Raises:
            AdminNotFoundException: The workspace has no connection with this uid.
            AdminConflictException: Another connection has the name, or `settings` were sent
                for a connection that has passed a test.
        """

        query = f"""
            mutation adminUpdateSecretManagerConnection(
                $input: UpdateSecretManagerConnectionInput!
            ) {{
                updateSecretManagerConnection(input: $input) {{
                    connection {{
                        {SECRET_MANAGER_CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        changes: Dict[str, Any] = given(name=name)
        if settings is not None:
            changes["settings"] = _settings_input(settings)
        connection_input = UpdateSecretManagerConnectionInput(uid=uid, **changes)
        response = self.transport.execute(
            query, {"input": serialize_input(connection_input)}, workspace_uid=workspace_uid
        )
        return SecretManagerConnection.parse_obj(
            response["updateSecretManagerConnection"]["connection"]
        )

    def test_connection(
        self,
        uid: str,
        *,
        locator: Optional[str] = None,
        store: Optional[SecretStore] = None,
        workspace_uid: Optional[str] = None,
    ) -> SecretManagerConnection:
        """
        Signs in with a connection and, when there is a test secret, reads it. A pass makes
        the connection `ACTIVE`.

        Args:
            uid (str): The uid of the connection to test.
            locator (str, optional): A secret to read with the connection. Left out, the
                connection's `test_locator` setting is read; without either, the test only
                signs in.
            store (SecretStore, optional): The store `locator` is in. Left out, it is the
                cloud's default: AWS Secrets Manager, Google Cloud Secret Manager or Azure
                Key Vault.
            workspace_uid (str, optional): The workspace to use, for a company API key.

        Returns:
            SecretManagerConnection: The connection, now `ACTIVE`.

        Raises:
            AdminConnectionTestFailedException: The test failed; the message says why, and
                the connection's `last_error` keeps it.
            AdminNotFoundException: The workspace has no connection with this uid.
        """

        query = f"""
            mutation adminTestSecretManagerConnection(
                $input: TestSecretManagerConnectionInput!
            ) {{
                testSecretManagerConnection(input: $input) {{
                    connection {{
                        {SECRET_MANAGER_CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        test_input = CheckSecretManagerConnectionInput(
            uid=uid, **given(locator=locator or UNSET, store=store or UNSET)
        )
        response = self.transport.execute(
            query, {"input": serialize_input(test_input)}, workspace_uid=workspace_uid
        )
        return SecretManagerConnection.parse_obj(
            response["testSecretManagerConnection"]["connection"]
        )

    def delete_connection(self, uid: str, *, workspace_uid: Optional[str] = None) -> str:
        """
        Deletes a connection. Deleting it again is not an error.

        Args:
            uid (str): The uid of the connection to delete.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            str: The uid of the deleted connection.

        Raises:
            AdminConflictException: A secret still uses the connection.
        """

        query = """
            mutation adminDeleteSecretManagerConnection(
                $input: DeleteSecretManagerConnectionInput!
            ) {
                deleteSecretManagerConnection(input: $input) {
                    deletedUid
                }
            }
        """

        response = self.transport.execute(
            query, {"input": {"uid": uid}}, workspace_uid=workspace_uid
        )
        return response["deleteSecretManagerConnection"]["deletedUid"]

    def list(
        self, *, workspace_uid: Optional[str] = None, page_size: int = DEFAULT_PAGE_SIZE
    ) -> Iterator[Secret]:
        """
        Iterates over the workspace's secrets, ordered by name. Values are never returned,
        and `usages` is None: read one secret with `get` for where it is used.

        Args:
            workspace_uid (str, optional): The workspace to read, for a company API key.
            page_size (int): How many secrets to read per request, at most 500.

        Returns:
            Iterator[Secret]: The secrets, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query adminSecrets($workspaceUid: String, $first: Int, $after: String) {{
                workspace(workspaceUid: $workspaceUid) {{
                    secrets(first: $first, after: $after) {{
                        edges {{
                            node {{
                                {SECRET_DETAIL_FIELDS}
                            }}
                        }}
                        {CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[Secret]:
            response = self.transport.execute(
                query,
                {"workspaceUid": workspace_uid, "first": page_size, "after": after},
                workspace_uid=workspace_uid,
            )
            workspace = response["workspace"] or {}
            return parse_page(workspace.get("secrets"), Secret.parse_obj)

        return iterate_pages(fetch_page)

    def get(self, name: str, *, workspace_uid: Optional[str] = None) -> Optional[Secret]:
        """
        Reads one secret, with every place that references it in `usages`.

        Args:
            name (str): The secret's name.
            workspace_uid (str, optional): The workspace to read, for a company API key.

        Returns:
            Optional[Secret]: The secret, or None when the workspace has none of this name.
        """

        query = f"""
            query adminSecret(
                $workspaceUid: String
                $name: String!
                $first: Int
                $after: String
            ) {{
                workspace(workspaceUid: $workspaceUid) {{
                    secret(name: $name) {{
                        {SECRET_DETAIL_FIELDS}
                        usages(first: $first, after: $after) {{
                            edges {{
                                node {{
                                    {SECRET_USAGE_FIELDS}
                                }}
                            }}
                            {CONNECTION_FIELDS}
                        }}
                    }}
                }}
            }}
        """
        found: List[Dict[str, Any]] = []

        def fetch_page(after: Optional[str]) -> Page[SecretUsage]:
            response = self.transport.execute(
                query,
                {
                    "workspaceUid": workspace_uid,
                    "name": name,
                    "first": MAX_PAGE_SIZE,
                    "after": after,
                },
                workspace_uid=workspace_uid,
            )
            secret = (response["workspace"] or {}).get("secret")
            if secret is None:
                return parse_page(None, SecretUsage.parse_obj)
            found.append(secret)
            return parse_page(secret.get("usages"), SecretUsage.parse_obj)

        usages = [usage for usage in iterate_pages(fetch_page)]
        if not found:
            return None
        return Secret.parse_obj({**found[0], "usages": usages})

    def create(
        self,
        name: str,
        store: SecretStore,
        connection_uid: str,
        locator: str,
        *,
        json_key: Optional[str] = None,
        description: Optional[str] = None,
        environments: Optional[Sequence[SecretEnvironment]] = None,
        workspace_uid: Optional[str] = None,
    ) -> Secret:
        """
        Creates a secret that a secret manager connection reads. The value stays in the
        secret manager. Sending the same input again returns the same secret.

        Args:
            name (str): The secret's name: a lowercase letter, then lowercase letters, digits
                and `_`. It can't change later.
            store (SecretStore): Where the value lives. `PARADIME` is not accepted.
            connection_uid (str): The uid of the connection that reads the value.
            locator (str): Where the value is in the store: a secret name or ARN in AWS
                Secrets Manager, a parameter name or ARN in AWS SSM Parameter Store,
                `projects/<project>/secrets/<name>` in Google Cloud, or the secret's URL in
                Azure Key Vault.
            json_key (str, optional): The key to take when the stored value is a JSON object.
            description (str, optional): What the secret is for.
            environments (Sequence[SecretEnvironment], optional): Where the secret may be
                used. Left out, it is usable nowhere until `update` allows it somewhere.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            Secret: The new secret, or the existing one.

        Raises:
            AdminConflictException: A secret of this name exists with other settings.
            AdminNotFoundException: The workspace has no connection with `connection_uid`.
        """

        secret_input = CreateSecretInput(
            name=name,
            store=store,
            connection_uid=connection_uid,
            locator=locator,
            **given(
                json_key=json_key or UNSET,
                description=description or UNSET,
                environments=_environment_inputs(UNSET if environments is None else environments),
            ),
        )
        return self._mutate_secret("createSecret", "CreateSecretInput", secret_input, workspace_uid)

    def update(
        self,
        name: str,
        *,
        store: Settable[SecretStore] = UNSET,
        connection_uid: Settable[str] = UNSET,
        locator: Settable[str] = UNSET,
        json_key: Settable[str] = UNSET,
        description: Settable[str] = UNSET,
        environments: Settable[Sequence[SecretEnvironment]] = UNSET,
        workspace_uid: Optional[str] = None,
    ) -> Secret:
        """
        Changes a secret. A setting left out, or None, keeps its value; an empty string clears
        `json_key` and `description`. Sending the same input again changes nothing.

        Args:
            name (str): The name of the secret to change.
            store (SecretStore, optional): Where the value lives. A secret can't be moved to
                `PARADIME`.
            connection_uid (str, optional): The uid of the connection that reads the value.
            locator (str, optional): Where the value is in the store.
            json_key (str, optional): The key to take when the stored value is a JSON object.
            description (str, optional): What the secret is for.
            environments (Sequence[SecretEnvironment], optional): Where the secret may be
                used: the whole list, replacing the stored one. An empty list makes it usable
                nowhere.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            Secret: The secret, as changed.

        Raises:
            AdminNotFoundException: The workspace has no secret of this name, or no
                connection with `connection_uid`.
        """

        secret_input = UpdateSecretInput(
            name=name,
            **given(
                store=store,
                connection_uid=connection_uid,
                locator=locator,
                json_key=json_key,
                description=description,
                environments=_environment_inputs(UNSET if environments is None else environments),
            ),
        )
        return self._mutate_secret("updateSecret", "UpdateSecretInput", secret_input, workspace_uid)

    def test(self, name: str, *, workspace_uid: Optional[str] = None) -> Secret:
        """
        Reads a secret's value once, to prove Paradime can. The value is not returned.

        Args:
            name (str): The name of the secret to test.
            workspace_uid (str, optional): The workspace to use, for a company API key.

        Returns:
            Secret: The secret, with the time of the test in `last_tested_at`.

        Raises:
            AdminConnectionTestFailedException: The value could not be read; the message says
                why, and the secret's `last_test_error` keeps it.
            AdminNotFoundException: The workspace has no secret of this name.
        """

        query = f"""
            mutation adminTestSecret($input: TestSecretInput!) {{
                testSecret(input: $input) {{
                    secret {{
                        {SECRET_DETAIL_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"input": {"name": name}}, workspace_uid=workspace_uid
        )
        return Secret.parse_obj(response["testSecret"]["secret"])

    def delete(self, name: str, *, workspace_uid: Optional[str] = None) -> str:
        """
        Deletes a secret. Deleting it again is not an error.

        Args:
            name (str): The name of the secret to delete.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            str: The name of the deleted secret.

        Raises:
            AdminConflictException: Something still references the secret; `get` lists where.
        """

        query = """
            mutation adminDeleteSecret($input: DeleteSecretInput!) {
                deleteSecret(input: $input) {
                    deletedName
                }
            }
        """

        response = self.transport.execute(
            query, {"input": {"name": name}}, workspace_uid=workspace_uid
        )
        return response["deleteSecret"]["deletedName"]

    def _mutate_secret(
        self,
        mutation: str,
        input_type: str,
        secret_input: AdminInputModel,
        workspace_uid: Optional[str],
    ) -> Secret:
        operation = f"admin{mutation[0].upper()}{mutation[1:]}"
        query = f"""
            mutation {operation}($input: {input_type}!) {{
                {mutation}(input: $input) {{
                    secret {{
                        {SECRET_DETAIL_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"input": serialize_input(secret_input)}, workspace_uid=workspace_uid
        )
        return Secret.parse_obj(response[mutation]["secret"])


def _environment_inputs(environments: Any) -> Any:
    if environments is UNSET:
        return UNSET
    return [
        SecretEnvironmentInput(kind=environment.kind, **given(slug=environment.slug or UNSET))
        for environment in environments
    ]
