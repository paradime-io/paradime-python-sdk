from typing import Any, Dict

import pytest
from test_admin_clients import _admin, _connection

from paradime.apis.admin.secrets.types import (
    SECRET_DETAIL_FIELDS,
    SECRET_MANAGER_CONNECTION_FIELDS,
    SECRET_MANAGER_CONNECTION_SETUP_FIELDS,
    AwsSecretManagerSettings,
    AwsSecretManagerSettingsInput,
    AzureSecretManagerSettings,
    AzureSecretManagerSettingsInput,
    GcpSecretManagerSettings,
    GcpSecretManagerSettingsInput,
    Secret,
    SecretEnvironment,
    SecretEnvironmentKind,
    SecretManagerCloud,
    SecretManagerConnection,
    SecretManagerConnectionSettingsInput,
    SecretManagerConnectionStatus,
    SecretStore,
    SecretUsageKind,
)
from paradime.tools.pydantic import ValidationError

CONNECTION: Dict[str, Any] = {
    "uid": "smc_1",
    "name": "AWS prod",
    "cloud": "AWS",
    "status": "PENDING",
    "lastValidatedAt": None,
    "lastError": None,
    "secretCount": 0,
    "settings": {
        "__typename": "AwsSecretManagerSettings",
        "roleArn": "arn:aws:iam::123456789012:role/paradime",
        "region": "eu-west-2",
    },
}
SETUP = {
    "issuer": "https://oidc.example.com/id/1",
    "subject": "system:serviceaccount:c-company:paradime-backend",
    "audience": "https://paradime.io/secret-managers/smc_1",
    "commands": "aws iam create-open-id-connect-provider ...",
    "trustPolicy": "{}",
    "permissionsPolicy": "{}",
    "unavailableReason": None,
}
SECRET: Dict[str, Any] = {
    "name": "db_password",
    "reference": "paradime://secrets/db_password",
    "description": "The warehouse password",
    "store": "AWS_SECRETS_MANAGER",
    "connectionUid": "smc_1",
    "connectionName": "AWS prod",
    "locator": "prod/db",
    "jsonKey": "password",
    "environments": {
        "edges": [
            {"node": {"kind": "BOLT", "slug": "production"}},
            {"node": {"kind": "TURBO_CI", "slug": None}},
        ]
    },
    "usageCount": 2,
    "lastTestedAt": "2026-12-20T10:00:00+00:00",
    "lastTestError": None,
    "lastResolvedAt": "2026-12-21T08:00:00+00:00",
    "lastResolveFailedAt": "2026-12-20T07:00:00+00:00",
    "lastResolveError": "Secret 'db_password' is not allowed in this environment (Turbo CI).",
    "updatedAt": "2026-12-19T09:00:00+00:00",
}
USAGE = {"kind": "CONNECTION", "key": "nightly", "detail": "Warehouse"}


def _flat(query: str) -> str:
    return " ".join(query.split())


class TestConnections:
    def test_list_pages_with_first_and_after(self) -> None:
        admin, transport = _admin(
            {"workspace": {"secretManagerConnections": _connection([CONNECTION], "c1", True)}},
            {
                "workspace": {
                    "secretManagerConnections": _connection(
                        [{**CONNECTION, "uid": "smc_2", "name": "AWS data"}], None, False
                    )
                }
            },
        )

        connections = list(admin.secrets.list_connections(workspace_uid="w2", page_size=1))

        assert [connection.uid for connection in connections] == ["smc_1", "smc_2"]
        assert isinstance(connections[0].settings, AwsSecretManagerSettings)
        assert connections[0].settings.region == "eu-west-2"
        assert connections[0].status == SecretManagerConnectionStatus.PENDING
        assert connections[0].setup is None
        assert transport.calls[0].variables == {"workspaceUid": "w2", "first": 1, "after": None}
        assert transport.calls[1].variables["after"] == "c1"
        assert transport.calls[0].workspace_uid == "w2"
        assert "secretManagerConnections(first: $first, after: $after)" in transport.calls[0].query
        assert "setup" not in transport.calls[0].query

    def test_list_refuses_a_page_size_over_the_limit(self) -> None:
        admin, _ = _admin()

        with pytest.raises(ValueError):
            admin.secrets.list_connections(page_size=501)

    def test_get_connection_reads_one_with_its_setup(self) -> None:
        admin, transport = _admin(
            {"workspace": {"secretManagerConnection": {**CONNECTION, "setup": SETUP}}},
            {"workspace": {"secretManagerConnection": None}},
        )

        connection = admin.secrets.get_connection("smc_1")
        missing = admin.secrets.get_connection("smc_unknown")

        assert connection is not None and connection.setup is not None
        assert connection.setup.audience == "https://paradime.io/secret-managers/smc_1"
        assert connection.setup.trust_policy == "{}"
        assert missing is None
        assert _flat(transport.calls[0].query) == _flat(
            f"""
            query adminSecretManagerConnection($workspaceUid: String, $uid: String!) {{
                workspace(workspaceUid: $workspaceUid) {{
                    secretManagerConnection(uid: $uid) {{
                        {SECRET_MANAGER_CONNECTION_FIELDS}
                        {SECRET_MANAGER_CONNECTION_SETUP_FIELDS}
                    }}
                }}
            }}
            """
        )
        assert transport.calls[0].variables == {"workspaceUid": None, "uid": "smc_1"}

    def test_get_connection_setup_returns_the_setup_or_none(self) -> None:
        admin, _ = _admin(
            {"workspace": {"secretManagerConnection": {**CONNECTION, "setup": SETUP}}},
            {"workspace": {"secretManagerConnection": None}},
        )

        setup = admin.secrets.get_connection_setup("smc_1")

        assert setup is not None and setup.issuer == "https://oidc.example.com/id/1"
        assert admin.secrets.get_connection_setup("smc_unknown") is None

    @pytest.mark.parametrize(
        "typename, settings_class",
        [
            ("GcpSecretManagerSettings", GcpSecretManagerSettings),
            ("AzureSecretManagerSettings", AzureSecretManagerSettings),
        ],
    )
    def test_settings_parse_by_their_typename(self, typename: str, settings_class: Any) -> None:
        admin, _ = _admin(
            {
                "workspace": {
                    "secretManagerConnection": {
                        **CONNECTION,
                        "cloud": "GCP",
                        "settings": {"__typename": typename, "testLocator": "x"},
                    }
                }
            }
        )

        connection = admin.secrets.get_connection("smc_1")

        assert connection is not None
        assert isinstance(connection.settings, settings_class)
        assert connection.settings.test_locator == "x"

    def test_create_connection_sends_the_name_and_cloud(self) -> None:
        admin, transport = _admin(
            {"createSecretManagerConnection": {"connection": {**CONNECTION, "setup": SETUP}}}
        )

        connection = admin.secrets.create_connection(
            "AWS prod", SecretManagerCloud.AWS, workspace_uid="w2"
        )

        assert connection.cloud == SecretManagerCloud.AWS
        assert connection.setup is not None and connection.setup.subject
        assert transport.calls[0].variables == {"input": {"name": "AWS prod", "cloud": "AWS"}}
        assert transport.calls[0].workspace_uid == "w2"
        assert transport.calls[0].linked_fields == frozenset({"setup"})
        assert "mutation adminCreateSecretManagerConnection(" in transport.calls[0].query
        assert "$input: CreateSecretManagerConnectionInput!" in transport.calls[0].query

    def test_update_connection_wraps_one_clouds_settings(self) -> None:
        admin, transport = _admin(
            {"updateSecretManagerConnection": {"connection": CONNECTION}},
            {"updateSecretManagerConnection": {"connection": CONNECTION}},
            {"updateSecretManagerConnection": {"connection": CONNECTION}},
        )

        admin.secrets.update_connection(
            "smc_1",
            settings=AwsSecretManagerSettingsInput(
                role_arn="arn:aws:iam::123456789012:role/paradime", region=""
            ),
        )
        admin.secrets.update_connection("smc_1", name="AWS production")
        admin.secrets.update_connection(
            "smc_1",
            settings=SecretManagerConnectionSettingsInput(
                gcp=GcpSecretManagerSettingsInput(pool_id="paradime-pool")
            ),
        )

        assert transport.calls[0].variables == {
            "input": {
                "uid": "smc_1",
                "settings": {
                    "aws": {"roleArn": "arn:aws:iam::123456789012:role/paradime", "region": ""}
                },
            }
        }
        assert transport.calls[1].variables == {"input": {"uid": "smc_1", "name": "AWS production"}}
        assert transport.calls[2].variables == {
            "input": {"uid": "smc_1", "settings": {"gcp": {"poolId": "paradime-pool"}}}
        }

    def test_update_connection_refuses_other_settings(self) -> None:
        admin, _ = _admin()

        with pytest.raises(TypeError):
            admin.secrets.update_connection("smc_1", settings={"aws": {}})  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            AzureSecretManagerSettingsInput(role_arn="x")  # type: ignore[call-arg]

    def test_test_connection_sends_the_locator_and_store_when_given(self) -> None:
        active = {**CONNECTION, "status": "ACTIVE", "lastValidatedAt": "2026-12-20T10:00:00Z"}
        admin, transport = _admin(
            {"testSecretManagerConnection": {"connection": active}},
            {"testSecretManagerConnection": {"connection": active}},
        )

        tested = admin.secrets.test_connection("smc_1")
        admin.secrets.test_connection(
            "smc_1", locator="/prod/db", store=SecretStore.AWS_SSM_PARAMETER
        )

        assert tested.status == SecretManagerConnectionStatus.ACTIVE
        assert tested.last_validated_at is not None
        assert transport.calls[0].variables == {"input": {"uid": "smc_1"}}
        assert transport.calls[1].variables == {
            "input": {"uid": "smc_1", "locator": "/prod/db", "store": "AWS_SSM_PARAMETER"}
        }
        assert "$input: TestSecretManagerConnectionInput!" in transport.calls[0].query

    def test_delete_connection_returns_the_deleted_uid(self) -> None:
        admin, transport = _admin({"deleteSecretManagerConnection": {"deletedUid": "smc_1"}})

        assert admin.secrets.delete_connection("smc_1", workspace_uid="w2") == "smc_1"
        assert transport.calls[0].variables == {"input": {"uid": "smc_1"}}
        assert transport.calls[0].workspace_uid == "w2"


class TestSecrets:
    def test_list_pages_and_reads_no_usages(self) -> None:
        admin, transport = _admin(
            {"workspace": {"secrets": _connection([SECRET], "c1", True)}},
            {"workspace": {"secrets": _connection([{**SECRET, "name": "other"}], None, False)}},
        )

        secrets = list(admin.secrets.list(page_size=1))

        assert [secret.name for secret in secrets] == ["db_password", "other"]
        assert secrets[0].store == SecretStore.AWS_SECRETS_MANAGER
        assert secrets[0].usages is None
        assert transport.calls[1].variables == {"workspaceUid": None, "first": 1, "after": "c1"}
        assert "usages" not in transport.calls[0].query

    def test_list_of_a_workspace_without_the_field_is_empty(self) -> None:
        admin, _ = _admin({"workspace": {"secrets": None}})

        assert list(admin.secrets.list()) == []

    def test_get_reads_every_page_of_usages(self) -> None:
        other = {"kind": "WORKSPACE_ENV_VAR", "key": "workspace_env_var/TOKEN", "detail": "TOKEN"}
        admin, transport = _admin(
            {"workspace": {"secret": {**SECRET, "usages": _connection([USAGE], "u1", True)}}},
            {"workspace": {"secret": {**SECRET, "usages": _connection([other], None, False)}}},
        )

        secret = admin.secrets.get("db_password", workspace_uid="w2")

        assert secret is not None and secret.usages is not None
        assert [usage.key for usage in secret.usages] == ["nightly", "workspace_env_var/TOKEN"]
        assert secret.usages[0].kind == SecretUsageKind.CONNECTION
        assert secret.reference == "paradime://secrets/db_password"
        assert transport.calls[0].variables == {
            "workspaceUid": "w2",
            "name": "db_password",
            "first": 500,
            "after": None,
        }
        assert transport.calls[1].variables["after"] == "u1"

    def test_get_of_an_unknown_name_is_none(self) -> None:
        admin, _ = _admin({"workspace": {"secret": None}})

        assert admin.secrets.get("missing") is None

    def test_create_sends_the_location_and_never_a_value(self) -> None:
        admin, transport = _admin({"createSecret": {"secret": SECRET}})

        secret = admin.secrets.create(
            "db_password",
            SecretStore.AWS_SECRETS_MANAGER,
            "smc_1",
            "prod/db",
            json_key="password",
            description="The warehouse password",
            environments=[
                SecretEnvironment(kind=SecretEnvironmentKind.BOLT, slug="production"),
                SecretEnvironment(kind=SecretEnvironmentKind.TURBO_CI),
            ],
        )

        assert secret.connection_name == "AWS prod"
        assert secret.environments == [
            SecretEnvironment(kind=SecretEnvironmentKind.BOLT, slug="production"),
            SecretEnvironment(kind=SecretEnvironmentKind.TURBO_CI),
        ]
        assert transport.calls[0].variables == {
            "input": {
                "name": "db_password",
                "store": "AWS_SECRETS_MANAGER",
                "connectionUid": "smc_1",
                "locator": "prod/db",
                "jsonKey": "password",
                "description": "The warehouse password",
                "environments": [{"kind": "BOLT", "slug": "production"}, {"kind": "TURBO_CI"}],
            }
        }
        assert _flat(transport.calls[0].query) == _flat(
            f"""
            mutation adminCreateSecret($input: CreateSecretInput!) {{
                createSecret(input: $input) {{
                    secret {{
                        {SECRET_DETAIL_FIELDS}
                    }}
                }}
            }}
            """
        )

    def test_update_sends_only_what_was_given(self) -> None:
        admin, transport = _admin(*[{"updateSecret": {"secret": SECRET}}] * 4)
        development = SecretEnvironment(kind=SecretEnvironmentKind.DEVELOPMENT)

        admin.secrets.update("db_password", description="", environments=[development])
        admin.secrets.update("db_password", store=SecretStore.AWS_SSM_PARAMETER, locator="/prod/db")
        admin.secrets.update("db_password", environments=[])
        admin.secrets.update("db_password", environments=None)

        assert transport.calls[0].variables == {
            "input": {
                "name": "db_password",
                "description": "",
                "environments": [{"kind": "DEVELOPMENT"}],
            }
        }
        assert transport.calls[1].variables == {
            "input": {"name": "db_password", "store": "AWS_SSM_PARAMETER", "locator": "/prod/db"}
        }
        assert transport.calls[2].variables == {
            "input": {"name": "db_password", "environments": []}
        }
        assert transport.calls[3].variables == {"input": {"name": "db_password"}}
        assert "mutation adminUpdateSecret($input: UpdateSecretInput!)" in transport.calls[0].query

    def test_test_returns_the_secret_with_the_time_of_the_test(self) -> None:
        admin, transport = _admin({"testSecret": {"secret": SECRET}})

        secret = admin.secrets.test("db_password")

        assert secret.last_tested_at is not None and secret.last_test_error is None
        assert transport.calls[0].variables == {"input": {"name": "db_password"}}
        assert "value" not in transport.calls[0].query

    def test_delete_returns_the_deleted_name(self) -> None:
        admin, transport = _admin({"deleteSecret": {"deletedName": "db_password"}})

        assert admin.secrets.delete("db_password") == "db_password"
        assert transport.calls[0].variables == {"input": {"name": "db_password"}}

    def test_an_unknown_store_reads_as_unknown(self) -> None:
        admin, _ = _admin(
            {"workspace": {"secrets": _connection([{**SECRET, "store": "NEW"}], None, False)}}
        )

        [secret] = list(admin.secrets.list())

        assert secret.store == SecretStore.UNKNOWN


def test_a_secret_and_a_connection_say_when_they_were_last_used() -> None:
    secret = Secret.parse_obj(SECRET)
    connection = SecretManagerConnection.parse_obj(
        {
            "uid": "smc_1",
            "name": "AWS prod",
            "cloud": "AWS",
            "lastResolvedAt": "2026-12-21T08:00:00+00:00",
            "lastResolveFailedAt": None,
            "lastResolveError": None,
        }
    )

    assert secret.last_resolved_at is not None and secret.last_resolve_failed_at is not None
    assert "not allowed" in (secret.last_resolve_error or "")
    assert secret.last_resolved_at > secret.last_resolve_failed_at
    assert connection.last_resolved_at == secret.last_resolved_at
    assert connection.last_resolve_error is None
