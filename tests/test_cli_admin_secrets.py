import json
from typing import Any, Dict, List, Optional

import pytest
from click.testing import CliRunner

from paradime.apis.admin.exception import AdminConnectionTestFailedException
from paradime.apis.admin.secrets.types import (
    AwsSecretManagerSettingsInput,
    Secret,
    SecretEnvironment,
    SecretEnvironmentKind,
    SecretManagerCloud,
    SecretManagerConnection,
    SecretStore,
)
from paradime.apis.admin.types import UNSET
from paradime.cli.admin import admin, common

CONNECTION = {
    "uid": "smc_1",
    "name": "AWS prod",
    "cloud": "AWS",
    "status": "PENDING",
    "secretCount": 1,
    "settings": {"__typename": "AwsSecretManagerSettings", "region": "eu-west-2"},
    "setup": {"audience": "https://paradime.io/secret-managers/smc_1"},
}
SECRET = {
    "name": "db_password",
    "reference": "paradime://secrets/db_password",
    "store": "AWS_SECRETS_MANAGER",
    "connectionUid": "smc_1",
    "connectionName": "AWS prod",
    "locator": "prod/db",
    "environments": [{"kind": "BOLT", "slug": "production"}, {"kind": "TURBO_CI"}],
    "usageCount": 1,
    "usages": [{"kind": "CONNECTION", "key": "nightly", "detail": "Warehouse"}],
}


class FakeSecrets:
    def __init__(self) -> None:
        self.calls: List[Dict[str, Any]] = []
        self.error: Optional[Exception] = None
        self.connection: Optional[Dict[str, Any]] = CONNECTION
        self.secret: Optional[Dict[str, Any]] = SECRET

    def _record(self, method: str, **kwargs: Any) -> None:
        self.calls.append({"method": method, **kwargs})
        if self.error:
            raise self.error

    def _connection(self) -> SecretManagerConnection:
        return SecretManagerConnection.parse_obj(self.connection)

    def list_connections(self, **kwargs: Any) -> List[SecretManagerConnection]:
        self._record("list_connections", **kwargs)
        return [self._connection()]

    def get_connection(self, uid: str, **kwargs: Any) -> Optional[SecretManagerConnection]:
        self._record("get_connection", uid=uid, **kwargs)
        return self._connection() if self.connection else None

    def create_connection(self, name: str, cloud: Any, **kwargs: Any) -> SecretManagerConnection:
        self._record("create_connection", name=name, cloud=cloud, **kwargs)
        return self._connection()

    def update_connection(self, uid: str, **kwargs: Any) -> SecretManagerConnection:
        self._record("update_connection", uid=uid, **kwargs)
        return self._connection()

    def test_connection(self, uid: str, **kwargs: Any) -> SecretManagerConnection:
        self._record("test_connection", uid=uid, **kwargs)
        return SecretManagerConnection.parse_obj({**CONNECTION, "status": "ACTIVE"})

    def delete_connection(self, uid: str, **kwargs: Any) -> str:
        self._record("delete_connection", uid=uid, **kwargs)
        return uid

    def list(self, **kwargs: Any) -> List[Secret]:
        self._record("list", **kwargs)
        return [Secret.parse_obj(SECRET)]

    def get(self, name: str, **kwargs: Any) -> Optional[Secret]:
        self._record("get", name=name, **kwargs)
        return Secret.parse_obj(self.secret) if self.secret else None

    def create(
        self, name: str, store: Any, connection_uid: str, locator: str, **kwargs: Any
    ) -> Secret:
        self._record(
            "create",
            name=name,
            store=store,
            connection_uid=connection_uid,
            locator=locator,
            **kwargs,
        )
        return Secret.parse_obj(SECRET)

    def update(self, name: str, **kwargs: Any) -> Secret:
        self._record("update", name=name, **kwargs)
        return Secret.parse_obj(SECRET)

    def test(self, name: str, **kwargs: Any) -> Secret:
        self._record("test", name=name, **kwargs)
        return Secret.parse_obj(SECRET)

    def delete(self, name: str, **kwargs: Any) -> str:
        self._record("delete", name=name, **kwargs)
        return name


class FakeAdmin:
    def __init__(self) -> None:
        self.secrets = FakeSecrets()


@pytest.fixture
def fake_secrets(monkeypatch: pytest.MonkeyPatch) -> FakeSecrets:
    fake = FakeAdmin()
    monkeypatch.setattr(common, "get_admin", lambda: fake)
    return fake.secrets


def _run(*args: str, input: Optional[str] = None) -> Any:
    return CliRunner().invoke(admin, ["secrets", *args], input=input)


def test_list_prints_the_secrets_as_json(fake_secrets: FakeSecrets) -> None:
    result = _run("list", "--workspace", "w2", "--json")

    assert result.exit_code == 0, result.output
    assert json.loads(result.output)[0]["name"] == "db_password"
    assert fake_secrets.calls == [{"method": "list", "workspace_uid": "w2"}]


def test_get_shows_where_a_secret_is_used(fake_secrets: FakeSecrets) -> None:
    result = _run("get", "db_password")

    assert result.exit_code == 0, result.output
    assert "paradime://secrets/db_password" in result.output
    assert "nightly" in result.output


def test_get_of_an_unknown_secret_fails(fake_secrets: FakeSecrets) -> None:
    fake_secrets.secret = None

    result = _run("get", "missing")

    assert result.exit_code == 1
    assert "no secret named missing" in result.output


def test_create_sends_the_store_connection_and_locator(fake_secrets: FakeSecrets) -> None:
    result = _run(
        "create",
        "db_password",
        "--store",
        "aws_secrets_manager",
        "--connection",
        "smc_1",
        "--locator",
        "prod/db",
        "--json-key",
        "password",
        "--environment",
        "bolt:production",
        "--environment",
        "Turbo-CI",
    )

    assert result.exit_code == 0, result.output
    assert fake_secrets.calls == [
        {
            "method": "create",
            "name": "db_password",
            "store": SecretStore.AWS_SECRETS_MANAGER,
            "connection_uid": "smc_1",
            "locator": "prod/db",
            "json_key": "password",
            "description": None,
            "environments": [
                SecretEnvironment(kind=SecretEnvironmentKind.BOLT, slug="production"),
                SecretEnvironment(kind=SecretEnvironmentKind.TURBO_CI),
            ],
            "workspace_uid": None,
        }
    ]


def test_create_without_an_environment_leaves_them_out(fake_secrets: FakeSecrets) -> None:
    result = _run(
        "create",
        "db_password",
        "--store",
        "aws_secrets_manager",
        "--connection",
        "smc_1",
        "--locator",
        "prod/db",
    )

    assert result.exit_code == 0, result.output
    assert fake_secrets.calls[0]["environments"] is None


@pytest.mark.parametrize("value", ["bolt", "agent:", "turbo-ci:x", "development:dev", "nowhere"])
def test_a_malformed_environment_is_refused(fake_secrets: FakeSecrets, value: str) -> None:
    result = _run("update", "db_password", "--environment", value)

    assert result.exit_code == 2
    assert "--environment" in result.output
    assert fake_secrets.calls == []


def test_create_does_not_offer_the_paradime_store(fake_secrets: FakeSecrets) -> None:
    result = _run(
        "create", "x", "--store", "PARADIME", "--connection", "smc_1", "--locator", "prod/db"
    )

    assert result.exit_code == 2
    assert fake_secrets.calls == []


def test_update_sends_only_the_options_given(fake_secrets: FakeSecrets) -> None:
    result = _run("update", "db_password", "--description", "")

    assert result.exit_code == 0, result.output
    assert fake_secrets.calls == [
        {
            "method": "update",
            "name": "db_password",
            "store": UNSET,
            "connection_uid": UNSET,
            "locator": UNSET,
            "json_key": UNSET,
            "description": "",
            "environments": UNSET,
            "workspace_uid": None,
        }
    ]


def test_update_replaces_or_clears_the_environments(fake_secrets: FakeSecrets) -> None:
    replaced = _run(
        "update", "db_password", "--environment", "agent:default", "--environment", "radar"
    )
    cleared = _run("update", "db_password", "--no-environments")
    both = _run("update", "db_password", "--environment", "radar", "--no-environments")

    assert (replaced.exit_code, cleared.exit_code, both.exit_code) == (0, 0, 2)
    assert [call["environments"] for call in fake_secrets.calls] == [
        [
            SecretEnvironment(kind=SecretEnvironmentKind.AGENT, slug="default"),
            SecretEnvironment(kind=SecretEnvironmentKind.RADAR),
        ],
        [],
    ]


def test_get_shows_where_the_secret_may_be_used(fake_secrets: FakeSecrets) -> None:
    result = _run("get", "db_password")

    assert result.exit_code == 0, result.output
    assert "bolt:production, turbo-ci" in result.output


def test_test_reports_a_failed_read(fake_secrets: FakeSecrets) -> None:
    fake_secrets.error = AdminConnectionTestFailedException("The secret could not be read: gone")

    result = _run("test", "db_password")

    assert result.exit_code == 1
    assert "The secret could not be read: gone" in result.output


def test_delete_asks_before_deleting(fake_secrets: FakeSecrets) -> None:
    declined = _run("delete", "db_password", input="n\n")
    confirmed = _run("delete", "db_password", "--yes", "--json")

    assert declined.exit_code == 1
    assert json.loads(confirmed.output) == {"deletedName": "db_password"}
    assert [call["method"] for call in fake_secrets.calls] == ["delete"]


def test_connections_create_and_get_show_the_setup(fake_secrets: FakeSecrets) -> None:
    created = _run("connections", "create", "--name", "AWS prod", "--cloud", "aws")
    shown = _run("connections", "get", "smc_1", "--json")

    assert created.exit_code == 0, created.output
    assert "https://paradime.io/secret-managers/smc_1" in created.output
    assert json.loads(shown.output)["setup"]["audience"].endswith("smc_1")
    assert fake_secrets.calls[0] == {
        "method": "create_connection",
        "name": "AWS prod",
        "cloud": SecretManagerCloud.AWS,
        "workspace_uid": None,
    }


def test_connections_update_builds_the_settings_of_the_connections_cloud(
    fake_secrets: FakeSecrets,
) -> None:
    result = _run(
        "connections",
        "update",
        "smc_1",
        "--set",
        "role_arn=arn:aws:iam::123456789012:role/paradime",
        "--set",
        "region=",
    )

    assert result.exit_code == 0, result.output
    update = fake_secrets.calls[1]
    assert update["method"] == "update_connection" and update["name"] is UNSET
    assert update["settings"] == AwsSecretManagerSettingsInput(
        role_arn="arn:aws:iam::123456789012:role/paradime", region=""
    )


def test_connections_update_names_the_settings_a_cloud_takes(fake_secrets: FakeSecrets) -> None:
    unknown = _run("connections", "update", "smc_1", "--set", "tenant_id=t")
    malformed = _run("connections", "update", "smc_1", "--set", "role_arn")

    assert unknown.exit_code == 2 and "role_arn, region" in unknown.output
    assert malformed.exit_code == 2 and "KEY=VALUE" in malformed.output
    assert [call["method"] for call in fake_secrets.calls] == ["get_connection"] * 2


def test_connections_rename_reads_nothing_first(fake_secrets: FakeSecrets) -> None:
    result = _run("connections", "update", "smc_1", "--name", "AWS production")

    assert result.exit_code == 0, result.output
    assert fake_secrets.calls == [
        {
            "method": "update_connection",
            "uid": "smc_1",
            "name": "AWS production",
            "settings": None,
            "workspace_uid": None,
        }
    ]


def test_connections_test_and_delete(fake_secrets: FakeSecrets) -> None:
    tested = _run("connections", "test", "smc_1", "--store", "aws_ssm_parameter", "--locator", "/p")
    deleted = _run("connections", "delete", "smc_1", "--yes")

    assert tested.exit_code == 0 and "ACTIVE" in tested.output
    assert deleted.exit_code == 0 and "smc_1" in deleted.output
    assert fake_secrets.calls[0] == {
        "method": "test_connection",
        "uid": "smc_1",
        "locator": "/p",
        "store": SecretStore.AWS_SSM_PARAMETER,
        "workspace_uid": None,
    }
