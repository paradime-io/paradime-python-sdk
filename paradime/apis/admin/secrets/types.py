from datetime import datetime
from typing import Any, Dict, List, Optional, Type

from paradime.apis.admin.types import AdminInputModel, AdminModel, OpenEnum
from paradime.tools.pydantic import validator

SECRET_MANAGER_CONNECTION_FIELDS = """
    uid
    name
    cloud
    status
    lastValidatedAt
    lastError
    lastResolvedAt
    lastResolveFailedAt
    lastResolveError
    secretCount
    settings {
        __typename
        ... on AwsSecretManagerSettings {
            roleArn
            region
            accountId
            kmsKeyId
            testLocator
            issuer
        }
        ... on GcpSecretManagerSettings {
            projectNumber
            poolId
            providerId
            serviceAccountEmail
            testLocator
            issuer
        }
        ... on AzureSecretManagerSettings {
            tenantId
            clientId
            testLocator
            issuer
        }
    }
"""

SECRET_MANAGER_CONNECTION_SETUP_FIELDS = """
    setup {
        issuer
        subject
        audience
        commands
        trustPolicy
        permissionsPolicy
        unavailableReason
    }
"""

SECRET_MANAGER_CONNECTION_LINKS = ("setup",)

SECRET_DETAIL_FIELDS = """
    name
    reference
    description
    store
    connectionUid
    connectionName
    locator
    jsonKey
    environments(first: 500) {
        edges {
            node {
                kind
                slug
            }
        }
    }
    usageCount
    lastTestedAt
    lastTestError
    lastResolvedAt
    lastResolveFailedAt
    lastResolveError
    updatedAt
"""

SECRET_USAGE_FIELDS = """
    kind
    key
    detail
"""


class SecretManagerCloud(OpenEnum):
    AWS = "AWS"
    GCP = "GCP"
    AZURE = "AZURE"
    UNKNOWN = "UNKNOWN"


class SecretStore(OpenEnum):
    """
    Where a secret's value lives. `PARADIME` is read on a secret whose value is stored in
    Paradime: `create` does not accept it, and `update` does not move a secret to it.
    """

    PARADIME = "PARADIME"
    AWS_SECRETS_MANAGER = "AWS_SECRETS_MANAGER"
    AWS_SSM_PARAMETER = "AWS_SSM_PARAMETER"
    GCP_SECRET_MANAGER = "GCP_SECRET_MANAGER"
    AZURE_KEY_VAULT = "AZURE_KEY_VAULT"
    UNKNOWN = "UNKNOWN"


class SecretManagerConnectionStatus(OpenEnum):
    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    FAILING = "FAILING"
    UNKNOWN = "UNKNOWN"


class SecretUsageKind(OpenEnum):
    WORKSPACE_ENV_VAR = "WORKSPACE_ENV_VAR"
    ENVIRONMENT_ENV_VAR = "ENVIRONMENT_ENV_VAR"
    SCHEDULE_ENV_VAR = "SCHEDULE_ENV_VAR"
    USER_ENV_VAR = "USER_ENV_VAR"
    CONNECTION = "CONNECTION"
    USER_CONNECTION = "USER_CONNECTION"
    UNKNOWN = "UNKNOWN"


class SecretEnvironmentKind(OpenEnum):
    """
    A kind of environment a secret may be used in. `BOLT` and `AGENT` name one environment by
    its slug. `TURBO_CI` is every Bolt schedule with Turbo CI on. `DEVELOPMENT` is the Code
    IDE, each member's own variables and connections, and Paradime ADE. `RADAR` is the cost
    connections.
    """

    BOLT = "BOLT"
    AGENT = "AGENT"
    TURBO_CI = "TURBO_CI"
    DEVELOPMENT = "DEVELOPMENT"
    RADAR = "RADAR"
    UNKNOWN = "UNKNOWN"


class AwsSecretManagerSettings(AdminModel):
    role_arn: Optional[str] = None
    region: Optional[str] = None
    account_id: Optional[str] = None
    kms_key_id: Optional[str] = None
    test_locator: Optional[str] = None
    issuer: Optional[str] = None


class GcpSecretManagerSettings(AdminModel):
    project_number: Optional[str] = None
    pool_id: Optional[str] = None
    provider_id: Optional[str] = None
    service_account_email: Optional[str] = None
    test_locator: Optional[str] = None
    issuer: Optional[str] = None


class AzureSecretManagerSettings(AdminModel):
    tenant_id: Optional[str] = None
    client_id: Optional[str] = None
    test_locator: Optional[str] = None
    issuer: Optional[str] = None


CONNECTION_SETTINGS: Dict[str, Type[AdminModel]] = {
    settings.__name__: settings
    for settings in (
        AwsSecretManagerSettings,
        GcpSecretManagerSettings,
        AzureSecretManagerSettings,
    )
}


class SecretManagerConnectionSetup(AdminModel):
    """
    What to set up in the cloud account so that Paradime can sign in with a connection.
    `trust_policy` and `permissions_policy` are set for AWS only. When the deployment cannot
    use workload identity federation, only `unavailable_reason` is set.
    """

    issuer: Optional[str] = None
    subject: Optional[str] = None
    audience: Optional[str] = None
    commands: Optional[str] = None
    trust_policy: Optional[str] = None
    permissions_policy: Optional[str] = None
    unavailable_reason: Optional[str] = None


class SecretManagerConnection(AdminModel):
    """
    A way for Paradime to sign in to one cloud account, project or tenant. `settings` is an
    `AwsSecretManagerSettings`, a `GcpSecretManagerSettings` or an `AzureSecretManagerSettings`.
    `setup` is read by `get_connection` and `create_connection` only.
    """

    uid: str
    name: str
    cloud: SecretManagerCloud
    status: Optional[SecretManagerConnectionStatus] = None
    settings: Optional[Any] = None
    last_validated_at: Optional[datetime] = None
    last_error: Optional[str] = None
    last_resolved_at: Optional[datetime] = None
    last_resolve_failed_at: Optional[datetime] = None
    last_resolve_error: Optional[str] = None
    secret_count: Optional[int] = None
    setup: Optional[SecretManagerConnectionSetup] = None

    @validator("settings", pre=True)
    def _settings(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        settings_class = CONNECTION_SETTINGS.get(value.get("__typename", ""))
        return settings_class.parse_obj(value) if settings_class else None


class SecretUsage(AdminModel):
    kind: SecretUsageKind
    key: str
    detail: Optional[str] = None


class SecretEnvironment(AdminModel):
    """
    One environment a secret may be used in. `slug` is the environment's slug for `BOLT` and
    `AGENT`, and None for the other kinds.
    """

    kind: SecretEnvironmentKind
    slug: Optional[str] = None


class Secret(AdminModel):
    """
    A named secret: where its value lives, never the value. `environments` is where it may be
    used; a secret with none is usable nowhere. `last_resolved_at` is when a run, a session or
    a person last used the value, and `last_resolve_failed_at` and `last_resolve_error` when
    and why that last failed. `usages` is read by `get` only.
    """

    name: str
    reference: str
    description: Optional[str] = None
    store: Optional[SecretStore] = None
    connection_uid: Optional[str] = None
    connection_name: Optional[str] = None
    locator: Optional[str] = None
    json_key: Optional[str] = None
    environments: Optional[List[SecretEnvironment]] = None
    usage_count: Optional[int] = None
    last_tested_at: Optional[datetime] = None
    last_test_error: Optional[str] = None
    last_resolved_at: Optional[datetime] = None
    last_resolve_failed_at: Optional[datetime] = None
    last_resolve_error: Optional[str] = None
    updated_at: Optional[datetime] = None
    usages: Optional[List[SecretUsage]] = None

    @validator("environments", pre=True)
    def _environments(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        return [edge["node"] for edge in value.get("edges") or []]


class AwsSecretManagerSettingsInput(AdminInputModel):
    role_arn: Optional[str] = None
    region: Optional[str] = None
    account_id: Optional[str] = None
    kms_key_id: Optional[str] = None
    test_locator: Optional[str] = None


class GcpSecretManagerSettingsInput(AdminInputModel):
    project_number: Optional[str] = None
    pool_id: Optional[str] = None
    provider_id: Optional[str] = None
    service_account_email: Optional[str] = None
    test_locator: Optional[str] = None


class AzureSecretManagerSettingsInput(AdminInputModel):
    tenant_id: Optional[str] = None
    client_id: Optional[str] = None
    test_locator: Optional[str] = None


class SecretManagerConnectionSettingsInput(AdminInputModel):
    aws: Optional[AwsSecretManagerSettingsInput] = None
    gcp: Optional[GcpSecretManagerSettingsInput] = None
    azure: Optional[AzureSecretManagerSettingsInput] = None


class CreateSecretManagerConnectionInput(AdminInputModel):
    name: str
    cloud: SecretManagerCloud


class UpdateSecretManagerConnectionInput(AdminInputModel):
    uid: str
    name: Optional[str] = None
    settings: Optional[SecretManagerConnectionSettingsInput] = None


class CheckSecretManagerConnectionInput(AdminInputModel):
    uid: str
    locator: Optional[str] = None
    store: Optional[SecretStore] = None


class SecretEnvironmentInput(AdminInputModel):
    kind: SecretEnvironmentKind
    slug: Optional[str] = None


class CreateSecretInput(AdminInputModel):
    name: str
    store: SecretStore
    connection_uid: str
    locator: str
    json_key: Optional[str] = None
    description: Optional[str] = None
    environments: Optional[List[SecretEnvironmentInput]] = None


class UpdateSecretInput(AdminInputModel):
    name: str
    store: Optional[SecretStore] = None
    connection_uid: Optional[str] = None
    locator: Optional[str] = None
    json_key: Optional[str] = None
    description: Optional[str] = None
    environments: Optional[List[SecretEnvironmentInput]] = None
