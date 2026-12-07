from datetime import datetime
from typing import List, Optional

from paradime.apis.admin.types import AdminInputModel, AdminModel, OpenEnum

API_KEY_FIELDS = """
    id
    name
    capabilities
    createdAt
    expiresAt
    lastUsedAt
"""

COMPANY_API_KEY_FIELDS = """
    id
    name
    capabilities
    createdAt
    expiresAt
    lastUsedAt
    revokedAt
    workspaces(first: 500) {
        edges {
            node {
                uid
            }
        }
    }
"""


class ApiKeyCapabilityGroup(OpenEnum):
    VIEW_AUDIT_LOGS = "VIEW_AUDIT_LOGS"
    MANAGE_BOLT_SCHEDULES = "MANAGE_BOLT_SCHEDULES"
    MANAGE_BOLT_ADMIN = "MANAGE_BOLT_ADMIN"
    METADATA_BOLT_SCHEDULES = "METADATA_BOLT_SCHEDULES"
    MANAGE_CATALOG = "MANAGE_CATALOG"
    VIEW_DISCOVERY_DATA = "VIEW_DISCOVERY_DATA"
    MANAGE_DINOAI_AGENT = "MANAGE_DINOAI_AGENT"
    MANAGE_DINOAI = "MANAGE_DINOAI"
    MANAGE_CUSTOM_INTEGRATIONS = "MANAGE_CUSTOM_INTEGRATIONS"
    MANAGE_ENV_VARS = "MANAGE_ENV_VARS"
    REVEAL_ENV_VARS = "REVEAL_ENV_VARS"
    MANAGE_GIT = "MANAGE_GIT"
    MANAGE_USERS = "MANAGE_USERS"
    VIEW_USERS = "VIEW_USERS"
    MANAGE_USERS_ADMIN = "MANAGE_USERS_ADMIN"
    VIEW_USERS_ADMIN = "VIEW_USERS_ADMIN"
    VIEW_WORKSPACES = "VIEW_WORKSPACES"
    MANAGE_WORKSPACES = "MANAGE_WORKSPACES"
    MANAGE_INTEGRATIONS = "MANAGE_INTEGRATIONS"
    MANAGE_EXTERNAL_SECRETS = "MANAGE_EXTERNAL_SECRETS"
    MANAGE_NOTIFICATIONS = "MANAGE_NOTIFICATIONS"
    MANAGE_CONNECTIONS = "MANAGE_CONNECTIONS"
    MANAGE_ENVIRONMENTS = "MANAGE_ENVIRONMENTS"
    MANAGE_API_KEYS = "MANAGE_API_KEYS"
    VIEW_USAGE = "VIEW_USAGE"
    UNKNOWN = "UNKNOWN"


class ApiKey(AdminModel):
    id: str
    name: Optional[str] = None
    capabilities: Optional[List[str]] = None
    created_at: Optional[datetime] = None
    expires_at: Optional[datetime] = None
    last_used_at: Optional[datetime] = None


class _WorkspaceNode(AdminModel):
    uid: str


class _WorkspaceEdge(AdminModel):
    node: _WorkspaceNode


class _WorkspaceConnection(AdminModel):
    edges: List[_WorkspaceEdge] = []


class CompanyApiKey(AdminModel):
    id: str
    name: Optional[str] = None
    capabilities: Optional[List[str]] = None
    created_at: Optional[datetime] = None
    expires_at: Optional[datetime] = None
    last_used_at: Optional[datetime] = None
    revoked_at: Optional[datetime] = None
    workspaces: Optional[_WorkspaceConnection] = None

    @property
    def workspace_uids(self) -> List[str]:
        """
        The uids of the key's workspaces that the calling key can reach too.
        """

        return [edge.node.uid for edge in self.workspaces.edges] if self.workspaces else []


class CreatedApiKey(AdminModel):
    api_key: ApiKey
    token: str


class CreatedCompanyApiKey(AdminModel):
    company_api_key: CompanyApiKey
    token: str


class CreateApiKeyInput(AdminInputModel):
    name: str
    capability_groups: List[ApiKeyCapabilityGroup]
    expires_at: Optional[datetime] = None


class CreateCompanyApiKeyInput(AdminInputModel):
    name: str
    capability_groups: List[ApiKeyCapabilityGroup]
    workspace_uids: List[str]
    expires_at: Optional[datetime] = None


class RevokeApiKeyInput(AdminInputModel):
    id: str
