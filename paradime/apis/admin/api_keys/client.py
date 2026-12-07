from datetime import datetime
from typing import Iterator, Optional, Sequence

from paradime.apis.admin.api_keys.types import (
    API_KEY_FIELDS,
    COMPANY_API_KEY_FIELDS,
    ApiKey,
    ApiKeyCapabilityGroup,
    CompanyApiKey,
    CreateApiKeyInput,
    CreateCompanyApiKeyInput,
    CreatedApiKey,
    CreatedCompanyApiKey,
    RevokeApiKeyInput,
)
from paradime.apis.admin.transport import AdminTransport
from paradime.apis.admin.types import (
    CONNECTION_FIELDS,
    DEFAULT_PAGE_SIZE,
    UNSET,
    Page,
    check_page_size,
    given,
    iterate_pages,
    parse_page,
    serialize_input,
)


class AdminApiKeysClient:
    """
    Workspace API keys and company API keys. A key's token is shown only when it is created.
    """

    def __init__(self, transport: AdminTransport) -> None:
        self.transport = transport

    def list(
        self, *, workspace_uid: Optional[str] = None, page_size: int = DEFAULT_PAGE_SIZE
    ) -> Iterator[ApiKey]:
        """
        Iterates over the workspace's API keys that still work, oldest first, never their
        tokens.

        Args:
            workspace_uid (str, optional): The workspace to read, for a company API key.
            page_size (int): How many keys to read per request, at most 500.

        Returns:
            Iterator[ApiKey]: The keys, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query adminApiKeys($workspaceUid: String, $first: Int, $after: String) {{
                workspace(workspaceUid: $workspaceUid) {{
                    apiKeys(first: $first, after: $after) {{
                        edges {{
                            node {{
                                {API_KEY_FIELDS}
                            }}
                        }}
                        {CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[ApiKey]:
            response = self.transport.execute(
                query,
                {"workspaceUid": workspace_uid, "first": page_size, "after": after},
                workspace_uid=workspace_uid,
            )
            return parse_page((response["workspace"] or {}).get("apiKeys"), ApiKey.parse_obj)

        return iterate_pages(fetch_page)

    def create(
        self,
        name: str,
        capability_groups: Sequence[ApiKeyCapabilityGroup],
        *,
        expires_at: Optional[datetime] = None,
        workspace_uid: Optional[str] = None,
    ) -> CreatedApiKey:
        """
        Creates a workspace API key. The key can never do more than the calling key. Rotate a
        key by creating its successor, then revoking it.

        Args:
            name (str): The key's name, unique among the workspace's working API keys.
            capability_groups (Sequence[ApiKeyCapabilityGroup]): What the key may do. Each
                group must be one the calling key holds.
            expires_at (datetime, optional): When the key stops working; never by default.
                Required when the calling key expires.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            CreatedApiKey: The key and its token. This is the only time the token is shown.
        """

        query = f"""
            mutation adminCreateApiKey($input: CreateApiKeyInput!) {{
                createApiKey(input: $input) {{
                    apiKey {{
                        {API_KEY_FIELDS}
                    }}
                    token
                }}
            }}
        """

        key_input = CreateApiKeyInput(
            name=name,
            capability_groups=list(capability_groups),
            **given(expires_at=expires_at or UNSET),
        )
        response = self.transport.execute(
            query, {"input": serialize_input(key_input)}, workspace_uid=workspace_uid
        )
        return CreatedApiKey.parse_obj(response["createApiKey"])

    def revoke(self, id: str, *, workspace_uid: Optional[str] = None) -> ApiKey:
        """
        Revokes a workspace API key: it stops working at once. Revoking a key that already
        expired is not an error.

        Args:
            id (str): The key's id.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            ApiKey: The revoked key.
        """

        query = f"""
            mutation adminRevokeApiKey($input: RevokeApiKeyInput!) {{
                revokeApiKey(input: $input) {{
                    apiKey {{
                        {API_KEY_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query,
            {"input": serialize_input(RevokeApiKeyInput(id=id))},
            workspace_uid=workspace_uid,
        )
        return ApiKey.parse_obj(response["revokeApiKey"]["apiKey"])

    def list_company(self, *, page_size: int = DEFAULT_PAGE_SIZE) -> Iterator[CompanyApiKey]:
        """
        Iterates over the company's active company API keys, oldest first, never their
        tokens. Needs a company API key.

        Args:
            page_size (int): How many keys to read per request, at most 500.

        Returns:
            Iterator[CompanyApiKey]: The keys, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query adminCompanyApiKeys($first: Int, $after: String) {{
                companyApiKeys(first: $first, after: $after) {{
                    edges {{
                        node {{
                            {COMPANY_API_KEY_FIELDS}
                        }}
                    }}
                    {CONNECTION_FIELDS}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[CompanyApiKey]:
            response = self.transport.execute(query, {"first": page_size, "after": after})
            return parse_page(response["companyApiKeys"], CompanyApiKey.parse_obj)

        return iterate_pages(fetch_page)

    def create_company(
        self,
        name: str,
        capability_groups: Sequence[ApiKeyCapabilityGroup],
        workspace_uids: Sequence[str],
        *,
        expires_at: Optional[datetime] = None,
    ) -> CreatedCompanyApiKey:
        """
        Creates a company API key. Needs a company API key, and the new key can never do more
        than the calling key.

        Args:
            name (str): The key's name, unique among the company's active company API keys.
            capability_groups (Sequence[ApiKeyCapabilityGroup]): What the key may do. Each
                group must be one the calling key holds.
            workspace_uids (Sequence[str]): The workspaces the key can reach. Each must be one
                the calling key reaches.
            expires_at (datetime, optional): When the key stops working; never by default.
                Required when the calling key expires.

        Returns:
            CreatedCompanyApiKey: The key and its token. This is the only time the token is
                shown.
        """

        query = f"""
            mutation adminCreateCompanyApiKey($input: CreateCompanyApiKeyInput!) {{
                createCompanyApiKey(input: $input) {{
                    companyApiKey {{
                        {COMPANY_API_KEY_FIELDS}
                    }}
                    token
                }}
            }}
        """

        key_input = CreateCompanyApiKeyInput(
            name=name,
            capability_groups=list(capability_groups),
            workspace_uids=list(workspace_uids),
            **given(expires_at=expires_at or UNSET),
        )
        response = self.transport.execute(query, {"input": serialize_input(key_input)})
        return CreatedCompanyApiKey.parse_obj(response["createCompanyApiKey"])

    def revoke_company(self, id: str) -> CompanyApiKey:
        """
        Revokes a company API key: it stops working at once. Needs a company API key.
        Revoking a key that already expired is not an error.

        Args:
            id (str): The key's id.

        Returns:
            CompanyApiKey: The revoked key.
        """

        query = f"""
            mutation adminRevokeCompanyApiKey($input: RevokeCompanyApiKeyInput!) {{
                revokeCompanyApiKey(input: $input) {{
                    companyApiKey {{
                        {COMPANY_API_KEY_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"input": serialize_input(RevokeApiKeyInput(id=id))}
        )
        return CompanyApiKey.parse_obj(response["revokeCompanyApiKey"]["companyApiKey"])
