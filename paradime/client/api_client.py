import time
from typing import Any, Dict, Optional

import requests

from paradime.client.api_exception import (
    ParadimeAPIException,
    ParadimeRateLimitedException,
    ParadimeWorkspaceRequiredException,
)
from paradime.client.rate_limit import (
    DEFAULT_MAX_RATE_LIMIT_RETRIES,
    DEFAULT_MAX_RETRY_WAIT_SECONDS,
    parse_retry_after,
    retry_rate_limited,
)
from paradime.client.redaction import redact_company_token, redacted_request_error, send_redacted
from paradime.client.runtime import detect_runtime, get_python_version, is_telemetry_enabled
from paradime.version import get_sdk_version

# Prefixes used by the bearer-token style API secrets. A company token is valid across a
# set of workspaces, so every request must select its target workspace via the
# X-Paradime-Workspace header. A workspace token is scoped to a single workspace already,
# same as a legacy key/secret pair.
COMPANY_API_TOKEN_PREFIX = "prdm_cmp_"
WORKSPACE_API_TOKEN_PREFIX = "prdm_wsp_"

WORKSPACE_SELECTION_HEADER = "X-Paradime-Workspace"

RATE_LIMITED_ERROR_CODE = "RATE_LIMITED"


def _is_bearer_token(api_secret: str) -> bool:
    """Return True if `api_secret` is actually a bearer token rather than a legacy secret."""

    return api_secret.startswith(COMPANY_API_TOKEN_PREFIX) or api_secret.startswith(
        WORKSPACE_API_TOKEN_PREFIX
    )


class APIClient:
    """
    A client for making API requests to the Paradime API.

    `api_secret` accepts either a legacy API secret (used together with `api_key`), or a
    bearer token generated from Paradime account settings: a workspace-level token
    (`prdm_wsp_...`) or a company-level token (`prdm_cmp_...`). The right auth mechanism is
    detected automatically from the `api_secret` prefix.

    - Legacy secret: `api_key` must also be provided.
    - Workspace token (`prdm_wsp_...`): `api_key` is not needed.
    - Company token (`prdm_cmp_...`): `api_key` is not needed. `workspace_uid` selects which
      workspace the requests target. Without it, company-level calls work (listing
      workspaces, audit logs, schedule names across workspaces, and Admin API calls given
      their own `workspace_uid`), and workspace-level calls raise
      `ParadimeWorkspaceRequiredException`.

    Args:
        api_key (str, optional): The API key for authentication. Required when `api_secret`
            is a legacy secret; not needed when `api_secret` is a bearer token.
        api_secret (str): The API secret or bearer token for authentication.
        workspace_uid (str, optional): The workspace uid to target with a company-level
            (`prdm_cmp_`) token. Needed for workspace-level calls; not used otherwise.
        api_endpoint (str): The endpoint URL for the API.
        timeout (int, optional): The timeout for API requests in seconds. Defaults to 60 seconds.
        max_rate_limit_retries (int, optional): How many times to retry a request the API
            refuses for its rate limit (HTTP 429), after the wait the server asks for.
            Defaults to 3.
        max_retry_wait (float, optional): The longest wait to retry after, in seconds; a
            longer one raises at once. Defaults to 60 seconds.
    """

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        api_secret: str,
        workspace_uid: Optional[str] = None,
        api_endpoint: str,
        timeout: int = 60,
        max_rate_limit_retries: int = DEFAULT_MAX_RATE_LIMIT_RETRIES,
        max_retry_wait: float = DEFAULT_MAX_RETRY_WAIT_SECONDS,
    ):
        if not _is_bearer_token(api_secret) and not api_key:
            raise ValueError(
                "api_key is required when api_secret is a legacy API secret (i.e. does not "
                f"start with {WORKSPACE_API_TOKEN_PREFIX!r} or {COMPANY_API_TOKEN_PREFIX!r})."
            )

        self.api_key = api_key
        self.api_secret = api_secret
        self.workspace_uid = workspace_uid
        self.api_endpoint = api_endpoint
        self.timeout = timeout
        self.max_rate_limit_retries = max_rate_limit_retries
        self.max_retry_wait = max_retry_wait

    def _get_request_headers(self) -> Dict[str, str]:
        """
        Get the request headers for Paradime API requests.

        Returns:
            dict: The request headers.
        """

        headers: Dict[str, str] = {
            "Content-Type": "application/json",
            "X-PYTHON-SDK-VERSION": get_sdk_version(),
        }

        if _is_bearer_token(self.api_secret):
            auth_scheme = "Bearer"
            headers["Authorization"] = auth_scheme + " " + self.api_secret
        else:
            # Legacy workspace-level key/secret auth. api_key is guaranteed to be set here
            # (validated in __init__ when api_secret is not a bearer token).
            assert self.api_key
            headers["X-API-KEY"] = self.api_key
            headers["X-API-SECRET"] = self.api_secret

        if self.workspace_uid:
            headers[WORKSPACE_SELECTION_HEADER] = self.workspace_uid

        if is_telemetry_enabled():
            headers["X-PYTHON-VERSION"] = get_python_version()
            headers["X-PARADIME-RUNTIME"] = detect_runtime()

        return headers

    def _raise_for_gql_response_body_errors(self, response: requests.Response) -> None:
        """
        Raise an exception for GraphQL response body errors.

        Args:
            response (requests.Response): The API response.

        Raises:
            ParadimeAPIException: If there are errors in the response body.
        """

        response_json = response.json()
        if "errors" in response_json:
            error_message = self._get_error_message_from_response(response_json)
            raise ParadimeAPIException(error_message)

    def _get_error_message_from_response(self, response: Dict[str, Any]) -> str:
        try:
            return response["errors"][0]["message"]
        except Exception:
            return str(response["errors"])

    def _raise_for_response_status_errors(self, response: requests.Response) -> None:
        """
        Raise an exception for response status errors.

        Args:
            response (requests.Response): The API response.

        Raises:
            ParadimeException: If there is an error in the response status.
        """

        try:
            response.raise_for_status()
        except Exception:
            response_text = redact_company_token(response.text, self.api_endpoint)
            error = ParadimeAPIException(
                f"Error: {response.status_code} - {response_text}",
                status_code=response.status_code,
                response_text=response_text,
            )
        else:
            return
        raise error

    def _raise_for_rate_limit(self, response: requests.Response) -> None:
        """
        Raise an exception when the API refused the request for its rate limit.

        Args:
            response (requests.Response): The API response.

        Raises:
            ParadimeRateLimitedException: If the response is HTTP 429 or a `RATE_LIMITED` error.
        """

        try:
            body = response.json()
        except ValueError:
            body = None
        errors = body.get("errors") if isinstance(body, dict) else None
        first = errors[0] if isinstance(errors, list) and errors else None
        extensions = first.get("extensions") if isinstance(first, dict) else None
        if not isinstance(extensions, dict):
            extensions = {}
        if response.status_code != 429 and extensions.get("code") != RATE_LIMITED_ERROR_CODE:
            return
        retry_after = parse_retry_after(extensions.get("retryAfter"))
        if retry_after is None:
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
        if response.status_code != 429:
            raise ParadimeRateLimitedException(
                redact_company_token(
                    self._get_error_message_from_response(body), self.api_endpoint
                ),
                retry_after=retry_after,
            )
        response_text = redact_company_token(response.text, self.api_endpoint)
        raise ParadimeRateLimitedException(
            f"Error: {response.status_code} - {response_text}",
            retry_after=retry_after,
            status_code=response.status_code,
            response_text=response_text,
        )

    def _raise_for_errors(self, response: requests.Response) -> None:
        """
        Raise an exception for any errors in the API response.

        Args:
            response (requests.Response): The API response.

        Raises:
            ParadimeRateLimitedException: If the API refused the request for its rate limit.
            ParadimeAPIException: If there are errors in the API response.
        """

        self._raise_for_rate_limit(response)
        self._raise_for_response_status_errors(response)
        self._raise_for_gql_response_body_errors(response)

    def _raise_for_missing_workspace(self) -> None:
        """
        Raise when a company-level token has no workspace to send a workspace-level call to.

        Raises:
            ParadimeWorkspaceRequiredException: If there is no `workspace_uid` to send.
        """

        if self.api_secret.startswith(COMPANY_API_TOKEN_PREFIX) and not self.workspace_uid:
            raise ParadimeWorkspaceRequiredException(
                "This call needs a workspace, and a company-level API token "
                f"({COMPANY_API_TOKEN_PREFIX}...) spans workspaces. Pass workspace_uid to the "
                "client, or set PARADIME_WORKSPACE_UID for the CLI."
            )

    def _call_gql(
        self,
        query: str,
        variables: Dict[str, Any] = {},
        *,
        workspace_scoped: bool = True,
    ) -> Dict[str, Any]:
        """
        Make a GraphQL API request.

        Args:
            query (str): The GraphQL query.
            variables (dict, optional): The variables for the query. Defaults to {}.
            workspace_scoped (bool, optional): Whether the call targets one workspace, so a
                company-level token needs a `workspace_uid`. Defaults to True.

        Returns:
            dict: The response data from the API.

        Raises:
            ParadimeAPIException: If there are errors in the API response.
            ParadimeWorkspaceRequiredException: If the call targets one workspace and a
                company-level token has no `workspace_uid`.
            ParadimeRateLimitedException: If the API still refuses the request for its rate
                limit after `max_rate_limit_retries` retries, or asks for a wait longer than
                `max_retry_wait`.
            requests.RequestException: When the API can't be reached. It keeps its type and
                its message, with the company token replaced by ``***``; its ``request`` and
                ``response`` are None, because both would carry the token and the API secret.
        """

        if workspace_scoped:
            self._raise_for_missing_workspace()
        return retry_rate_limited(
            lambda: self._call_gql_once(query, variables),
            max_rate_limit_retries=self.max_rate_limit_retries,
            max_retry_wait=self.max_retry_wait,
            sleep=time.sleep,
        )

    def _post_gql(
        self, query: str, variables: Dict[str, Any], headers: Dict[str, str]
    ) -> requests.Response:
        return requests.post(
            url=self.api_endpoint,
            json={"query": query, "variables": variables},
            headers=headers,
            timeout=self.timeout,
        )

    def _call_gql_once(self, query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
        response = send_redacted(
            lambda: self._post_gql(query, variables, self._get_request_headers()),
            lambda e: redacted_request_error(e, self.api_endpoint),
        )
        self._raise_for_errors(response)

        return response.json()["data"]
