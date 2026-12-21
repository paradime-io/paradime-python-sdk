import warnings
from typing import Any, Dict, Iterator, List, Mapping, Optional, Union

from paradime.apis.admin.environment_variables.types import (
    DeleteEnvironmentVariablesInput,
    EnvironmentVariable,
    EnvironmentVariableKind,
    EnvironmentVariableKindResult,
    EnvironmentVariableScope,
    EnvironmentVariableScopeValueInput,
    EnvironmentVariableValueInput,
    RenameEnvironmentVariableInput,
    RevealEnvironmentVariableInput,
    SetEnvironmentVariableKindInput,
    SetEnvironmentVariablesInput,
    SetEnvironmentVariablesMode,
    SetEnvironmentVariablesResult,
)
from paradime.apis.admin.transport import AdminTransport
from paradime.apis.admin.types import (
    CONNECTION_FIELDS,
    DEFAULT_PAGE_SIZE,
    Page,
    check_page_size,
    iterate_pages,
    parse_page,
    serialize_input,
)

ENVIRONMENT_VARIABLE_FIELDS = """
    name
    isSet
    updatedAt
    kind
    value
    secretName
"""

KindByName = Mapping[str, Union[EnvironmentVariableKind, str]]


def _scope(environment_slug: Optional[str]) -> EnvironmentVariableScope:
    if environment_slug is None:
        return EnvironmentVariableScope.WORKSPACE
    if not environment_slug.strip():
        raise ValueError(
            "environment_slug can't be empty; leave it out (None) for the workspace's variables."
        )
    return EnvironmentVariableScope.ENVIRONMENT


def _scope_fields(environment_slug: Optional[str]) -> Dict[str, Any]:
    scope = _scope(environment_slug)
    if environment_slug is None:
        return {"scope": scope}
    return {"scope": scope, "environment_slug": environment_slug}


def _settable_kind(kind: Union[EnvironmentVariableKind, str]) -> EnvironmentVariableKind:
    member = EnvironmentVariableKind(kind.upper() if isinstance(kind, str) else kind)
    if member not in (EnvironmentVariableKind.CONFIG, EnvironmentVariableKind.SECRET):
        raise ValueError(
            "kind must be CONFIG or SECRET. UNCLASSIFIED is only read, for a variable whose "
            "kind is not chosen yet."
        )
    return member


def _value_input(
    name: str, value: str, kind: Optional[Union[EnvironmentVariableKind, str, KindByName]]
) -> EnvironmentVariableValueInput:
    own_kind = kind.get(name) if isinstance(kind, Mapping) else kind
    if own_kind is None:
        return EnvironmentVariableValueInput(name=name, value=value)
    return EnvironmentVariableValueInput(name=name, value=value, kind=_settable_kind(own_kind))


class AdminEnvironmentVariablesClient:
    """
    Environment variables of a workspace, or of one of its environments when
    `environment_slug` is given. A variable is a config or a secret, in every scope that holds
    it: `list` returns a config's value, and a secret's value is write-only. A variable that
    existed before kinds is UNCLASSIFIED until its kind is chosen with `set_kind`, or until
    the end of 31 January 2027 (UTC), when it becomes a secret.
    """

    def __init__(self, transport: AdminTransport) -> None:
        self.transport = transport

    def list(
        self,
        *,
        environment_slug: Optional[str] = None,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> Iterator[EnvironmentVariable]:
        """
        Iterates over the variables, ordered by name. A config has its `value`; the value of
        a secret or of an unclassified variable is never returned, and a secret that
        references a stored secret has that secret's name in `secret_name`.

        Args:
            environment_slug (str, optional): An environment's slug, for its variables. Leave it
                out for the workspace's own variables.
            workspace_uid (str, optional): The workspace to read, for a company API key.
            page_size (int): How many variables to read per request, at most 500.

        Returns:
            Iterator[EnvironmentVariable]: The variables, read a page at a time.
        """

        check_page_size(page_size)
        scope = _scope(environment_slug)
        query = f"""
            query adminEnvironmentVariables(
                $workspaceUid: String
                $scope: EnvironmentVariableScope
                $environmentSlug: String
                $first: Int
                $after: String
            ) {{
                workspace(workspaceUid: $workspaceUid) {{
                    environmentVariables(
                        scope: $scope
                        environmentSlug: $environmentSlug
                        first: $first
                        after: $after
                    ) {{
                        edges {{
                            node {{
                                {ENVIRONMENT_VARIABLE_FIELDS}
                            }}
                        }}
                        {CONNECTION_FIELDS}
                    }}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[EnvironmentVariable]:
            response = self.transport.execute(
                query,
                {
                    "workspaceUid": workspace_uid,
                    "scope": scope.value,
                    "environmentSlug": environment_slug,
                    "first": page_size,
                    "after": after,
                },
                workspace_uid=workspace_uid,
            )
            workspace = response["workspace"] or {}
            return parse_page(workspace.get("environmentVariables"), EnvironmentVariable.parse_obj)

        return iterate_pages(fetch_page)

    def set(
        self,
        variables: Mapping[str, str],
        *,
        environment_slug: Optional[str] = None,
        replace: bool = False,
        kind: Optional[Union[EnvironmentVariableKind, str, KindByName]] = None,
        workspace_uid: Optional[str] = None,
    ) -> SetEnvironmentVariablesResult:
        """
        Sets variables in one go. Sending the same variables again changes nothing.

        Args:
            variables (Mapping[str, str]): Names and values. A value can't be empty: delete a
                variable with `delete`.
            environment_slug (str, optional): An environment's slug, to set its variables.
            replace (bool): Make these the scope's only variables, deleting the others.
            kind (EnvironmentVariableKind | Mapping[str, EnvironmentVariableKind], optional):
                CONFIG or SECRET, for every variable sent or by name. Left out, a new variable
                is a secret and an existing one keeps its kind. A kind that differs from an
                existing variable's, or any kind for an unclassified variable, raises
                `AdminConflictException`: choose or change the kind with `set_kind`.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            SetEnvironmentVariablesResult: The names added, changed or deleted, and how many
                variables the scope holds now.
        """

        query = """
            mutation adminSetEnvironmentVariables($input: SetEnvironmentVariablesInput!) {
                setEnvironmentVariables(input: $input) {
                    changedNames
                    variables(first: 0) {
                        totalCount
                    }
                }
            }
        """

        if isinstance(kind, Mapping):
            unknown = sorted(set(kind) - set(variables))
            if unknown:
                raise ValueError(f"kind names variables that are not sent: {', '.join(unknown)}.")
        variables_input = SetEnvironmentVariablesInput(
            **_scope_fields(environment_slug),
            variables=[_value_input(name, value, kind) for name, value in variables.items()],
            mode=(
                SetEnvironmentVariablesMode.REPLACE
                if replace
                else SetEnvironmentVariablesMode.MERGE
            ),
        )
        response = self.transport.execute(
            query, {"input": serialize_input(variables_input)}, workspace_uid=workspace_uid
        )
        payload = response["setEnvironmentVariables"]
        return SetEnvironmentVariablesResult(
            changed_names=payload["changedNames"],
            total_count=payload["variables"]["totalCount"],
        )

    def delete(
        self,
        names: List[str],
        *,
        environment_slug: Optional[str] = None,
        workspace_uid: Optional[str] = None,
    ) -> List[str]:
        """
        Deletes variables. Names that don't exist are ignored.

        Args:
            names (List[str]): The names to delete.
            environment_slug (str, optional): An environment's slug, to delete its variables.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            List[str]: The names that existed and were deleted.
        """

        query = """
            mutation adminDeleteEnvironmentVariables($input: DeleteEnvironmentVariablesInput!) {
                deleteEnvironmentVariables(input: $input) {
                    deletedNames
                }
            }
        """

        delete_input = DeleteEnvironmentVariablesInput(
            **_scope_fields(environment_slug), names=list(names)
        )
        response = self.transport.execute(
            query, {"input": serialize_input(delete_input)}, workspace_uid=workspace_uid
        )
        return response["deleteEnvironmentVariables"]["deletedNames"]

    def rename(
        self,
        name: str,
        new_name: str,
        *,
        environment_slug: Optional[str] = None,
        workspace_uid: Optional[str] = None,
    ) -> EnvironmentVariable:
        """
        Renames a variable. A retry of a finished rename succeeds.

        Args:
            name (str): The variable's current name.
            new_name (str): Its new name, which no other variable may have.
            environment_slug (str, optional): An environment's slug, for its variables.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            EnvironmentVariable: The variable, under its new name.
        """

        query = f"""
            mutation adminRenameEnvironmentVariable($input: RenameEnvironmentVariableInput!) {{
                renameEnvironmentVariable(input: $input) {{
                    variable {{
                        {ENVIRONMENT_VARIABLE_FIELDS}
                    }}
                }}
            }}
        """

        rename_input = RenameEnvironmentVariableInput(
            **_scope_fields(environment_slug),
            name=name,
            new_name=new_name,
        )
        response = self.transport.execute(
            query, {"input": serialize_input(rename_input)}, workspace_uid=workspace_uid
        )
        return EnvironmentVariable.parse_obj(response["renameEnvironmentVariable"]["variable"])

    def set_kind(
        self,
        name: str,
        kind: Union[EnvironmentVariableKind, str],
        *,
        workspace_value: Optional[str] = None,
        environment_values: Optional[Mapping[str, str]] = None,
        workspace_uid: Optional[str] = None,
    ) -> EnvironmentVariableKindResult:
        """
        Makes a variable a config or a secret, in every scope that holds it. Sending the kind
        it already has changes nothing.

        An unclassified variable needs no values for either kind: as a config its stored
        values become readable, and as a secret they become write-only for good. After that,
        a switch from SECRET to CONFIG needs a new value for the workspace and for each
        environment that holds the variable, because a secret's stored value is never made
        readable. A switch from CONFIG to SECRET needs no values.

        Args:
            name (str): The variable's name.
            kind (EnvironmentVariableKind): CONFIG or SECRET. UNCLASSIFIED raises `ValueError`.
            workspace_value (str, optional): The new value of the workspace's own variable.
            environment_values (Mapping[str, str], optional): New values by environment slug.
            workspace_uid (str, optional): The workspace to change, for a company API key.

        Returns:
            EnvironmentVariableKindResult: The variable's name and its kind now.
        """

        query = """
            mutation adminSetEnvironmentVariableKind($input: SetEnvironmentVariableKindInput!) {
                setEnvironmentVariableKind(input: $input) {
                    name
                    kind
                }
            }
        """

        values: List[EnvironmentVariableScopeValueInput] = []
        if workspace_value is not None:
            values.append(
                EnvironmentVariableScopeValueInput(**_scope_fields(None), value=workspace_value)
            )
        for slug, value in (environment_values or {}).items():
            values.append(EnvironmentVariableScopeValueInput(**_scope_fields(slug), value=value))
        new_kind = _settable_kind(kind)
        kind_input = (
            SetEnvironmentVariableKindInput(name=name, kind=new_kind, values=values)
            if values
            else SetEnvironmentVariableKindInput(name=name, kind=new_kind)
        )
        response = self.transport.execute(
            query, {"input": serialize_input(kind_input)}, workspace_uid=workspace_uid
        )
        return EnvironmentVariableKindResult.parse_obj(response["setEnvironmentVariableKind"])

    def reveal(
        self,
        name: str,
        *,
        environment_slug: Optional[str] = None,
        workspace_uid: Optional[str] = None,
    ) -> str:
        """
        Deprecated, for removal on 2027-06-30. Returns the value of a config or of an
        unclassified variable. A secret's value is write-only, so this raises
        `AdminConflictException` for a secret, and a config's value is in `list`. Needs the
        `env_vars:reveal` capability, and is audited.

        Args:
            name (str): The variable's name.
            environment_slug (str, optional): An environment's slug, for its variables.
            workspace_uid (str, optional): The workspace to read, for a company API key.

        Returns:
            str: The value.
        """

        query = """
            mutation adminRevealEnvironmentVariable($input: RevealEnvironmentVariableInput!) {
                revealEnvironmentVariable(input: $input) {
                    name
                    value
                }
            }
        """

        reveal_input = RevealEnvironmentVariableInput(**_scope_fields(environment_slug), name=name)
        warnings.warn(
            "`environment_variables.reveal` is deprecated and will be removed on 2027-06-30: "
            "it reads only an unclassified variable or a config, a secret's value is write-only, "
            "and a config's value is in `environment_variables.list`.",
            DeprecationWarning,
            stacklevel=2,
        )
        response = self.transport.execute(
            query, {"input": serialize_input(reveal_input)}, workspace_uid=workspace_uid
        )
        return response["revealEnvironmentVariable"]["value"]
