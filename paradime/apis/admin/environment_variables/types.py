from datetime import datetime
from typing import Any, List, Optional

from paradime.apis.admin.types import AdminInputModel, AdminModel, OpenEnum
from paradime.tools.pydantic import BaseModel


class EnvironmentVariableScope(OpenEnum):
    WORKSPACE = "WORKSPACE"
    ENVIRONMENT = "ENVIRONMENT"
    UNKNOWN = "UNKNOWN"


class SetEnvironmentVariablesMode(OpenEnum):
    MERGE = "MERGE"
    REPLACE = "REPLACE"
    UNKNOWN = "UNKNOWN"


class EnvironmentVariableKind(OpenEnum):
    """
    UNCLASSIFIED is read-only: a variable that existed before kinds has it until its kind is
    chosen, or until the end of 31 January 2027 (UTC), when it becomes a secret.
    """

    CONFIG = "CONFIG"
    SECRET = "SECRET"
    UNCLASSIFIED = "UNCLASSIFIED"
    UNKNOWN = "UNKNOWN"


class EnvironmentVariable(AdminModel):
    """
    A variable of one scope. `value` is set for a config only; the value of a secret or of
    an unclassified variable is never returned here. `secret_name` is set for a secret whose
    value is a `paradime://secrets/<name>` reference.
    """

    name: str
    is_set: bool
    updated_at: Optional[datetime] = None
    kind: EnvironmentVariableKind
    value: Optional[str] = None
    secret_name: Optional[str] = None

    # Only a config carries a value, and a config's value is not a secret.
    def __repr_args__(self) -> Any:
        return BaseModel.__repr_args__(self)


class EnvironmentVariableKindResult(AdminModel):
    name: str
    kind: EnvironmentVariableKind


class SetEnvironmentVariablesResult(AdminModel):
    changed_names: List[str]
    total_count: int


class EnvironmentVariableValueInput(AdminInputModel):
    name: str
    value: str
    kind: Optional[EnvironmentVariableKind] = None


class SetEnvironmentVariablesInput(AdminInputModel):
    scope: EnvironmentVariableScope
    environment_slug: Optional[str] = None
    variables: List[EnvironmentVariableValueInput]
    mode: Optional[SetEnvironmentVariablesMode] = None


class DeleteEnvironmentVariablesInput(AdminInputModel):
    scope: EnvironmentVariableScope
    environment_slug: Optional[str] = None
    names: List[str]


class RenameEnvironmentVariableInput(AdminInputModel):
    scope: EnvironmentVariableScope
    environment_slug: Optional[str] = None
    name: str
    new_name: str


class RevealEnvironmentVariableInput(AdminInputModel):
    scope: EnvironmentVariableScope
    environment_slug: Optional[str] = None
    name: str


class EnvironmentVariableScopeValueInput(AdminInputModel):
    scope: EnvironmentVariableScope
    environment_slug: Optional[str] = None
    value: str


class SetEnvironmentVariableKindInput(AdminInputModel):
    name: str
    kind: EnvironmentVariableKind
    values: Optional[List[EnvironmentVariableScopeValueInput]] = None
