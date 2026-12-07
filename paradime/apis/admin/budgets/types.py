from datetime import datetime
from typing import Optional

from paradime.apis.admin.types import AdminInputModel, AdminModel, OpenEnum

CONSUMPTION_BUDGET_FIELDS = """
    unit
    scope
    workspace {
        uid
    }
    userUid
    agentSlug
    monthlyAllowance
    updatedAt
"""


class ConsumptionUnit(OpenEnum):
    DINOAI_CREDITS = "DINOAI_CREDITS"
    UNKNOWN = "UNKNOWN"


class ConsumptionBudgetScope(OpenEnum):
    PLATFORM = "PLATFORM"
    WORKSPACE = "WORKSPACE"
    USER = "USER"
    ALL_AGENTS = "ALL_AGENTS"
    AGENT = "AGENT"
    UNKNOWN = "UNKNOWN"


class BudgetWorkspace(AdminModel):
    uid: str


class ConsumptionBudget(AdminModel):
    unit: ConsumptionUnit
    scope: ConsumptionBudgetScope
    workspace: Optional[BudgetWorkspace] = None
    user_uid: Optional[str] = None
    agent_slug: Optional[str] = None
    monthly_allowance: Optional[int] = None
    updated_at: Optional[datetime] = None


class ConsumptionBudgetTargetInput(AdminInputModel):
    platform: Optional[bool] = None
    workspace_uid: Optional[str] = None
    user_uid: Optional[str] = None
    all_agents: Optional[bool] = None
    agent_slug: Optional[str] = None


class SetConsumptionBudgetInput(AdminInputModel):
    unit: Optional[ConsumptionUnit] = None
    target: ConsumptionBudgetTargetInput
    monthly_allowance: int


class DeleteConsumptionBudgetInput(AdminInputModel):
    unit: Optional[ConsumptionUnit] = None
    target: ConsumptionBudgetTargetInput
