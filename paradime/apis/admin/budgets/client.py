from typing import Any, Dict, Iterator, Optional, Sequence

from paradime.apis.admin.budgets.types import (
    CONSUMPTION_BUDGET_FIELDS,
    ConsumptionBudget,
    ConsumptionBudgetScope,
    ConsumptionBudgetTargetInput,
    ConsumptionUnit,
    DeleteConsumptionBudgetInput,
    SetConsumptionBudgetInput,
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


class AdminBudgetsClient:
    """
    Monthly consumption budgets for the company, a workspace, a person or the workspace's
    agents. A target with no budget is unlimited.
    """

    def __init__(self, transport: AdminTransport) -> None:
        self.transport = transport

    def list(
        self,
        *,
        unit: Optional[ConsumptionUnit] = None,
        workspace_uid: Optional[str] = None,
        scopes: Optional[Sequence[ConsumptionBudgetScope]] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> Iterator[ConsumptionBudget]:
        """
        Iterates over the consumption budgets of the workspaces the key can reach, oldest
        first. The company's `PLATFORM` budget is listed only for a company API key granted
        every workspace of the company.

        Args:
            unit (ConsumptionUnit, optional): What the budgets count; `DINOAI_CREDITS` by
                default.
            workspace_uid (str, optional): One workspace whose budgets to list. Leave it out
                for every workspace the key can reach.
            scopes (Sequence[ConsumptionBudgetScope], optional): Only budgets of these scopes;
                every scope when left out.
            page_size (int): How many budgets to read per request, at most 500.

        Returns:
            Iterator[ConsumptionBudget]: The budgets, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query adminConsumptionBudgets(
                $unit: ConsumptionUnit,
                $workspaceUid: String,
                $scopes: [ConsumptionBudgetScope!],
                $first: Int,
                $after: String
            ) {{
                consumptionBudgets(
                    unit: $unit,
                    workspaceUid: $workspaceUid,
                    scopes: $scopes,
                    first: $first,
                    after: $after
                ) {{
                    edges {{
                        node {{
                            {CONSUMPTION_BUDGET_FIELDS}
                        }}
                    }}
                    {CONNECTION_FIELDS}
                }}
            }}
        """
        variables: Dict[str, Any] = {
            "unit": ConsumptionUnit(unit).value if unit else None,
            "workspaceUid": workspace_uid,
            "scopes": (
                [ConsumptionBudgetScope(s).value for s in scopes] if scopes is not None else None
            ),
        }

        def fetch_page(after: Optional[str]) -> Page[ConsumptionBudget]:
            response = self.transport.execute(
                query,
                {**variables, "first": page_size, "after": after},
                workspace_uid=workspace_uid,
            )
            return parse_page(response["consumptionBudgets"], ConsumptionBudget.parse_obj)

        return iterate_pages(fetch_page)

    def set(
        self,
        monthly_allowance: int,
        *,
        platform: bool = False,
        workspace_uid: Optional[str] = None,
        user_uid: Optional[str] = None,
        all_agents: bool = False,
        agent_slug: Optional[str] = None,
        unit: Optional[ConsumptionUnit] = None,
    ) -> ConsumptionBudget:
        """
        Creates or replaces the monthly budget of one target. Name exactly one target:
        `platform`, `workspace_uid` alone, `user_uid`, `all_agents` or `agent_slug`.

        Args:
            monthly_allowance (int): How many units the target may spend in a month, 0 or
                more. 0 stops all spend.
            platform (bool): The whole company. Needs a company API key.
            workspace_uid (str, optional): Alone, the workspace as a whole, for a company API
                key. With `user_uid`, `all_agents` or `agent_slug`, the workspace they belong
                to, for a company API key.
            user_uid (str, optional): A person who is or was a member of the workspace.
            all_agents (bool): Every agent of the workspace together.
            agent_slug (str, optional): One agent of the workspace, by the slug runs name it by.
            unit (ConsumptionUnit, optional): What the budget counts; `DINOAI_CREDITS` by
                default.

        Returns:
            ConsumptionBudget: The budget as stored.
        """

        target, header = _target(platform, workspace_uid, user_uid, all_agents, agent_slug)
        budget_input = SetConsumptionBudgetInput(
            target=target, monthly_allowance=monthly_allowance, **given(unit=unit or UNSET)
        )
        return self._mutate("setConsumptionBudget", serialize_input(budget_input), header)

    def delete(
        self,
        *,
        platform: bool = False,
        workspace_uid: Optional[str] = None,
        user_uid: Optional[str] = None,
        all_agents: bool = False,
        agent_slug: Optional[str] = None,
        unit: Optional[ConsumptionUnit] = None,
    ) -> ConsumptionBudget:
        """
        Deletes the monthly budget of one target, which is then unlimited. Deleting a budget
        that doesn't exist is not an error. The target is named as for `set`.

        Returns:
            ConsumptionBudget: The target, now with no `monthly_allowance`.
        """

        target, header = _target(platform, workspace_uid, user_uid, all_agents, agent_slug)
        budget_input = DeleteConsumptionBudgetInput(target=target, **given(unit=unit or UNSET))
        return self._mutate("deleteConsumptionBudget", serialize_input(budget_input), header)

    def _mutate(
        self, mutation: str, mutation_input: Dict[str, Any], workspace_uid: Optional[str]
    ) -> ConsumptionBudget:
        input_type = mutation[0].upper() + mutation[1:] + "Input"
        query = f"""
            mutation admin{input_type[:-5]}($input: {input_type}!) {{
                {mutation}(input: $input) {{
                    consumptionBudget {{
                        {CONSUMPTION_BUDGET_FIELDS}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"input": mutation_input}, workspace_uid=workspace_uid
        )
        return ConsumptionBudget.parse_obj(response[mutation]["consumptionBudget"])


def _target(
    platform: bool,
    workspace_uid: Optional[str],
    user_uid: Optional[str],
    all_agents: bool,
    agent_slug: Optional[str],
) -> "tuple[ConsumptionBudgetTargetInput, Optional[str]]":
    """
    The target input, and the workspace to send in `X-Paradime-Workspace`: none for the
    company or a workspace as a whole, which the input names.
    """

    in_workspace = [
        name
        for name, value in (
            ("user_uid", user_uid),
            ("all_agents", all_agents),
            ("agent_slug", agent_slug),
        )
        if value
    ]
    if platform and (workspace_uid or in_workspace):
        raise ValueError("platform names the whole company; leave the other targets out.")
    if len(in_workspace) > 1:
        raise ValueError(f"Name one target, not {', '.join(in_workspace)}.")
    if platform:
        return ConsumptionBudgetTargetInput(platform=True), None
    if not in_workspace:
        if not workspace_uid:
            raise ValueError(
                "Name a target: platform, workspace_uid, user_uid, all_agents or agent_slug."
            )
        return ConsumptionBudgetTargetInput(workspace_uid=workspace_uid), None
    if user_uid:
        return ConsumptionBudgetTargetInput(user_uid=user_uid), workspace_uid
    if all_agents:
        return ConsumptionBudgetTargetInput(all_agents=True), workspace_uid
    return ConsumptionBudgetTargetInput(agent_slug=agent_slug), workspace_uid
