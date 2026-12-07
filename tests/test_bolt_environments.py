from typing import Any, Dict, List, Optional

from paradime.apis.bolt.client import BoltClient
from paradime.apis.bolt.types import BoltEnvironment


def _page(nodes: List[Dict[str, Any]], end_cursor: Optional[str] = None) -> Dict[str, Any]:
    return {
        "workspace": {
            "environments": {
                "edges": [{"node": node} for node in nodes],
                "pageInfo": {"hasNextPage": end_cursor is not None, "endCursor": end_cursor},
            }
        }
    }


class FakeAPIClient:
    def __init__(self, pages: List[Dict[str, Any]]) -> None:
        self.pages = pages
        self.calls: List[Dict[str, Any]] = []

    def _call_gql(self, *, query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
        self.calls.append({"query": query, "variables": variables})
        return self.pages[len(self.calls) - 1]


def test_list_environments_reads_workspace_scheduler_environments() -> None:
    api = FakeAPIClient(
        [
            _page(
                [
                    {"slug": "flagging-troodon-14fg50", "name": "CI", "isDefault": False},
                    {"slug": "flipping-hadro-akf3dr", "name": "Production", "isDefault": True},
                ]
            )
        ]
    )

    environments = BoltClient(api).list_environments()  # type: ignore[arg-type]

    assert environments == [
        BoltEnvironment(slug="flagging-troodon-14fg50", display_name="CI", is_default=False),
        BoltEnvironment(slug="flipping-hadro-akf3dr", display_name="Production", is_default=True),
    ]
    query = api.calls[0]["query"]
    # The external API exposes environments on the workspace, not as a root field.
    assert "workspace {" in query
    assert "environments(type: SCHEDULER" in query
    assert "environmentType" not in query


def test_list_environments_follows_pages() -> None:
    api = FakeAPIClient(
        [
            _page([{"slug": "a", "name": "A", "isDefault": True}], end_cursor="c1"),
            _page([{"slug": "b", "name": "B", "isDefault": None}]),
        ]
    )

    environments = BoltClient(api).list_environments()  # type: ignore[arg-type]

    assert [e.slug for e in environments] == ["a", "b"]
    assert environments[1].is_default is False
    assert [c["variables"]["after"] for c in api.calls] == [None, "c1"]


def test_list_environments_empty_workspace() -> None:
    api = FakeAPIClient([{"workspace": {"environments": {"edges": [], "pageInfo": {}}}}])

    assert BoltClient(api).list_environments() == []  # type: ignore[arg-type]
