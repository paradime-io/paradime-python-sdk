from typing import List

from paradime.apis.workspaces.types import Workspace
from paradime.client.api_client import APIClient


class WorkspacesClient:
    def __init__(self, client: APIClient):
        self.client = client

    def list_all(self) -> List[Workspace]:
        """
        Retrieves all active workspaces.

        Returns:
            List[Workspace]: A list of active workspaces
        """

        query = """
            query listWorkspaces {
                listWorkspaces{
                    workspaces{
                        uid
                        name
                    }
                }
            }
        """

        response = self.client._call_gql(query, workspace_scoped=False)
        return [Workspace.parse_obj(row) for row in response["listWorkspaces"]["workspaces"]]
