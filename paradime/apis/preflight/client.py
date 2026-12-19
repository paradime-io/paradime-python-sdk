import logging
from typing import Any, Callable, Dict, Iterator, List, Optional

from paradime.apis.admin.exception import AdminApiException, AdminJobTimeoutException
from paradime.apis.admin.jobs.client import AdminJobsClient
from paradime.apis.admin.jobs.types import (
    PREFLIGHT_DIFF_RESULT_FIELDS,
    AdminJob,
    PreflightDiffResult,
    admin_job_fields,
)
from paradime.apis.admin.transport import AdminTransport
from paradime.apis.admin.types import (
    CONNECTION_FIELDS,
    DEFAULT_PAGE_SIZE,
    Page,
    check_page_size,
    iterate_pages,
    parse_page,
)
from paradime.apis.preflight.exception import PreflightFailedException, PreflightTimeoutException
from paradime.apis.preflight.types import (
    COLUMN_CHANGE_FIELDS,
    COVERAGE_FIELDS,
    FAILURE_FIELDS,
    FINDING_FIELDS,
    IMPACT_FIELDS,
    MODEL_CHANGE_FIELDS,
    REPORT_FIELDS,
    REPORT_SUMMARY_FIELDS,
    SKIPPED_MODEL_FIELDS,
    PreflightReport,
    PreflightReportSummary,
    PreflightTrigger,
)
from paradime.client.api_client import APIClient
from paradime.client.api_exception import ParadimeException

logger = logging.getLogger(__name__)

Connection = Dict[str, Any]


def _connection(field: str, node_fields: str, *, after: str = "null") -> str:
    return f"""
        {field}(first: $first, after: {after}) {{
            edges {{
                cursor
                node {{
                    {node_fields}
                }}
            }}
            {CONNECTION_FIELDS}
        }}
    """


FINDING_WITH_IMPACTS_FIELDS = FINDING_FIELDS + _connection("impacts", IMPACT_FIELDS)

PAGED_REPORT_LISTS = {
    "findings": FINDING_WITH_IMPACTS_FIELDS,
    "columnChanges": COLUMN_CHANGE_FIELDS,
    "modelChanges": MODEL_CHANGE_FIELDS,
    "failures": FAILURE_FIELDS,
}


def _report_query(selection: str, *variables: str) -> str:
    declared = ", ".join(("$key: PreflightReportKeyInput!", "$first: Int", *variables))
    return f"""
        query preflightReport({declared}) {{
            preflightReport(key: $key) {{
                {selection}
            }}
        }}
    """


def _all_edges(
    connection: Optional[Connection], read_page: Callable[[str], Connection]
) -> List[Dict[str, Any]]:
    edges: List[Dict[str, Any]] = []
    after: Optional[str] = None
    while connection is not None:
        edges.extend(connection["edges"])
        page_info = connection["pageInfo"]
        if not page_info["hasNextPage"]:
            break
        if not page_info["endCursor"] or page_info["endCursor"] == after:
            raise ParadimeException("The Paradime API returned a page without a next cursor.")
        after = page_info["endCursor"]
        connection = read_page(after)
    return edges


class PreflightClient:
    """
    Paradime Preflight: what a pull request changes downstream, as its Turbo CI run shows it.

    It works on every plan. Reading reports needs an API key with the Preflight viewer or
    Preflight admin capability group, and triggering needs Preflight admin. Errors raise the
    `AdminApiException` subclass of their code, such as `AdminNotFoundException`.
    """

    def __init__(self, client: APIClient, *, transport: Optional[AdminTransport] = None) -> None:
        self.transport = transport or AdminTransport(client)
        self.jobs = AdminJobsClient(self.transport)

    def get_report(
        self,
        report_id: int,
        *,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> PreflightReport:
        """
        Reads a whole report by its id.

        Args:
            report_id (int): The report's id.
            workspace_uid (str, optional): The workspace to target, for a company API key.
            page_size (int): How many items of each list to read per request, at most 500.

        Returns:
            PreflightReport: The report, with every finding and impact.

        Raises:
            AdminNotFoundException: When the workspace has no such report.
        """

        return self._read({"reportId": report_id}, workspace_uid, page_size)

    def get_report_for_run(
        self,
        run_id: int,
        *,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> PreflightReport:
        """
        Reads the newest report of a Turbo CI run.

        Args:
            run_id (int): The Turbo CI run's id.
            workspace_uid (str, optional): The workspace to target, for a company API key.
            page_size (int): How many items of each list to read per request, at most 500.

        Returns:
            PreflightReport: The report, with every finding and impact.

        Raises:
            AdminNotFoundException: When the run has no report.
        """

        return self._read({"runId": run_id}, workspace_uid, page_size)

    def get_report_for_pull_request(
        self,
        repository: str,
        pull_request_number: int,
        *,
        commit: Optional[str] = None,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> PreflightReport:
        """
        Reads a pull request's newest report, or its report at one commit.

        Args:
            repository (str): The workspace's repository, as `owner/name`.
            pull_request_number (int): The pull request's number.
            commit (str, optional): The full SHA of the commit whose report to read.
            workspace_uid (str, optional): The workspace to target, for a company API key.
            page_size (int): How many items of each list to read per request, at most 500.

        Returns:
            PreflightReport: The report, with every finding and impact.

        Raises:
            AdminNotFoundException: When no report matches.
            AdminValidationFailedException: When `commit` is not a full SHA.
        """

        pull_request: Dict[str, Any] = {"repository": repository, "number": pull_request_number}
        if commit is not None:
            pull_request["commit"] = commit
        return self._read({"pullRequest": pull_request}, workspace_uid, page_size)

    def list_reports(
        self,
        repository: str,
        pull_request_number: int,
        *,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> Iterator[PreflightReportSummary]:
        """
        Iterates over a pull request's reports, newest first. Read a whole one with `get_report`.

        Args:
            repository (str): The workspace's repository, as `owner/name`.
            pull_request_number (int): The pull request's number.
            workspace_uid (str, optional): The workspace to target, for a company API key.
            page_size (int): How many reports to read per request, at most 500.

        Returns:
            Iterator[PreflightReportSummary]: The reports, read a page at a time.
        """

        check_page_size(page_size)
        query = f"""
            query preflightReports(
                $repository: String!, $pullRequestNumber: Int!, $first: Int, $after: String
            ) {{
                preflightReports(
                    repository: $repository
                    pullRequestNumber: $pullRequestNumber
                    first: $first
                    after: $after
                ) {{
                    edges {{
                        node {{
                            {REPORT_SUMMARY_FIELDS}
                        }}
                    }}
                    {CONNECTION_FIELDS}
                }}
            }}
        """

        def fetch_page(after: Optional[str]) -> Page[PreflightReportSummary]:
            response = self.transport.execute(
                query,
                {
                    "repository": repository,
                    "pullRequestNumber": pull_request_number,
                    "first": page_size,
                    "after": after,
                },
                workspace_uid=workspace_uid,
            )
            return parse_page(response["preflightReports"], PreflightReportSummary.parse_obj)

        return iterate_pages(fetch_page)

    def trigger(self, run_id: int, *, workspace_uid: Optional[str] = None) -> PreflightTrigger:
        """
        Starts Preflight for a finished Turbo CI run. Triggering a run again returns the same
        report or job and starts nothing new.

        Args:
            run_id (int): The Turbo CI run's id.
            workspace_uid (str, optional): The workspace to target, for a company API key.

        Returns:
            PreflightTrigger: The `report_id` already stored for the run, or the `job` making the
                report.

        Raises:
            AdminConflictException: When the run has not finished, Preflight is off for the
                workspace, or a newer run of the same pull request is being analysed.
            AdminNotFoundException: When the run is not a Turbo CI run of the workspace.
        """

        query = f"""
            mutation triggerPreflight($input: TriggerPreflightInput!) {{
                triggerPreflight(input: $input) {{
                    runId
                    report {{
                        id
                    }}
                    job {{
                        {admin_job_fields(PREFLIGHT_DIFF_RESULT_FIELDS)}
                    }}
                }}
            }}
        """

        response = self.transport.execute(
            query, {"input": {"runId": run_id}}, workspace_uid=workspace_uid
        )
        payload = response["triggerPreflight"]
        report, job = payload["report"], payload["job"]
        return PreflightTrigger(
            run_id=payload["runId"],
            report_id=report["id"] if report is not None else None,
            job=AdminJob.parse_obj(job) if job is not None else None,
        )

    def trigger_and_wait(
        self,
        run_id: int,
        *,
        timeout: float = 3600,
        poll_interval: float = 5,
        workspace_uid: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> PreflightReport:
        """
        Starts Preflight for a finished Turbo CI run, waits for it and reads the report. A run
        that already has a report returns it at once.

        Args:
            run_id (int): The Turbo CI run's id.
            timeout (float): How many seconds to wait for Preflight at most. Defaults to 3600.
            poll_interval (float): Seconds between polls. Defaults to 5.
            workspace_uid (str, optional): The workspace to target, for a company API key.
            page_size (int): How many items of each list to read per request, at most 500.

        Returns:
            PreflightReport: The report. Post its `markdown` on the pull request, and gate on
                its `verdict`.

        Raises:
            PreflightFailedException: When Preflight fails. Its `job` is the failed job.
            PreflightTimeoutException: When Preflight is not finished after `timeout` seconds.
                It is a `TimeoutError`.
            AdminConflictException, AdminNotFoundException: When Preflight can't start; see
                `trigger`.
        """

        check_page_size(page_size)
        triggered = self.trigger(run_id, workspace_uid=workspace_uid)
        report_id = triggered.report_id
        if triggered.job is not None:
            logger.info(f"Preflight started for run {run_id}.")
            report_id = self._wait(run_id, triggered.job.id, timeout, poll_interval, workspace_uid)
        if report_id is None:
            return self.get_report_for_run(run_id, workspace_uid=workspace_uid, page_size=page_size)
        return self.get_report(report_id, workspace_uid=workspace_uid, page_size=page_size)

    def _wait(
        self,
        run_id: int,
        job_id: str,
        timeout: float,
        poll_interval: float,
        workspace_uid: Optional[str],
    ) -> Optional[int]:
        try:
            job = self.jobs.wait(
                job_id, timeout=timeout, poll_interval=poll_interval, workspace_uid=workspace_uid
            )
        except AdminJobTimeoutException as e:
            raise PreflightTimeoutException(
                f"Preflight for run {run_id} did not finish in {timeout:g}s. It is still running: "
                "trigger the run again to keep waiting.",
                job=e.job,
            ) from e
        except AdminApiException as e:
            if e.job is None or not e.job.is_finished:
                raise
            failed = PreflightFailedException(
                f"Preflight failed for run {run_id}: {e.message}",
                code=e.code,
                extensions=e.extensions,
            )
            failed.job = e.job
            raise failed from e
        return job.result.report_id if isinstance(job.result, PreflightDiffResult) else None

    def _read(
        self, key: Dict[str, Any], workspace_uid: Optional[str], page_size: int
    ) -> PreflightReport:
        check_page_size(page_size)
        lists = "".join(_connection(field, nodes) for field, nodes in PAGED_REPORT_LISTS.items())
        query = _report_query(
            f"""
            {REPORT_FIELDS}
            coverage {{
                {COVERAGE_FIELDS}
                {_connection("skipped", SKIPPED_MODEL_FIELDS)}
            }}
            {lists}
            """
        )
        response = self.transport.execute(
            query, {"key": key, "first": page_size}, workspace_uid=workspace_uid
        )
        report = response["preflightReport"]
        # Later pages are read by id: a newer report can match the caller's key meanwhile.
        pages = _ReportPages(self.transport, report["id"], workspace_uid, page_size)
        coverage = report["coverage"]
        if coverage is not None:
            coverage = {**coverage, "skipped": pages.skipped(coverage["skipped"])}
        return PreflightReport.parse_obj(
            {
                **report,
                "findings": pages.findings(report["findings"]),
                "columnChanges": pages.nodes("columnChanges", report["columnChanges"]),
                "modelChanges": pages.nodes("modelChanges", report["modelChanges"]),
                "failures": pages.nodes("failures", report["failures"]),
                "coverage": coverage,
            }
        )


class _ReportPages:
    """Reads the rest of a report's lists, given the first page of each."""

    def __init__(
        self,
        transport: AdminTransport,
        report_id: int,
        workspace_uid: Optional[str],
        page_size: int,
    ) -> None:
        self.transport = transport
        self.report_id = report_id
        self.workspace_uid = workspace_uid
        self.page_size = page_size

    def nodes(self, field: str, connection: Optional[Connection]) -> List[Dict[str, Any]]:
        return [edge["node"] for edge in self._edges(field, connection)]

    def skipped(self, connection: Optional[Connection]) -> List[Dict[str, Any]]:
        selection = f"coverage {{ {_connection('skipped', SKIPPED_MODEL_FIELDS, after='$after')} }}"
        edges = _all_edges(
            connection, lambda after: self._page(selection, after)["coverage"]["skipped"]
        )
        return [edge["node"] for edge in edges]

    def findings(self, connection: Optional[Connection]) -> List[Dict[str, Any]]:
        findings: List[Dict[str, Any]] = []
        previous_cursor: Optional[str] = None
        for edge in self._edges("findings", connection):
            finding = edge["node"]
            impacts = self._impacts(finding, previous_cursor)
            findings.append({**finding, "impacts": impacts})
            previous_cursor = edge["cursor"]
        return findings

    def _edges(self, field: str, connection: Optional[Connection]) -> List[Dict[str, Any]]:
        selection = _connection(field, PAGED_REPORT_LISTS[field], after="$after")
        return _all_edges(connection, lambda after: self._page(selection, after)[field])

    def _impacts(
        self, finding: Dict[str, Any], previous_cursor: Optional[str]
    ) -> List[Dict[str, Any]]:
        # The API reads one finding as the page of one that follows the finding before it.
        selection = f"""
            findings(first: 1, after: $previousFinding) {{
                edges {{
                    node {{
                        id
                        {_connection("impacts", IMPACT_FIELDS, after="$after")}
                    }}
                }}
            }}
        """

        def read_page(after: str) -> Connection:
            report = self._page(
                selection, after, "$previousFinding: String", previousFinding=previous_cursor
            )
            node = report["findings"]["edges"][0]["node"]
            if node["id"] != finding["id"]:
                raise ParadimeException(
                    f"Preflight report {self.report_id} changed while it was read; read it again."
                )
            return node["impacts"]

        return [edge["node"] for edge in _all_edges(finding["impacts"], read_page)]

    def _page(self, selection: str, after: str, *declared: str, **variables: Any) -> Dict[str, Any]:
        response = self.transport.execute(
            _report_query(selection, "$after: String", *declared),
            {
                "key": {"reportId": self.report_id},
                "first": self.page_size,
                "after": after,
                **variables,
            },
            workspace_uid=self.workspace_uid,
        )
        return response["preflightReport"]
