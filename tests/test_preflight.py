import importlib.util
import pickle
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pytest
from test_admin_clients import FakeTransport
from test_admin_transport import FakeResponse, _error, _transport

from paradime import Paradime
from paradime.apis.admin.exception import (
    AdminApiException,
    AdminConflictException,
    AdminNotFoundException,
    ErrorCode,
)
from paradime.apis.admin.jobs import client as jobs_client
from paradime.apis.admin.jobs.types import AdminJob, AdminJobKind, AdminJobStatus
from paradime.apis.admin.types import GitProvider
from paradime.apis.preflight.client import PreflightClient
from paradime.apis.preflight.exception import PreflightFailedException, PreflightTimeoutException
from paradime.apis.preflight.types import (
    PreflightBaseKind,
    PreflightChangeKind,
    PreflightConfidence,
    PreflightIncompleteReasonKind,
    PreflightReport,
    PreflightSeverity,
    PreflightVerdict,
)
from paradime.client.api_exception import ParadimeException

SHA = "c" * 40
RUN = 91234


def _connection(
    nodes: List[Dict[str, Any]], end_cursor: Optional[str] = None, *, start: int = 0
) -> Dict[str, Any]:
    """A page of `nodes`; there is a next page when `end_cursor` is given."""
    return {
        "edges": [{"cursor": f"c{start + i}", "node": node} for i, node in enumerate(nodes)],
        "pageInfo": {"endCursor": end_cursor, "hasNextPage": end_cursor is not None},
        "totalCount": 99,
    }


def _impact(name: str) -> Dict[str, Any]:
    return {
        "node": f"looker__dashboard.{name}",
        "column": None,
        "integration": "looker",
        "kind": "looker__dashboard",
        "name": name,
        "severity": "BREAKING",
        "confidence": "HIGH",
        "isPredicted": False,
        "isConfirmed": None,
        "path": ["model.analytics.orders", f"looker__dashboard.{name}"],
        "reason": None,
        "includes": [{"node": "looker__explore.orders", "severity": "BREAKING"}],
        "owner": "data-team",
        "viewersLast30Days": 12,
        "url": f"https://looker.example.com/dashboards/{name}",
    }


def _finding(finding_id: str, impacts: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {
        "id": finding_id,
        "changeId": f"change-{finding_id}",
        "changeIds": [],
        "severity": "BREAKING",
        "confidence": "HIGH",
        "title": f"Finding {finding_id}",
        "isConfirmed": True,
        "acceptedBy": None,
        "acceptedReason": None,
        "impacts": impacts or _connection([]),
    }


def _report(**fields: Any) -> Dict[str, Any]:
    return {
        "id": 7,
        "verdict": "BREAKING",
        "counts": {
            "breaking": 1,
            "valueMayChange": 2,
            "rowsMayChange": 0,
            "unknown": 0,
            "informational": 0,
            "refactorsSuppressed": 3,
            "downstreamAssets": 4,
        },
        "pullRequest": {"provider": "GITHUB", "repository": "acme/analytics", "number": 482},
        "base": {
            "kind": "DEFERRED",
            "schedule": "nightly",
            "runId": 90000,
            "finishedAt": "2026-12-01T02:00:00+00:00",
            "ageHours": 5.5,
            "isStale": False,
        },
        "head": {"runId": RUN, "commit": SHA, "commands": ["dbt build"]},
        "url": "https://app.example.com/bolt/run_id/91234",
        "markdown": "## Preflight\n\nBreaking",
        "findings": _connection([_finding("f1", _connection([_impact("revenue")]))]),
        "columnChanges": _connection(
            [{"id": "change-f1", "kind": "RENAMED", "model": "model.analytics.orders"}]
        ),
        "modelChanges": _connection(
            [{"id": "m1", "kind": "DEPRECATED", "model": "model.analytics.orders"}]
        ),
        "failures": _connection([{"node": "model.analytics.revenue", "changeIds": ["change-f1"]}]),
        "coverage": {
            "modelsChanged": 2,
            "skipped": _connection([{"model": "model.analytics.py", "reason": "Python model"}]),
            "snapshots": None,
            "missingSnapshots": [{"label": "Tableau"}],
            "incompleteReasons": [{"kind": "MISSING_LINEAGE", "detail": "Tableau"}],
            "impactsHidden": 2,
        },
        "hiddenWorkspaces": [{"name": "Finance", "impactCount": 2, "consumerCount": 1}],
        **fields,
    }


def _job(status: str, **fields: Any) -> Dict[str, Any]:
    return {
        "id": "job-1",
        "kind": "TRIGGER_PREFLIGHT",
        "status": status,
        "failure": None,
        "result": None,
        "createdAt": "2026-12-01T10:00:00Z",
        "updatedAt": "2026-12-01T10:00:05Z",
        **fields,
    }


DONE = _job("SUCCEEDED", result={"__typename": "PreflightDiffResult", "runId": RUN, "reportId": 7})


def _triggered(report_id: Optional[int], job: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    report = {"id": report_id} if report_id is not None else None
    return {"triggerPreflight": {"runId": RUN, "report": report, "job": job}}


def _preflight(*responses: Dict[str, Any]) -> "tuple[PreflightClient, FakeTransport, List[float]]":
    transport = FakeTransport(*responses)
    preflight = PreflightClient(client=None, transport=transport)
    sleeps: List[float] = []
    preflight.jobs.sleep = sleeps.append
    return preflight, transport, sleeps


class TestReadReport:
    @pytest.mark.parametrize(
        "read, key",
        [
            (lambda p: p.get_report(7), {"reportId": 7}),
            (lambda p: p.get_report_for_run(RUN), {"runId": RUN}),
            (
                lambda p: p.get_report_for_pull_request("acme/analytics", 482),
                {"pullRequest": {"repository": "acme/analytics", "number": 482}},
            ),
            (
                lambda p: p.get_report_for_pull_request("acme/analytics", 482, commit=SHA),
                {"pullRequest": {"repository": "acme/analytics", "number": 482, "commit": SHA}},
            ),
        ],
    )
    def test_each_way_to_read_sends_its_key(self, read: Any, key: Dict[str, Any]) -> None:
        preflight, transport, _ = _preflight({"preflightReport": _report()})

        assert read(preflight).id == 7
        [call] = transport.calls
        assert call.variables == {"key": key, "first": 100}

    def test_the_report_is_typed(self) -> None:
        preflight, transport, _ = _preflight({"preflightReport": _report()})

        report = preflight.get_report(7, workspace_uid="w1")

        assert isinstance(report, PreflightReport)
        assert report.verdict == PreflightVerdict.BREAKING
        assert report.counts and report.counts.downstream_assets == 4
        assert report.pull_request and report.pull_request.provider == GitProvider.GITHUB
        assert report.base and report.base.kind == PreflightBaseKind.DEFERRED
        assert report.base.finished_at == datetime(2026, 12, 1, 2, tzinfo=timezone.utc)
        assert report.head and report.head.commands == ["dbt build"]
        assert report.url == "https://app.example.com/bolt/run_id/91234"
        assert report.markdown == "## Preflight\n\nBreaking"
        [finding] = report.findings
        assert finding.severity == PreflightSeverity.BREAKING and finding.is_confirmed is True
        assert finding.confidence == PreflightConfidence.HIGH
        [impact] = finding.impacts
        assert impact.name == "revenue" and impact.viewers_last_30_days == 12
        assert impact.includes[0].node == "looker__explore.orders"
        assert report.column_changes[0].kind == PreflightChangeKind.RENAMED
        assert report.model_changes[0].kind == PreflightChangeKind.DEPRECATED
        assert report.failures[0].change_ids == ["change-f1"]
        assert report.coverage and report.coverage.skipped[0].reason == "Python model"
        assert report.coverage.incomplete_reasons[0].kind == (
            PreflightIncompleteReasonKind.MISSING_LINEAGE
        )
        assert report.coverage.impacts_hidden == 2
        assert report.hidden_workspaces[0].name == "Finance"
        assert transport.calls[0].workspace_uid == "w1"

    def test_nulls_and_new_values_parse(self) -> None:
        raw = _report(
            verdict="BRAND_NEW",
            counts=None,
            base=None,
            head=None,
            coverage=None,
            findings=None,
            hiddenWorkspaces=None,
        )
        preflight, _, _ = _preflight({"preflightReport": raw})

        report = preflight.get_report(7)

        assert report.verdict == PreflightVerdict.UNKNOWN
        assert report.coverage is None and report.counts is None
        assert report.findings == [] and report.hidden_workspaces == []

    def test_the_generated_summary_is_neither_read_nor_exposed(self) -> None:
        preflight, transport, _ = _preflight({"preflightReport": _report()})

        report = preflight.get_report(7)

        fields = transport.calls[0].query.split()
        assert "summary" not in fields and "suggestions" not in fields
        assert not hasattr(report, "summary")

    def test_a_missing_report_raises_not_found(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport, _ = _transport(monkeypatch, [], FakeResponse(_error("NOT_FOUND")))

        with pytest.raises(AdminNotFoundException):
            PreflightClient(client=transport.client, transport=transport).get_report(7)

    def test_a_page_size_over_the_server_cap_sends_nothing(self) -> None:
        preflight, transport, _ = _preflight()

        with pytest.raises(ValueError):
            preflight.get_report(7, page_size=501)
        with pytest.raises(ValueError):
            preflight.list_reports("acme/analytics", 482, page_size=0)
        with pytest.raises(ValueError):
            preflight.trigger_and_wait(RUN, page_size=501)
        assert transport.calls == []


class TestPaging:
    def test_every_page_of_findings_and_impacts_is_read(self) -> None:
        first = _report(
            findings=_connection(
                [
                    _finding("f1", _connection([_impact("a"), _impact("b")], "i2")),
                    _finding("f2", _connection([_impact("d")])),
                ],
                "c1",
            )
        )
        second_findings = _connection([_finding("f3", _connection([_impact("e")], "i1"))], start=2)
        preflight, transport, _ = _preflight(
            {"preflightReport": first},
            {"preflightReport": {"findings": second_findings}},
            {
                "preflightReport": {
                    "findings": _connection([_finding("f1", _connection([_impact("c")]))])
                }
            },
            {
                "preflightReport": {
                    "findings": _connection([_finding("f3", _connection([_impact("f")]))])
                }
            },
        )

        report = preflight.get_report_for_pull_request(
            "acme/analytics", 482, workspace_uid="w1", page_size=2
        )

        assert [(f.id, [i.name for i in f.impacts]) for f in report.findings] == [
            ("f1", ["a", "b", "c"]),
            ("f2", ["d"]),
            ("f3", ["e", "f"]),
        ]
        by_id = {"key": {"reportId": 7}, "first": 2}
        assert [call.variables for call in transport.calls[1:]] == [
            {**by_id, "after": "c1"},
            {**by_id, "after": "i2", "previousFinding": None},
            {**by_id, "after": "i1", "previousFinding": "c1"},
        ]
        assert {call.workspace_uid for call in transport.calls} == {"w1"}

    @pytest.mark.parametrize(
        "field, attribute, node",
        [
            ("columnChanges", "column_changes", {"id": "x", "kind": "ADDED", "model": "m"}),
            ("modelChanges", "model_changes", {"id": "x", "kind": "DEPRECATED", "model": "m"}),
            ("failures", "failures", {"node": "m"}),
        ],
    )
    def test_the_other_lists_are_read_whole(
        self, field: str, attribute: str, node: Dict[str, Any]
    ) -> None:
        preflight, transport, _ = _preflight(
            {"preflightReport": _report(**{field: _connection([node], "n1")})},
            {"preflightReport": {field: _connection([node], "n2")}},
            {"preflightReport": {field: _connection([node])}},
        )

        report = preflight.get_report(7)

        assert len(getattr(report, attribute)) == 3
        assert [call.variables.get("after") for call in transport.calls] == [None, "n1", "n2"]

    def test_skipped_models_are_read_whole(self) -> None:
        coverage = {"skipped": _connection([{"model": "a"}], "s1")}
        preflight, transport, _ = _preflight(
            {"preflightReport": _report(coverage=coverage)},
            {"preflightReport": {"coverage": {"skipped": _connection([{"model": "b"}])}}},
        )

        report = preflight.get_report(7)

        assert report.coverage and [s.model for s in report.coverage.skipped] == ["a", "b"]
        assert transport.calls[1].variables["after"] == "s1"

    def test_a_page_without_a_next_cursor_raises_instead_of_truncating(self) -> None:
        findings = _connection([_finding("f1")])
        findings["pageInfo"] = {"hasNextPage": True, "endCursor": None}
        preflight, _, _ = _preflight({"preflightReport": _report(findings=findings)})

        with pytest.raises(ParadimeException, match="next cursor"):
            preflight.get_report(7)

    def test_impacts_of_another_finding_are_refused(self) -> None:
        findings = _connection([_finding("f1", _connection([_impact("a")], "i1"))])
        other = _connection([_finding("f9", _connection([_impact("z")]))])
        preflight, _, _ = _preflight(
            {"preflightReport": _report(findings=findings)},
            {"preflightReport": {"findings": other}},
        )

        with pytest.raises(ParadimeException, match="changed while it was read"):
            preflight.get_report(7)


def test_list_reports_pages_a_pull_request() -> None:
    def summary(report_id: int) -> Dict[str, Any]:
        return {
            "id": report_id,
            "runId": RUN,
            "headCommit": SHA,
            "verdict": "SAFE",
            "createdAt": "2026-12-01T10:00:00+00:00",
        }

    preflight, transport, _ = _preflight(
        {"preflightReports": _connection([summary(9), summary(8)], "r2")},
        {"preflightReports": _connection([summary(7)])},
    )

    reports = preflight.list_reports("acme/analytics", 482, workspace_uid="w1", page_size=2)
    assert transport.calls == []

    found = list(reports)
    assert [report.id for report in found] == [9, 8, 7]
    assert found[0].verdict == PreflightVerdict.SAFE and found[0].head_commit == SHA
    assert found[0].created_at == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    asked = {"repository": "acme/analytics", "pullRequestNumber": 482, "first": 2}
    assert [call.variables for call in transport.calls] == [
        {**asked, "after": None},
        {**asked, "after": "r2"},
    ]


class TestTrigger:
    def test_returns_the_stored_report(self) -> None:
        preflight, transport, _ = _preflight(_triggered(7, None))

        triggered = preflight.trigger(RUN, workspace_uid="w1")

        assert (triggered.run_id, triggered.report_id, triggered.job) == (RUN, 7, None)
        assert transport.calls[0].variables == {"input": {"runId": RUN}}
        assert transport.calls[0].workspace_uid == "w1"

    def test_returns_the_started_job(self) -> None:
        preflight, _, _ = _preflight(_triggered(None, _job("RUNNING")))

        triggered = preflight.trigger(RUN)

        assert triggered.report_id is None
        assert isinstance(triggered.job, AdminJob)
        assert triggered.job.kind == AdminJobKind.TRIGGER_PREFLIGHT

    def test_an_unfinished_run_conflicts(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport, _ = _transport(
            monkeypatch, [], FakeResponse(_error("CONFLICT", "The run has not finished."))
        )

        with pytest.raises(AdminConflictException, match="has not finished"):
            PreflightClient(client=transport.client, transport=transport).trigger_and_wait(RUN)


class TestTriggerAndWait:
    def test_waits_for_the_job_then_reads_its_report(self) -> None:
        preflight, transport, sleeps = _preflight(
            _triggered(None, _job("RUNNING")),
            {"adminJob": _job("RUNNING")},
            {"adminJob": DONE},
            {"preflightReport": _report()},
        )

        report = preflight.trigger_and_wait(RUN, poll_interval=3, workspace_uid="w1")

        assert report.markdown == "## Preflight\n\nBreaking"
        assert sleeps == [3]
        assert transport.calls[1].variables == {"jobId": "job-1"}
        assert "... on PreflightDiffResult {" in transport.calls[1].query
        assert transport.calls[3].variables["key"] == {"reportId": 7}
        assert {call.workspace_uid for call in transport.calls} == {"w1"}

    def test_a_stored_report_is_read_without_waiting(self) -> None:
        preflight, transport, sleeps = _preflight(
            _triggered(7, None), {"preflightReport": _report()}
        )

        assert preflight.trigger_and_wait(RUN).id == 7
        assert len(transport.calls) == 2 and sleeps == []

    def test_a_job_without_a_report_id_reads_the_runs_report(self) -> None:
        preflight, transport, _ = _preflight(
            _triggered(None, _job("QUEUED")),
            {"adminJob": _job("SUCCEEDED")},
            {"preflightReport": _report()},
        )

        assert preflight.trigger_and_wait(RUN).id == 7
        assert transport.calls[2].variables["key"] == {"runId": RUN}

    def test_a_failed_job_raises_with_the_run_and_the_reason(self) -> None:
        failure = {"code": "INTERNAL", "reason": "The analysis stopped."}
        preflight, _, _ = _preflight(
            _triggered(None, _job("RUNNING")), {"adminJob": _job("FAILED", failure=failure)}
        )

        with pytest.raises(PreflightFailedException) as exc_info:
            preflight.trigger_and_wait(RUN)

        error = exc_info.value
        assert str(error) == "INTERNAL: Preflight failed for run 91234: The analysis stopped."
        assert isinstance(error, AdminApiException) and error.code == ErrorCode.INTERNAL
        assert error.job.status == AdminJobStatus.FAILED
        assert pickle.loads(pickle.dumps(error)).job.id == "job-1"

    def test_a_timeout_says_preflight_is_still_running(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        clock = iter([0.0, 11.0])
        monkeypatch.setattr(jobs_client.time, "monotonic", lambda: next(clock))
        preflight, _, _ = _preflight(
            _triggered(None, _job("RUNNING")), {"adminJob": _job("RUNNING")}
        )

        with pytest.raises(PreflightTimeoutException, match="did not finish in 10s") as exc_info:
            preflight.trigger_and_wait(RUN, timeout=10)

        assert isinstance(exc_info.value, TimeoutError)
        assert exc_info.value.job.status == AdminJobStatus.RUNNING

    def test_a_job_the_key_cannot_see_stays_not_found(self) -> None:
        preflight, _, _ = _preflight(_triggered(None, _job("RUNNING")), {"adminJob": None})

        with pytest.raises(AdminNotFoundException):
            preflight.trigger_and_wait(RUN)


def test_preflight_replaces_lineage_diff_on_the_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("paradime.client.paradime_client.check_for_new_version", lambda: None)

    paradime = Paradime(api_endpoint="https://api.example.test/graphql", api_secret="prdm_wsp_x")

    assert isinstance(paradime.preflight, PreflightClient)
    assert not hasattr(paradime, "lineage_diff")
    assert importlib.util.find_spec("paradime.apis.lineage_diff") is None
