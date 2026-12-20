from datetime import datetime
from typing import Any, Dict, List, Optional

from paradime.apis.admin.jobs.types import AdminJob
from paradime.apis.admin.types import AdminModel, GitProvider, OpenEnum
from paradime.tools.pydantic import root_validator

IMPACT_FIELDS = """
    node
    column
    integration
    kind
    name
    severity
    confidence
    isPredicted
    isConfirmed
    path
    reason
    includes {
        node
        kind
        column
        severity
        confidence
        isConfirmed
        reason
    }
    owner
    viewersLast30Days
    url
"""

FINDING_FIELDS = """
    id
    changeId
    changeIds
    severity
    confidence
    title
    isConfirmed
    acceptedBy
    acceptedReason
"""

COLUMN_CHANGE_FIELDS = """
    id
    kind
    model
    column
    renamedTo
    alternative
    beforeExpression
    afterExpression
    beforeType
    afterType
    isWidening
    isContractEnforced
    confidence
    reason
    file
    line
"""

MODEL_CHANGE_FIELDS = """
    id
    kind
    model
    description
    confidence
    file
    line
"""

FAILURE_FIELDS = """
    node
    reason
    command
    changeIds
"""

SKIPPED_MODEL_FIELDS = """
    model
    reason
"""

COVERAGE_FIELDS = """
    modelsChanged
    modelsParsed
    modelsUnreadable
    snapshots {
        label
        ageHours
        isStale
    }
    missingSnapshots {
        label
    }
    hasUnknownIntegrations
    isCapped
    incompleteReasons {
        kind
        detail
    }
    impactsKeptPerFinding
    impactsHidden
    skippedReason
"""

REPORT_SUMMARY_FIELDS = """
    id
    runId
    headCommit
    verdict
    counts {
        breaking
        valueMayChange
        rowsMayChange
        unknown
        informational
        refactorsSuppressed
        downstreamAssets
    }
    pullRequest {
        provider
        repository
        number
    }
    createdAt
"""

REPORT_FIELDS = """
    id
    verdict
    counts {
        breaking
        valueMayChange
        rowsMayChange
        unknown
        informational
        refactorsSuppressed
        downstreamAssets
    }
    pullRequest {
        provider
        repository
        number
    }
    base {
        kind
        schedule
        environment
        runId
        commit
        branch
        finishedAt
        ageHours
        isStale
        fallbackReason
    }
    head {
        runId
        commit
        commands
    }
    url
    markdown
    hiddenWorkspaces {
        name
        impactCount
        consumerCount
    }
"""


class PreflightVerdict(OpenEnum):
    """
    What a report concludes overall. `INCOMPLETE` means something changed that could not be
    analysed, and `SKIPPED` that nothing was compared: neither means safe.
    """

    BREAKING = "BREAKING"
    VALUE_CHANGE = "VALUE_CHANGE"
    ROWS_CHANGE = "ROWS_CHANGE"
    SAFE = "SAFE"
    INCOMPLETE = "INCOMPLETE"
    SKIPPED = "SKIPPED"
    UNKNOWN = "UNKNOWN"


class PreflightSeverity(OpenEnum):
    """
    How much a change affects what reads it. `UNKNOWN` could not be analysed.
    """

    BREAKING = "BREAKING"
    VALUE_MAY_CHANGE = "VALUE_MAY_CHANGE"
    ROWS_MAY_CHANGE = "ROWS_MAY_CHANGE"
    UNKNOWN = "UNKNOWN"
    INFORMATIONAL = "INFORMATIONAL"
    SAFE = "SAFE"


class PreflightConfidence(OpenEnum):
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    UNKNOWN = "UNKNOWN"


class PreflightChangeKind(OpenEnum):
    REMOVED = "REMOVED"
    ADDED = "ADDED"
    RENAMED = "RENAMED"
    INPUTS_CHANGED = "INPUTS_CHANGED"
    CALCULATION_CHANGED = "CALCULATION_CHANGED"
    TYPE_CHANGED = "TYPE_CHANGED"
    ROWS_CHANGED = "ROWS_CHANGED"
    RELATION_MOVED = "RELATION_MOVED"
    MATERIALIZATION_CHANGED = "MATERIALIZATION_CHANGED"
    ACCESS_CHANGED = "ACCESS_CHANGED"
    VERSION_REMOVED = "VERSION_REMOVED"
    VERSION_CHANGED = "VERSION_CHANGED"
    MODEL_REMOVED = "MODEL_REMOVED"
    DEPRECATED = "DEPRECATED"
    CONTRACT_CHANGED = "CONTRACT_CHANGED"
    SOURCE_CHANGED = "SOURCE_CHANGED"
    SEED_CHANGED = "SEED_CHANGED"
    TESTS_CHANGED = "TESTS_CHANGED"
    DOCS_CHANGED = "DOCS_CHANGED"
    NOT_COMPILED = "NOT_COMPILED"
    UNPARSEABLE = "UNPARSEABLE"
    UNKNOWN = "UNKNOWN"


class PreflightBaseKind(OpenEnum):
    DEFERRED = "DEFERRED"
    PRODUCTION_SNAPSHOT = "PRODUCTION_SNAPSHOT"
    UNKNOWN = "UNKNOWN"


class PreflightIncompleteReasonKind(OpenEnum):
    TRUNCATED = "TRUNCATED"
    MISSING_LINEAGE = "MISSING_LINEAGE"
    INTEGRATIONS_UNKNOWN = "INTEGRATIONS_UNKNOWN"
    UNCOMPARED = "UNCOMPARED"
    CATALOG_COLUMNS = "CATALOG_COLUMNS"
    UNKNOWN = "UNKNOWN"


class PreflightModel(AdminModel):
    @root_validator(pre=True)
    def _defaults_for_nulls(cls, values: Dict[str, Any]) -> Dict[str, Any]:
        return {name: value for name, value in values.items() if value is not None}


class PreflightCounts(PreflightModel):
    """
    Findings by their own severity. `downstream_assets` includes the assets in workspaces the API
    key cannot read.
    """

    breaking: Optional[int] = None
    value_may_change: Optional[int] = None
    rows_may_change: Optional[int] = None
    unknown: Optional[int] = None
    informational: Optional[int] = None
    refactors_suppressed: Optional[int] = None
    downstream_assets: Optional[int] = None


class PreflightPullRequest(PreflightModel):
    provider: Optional[GitProvider] = None
    repository: str
    number: int


class PreflightBase(PreflightModel):
    """
    What the pull request was compared with.
    """

    kind: PreflightBaseKind
    schedule: Optional[str] = None
    environment: Optional[str] = None
    run_id: Optional[int] = None
    commit: Optional[str] = None
    branch: Optional[str] = None
    finished_at: Optional[datetime] = None
    age_hours: Optional[float] = None
    is_stale: Optional[bool] = None
    fallback_reason: Optional[str] = None


class PreflightHead(PreflightModel):
    """
    The pull request's Turbo CI run.
    """

    run_id: int
    commit: Optional[str] = None
    commands: List[str] = []


class PreflightIncludedAsset(PreflightModel):
    """
    An integration asset folded into the impact it feeds.
    """

    node: str
    kind: Optional[str] = None
    column: Optional[str] = None
    severity: Optional[PreflightSeverity] = None
    confidence: Optional[PreflightConfidence] = None
    is_confirmed: Optional[bool] = None
    reason: Optional[str] = None


class PreflightImpact(PreflightModel):
    """
    One downstream asset a change reaches, in the API key's workspace.
    """

    node: str
    column: Optional[str] = None
    integration: Optional[str] = None
    kind: Optional[str] = None
    name: Optional[str] = None
    severity: Optional[PreflightSeverity] = None
    confidence: Optional[PreflightConfidence] = None
    is_predicted: Optional[bool] = None
    is_confirmed: Optional[bool] = None
    path: List[str] = []
    reason: Optional[str] = None
    includes: List[PreflightIncludedAsset] = []
    owner: Optional[str] = None
    viewers_last_30_days: Optional[int] = None
    url: Optional[str] = None


class PreflightFinding(PreflightModel):
    """
    A change and every downstream asset it reaches.
    """

    id: str
    change_id: Optional[str] = None
    change_ids: List[str] = []
    severity: Optional[PreflightSeverity] = None
    confidence: Optional[PreflightConfidence] = None
    title: Optional[str] = None
    is_confirmed: Optional[bool] = None
    accepted_by: Optional[str] = None
    accepted_reason: Optional[str] = None
    impacts: List[PreflightImpact] = []


class PreflightColumnChange(PreflightModel):
    """
    A change to one column of a changed model.
    """

    id: str
    kind: PreflightChangeKind
    model: str
    column: Optional[str] = None
    renamed_to: Optional[str] = None
    alternative: Optional[str] = None
    before_expression: Optional[str] = None
    after_expression: Optional[str] = None
    before_type: Optional[str] = None
    after_type: Optional[str] = None
    is_widening: Optional[bool] = None
    is_contract_enforced: Optional[bool] = None
    confidence: Optional[PreflightConfidence] = None
    reason: Optional[str] = None
    file: Optional[str] = None
    line: Optional[int] = None


class PreflightModelChange(PreflightModel):
    """
    A change to a model as a whole.
    """

    id: str
    kind: PreflightChangeKind
    model: str
    description: Optional[str] = None
    confidence: Optional[PreflightConfidence] = None
    file: Optional[str] = None
    line: Optional[int] = None


class PreflightFailure(PreflightModel):
    """
    A node that failed in the pull request's own Turbo CI run.
    """

    node: str
    reason: Optional[str] = None
    command: Optional[str] = None
    change_ids: List[str] = []


class PreflightSkippedModel(PreflightModel):
    """
    A changed model Preflight did not analyse.
    """

    model: str
    reason: Optional[str] = None


class PreflightSnapshot(PreflightModel):
    """
    A lineage snapshot the analysis read.
    """

    label: str
    age_hours: Optional[float] = None
    is_stale: Optional[bool] = None


class PreflightMissingSnapshot(PreflightModel):
    """
    A lineage source the analysis could not read.
    """

    label: str


class PreflightIncompleteReason(PreflightModel):
    kind: PreflightIncompleteReasonKind
    detail: Optional[str] = None


class PreflightCoverage(PreflightModel):
    """
    What the analysis covered, and what kept it from being complete.

    `impacts_kept_per_finding` is set when Paradime stored only that many impacts per finding of a
    very large report; the counts still describe every impact.
    """

    models_changed: Optional[int] = None
    models_parsed: Optional[int] = None
    models_unreadable: Optional[int] = None
    skipped: List[PreflightSkippedModel] = []
    snapshots: List[PreflightSnapshot] = []
    missing_snapshots: List[PreflightMissingSnapshot] = []
    has_unknown_integrations: Optional[bool] = None
    is_capped: Optional[bool] = None
    incomplete_reasons: List[PreflightIncompleteReason] = []
    impacts_kept_per_finding: Optional[int] = None
    impacts_hidden: Optional[int] = None
    skipped_reason: Optional[str] = None


class PreflightHiddenWorkspace(PreflightModel):
    """
    A dbt Mesh workspace the report reaches that the API key cannot read.
    """

    name: Optional[str] = None
    impact_count: Optional[int] = None
    consumer_count: Optional[int] = None


class PreflightReport(PreflightModel):
    """
    A whole Preflight report. Its lists are complete: every page was read.

    `url` opens the Turbo CI run in Paradime, and `markdown` is the report as the pull request
    comment shows it.
    """

    id: int
    verdict: PreflightVerdict
    counts: Optional[PreflightCounts] = None
    pull_request: Optional[PreflightPullRequest] = None
    base: Optional[PreflightBase] = None
    head: Optional[PreflightHead] = None
    url: Optional[str] = None
    markdown: Optional[str] = None
    findings: List[PreflightFinding] = []
    column_changes: List[PreflightColumnChange] = []
    model_changes: List[PreflightModelChange] = []
    failures: List[PreflightFailure] = []
    coverage: Optional[PreflightCoverage] = None
    hidden_workspaces: List[PreflightHiddenWorkspace] = []


class PreflightReportSummary(PreflightModel):
    """
    A report without its findings, as a pull request's history lists it.
    """

    id: int
    run_id: Optional[int] = None
    head_commit: Optional[str] = None
    verdict: PreflightVerdict
    counts: Optional[PreflightCounts] = None
    pull_request: Optional[PreflightPullRequest] = None
    created_at: Optional[datetime] = None


class PreflightTrigger(PreflightModel):
    """
    What triggering a run returned: the id of the report already stored for it, or the job
    making one.
    """

    run_id: int
    report_id: Optional[int] = None
    job: Optional[AdminJob] = None
