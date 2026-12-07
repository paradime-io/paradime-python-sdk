import json
from enum import Enum
from typing import Any, Dict, List, Optional

from paradime.tools.pydantic import BaseModel, validator


class BoltRunState(str, Enum):
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    ERROR = "ERROR"
    FAILED = "FAILED"
    CANCELED = "CANCELED"
    SKIPPED = "SKIPPED"

    @classmethod
    def from_str(cls, value: str) -> Optional["BoltRunState"]:
        try:
            return BoltRunState(value)
        except ValueError:
            return None


class BoltDeferredSchedule(BaseModel):
    enabled: bool
    deferred_schedule_name: Optional[str]
    deferred_schedule_slug: Optional[str]
    defer_environment_slug: Optional[str] = None
    """Slug of the deferred-to environment, when the schedule defers to one instead of a schedule."""
    successful_run_only: bool


class BoltEnvironment(BaseModel):
    slug: str
    display_name: str
    is_default: bool


class BoltNotificationItem(BaseModel):
    channel: Optional[str]
    events: Optional[List[str]]
    template_slug: Optional[str]
    template_name: Optional[str]


class BoltNotifications(BaseModel):
    email_notifications: Optional[List[BoltNotificationItem]]
    slack_notifications: Optional[List[BoltNotificationItem]]
    ms_teams_notifications: Optional[List[BoltNotificationItem]]


class BoltSchedule(BaseModel):
    name: str
    slug: Optional[str]
    schedule: str
    owner: Optional[str]
    last_run_at: Optional[str]
    last_run_state: Optional[str]
    next_run_at: Optional[str]
    id: int
    uuid: str
    source: str
    suspended: bool
    deferred_schedule: Optional[BoltDeferredSchedule]
    turbo_ci: Optional[BoltDeferredSchedule]
    commands: Optional[List[str]]
    git_branch: Optional[str]
    slack_on: Optional[List[str]]
    slack_notify: Optional[List[str]]
    email_on: Optional[List[str]]
    email_notify: Optional[List[str]]
    notifications: Optional[BoltNotifications]


class BoltSchedules(BaseModel):
    schedules: List[BoltSchedule]
    total_count: int


class BoltScheduleInfo(BaseModel):
    name: str
    commands: List[str]
    schedule: str
    uuid: str
    source: str
    owner: Optional[str]
    latest_run_id: Optional[int]
    suspended: bool


class BoltCommand(BaseModel):
    id: int
    command: str
    start_dttm: str
    end_dttm: str
    stdout: str
    stderr: str
    return_code: Optional[int]


class BoltCommandArtifact(BaseModel):
    id: int
    path: str


class BoltRunGitInfo(BaseModel):
    branch: Optional[str]
    commit_hash: Optional[str]
    pull_request_id: Optional[str]


class BoltRun(BaseModel):
    id: int
    state: str
    actor: str
    actor_email: Optional[str]
    parent_schedule_run_id: Optional[int]
    start_dttm: str
    end_dttm: Optional[str]
    git_info: BoltRunGitInfo


class BoltScheduleRuns(BaseModel):
    ok: bool
    runs: List[BoltRun]


class BoltLogStream(str, Enum):
    STDOUT = "STDOUT"
    STDERR = "STDERR"


class BoltLogLine(BaseModel):
    stream: BoltLogStream
    line: str


class BoltCommandLogs(BaseModel):
    lines: List[BoltLogLine]
    cursor: str
    finished: bool


def _snake_to_camel(snake: str) -> str:
    head, *tail = snake.split("_")
    return head + "".join(part.title() for part in tail)


class BoltRunNodeExecution(BaseModel):
    """One dbt node's result from a command in a Bolt run."""

    command_id: Optional[int]
    invocation_id: Optional[str]
    dbt_version: Optional[str]
    unique_id: str
    resource_type: str
    status: str
    message: Optional[str]
    failures: Optional[int]
    thread_id: Optional[str]
    compile_started_at: Optional[str]
    compile_completed_at: Optional[str]
    execute_started_at: Optional[str]
    execute_completed_at: Optional[str]
    execution_time: Optional[float]
    adapter_response: Optional[Dict[str, Any]]
    schedule_slug: Optional[str]
    run_elapsed_time: Optional[float]
    generated_at: Optional[str]
    args: Optional[Dict[str, Any]]

    class Config:
        alias_generator = _snake_to_camel
        allow_population_by_field_name = True

    @validator("adapter_response", "args", pre=True)
    def _parse_json_string(cls, value: Any) -> Any:
        # The API sends these as JSON-encoded strings.
        if isinstance(value, str):
            return json.loads(value) if value else None
        return value


class BoltRunNodeExecutionsPage(BaseModel):
    node_executions: List[BoltRunNodeExecution]
    has_next_page: bool
    end_cursor: Optional[str]


class _BoltInputBase(BaseModel):
    """Base for ``create_schedule`` input models.

    Subclass fields use snake_case in Python and serialize to camelCase to
    match the GraphQL ``BoltScheduleInput`` shape.
    """

    class Config:
        alias_generator = _snake_to_camel
        allow_population_by_field_name = True


class BoltNotificationChannelInput(_BoltInputBase):
    """One notification target (a Slack channel, Teams channel, or email address)."""

    channel: str
    events: List[str]
    template_slug: Optional[str] = None
    team: Optional[str] = None


class BoltNotificationsInput(_BoltInputBase):
    """Notification routing for a Bolt schedule.

    Each list element is a separate channel; pass an empty list / omit to
    disable that transport.
    """

    email_notifications: Optional[List[BoltNotificationChannelInput]] = None
    slack_notifications: Optional[List[BoltNotificationChannelInput]] = None
    teams_notifications: Optional[List[BoltNotificationChannelInput]] = None


class BoltIncidentIoConfigInput(_BoltInputBase):
    """incident.io auto-incident config. ``visibility`` is required."""

    visibility: str
    status_id: Optional[str] = None
    status: Optional[str] = None
    type_id: Optional[str] = None
    type: Optional[str] = None
    mode: Optional[str] = None
    severity_id: Optional[str] = None
    severity: Optional[str] = None


class BoltPagerDutyConfigInput(_BoltInputBase):
    """PagerDuty auto-incident config."""

    from_email: str
    service_id: str
    service_name: str
    incident_type_display_name: str
    incident_type_name: str
    priority_id: Optional[str] = None
    priority_name: Optional[str] = None
    urgency: Optional[str] = None
    escalation_policy_id: Optional[str] = None
    escalation_policy_name: Optional[str] = None
    assignee_ids: Optional[List[str]] = None
    assignee_names: Optional[List[str]] = None


class BoltDatadogConfigInput(_BoltInputBase):
    """Datadog incident config."""

    severity: str
    severity_name: str
    customer_impacted: bool
    state: Optional[str] = None
    state_name: Optional[str] = None
    commander_user_id: Optional[str] = None
    commander_user_name: Optional[str] = None
    notification_handles: Optional[List[str]] = None


class BoltNewRelicConfigInput(_BoltInputBase):
    """New Relic incident config."""

    environment: str


class BoltIntegrationsInput(_BoltInputBase):
    """Third-party incident integrations fired on run failures.

    Each list element is one configured integration of that type.
    """

    incident_io: Optional[List[BoltIncidentIoConfigInput]] = None
    pagerduty: Optional[List[BoltPagerDutyConfigInput]] = None
    datadog: Optional[List[BoltDatadogConfigInput]] = None
    new_relic: Optional[List[BoltNewRelicConfigInput]] = None


class BoltSelfHealingConfigInput(_BoltInputBase):
    """Paradime self-healing agent config (auto-retry + Slack notice)."""

    enabled: bool
    slack_channel: Optional[str] = None
    agent_name: Optional[str] = None
    ms_teams_team: Optional[str] = None
    ms_teams_channel: Optional[str] = None


class BoltDeferredScheduleConfigInput(_BoltInputBase):
    """Shape shared by ``deferred_schedule`` (Slim CI) and ``turbo_ci``."""

    enabled: bool
    successful_run_only: bool
    deferred_schedule_name: Optional[str] = None
    """Deprecated alias for ``deferred_schedule_slug``. Carries a slug, not a display name."""
    deferred_schedule_slug: Optional[str] = None
    """Slug of the deferred-to schedule. Takes priority over ``deferred_schedule_name``."""
    defer_environment_slug: Optional[str] = None
    """Slug of a Bolt environment to defer to: the latest run of its schedules, Turbo CI
    schedules and this schedule itself excluded. Set this or a deferred schedule, not both."""


class BoltScheduleTriggerInput(_BoltInputBase):
    """Parent-schedule trigger — run this schedule when another finishes."""

    enabled: bool
    schedule_name: Optional[str] = None
    workspace_name: Optional[str] = None
    trigger_on: Optional[List[str]] = None


class BoltEnvironmentVariableInput(_BoltInputBase):
    """A single env-var override passed to the schedule's runtime."""

    key: str
    value: str


class BoltCommandConfigInput(_BoltInputBase):
    """One ad-hoc command with per-command settings (``triggerBoltRun`` ``commandConfigs``)."""

    command: str
    continue_on_error: Optional[bool] = None
    """Per-command override; ``None`` falls back to the run/schedule-level default."""
