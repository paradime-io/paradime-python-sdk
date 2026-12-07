from typing import List, Optional

from paradime.apis.admin.types import AdminInputModel, AdminModel, OpenEnum

SLACK_INSTALLATION_FIELDS = """
    status
    installUrl
    teamId
    teamName
    isReconnectRequired
    missingScopes
"""

ALERT_NOTIFICATIONS_FIELDS = """
    category
    slack {
        channelIds
        userIds
    }
    teams {
        webhookNames
    }
    email {
        isEnabled
        addresses
    }
    frequency
"""


class AlertCategory(OpenEnum):
    BOLT_SYSTEM = "BOLT_SYSTEM"
    UNKNOWN = "UNKNOWN"


class AlertFrequency(OpenEnum):
    DAILY = "DAILY"
    HOURLY = "HOURLY"
    EVERY_15_MINUTES = "EVERY_15_MINUTES"
    EVERY_OCCURRENCE = "EVERY_OCCURRENCE"
    UNKNOWN = "UNKNOWN"


class SlackInstallationStatus(OpenEnum):
    CONNECTED = "CONNECTED"
    PENDING_USER_ACTION = "PENDING_USER_ACTION"
    UNKNOWN = "UNKNOWN"


class SlackInstallation(AdminModel):
    status: SlackInstallationStatus
    install_url: Optional[str] = None
    team_id: Optional[str] = None
    team_name: Optional[str] = None
    is_reconnect_required: Optional[bool] = None
    missing_scopes: Optional[List[str]] = None


class SlackAlertDestination(AdminModel):
    channel_ids: List[str]
    user_ids: List[str]


class TeamsAlertDestination(AdminModel):
    webhook_names: List[str]


class EmailAlertDestination(AdminModel):
    is_enabled: Optional[bool] = None
    addresses: Optional[List[str]] = None


class AlertNotifications(AdminModel):
    category: AlertCategory
    slack: Optional[SlackAlertDestination] = None
    teams: Optional[TeamsAlertDestination] = None
    email: Optional[EmailAlertDestination] = None
    frequency: Optional[AlertFrequency] = None


class DisconnectSlackInput(AdminInputModel):
    team_id: Optional[str] = None


class SlackAlertDestinationInput(AdminInputModel):
    channel_ids: List[str] = []
    user_ids: List[str] = []


class TeamsAlertDestinationInput(AdminInputModel):
    webhook_names: List[str] = []


class EmailAlertDestinationInput(AdminInputModel):
    is_enabled: Optional[bool] = None
    addresses: Optional[List[str]] = None


class SetAlertNotificationsInput(AdminInputModel):
    category: AlertCategory
    slack: Optional[SlackAlertDestinationInput] = None
    teams: Optional[TeamsAlertDestinationInput] = None
    email: Optional[EmailAlertDestinationInput] = None
    frequency: Optional[AlertFrequency] = None
