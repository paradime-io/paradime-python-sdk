from paradime.apis.admin.exception import AdminApiException, AdminJobTimeoutException


class PreflightFailedException(AdminApiException):
    """
    Preflight started for a run and failed. ``code`` says how, and ``job`` is the failed job.
    """


class PreflightTimeoutException(AdminJobTimeoutException):
    """
    Preflight did not finish in time. It keeps running: trigger the same run again to wait for
    the same job. ``job`` is its last state.
    """
