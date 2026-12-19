"""Waits for Preflight on a finished Turbo CI run and posts its report on the pull request."""

import os

import requests

from paradime import Paradime
from paradime.apis.preflight.types import PreflightVerdict

paradime = Paradime(
    api_endpoint=os.environ["PARADIME_API_ENDPOINT"],
    api_key=os.environ["PARADIME_API_KEY"],
    api_secret=os.environ["PARADIME_API_SECRET"],
)

report = paradime.preflight.trigger_and_wait(int(os.environ["TURBO_CI_RUN_ID"]), timeout=1800)

repository = os.environ["GITHUB_REPOSITORY"]  # such as acme/analytics
pull_request_number = os.environ["PULL_REQUEST_NUMBER"]
requests.post(
    f"https://api.github.com/repos/{repository}/issues/{pull_request_number}/comments",
    headers={"Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}"},
    json={"body": report.markdown},
    timeout=30,
).raise_for_status()

for finding in report.findings:
    print(f"{finding.title}: {len(finding.impacts)} downstream assets")

if report.verdict == PreflightVerdict.BREAKING:
    raise SystemExit("Preflight found a breaking change.")
