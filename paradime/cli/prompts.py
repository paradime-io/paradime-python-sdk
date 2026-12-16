import sys

import click


def confirm(question: str) -> None:
    if sys.stdin.isatty() and sys.stderr.isatty():
        click.confirm(question, abort=True, err=True)
    else:
        raise click.UsageError("Pass --yes to confirm without a terminal.")


def request(label: str, flag: str, *, secret: bool = False, default: str | None = None) -> str:
    if sys.stdin.isatty() and sys.stderr.isatty():
        return str(
            click.prompt(label, hide_input=secret, default=default, show_default=False, err=True)
        )
    raise click.UsageError(f"Pass {flag} without a terminal.")
