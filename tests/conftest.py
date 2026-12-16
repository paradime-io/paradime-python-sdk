import click.testing
import pytest


@pytest.fixture
def terminal(monkeypatch):
    monkeypatch.setattr(click.testing._NamedTextIOWrapper, "isatty", lambda self: True)
