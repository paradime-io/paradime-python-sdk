from inspect import signature

from click.testing import CliRunner


def separate_streams():
    if "mix_stderr" in signature(CliRunner).parameters:
        return CliRunner(mix_stderr=False)
    return CliRunner()
