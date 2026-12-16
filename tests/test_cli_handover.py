import json
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import pytest

SCRIPT = Path(sys.executable).with_name("paradime")
META = {"program": "paradime", "contract_version": "1.0", "version": "0.1.0"}
ARGS = ["bolt", "run", "two words", "--", "--json"]


@pytest.fixture
def environment(tmp_path):
    return {
        "HOME": str(tmp_path),
        "PATH": str(tmp_path),
        "PARADIME_NO_UPDATE_CHECK": "1",
        "PARADIME_DISABLE_VERSION_CHECK": "1",
    }


def executable(path, probe="", status=23):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(
        f"""#!{sys.executable}
import sys, json, os, time
if sys.argv[1:] == ['__paradime-metadata']:
    {probe or f'print({json.dumps(META)!r})'}
    sys.exit(0)
print(json.dumps([sys.argv[1:],os.getenv('PARADIME_SDK_PYTHON'),os.getenv('PARADIME_CLI_DEPTH')]))
sys.exit({status})
"""
    )
    path.chmod(0o755)
    return str(path)


def invoke(env, *args, module=False):
    command = [sys.executable, "-P", "-m", "paradime"] if module else [str(SCRIPT)]
    return subprocess.run([*command, *args], env=env, capture_output=True, text=True, timeout=8)


def test_module_and_depth_never_probe(tmp_path, environment):
    marker = tmp_path / "probed"
    environment["PARADIME_NATIVE"] = executable(
        tmp_path / "native", f"open({str(marker)!r},'w').close()"
    )
    for env, module in [
        (environment, True),
        (dict(environment, PARADIME_CLI_DEPTH="1"), False),
        (dict(environment, PARADIME_ROUTER_DEPTH="1"), False),
    ]:
        result = invoke(env, "--version", module=module)
        assert result.returncode == 0 and version("paradime-io") in result.stdout
        assert not marker.exists()


def test_discovery_order_and_original_arguments(tmp_path, environment):
    environment["PYTHONPATH"] = str(tmp_path)
    (tmp_path / "paradime_native-1.dist-info").mkdir()
    (tmp_path / "paradime_native-1.dist-info/METADATA").write_text(
        "Name: paradime-native\nVersion: 1\n"
    )
    paths = [
        tmp_path / "override",
        tmp_path / "paradime_native/bin/paradime",
        tmp_path / ".local/bin/paradime",
    ]
    for i, path in enumerate(paths):
        executable(path, status=20 + i)
    environment["PARADIME_NATIVE"] = str(paths[0])
    for i, path in enumerate(paths):
        result = invoke(environment, *ARGS)
        assert result.returncode == 20 + i, result.stderr
        assert json.loads(result.stdout) == [ARGS, sys.executable, "1"]
        path.unlink()


@pytest.mark.parametrize(
    "probe",
    [
        "print('bad')",
        "print('x'*1000000)",
        "time.sleep(12)",
        "sys.exit(1)",
        f"print({json.dumps(dict(META, contract_version='2.0'))!r})",
        f"print({json.dumps(dict(META, version='0.0.1'))!r})",
    ],
)
def test_incompatible_or_unresponsive_native_falls_back(environment, tmp_path, probe):
    environment["PARADIME_NATIVE"] = executable(tmp_path / "native", probe)
    result = invoke(environment, "--version")
    assert result.returncode == 0 and version("paradime-io") in result.stdout and not result.stderr


def test_ignore_self_and_path(tmp_path, environment):
    executable(tmp_path / "paradime")
    link = tmp_path / ".local/bin/paradime"
    link.parent.mkdir(parents=True)
    link.symlink_to(SCRIPT)
    environment["PARADIME_NATIVE"] = "paradime"
    assert invoke(environment, "--version").returncode == 0


def test_ctl_override_path_and_missing(environment, tmp_path):
    args = ["--help", "--", "two words", "--json"]
    for name in ("custom", "paradime-ctl"):
        path = tmp_path / name
        executable(path)
        if name == "custom":
            environment["PARADIME_CTL"] = str(path)
        result = invoke(environment, "agent", *args)
        assert result.returncode == 23 and json.loads(result.stdout)[0] == args
        environment.pop("PARADIME_CTL", None)
        path.unlink()
    result = invoke(environment, "agent", "session", "list")
    assert result.returncode == 1 and not result.stdout
    assert (
        result.stderr.strip()
        == "paradime-ctl ships with the Paradime ADE desktop app. Install the app, or set PARADIME_CTL to the path of a paradime-ctl binary."
    )


def test_custom_homebrew_prefix(environment, tmp_path):
    environment["HOMEBREW_PREFIX"] = str(tmp_path / "brew")
    executable(tmp_path / "brew/bin/paradime")
    result = invoke(environment, "version")
    assert result.returncode == 23


def test_no_colour_even_when_forced(environment):
    result = invoke(dict(environment, NO_COLOR="1", FORCE_COLOR="1"), "version", module=True)
    assert result.returncode == 0 and "\x1b" not in result.stdout + result.stderr


def test_safe_return_path(environment,tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path/"click.py").write_text("raise RuntimeError('shadowed')")
    result=invoke(environment,"--version",module=True)
    assert result.returncode==0,result.stderr
