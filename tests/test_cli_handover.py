import json
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path

import pytest

SCRIPT = Path(sys.executable).with_name("paradime")
META = {"program": "paradime", "contract_version": "1.0", "version": "0.1.0"}
ARGS = ["bolt", "run", "two words", "--", "--json"]


@pytest.fixture
def tmp_path():
    """Native discovery rejects shared temporary directories, including sticky /tmp."""
    base = Path.home() / "tmp"
    base.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=base) as directory:
        yield Path(directory)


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
        tmp_path / "paradime",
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
    link = tmp_path / "paradime"
    link.parent.mkdir(parents=True, exist_ok=True)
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
        == "paradime-ctl comes with the Paradime desktop app. Install the app, or set PARADIME_CTL to the path of a paradime-ctl binary."
    )


def test_no_fixed_probes(environment, tmp_path):
    environment["HOMEBREW_PREFIX"] = str(tmp_path / "brew")
    executable(tmp_path / "brew/bin/paradime")
    result = invoke(environment, "version")
    assert result.returncode == 0


def test_no_colour_even_when_forced(environment):
    result = invoke(dict(environment, NO_COLOR="1", FORCE_COLOR="1"), "version", module=True)
    assert result.returncode == 0 and "\x1b" not in result.stdout + result.stderr


def test_safe_return_path(environment, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "click.py").write_text("raise RuntimeError('shadowed')")
    result = invoke(environment, "--version", module=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "response",
    [f"print({json.dumps(dict(META, version='0.0.1'))!r})", f"print({json.dumps(META)!r})"],
)
def test_probe_cache_and_scrubbing(environment, tmp_path, response):
    marker = tmp_path / "record"
    path = tmp_path / "paradime"
    environment.update(PARADIME_API_SECRET="secret", API_KEY="secret", OTHER_TOKEN="secret")
    executable(path, f"open({str(marker)!r},'a').write(str(dict(os.environ))+'\\n'); {response}")
    for _ in range(2):
        invoke(environment, "--version")
    assert len(marker.read_text().splitlines()) == 1
    assert "secret" not in marker.read_text()
    path.write_text(path.read_text() + "\n")
    invoke(environment, "--version")
    assert len(marker.read_text().splitlines()) == 2


@pytest.mark.parametrize("location", ["file", "folder"])
def test_unsafe_permissions_skip_probe(environment, tmp_path, location):
    folder = tmp_path / "bin"
    marker = tmp_path / "record"
    path = folder / "paradime"
    environment["PARADIME_NATIVE"] = executable(path, f"open({str(marker)!r},'w').close()")
    (folder if location == "folder" else path).chmod(0o777)
    invoke(environment, "--version")
    assert not marker.exists()


def test_relative_ctl_is_rejected(environment, tmp_path, monkeypatch):
    executable(tmp_path / "paradime-ctl")
    monkeypatch.chdir(tmp_path)
    result = invoke(dict(environment, PARADIME_CTL="./paradime-ctl"), "agent", "list")
    assert result.returncode != 23 and "PARADIME_CTL" in result.stderr


def test_local_ctl_is_ignored(environment, tmp_path, monkeypatch):
    executable(tmp_path / "paradime-ctl")
    monkeypatch.chdir(tmp_path)
    result = invoke(dict(environment, PATH=":.:"), "agent", "list")
    assert result.returncode == 1 and "comes with" in result.stderr


def test_windows_runs_sdk_without_native_discovery(monkeypatch, tmp_path, capsys):
    from paradime.cli import handover

    def forbidden():
        pytest.fail("Windows must not inspect native candidates")

    monkeypatch.setattr(handover, "WINDOWS", True)
    monkeypatch.setenv("PARADIME_NATIVE", executable(tmp_path / "other" / "paradime.exe"))
    monkeypatch.setenv("PATH", str(tmp_path / "other"))
    monkeypatch.delenv("PARADIME_CLI_DEPTH", raising=False)
    monkeypatch.setattr(sys, "argv", ["paradime", "--version"])
    monkeypatch.setattr(handover, "candidates", forbidden)
    with pytest.raises(SystemExit) as status:
        handover.main()
    assert status.value.code == 0
    assert version("paradime-io") in capsys.readouterr().out


def test_windows_ctl_returns_child_status(monkeypatch, tmp_path):
    from paradime.cli import handover

    monkeypatch.setattr(handover, "WINDOWS", True)
    executable(tmp_path / "paradime-ctl.exe", status=42)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.delenv("PARADIME_CTL", raising=False)
    with pytest.raises(SystemExit) as status:
        handover.dispatch("paradime-ctl", ("session", "list"))
    assert status.value.code == 42


def test_only_cli_depth_suppresses_handover(tmp_path, environment):
    executable(tmp_path / "paradime")
    result = invoke(dict(environment, PARADIME_ROUTER_DEPTH="1"), "--version")
    assert result.returncode == 23


@pytest.mark.parametrize(
    "header", ["from paradime.cli.cli import cli", "import paradime.cli.handover"]
)
def test_another_shim_is_never_probed(environment, tmp_path, header):
    marker = tmp_path / "executed"
    path = tmp_path / "paradime"
    path.write_text(f"#!{sys.executable}\nopen({str(marker)!r},'w').close()\n{header}\n")
    path.chmod(0o755)
    assert invoke(environment, "--version").returncode == 0
    assert not marker.exists()


def test_probe_cannot_consume_child_input(environment, tmp_path):
    path = tmp_path / "paradime"
    executable(path, f"assert sys.stdin.read()==''; print({json.dumps(META)!r})")
    path.write_text(path.read_text().replace("sys.exit(23)", "print(sys.stdin.read())"))
    result = subprocess.run(
        [str(SCRIPT), "login"],
        env=environment,
        input="answer\n",
        text=True,
        capture_output=True,
        timeout=8,
    )
    assert result.returncode == 0 and "answer" in result.stdout


@pytest.mark.parametrize("folder", [True, False])
def test_untrusted_owner_never_probed(tmp_path, environment, monkeypatch, folder):
    from types import SimpleNamespace

    from paradime.cli import handover

    path = tmp_path / "paradime"
    executable(path)
    rejected = path.parent if folder else path
    original = Path.stat

    def stat(target, *args, **kwargs):
        actual = original(target, *args, **kwargs)
        if target == rejected:
            return SimpleNamespace(st_uid=99999999, st_mode=actual.st_mode)
        return actual

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(handover, "probe", lambda path: pytest.fail("unsafe probe"))
    assert not handover.compatible_version(path)


@pytest.mark.parametrize("inherited", [None, "caller"])
def test_handover_preserves_python_path_policy(environment, tmp_path, inherited):
    path = tmp_path / "paradime"
    executable(path)
    path.write_text(
        path.read_text().replace("sys.exit(23)", "print(repr(os.getenv('PYTHONSAFEPATH')))")
    )
    if inherited is not None:
        environment["PYTHONSAFEPATH"] = inherited
    result = invoke(environment, "version")
    assert result.returncode == 0
    assert result.stdout.splitlines()[-1] == repr(inherited)


def test_slow_first_probe_recovers(environment, tmp_path):
    marker = tmp_path / "attempted"
    executable(
        tmp_path / "paradime",
        f"if not os.path.exists({str(marker)!r}):\n        open({str(marker)!r},'w').close()\n        time.sleep(10)\n    print({json.dumps(META)!r})",
    )
    assert invoke(environment, "--version").returncode == 0
    assert marker.exists()
    assert invoke(environment, "--version").returncode == 23


@pytest.mark.parametrize(
    "failure",
    [OSError("cannot launch"), subprocess.TimeoutExpired("test", 1), b"", b"bad", b"{}", b"null"],
)
def test_transient_probe_result_is_not_cached(monkeypatch, tmp_path, failure):
    from paradime.cli import handover

    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "native"
    path.touch()
    replies = iter([failure, json.dumps(META).encode()])

    def probe(path):
        value = next(replies)
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(handover, "probe", probe)
    assert not handover.compatible_version(path)
    assert handover.compatible_version(path)


def test_negative_cache_expires_after_one_day(monkeypatch, tmp_path):
    from paradime.cli import handover

    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "native"
    path.touch()
    replies = iter([dict(META, contract_version="2.0"), META])
    monkeypatch.setattr(handover, "probe", lambda path: json.dumps(next(replies)).encode())
    assert not handover.compatible_version(path)
    (cached,) = (tmp_path / ".paradime/cache/native").iterdir()
    stamp = cached.stat().st_mtime
    monkeypatch.setattr(handover.time, "time", lambda: stamp + 86399)
    assert not handover.compatible_version(path)
    monkeypatch.setattr(handover.time, "time", lambda: stamp + 86400)
    assert handover.compatible_version(path)


def test_empty_ctl_override_uses_path(environment, tmp_path):
    executable(tmp_path / "paradime-ctl")
    result = invoke(dict(environment, PARADIME_CTL=""), "agent", "session", "list")
    assert result.returncode == 23, result.stderr
    assert json.loads(result.stdout)[0] == ["session", "list"]


@pytest.mark.parametrize("members", [[], ["owner"]])
def test_private_group_install_is_trusted(tmp_path, monkeypatch, members):
    import grp
    import pwd
    from types import SimpleNamespace

    from paradime.cli import handover

    folder = tmp_path / "bin"
    path = folder / "paradime"
    executable(path)
    for target in (path, folder):
        target.chmod(0o775)
    gid = path.stat().st_gid
    monkeypatch.setenv("HOME", str(tmp_path))
    me = SimpleNamespace(pw_name="owner", pw_uid=1001, pw_gid=gid)
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: me)
    monkeypatch.setattr(pwd, "getpwall", lambda: [me])
    monkeypatch.setattr(
        grp, "getgrgid", lambda gid: SimpleNamespace(gr_name="owner", gr_mem=members)
    )
    assert handover.compatible_version(path)
    members.append("other")
    assert not handover.compatible_version(path)


@pytest.mark.parametrize(
    "mode,primary,name,members",
    [
        (0o775, True, "owner", ["other"]),
        (0o775, True, "owner", ["owner", "other"]),
        (0o775, True, "shared", []),
        (0o775, False, "owner", []),
        (0o777, True, "owner", []),
        (0o757, True, "owner", []),
        (0o775, True, None, []),
    ],
)
def test_unsafe_install_is_refused(tmp_path, monkeypatch, mode, primary, name, members):
    import grp
    import pwd
    from types import SimpleNamespace

    from paradime.cli import handover

    path = tmp_path / "native"
    path.touch()
    path.chmod(mode)
    gid = path.stat().st_gid

    def lookup(group_id):
        if name is None:
            raise KeyError(group_id)
        return SimpleNamespace(gr_name=name, gr_mem=members)

    monkeypatch.setattr(
        pwd,
        "getpwuid",
        lambda uid: SimpleNamespace(
            pw_name="owner", pw_uid=1001, pw_gid=gid if primary else gid + 1
        ),
    )
    monkeypatch.setattr(grp, "getgrgid", lookup)
    assert not handover.trusted_entry(path)


@pytest.mark.parametrize(
    "reason", ["other-primary", "root", "missing-user", "lookup-error", "memory-error"]
)
def test_private_group_requires_exclusive_primary_gid(tmp_path, monkeypatch, reason):
    import grp
    import pwd
    from types import SimpleNamespace

    from paradime.cli import handover

    path = tmp_path / "native"
    path.touch()
    path.chmod(0o775)
    uid = 0 if reason == "root" else 1001
    gid = 0 if reason == "root" else path.stat().st_gid
    name = "root" if reason == "root" else "owner"
    me = SimpleNamespace(pw_uid=uid, pw_gid=gid, pw_name=name)

    def user_lookup(user_id):
        if reason == "missing-user":
            raise KeyError(user_id)
        return me

    def accounts():
        if reason == "memory-error":
            raise MemoryError
        if reason == "lookup-error":
            raise RuntimeError("unavailable")
        return [
            me,
            SimpleNamespace(pw_uid=4242, pw_gid=gid if reason == "other-primary" else gid + 1),
        ]

    monkeypatch.setattr(pwd, "getpwuid", user_lookup)
    monkeypatch.setattr(pwd, "getpwall", accounts)
    monkeypatch.setattr(grp, "getgrgid", lambda group_id: SimpleNamespace(gr_name=name, gr_mem=[]))
    if reason == "root":
        monkeypatch.setattr(handover.os, "getuid", lambda: 0)
        path = SimpleNamespace(stat=lambda: SimpleNamespace(st_uid=0, st_gid=0, st_mode=0o775))
    assert not handover.trusted_entry(path)


@pytest.mark.parametrize("mode", [0o777, 0o1777])
def test_untrusted_grandparent_prevents_handover(tmp_path, environment, mode):
    top = tmp_path / "top"
    path = top / "bin" / "paradime"
    marker = tmp_path / "probed"
    environment["PARADIME_NATIVE"] = executable(path, f"open({str(marker)!r},'w').close()")
    path.parent.chmod(0o755)
    top.chmod(mode)
    result = invoke(environment, "--version")
    assert result.returncode == 0 and version("paradime-io") in result.stdout
    assert not marker.exists()


def test_cached_binary_loses_trust_when_ancestor_changes(tmp_path, environment):
    path = tmp_path / "top" / "nested" / "bin" / "paradime"
    environment["PARADIME_NATIVE"] = executable(path)
    assert invoke(environment, "--version").returncode == 23
    (tmp_path / "top").chmod(0o777)
    assert invoke(environment, "--version").returncode == 0
