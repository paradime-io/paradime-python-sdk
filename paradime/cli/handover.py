import hashlib
import json
import os
import selectors
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

import click
from packaging.version import Version

from paradime.cli.contract import CONTRACT_VERSION, METADATA_COMMAND

WINDOWS = sys.platform == "win32"
MINIMUM_VERSION = Version("0.1.0")
METADATA_LIMIT = 65536
PROBE_SECONDS = 1.0
NEGATIVE_CACHE_SECONDS = 24 * 60 * 60
CTL_HINT = (
    "paradime-ctl comes with the Paradime desktop app. Install the app, "
    "or set PARADIME_CTL to the path of a paradime-ctl binary."
)


def program_path(path: Path) -> Path:
    if WINDOWS and path.name and path.suffix.lower() != ".exe":
        return path.with_name(path.name + ".exe")
    return path


def candidates() -> Iterator[Path]:
    override = Path(os.getenv("PARADIME_NATIVE", ""))
    if override.is_absolute():
        yield override
    try:
        package = distribution("paradime-native")
        yield Path(str(package.locate_file("paradime_native/bin/paradime")))
    except PackageNotFoundError:
        pass
    yield from path_candidates("paradime")


def path_candidates(name: str) -> Iterator[Path]:
    for entry in os.getenv("PATH", "").split(os.pathsep):
        directory = Path(entry)
        if directory.is_absolute():
            yield program_path(directory / name)


def private_primary_group(gid: int) -> bool:
    try:
        import grp
        import pwd

        user = pwd.getpwuid(os.getuid())
        if user.pw_uid == 0 or gid != user.pw_gid:
            return False
        group = grp.getgrgid(gid)
        return (
            group.gr_name == user.pw_name
            and all(member == user.pw_name for member in group.gr_mem)
            and not any(
                account.pw_gid == gid and account.pw_uid != user.pw_uid
                for account in pwd.getpwall()
            )
        )
    except (ImportError, KeyError, OSError, RuntimeError, MemoryError):
        return False


def trusted_entry(path: Path) -> bool:
    details = path.stat()
    if details.st_uid not in (0, os.getuid()) or details.st_mode & stat.S_IWOTH:
        return False
    return not details.st_mode & stat.S_IWGRP or private_primary_group(details.st_gid)


def trusted(path: Path) -> bool:
    return (
        path.is_absolute()
        and trusted_entry(path)
        and all(trusted_entry(parent) for parent in path.parents)
    )


def probe(native_path: Path) -> bytes:
    deadline = time.monotonic() + PROBE_SECONDS
    data = bytearray()
    if native_path.is_absolute():
        with subprocess.Popen(
            [native_path, METADATA_COMMAND],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={"PARADIME_CLI_DEPTH": "1"},
        ) as child:
            try:
                assert child.stdout is not None
                with selectors.DefaultSelector() as selector:
                    selector.register(child.stdout, selectors.EVENT_READ)
                    while len(data) <= METADATA_LIMIT and time.monotonic() < deadline:
                        if not selector.select(deadline - time.monotonic()):
                            break
                        chunk = os.read(child.stdout.fileno(), 8192)
                        if not chunk:
                            if child.wait(timeout=max(0, deadline - time.monotonic())) == 0:
                                return bytes(data)
                            break
                        data.extend(chunk)
            finally:
                if child.poll() is None:
                    child.kill()
    return b""


def compatible_version(native_path: Path) -> bool:
    if not trusted(native_path):
        return False
    info = native_path.stat()
    key = f"{native_path}:{info.st_mtime_ns}:{info.st_size}:{CONTRACT_VERSION}:{MINIMUM_VERSION}"
    digest = hashlib.sha256(os.fsencode(key)).hexdigest()
    cache = Path.home() / ".paradime" / "cache" / "native" / digest
    try:
        cached = cache.read_bytes()
        if cached == b"yes":
            return True
        if (
            cached == b"incompatible"
            and 0 <= time.time() - cache.stat().st_mtime < NEGATIVE_CACHE_SECONDS
        ):
            return False
    except OSError:
        pass
    compatible = check_metadata(native_path)
    if compatible is None:
        return False
    try:
        cache.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cache.parent, delete=False) as stream:
            stream.write(b"yes" if compatible else b"incompatible")
        os.replace(stream.name, cache)
    except OSError:
        pass
    return compatible


def check_metadata(native_path: Path) -> bool | None:
    try:
        metadata = json.loads(probe(native_path))
        if not isinstance(metadata, dict) or not all(
            isinstance(metadata.get(key), str) and metadata[key]
            for key in ("program", "contract_version", "version")
        ):
            return None
        contract = Version(metadata["contract_version"])
        version = Version(metadata["version"])
    except (ValueError, OSError, subprocess.TimeoutExpired, RecursionError):
        return None
    return (
        metadata["program"] == "paradime"
        and contract.major == Version(CONTRACT_VERSION).major
        and version >= MINIMUM_VERSION
    )


def launch(path: Path, args: list[str], env: dict[str, str]) -> None:
    if not path.is_absolute():
        raise ValueError("Expected an absolute program path")
    if WINDOWS:
        raise SystemExit(subprocess.run([path, *args], env=env).returncode)
    os.execve(path, [str(path), *args], env)


def main() -> None:
    depth = os.getenv("PARADIME_CLI_DEPTH")
    if not WINDOWS and not depth and sys.argv[1:] != [METADATA_COMMAND]:
        seen = set()
        for candidate in candidates():
            try:
                if not candidate.is_absolute() or not candidate.is_file():
                    continue
                native_path = candidate.resolve(strict=True)
                if (
                    native_path in seen
                    or native_path.samefile(sys.argv[0])
                    or not os.access(native_path, os.X_OK)
                    or not trusted(native_path)
                    or (native_path != candidate and not trusted(candidate.parent))
                ):
                    continue
                seen.add(native_path)
                with native_path.open("rb") as stream:
                    header = stream.read(4096)
                if header.startswith(b"#!") and any(
                    marker in header for marker in (b"paradime.cli", b"paradime-io", b"-m paradime")
                ):
                    continue
                if (
                    not depth
                    and native_path.is_absolute()
                    and compatible_version(native_path)
                    and trusted(native_path)
                ):
                    launch(
                        native_path,
                        sys.argv[1:],
                        {
                            **os.environ,
                            "PARADIME_SDK_PYTHON": sys.executable,
                            "PARADIME_CLI_DEPTH": "1",
                        },
                    )
            except (OSError, RuntimeError):
                continue
    from paradime.cli.cli import cli

    cli()


def dispatch(program: str, args: tuple[str, ...]) -> None:
    override = os.getenv("PARADIME_CTL")
    if override and not Path(override).is_absolute():
        raise click.ClickException("PARADIME_CTL must be an absolute path.")
    choices = (program_path(Path(override)),) if override else path_candidates(program)
    for ctl_path in choices:
        if not ctl_path.is_absolute() or not ctl_path.is_file() or not os.access(ctl_path, os.X_OK):
            continue
        try:
            launch(ctl_path, list(args), dict(os.environ))
        except OSError:
            pass
    click.echo(CTL_HINT, err=True)
    raise SystemExit(1)


class ForwardCommand(click.Command):
    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        ctx.params["args"] = tuple(args)
        return []


@click.command(cls=ForwardCommand, help="Manage agent sessions (needs paradime-ctl).")
def agent(args: tuple[str, ...]) -> None:
    return dispatch("paradime-ctl", args)
