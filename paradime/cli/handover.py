import hashlib
import json
import os
import selectors
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

import click
from packaging.version import Version

MINIMUM_VERSION = Version("0.1.0")
METADATA_LIMIT = 65536
PROBE_SECONDS = 1.0
CTL_HINT = (
    "paradime-ctl ships with the Paradime ADE desktop app. Install the app, "
    "or set PARADIME_CTL to the path of a paradime-ctl binary."
)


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
            yield directory / name


def trusted(path: Path) -> bool:
    details = path.stat()
    return details.st_uid in (0, os.getuid()) and not details.st_mode & 0o022


def probe(native_path: Path) -> bytes:
    deadline = time.monotonic() + PROBE_SECONDS
    data = bytearray()
    if native_path.is_absolute():
        with subprocess.Popen(
            [native_path, "__paradime-metadata"],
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
    if not trusted(native_path) or not trusted(native_path.parent):
        return False
    info = native_path.stat()
    key = f"{native_path}:{info.st_mtime_ns}:{info.st_size}:1:{MINIMUM_VERSION}"
    digest = hashlib.sha256(os.fsencode(key)).hexdigest()
    cache = Path.home() / ".paradime" / "cache" / "native" / digest
    try:
        cached = cache.read_bytes()
        if cached in (b"yes", b"no"):
            return cached == b"yes"
    except OSError:
        pass
    compatible = check_metadata(native_path)
    try:
        cache.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cache.parent, delete=False) as stream:
            stream.write(b"yes" if compatible else b"no")
        os.replace(stream.name, cache)
    except OSError:
        pass
    return compatible


def check_metadata(native_path: Path) -> bool:
    try:
        metadata = json.loads(probe(native_path))
        return (
            isinstance(metadata, dict)
            and metadata.get("program") == "paradime"
            and isinstance(metadata.get("contract_version"), str)
            and Version(metadata["contract_version"]).major == 1
            and isinstance(metadata.get("version"), str)
            and Version(metadata["version"]) >= MINIMUM_VERSION
        )
    except (ValueError, OSError, subprocess.TimeoutExpired, RecursionError):
        return False


def main() -> None:
    depth = os.getenv("PARADIME_CLI_DEPTH") or os.getenv("PARADIME_ROUTER_DEPTH")
    if not depth:
        seen = set()
        for candidate in candidates():
            try:
                if (
                    not candidate.is_absolute()
                    or not candidate.is_file()
                    or not trusted(candidate.parent)
                ):
                    continue
                native_path = candidate.resolve(strict=True)
                if (
                    native_path in seen
                    or native_path.samefile(sys.argv[0])
                    or not os.access(native_path, os.X_OK)
                    or not trusted(native_path)
                    or not trusted(native_path.parent)
                ):
                    continue
                seen.add(native_path)
                with native_path.open("rb") as stream:
                    header = stream.read(4096)
                if header.startswith(b"#!") and b"from paradime.cli" in header:
                    continue
                if not depth and native_path.is_absolute() and compatible_version(native_path):
                    os.execve(
                        native_path,
                        [str(native_path), *sys.argv[1:]],
                        {
                            **os.environ,
                            "PARADIME_SDK_PYTHON": sys.executable,
                            "PYTHONSAFEPATH": "1",
                            "PARADIME_CLI_DEPTH": "1",
                        },
                    )
            except (OSError, RuntimeError):
                continue
    from paradime.cli.cli import cli

    cli()


def dispatch(program: str, args: tuple[str, ...]) -> None:
    override = os.getenv("PARADIME_CTL")
    if override is not None and not Path(override).is_absolute():
        raise click.ClickException("PARADIME_CTL must be an absolute path.")
    choices = (Path(override),) if override else path_candidates(program)
    for ctl_path in choices:
        if not ctl_path.is_absolute() or not ctl_path.is_file() or not os.access(ctl_path, os.X_OK):
            continue
        try:
            os.execv(ctl_path, [ctl_path, *args])
        except OSError:
            pass
    click.echo(CTL_HINT, err=True)
    raise SystemExit(1)


class ForwardCommand(click.Command):
    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        ctx.params["args"] = tuple(args)
        return []


@click.command(cls=ForwardCommand, help="Forward commands to paradime-ctl.")
def agent(args: tuple[str, ...]) -> None:
    return dispatch("paradime-ctl", args)
