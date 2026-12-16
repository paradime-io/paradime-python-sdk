import hashlib
import json
import ntpath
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

from paradime.cli.contract import CONTRACT_VERSION, METADATA_COMMAND

WINDOWS = sys.platform == "win32"
MINIMUM_VERSION = Version("0.1.0")
METADATA_LIMIT = 65536
PROBE_SECONDS = 1.0
NEGATIVE_CACHE_SECONDS = 24 * 60 * 60
CTL_HINT = (
    "paradime-ctl ships with the Paradime ADE desktop app. Install the app, "
    "or set PARADIME_CTL to the path of a paradime-ctl binary."
)


def program_path(path: Path) -> Path:
    if WINDOWS and path.name and path.suffix.lower() != ".exe":
        return path.with_name(path.name + ".exe")
    return path


def same_program(first: Path, second: Path) -> bool:
    left, right = program_path(first), program_path(second)
    if WINDOWS and ntpath.normcase(str(left.resolve())) == ntpath.normcase(str(right.resolve())):
        return True
    return left.exists() and right.exists() and left.samefile(right)


def candidates() -> Iterator[Path]:
    override = Path(os.getenv("PARADIME_NATIVE", ""))
    if override.is_absolute():
        yield program_path(override)
    try:
        package = distribution("paradime-native")
        yield program_path(Path(str(package.locate_file("paradime_native/bin/paradime"))))
    except PackageNotFoundError:
        pass
    yield from path_candidates("paradime")


def path_candidates(name: str) -> Iterator[Path]:
    for entry in os.getenv("PATH", "").split(os.pathsep):
        directory = Path(entry)
        if directory.is_absolute():
            yield program_path(directory / name)


def trusted(path: Path) -> bool:
    if sys.platform == "win32":
        from paradime.cli.windows import trusted_owner

        return trusted_owner(path)
    details = path.stat()
    return details.st_uid in (0, os.getuid()) and not details.st_mode & 0o022


def system_environment() -> dict[str, str]:
    if sys.platform == "win32":
        return {"SYSTEMROOT": os.environ["SYSTEMROOT"]}
    return {}


def probe(native_path: Path) -> bytes:
    deadline = time.monotonic() + PROBE_SECONDS
    data = bytearray()
    if native_path.is_absolute():
        with subprocess.Popen(
            [native_path, METADATA_COMMAND],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={"PARADIME_CLI_DEPTH": "1", **system_environment()},
        ) as child:
            try:
                assert child.stdout is not None
                if sys.platform == "win32":
                    from paradime.cli.windows import read_pipe

                    result = read_pipe(child.stdout, deadline, METADATA_LIMIT)
                    return (
                        result
                        if child.wait(timeout=max(0, deadline - time.monotonic())) == 0
                        else b""
                    )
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
    if not depth and sys.argv[1:] != [METADATA_COMMAND]:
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
                    or same_program(native_path, Path(sys.argv[0]))
                    or not os.access(native_path, os.X_OK)
                    or not trusted(native_path)
                    or not trusted(native_path.parent)
                ):
                    continue
                seen.add(native_path)
                with native_path.open("rb") as stream:
                    header = stream.read(4096)
                if header.startswith(b"#!") and any(
                    marker in header for marker in (b"paradime.cli", b"paradime-io", b"-m paradime")
                ):
                    continue
                if not depth and native_path.is_absolute() and compatible_version(native_path):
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
    if override is not None and not Path(override).is_absolute():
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


@click.command(cls=ForwardCommand, help="Forward commands to paradime-ctl.")
def agent(args: tuple[str, ...]) -> None:
    return dispatch("paradime-ctl", args)
