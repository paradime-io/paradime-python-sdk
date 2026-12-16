import ast
import inspect
import io
import json
import os
import re
import runpy
import subprocess
import sys
import tokenize
import tomllib
from collections import Counter, defaultdict
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import click
import pytest
from click.testing import CliRunner

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
NAMES = "script dependencies grammar aliases handover module agent output colour permissions reader environment prompts comments rules ledger baseline".split()
CHECKS = {f"R{i}": name for i, name in enumerate(NAMES, 1)}
CHECKS["R19"] = "metadata_contract"
CHECKS["R20"] = "json_defaults"
CHECKS["R21"] = "credential_exits"
CHECKS["R22"] = "interrupt_exits"


@pytest.mark.parametrize("rule", CHECKS)
def test_real(rule):
    errors = globals()[CHECKS[rule]](ROOT)
    allowed = json.loads((HERE / "baseline.json").read_text()).get(rule, [])
    assert sorted(errors) == sorted(allowed)


@pytest.mark.parametrize("rule", CHECKS)
def test_planted(rule):
    check = globals()[CHECKS[rule]]
    fixtures = HERE / "fixtures" / rule
    assert not check(fixtures / "good")
    violations = check(fixtures / "bad")
    if rule == "R11":
        assert "personal_credentials_enabled must exclude scoped runs" in violations
    assert len(violations) == {
        "R3": 5,
        "R5": 14,
        "R19": 4,
        "R20": 3,
        "R22": 3,
        "R21": 3,
        "R11": 14,
        "R12": 4,
        "R13": 9,
        "R8": 7,
        "R7": 4,
        "R10": 5,
        "R15": 2,
        "R16": 3,
    }.get(rule, 1)


def project(root):
    return tomllib.loads((root / "pyproject.toml").read_text())["project"]


def script(root):
    target = project(root).get("scripts", {}).get("paradime", "")
    return [] if re.fullmatch(r"paradime(?:\.\w+)+:\w+", target) else ["missing SDK script"]


def dependencies(root):
    errors = [dep for dep in project(root)["dependencies"] if "paradime" in dep.lower()]
    for path, owner, name, node, guards in calls(root):
        text = ast.unparse(node).lower()
        if (
            "install" in text
            and "paradime" in text
            and name.split(".")[-1]
            in ("run", "call", "Popen", "check_call", "check_output", "system", "install")
        ):
            errors.append(f"{path} {text}")
    return errors


@cache
def commands(root):
    if root == ROOT:
        from paradime.cli.cli import cli
    else:
        cli = runpy.run_path(str(root / "cli.py.txt"))["cli"]
    found = {}

    def walk(command, path):
        children = getattr(command, "commands", {})
        if (
            hasattr(command, "legacy_command")
            and command.legacy_command.hidden
            and not hasattr(command.legacy_command, "commands")
        ):
            found[path] = command.legacy_command
        elif not children or getattr(command, "invoke_without_command", False):
            found[path] = command
        for name, child in children.items():
            walk(child, f"{path} {name}".strip())

    walk(cli, "")
    return found


VERBS = set(
    "check connect create deactivate delete disconnect download get import list login logout migrate push put refresh rename retry reveal run set show status suspend sync test trigger unsuspend update verify wait".split()
)


def grammar(root):
    legacy = json.loads((HERE / "aliases.json").read_text())
    errors = []
    tree = commands(root)
    for path, cmd in tree.items():
        if path in ("", "version", "agent", "dinoai") or (
            path == "__paradime-metadata" and cmd.hidden
        ):
            continue
        if (
            path.startswith("run ")
            and path in legacy
            and any(
                other is cmd and name.startswith("integration ") for name, other in tree.items()
            )
        ):
            continue
        verb = {
            "login": "auth login",
            "bolt artifact": "bolt artifact download",
            "admin usage": "admin usage show",
            "admin setup-status": "admin setup-status show",
        }.get(path)
        if verb in tree and (path == "login" or tree[verb].callback is cmd.callback):
            continue
        if (
            not re.fullmatch(r"[a-z][a-z0-9-]*( [a-z][a-z0-9-]*)+", path)
            or (path not in legacy and path.split()[-1] not in VERBS)
            or path.startswith("run ")
            or path in ("bolt artifact", "admin usage", "admin setup-status")
        ):
            errors.append(path)
    return errors


def options(cmd):
    return sorted(flag for p in cmd.params for flag in p.opts + p.secondary_opts)


def aliases(root):
    table = json.loads((root / "tests/architecture/aliases.json").read_text())
    tree = commands(root)
    errors = []
    for path, flags in table.items():
        if path not in tree or not callable(tree[path].callback):
            errors.append(path)
        else:
            for param in tree[path].params:
                if param.required and not set(param.opts).intersection(flags):
                    errors.append(f"{path} requires {param.name}")
            errors.extend(f"{path} {flag}" for flag in set(flags) - set(options(tree[path])))
    return errors


@cache
def source_trees(root):
    return {
        str(file.relative_to(root)).removesuffix(".txt"): ast.parse(file.read_text())
        for file in sorted((root / "paradime").rglob("*.py" if root == ROOT else "*.py.txt"))
    }


@cache
def nodes(root):
    found = []
    for path, tree in source_trees(root).items():

        def visit(node, owner="", guards=()):
            if isinstance(node, ast.FunctionDef):
                owner = node.name
            if isinstance(node, (ast.Call, ast.Subscript)):
                found.append((path, owner, node, guards))
            if isinstance(node, ast.If):
                for child in node.body:
                    visit(child, owner, guards + (ast.unparse(node.test),))
                for child in node.orelse:
                    visit(child, owner, guards)
                visit(node.test, owner, guards)
            else:
                for child in ast.iter_child_nodes(node):
                    visit(child, owner, guards)

        visit(tree)
    return found


def calls(root):
    for path, owner, node, guards in nodes(root):
        if isinstance(node, ast.Call):
            yield path, owner, ast.unparse(node.func), node, guards


def handover_source_errors(root):
    source = root / "paradime/cli" / ("handover.py" if root == ROOT else "sample.py.txt")
    functions = {
        node.name: node
        for node in ast.parse(source.read_text()).body
        if isinstance(node, ast.FunctionDef)
    }
    errors = []
    required = {
        "private_primary_group": {
            "user.pw_uid == 0",
            "gid != user.pw_gid",
            "group.gr_name == user.pw_name",
            "all((member == user.pw_name for member in group.gr_mem))",
            "not any((account.pw_gid == gid and account.pw_uid != user.pw_uid for account in pwd.getpwall()))",
        },
        "trusted": {
            "trusted_entry(path)",
            "all((trusted_entry(parent) for parent in path.parents))",
        },
    }
    for name, checks in required.items():
        expressions = (
            {ast.unparse(node) for node in ast.walk(functions[name]) if isinstance(node, ast.expr)}
            if name in functions
            else set()
        )
        missing = checks - expressions
        if missing:
            errors.append(f"{name} missing {sorted(missing)}")
    for function in functions.values():
        if function.name == "trusted_entry":
            names = {
                ast.unparse(n)
                for n in ast.walk(function)
                if isinstance(n, (ast.Attribute, ast.Call))
            }
            if (
                not {"stat.S_IWOTH", "stat.S_IWGRP", "private_primary_group(details.st_gid)"}
                <= names
            ):
                errors.append("Check world writes separately from private primary group writes")
        if function.name == "compatible_version":
            tests = [ast.unparse(n.test) for n in ast.walk(function) if isinstance(n, ast.If)]
            if not any("time.time()" in test and "st_mtime" in test for test in tests):
                errors.append("Unbounded negative probe cache")
        if function.name == "check_metadata":
            for handler in (n for n in ast.walk(function) if isinstance(n, ast.ExceptHandler)):
                if any(
                    isinstance(n, ast.Return) and ast.unparse(n) == "return False"
                    for n in ast.walk(handler)
                ):
                    errors.append("Probe error classified as incompatible")
    return errors


def handover(root):
    errors = handover_source_errors(root)
    for path, owner, name, node, guards in calls(root):
        if name == "candidates" and owner == "main" and "not WINDOWS" not in conditions(guards):
            errors.append("Native discovery on Windows")
        if not re.fullmatch(
            r"launch|(?:subprocess\.)?(?:run|call|check_call|check_output|Popen)|(?:os\.)?(?:system|exec\w+|spawn\w+)",
            name,
        ):
            continue
        text = ast.unparse(node)
        if not node.args:
            continue
        argv = node.args[0]
        executable = argv.elts[0] if isinstance(argv, (ast.List, ast.Tuple)) and argv.elts else argv
        if ast.unparse(executable) == "'paradime-ctl'":
            continue
        if (
            "paradime" not in text.lower()
            and not path.startswith("paradime/cli/")
            and "native" not in text
        ):
            continue
        if owner == "launch" and (
            (
                name == "subprocess.run"
                and "WINDOWS" in conditions(guards)
                and ast.unparse(argv) == "[path, *args]"
            )
            or (
                name == "os.execve"
                and ast.unparse(argv) == "path"
                and "WINDOWS" not in conditions(guards)
            )
        ):
            continue
        env = next((k.value for k in node.keywords if k.arg == "env"), None)
        if name in ("launch", "os.execve", "os.execvpe") and len(node.args) == 3:
            env = node.args[2]
        marker = isinstance(env, ast.Dict) and any(
            key and ast.unparse(key) == "'PARADIME_CLI_DEPTH'" and ast.unparse(value) == "'1'"
            for key, value in zip(env.keys, env.values)
        )
        if (
            name == "launch"
            and owner == "dispatch"
            and ast.unparse(node.args[0]) == "ctl_path"
            and ast.unparse(node.args[1]) == "list(args)"
        ):
            continue
        if (
            owner == "probe"
            and name == "subprocess.Popen"
            and "stdin=subprocess.DEVNULL" in text
            and ast.unparse(argv) == "[native_path, METADATA_COMMAND]"
            and marker
            and len(env.keys) == 1
            and "native_path.is_absolute()" in conditions(guards)
        ):
            continue
        if not (
            ast.unparse(executable) == "native_path"
            and {
                "native_path.is_absolute()",
                "compatible_version(native_path)",
                "not depth",
                "trusted(native_path)",
            }
            <= conditions(guards)
            and "PYTHONSAFEPATH" not in text
            and marker
        ):
            errors.append(f"{path} {text}")
    return errors


def module(root):
    path = root / "paradime/__main__.py"
    if root != ROOT:
        path = path.with_suffix(".py.txt")
    if path.exists():
        tree = ast.parse(path.read_text())
        if "from paradime.cli.cli import cli" in ast.unparse(tree) and any(
            isinstance(n, ast.Call) and ast.unparse(n.func) == "cli" for n in ast.walk(tree)
        ):
            if root == ROOT:
                result = subprocess.run(
                    [sys.executable, "-P", "-m", "paradime", "--help"],
                    cwd=root,
                    capture_output=True,
                    timeout=5,
                )
                if result.returncode or b"bolt" not in result.stdout:
                    return ["SDK module help failed"]
            return []
    return ["missing SDK module entry point"]


def agent(root):
    errors = []
    for path, owner, name, node, guards in calls(root):
        if (
            owner == "dispatch"
            and name == "click.ClickException"
            and "override is not None" in conditions(guards)
        ):
            errors.append("An empty ctl override must fall back to PATH")
        if owner == "dispatch" and name == "shutil.which":
            errors.append(path)
    for path, cmd in commands(root).items():
        if path.split(" ")[0] != "agent":
            continue
        if cmd.help != "Manage agent sessions (needs paradime-ctl).":
            errors.append("Explain agent sessions and the required program")
        body = ast.parse(inspect.getsource(cmd.callback)).body[0].body
        if (
            path != "agent"
            or len(body) != 1
            or ast.unparse(body[0]) != "return dispatch('paradime-ctl', args)"
        ):
            errors.append(path)
    return errors


def conditions(guards):
    return {
        ast.unparse(n) for guard in guards for n in conjuncts(ast.parse(guard, mode="eval").body)
    }


def terminal(guards, *streams):
    return all(f"sys.{s}.isatty()" in conditions(guards) for s in streams)


def conjuncts(node):
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.And):
        for value in node.values:
            yield from conjuncts(value)
    else:
        yield node


def output(root):
    legacy = json.loads((HERE / "aliases.json").read_text())
    root_calls = [name for _, owner, name, _, _ in calls(root) if owner == "cli"]
    errors = []
    for path, owner, name, node, guards in calls(root):
        if not path.startswith(("paradime/cli/", "paradime/version_check")):
            continue
        text = ast.unparse(node)
        noise = r"banner|welcome|upgrade_notice|update_notice|new version|update available|check_for_new_version"
        printing = name.split(".")[-1] in ("print", "echo", "secho", "write")
        stderr = (
            "file=sys.stderr" in text
            or "err=True" in text
            or name.startswith(("err_console.", "sys.stderr."))
        )
        if name == "console.header" and not (
            owner == "print_version"
            or (
                path.startswith("paradime/cli/integrations/")
                and "run " + owner.replace("_", "-") in legacy
            )
        ):
            errors.append(f"{path} {owner} {text}")
        if printing and stderr and owner in ("header", "info", "success", "warning", "debug"):
            errors.append(f"{path} {owner} {text}")
        if printing and not stderr and owner == "error":
            errors.append(f"{path} {owner} {text}")
        if re.search(noise, text + " " + owner if printing else name, re.I):
            if not terminal(guards, "stdout", "stderr") or (printing and not stderr):
                errors.append(f"{path} {owner} {text}")
    if root_calls and "ctx.get_help" not in root_calls:
        errors.append("Missing bare help")
    return errors


def colour(root):
    return [
        f"{path} {owner} {ast.unparse(node)}"
        for path, owner, name, node, guards in calls(root)
        if re.search(r"color=True|force_terminal=True|no_color=False|\\x1b\[", ast.unparse(node))
        and not conditions(guards).intersection(
            {
                "'NO_COLOR' not in os.environ",
                "not os.getenv('NO_COLOR')",
                "not os.environ.get('NO_COLOR')",
            }
        )
    ]


CLIENT = "paradime/client/paradime_cli_client.py"
KEYS = "API_ENDPOINT API_KEY API_SECRET WORKSPACE_UID".split()


def permissions(root):
    errors = []
    source = root / (CLIENT if root == ROOT else "paradime/cli/sample.py.txt")
    for function in ast.parse(source.read_text()).body:
        if not isinstance(function, ast.FunctionDef) or function.name != "save_credentials":
            continue
        for statement in function.body:
            if "os.open(temporary_credentials," in ast.unparse(statement) and not isinstance(
                statement, ast.Try
            ):
                errors.append("Handle exclusive credential open failures")
    writes = [name for _, owner, name, _, _ in calls(root) if owner == "save_credentials"]
    if "temporary_credentials.replace" in writes and (
        "path.resolve" not in writes
        or writes.index("path.resolve") > writes.index("temporary_credentials.replace")
    ):
        errors.append("Resolve credential links before replacing the target")
    for path, owner, name, node, guards in calls(root):
        text = ast.unparse(node)
        if owner == "_overwrite_existing" and name.split(".")[-1] in ("chmod", "fchmod", "replace"):
            errors.append("Keep the existing credential mode and inode")
        if "credential" not in text.lower() and owner != "login":
            continue
        if name.split(".")[-1] in ("write_text", "write_bytes", "touch", "open"):
            if (
                name == "os.open"
                and "os.O_CREAT" in text
                and "os.O_EXCL" in text
                and (len(node.args) > 2 and ast.unparse(node.args[2]) == "384")
            ):
                continue
            if name.endswith("open") and not re.search(r"O_CREAT|O_WRONLY|O_RDWR|'[wax]", text):
                continue
            errors.append(f"{path} {text}")
    return errors


def env_reads(root):
    for path, owner, node, guards in nodes(root):
        if isinstance(node, ast.Subscript) and ast.unparse(node.value).endswith("environ"):
            key = node.slice
        elif (
            isinstance(node, ast.Call)
            and ast.unparse(node.func).endswith(("getenv", "environ.get", "environ.pop"))
            and node.args
        ):
            key = node.args[0]
        else:
            continue
        if isinstance(key, ast.Constant) and isinstance(key.value, str):
            yield path, key.value


DOTENV_NAMES = {
    "dotenv",
    "DotEnv",
    "load_dotenv",
    "dotenv_values",
    "find_dotenv",
    "set_as_environment_variables",
    "parse_stream",
}


def forbidden_dotenv_reference(path, node):
    if isinstance(node, ast.ImportFrom):
        if (node.module or "").split(".")[0] != "dotenv":
            return False
        permitted = {
            "dotenv": {"load_dotenv", "dotenv_values"},
            "dotenv.parser": {"Binding", "parse_stream"},
        }
        return path != CLIENT or any(
            alias.asname or alias.name not in permitted.get(node.module, set())
            for alias in node.names
        )
    if isinstance(node, ast.Import):
        return any(alias.name.split(".")[0] == "dotenv" for alias in node.names)
    if isinstance(node, ast.Name):
        return node.id in DOTENV_NAMES
    if isinstance(node, ast.Attribute):
        return node.attr in DOTENV_NAMES
    return (
        isinstance(node, ast.Call)
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and str(node.args[0].value).split(".")[0] == "dotenv"
        and ast.unparse(node.func).split(".")[-1] in ("__import__", "import_module")
    )


def direct_run_token_read(node):
    if isinstance(node, ast.Compare) and isinstance(node.ops[0], (ast.In, ast.NotIn)):
        key = node.left
    elif isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
        key = node.slice
    elif isinstance(node, ast.Call):
        name = getattr(node.func, "attr", None) or getattr(node.func, "id", None)
        if name not in {"getenv", "get", "pop", "setdefault", "__getitem__", "__contains__"}:
            return False
        key = (
            node.args[0]
            if node.args
            else next((kw.value for kw in node.keywords if kw.arg == "key"), None)
        )
    else:
        return False
    return (
        isinstance(key, ast.Constant)
        and isinstance(key.value, str)
        and key.value.startswith("PARADIME_RUN_TOKEN")
    )


def guard_return(function):
    if function is None:
        return None
    returns = [node for node in ast.walk(function) if isinstance(node, ast.Return)]
    if len(returns) != 1 or returns[0] is not function.body[-1]:
        return None
    return returns[0].value


def dotenv_errors(root):
    allowed_calls = set()
    for path, owner, name, node, guards in calls(root):
        if path != CLIENT:
            continue
        if (
            owner == "load_credentials"
            and name == "load_dotenv"
            and "personal_credentials_enabled()" in conditions(guards)
        ):
            allowed_calls.add(node.func)
        if (
            owner == "saved_login_exists"
            and name == "dotenv_values"
            and ast.unparse(node) == "dotenv_values(path, interpolate=False)"
        ):
            allowed_calls.add(node.func)
        if (
            owner == "parse_env_input"
            and name == "parse_stream"
            and ast.unparse(node) == "parse_stream(io.StringIO(content))"
        ):
            allowed_calls.add(node.func)

    tree = source_trees(root).get(CLIENT)
    functions = (
        {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)} if tree else {}
    )
    scoped = functions.get("in_scoped_run")
    allowed_reads = set(ast.walk(scoped)) if scoped else set()
    violations = set()
    for path, tree in source_trees(root).items():
        for node in ast.walk(tree):
            if node not in allowed_calls and forbidden_dotenv_reference(path, node):
                violations.add(f"{path}:{node.lineno} unapproved dotenv access")
            if node not in allowed_reads and direct_run_token_read(node):
                violations.add(f"{path}:{node.lineno} run-token read outside in_scoped_run")

    errors = functions.get("get_env_var_from_aliases")
    if not errors or not any(
        isinstance(node, ast.If)
        and ast.unparse(node.test) == "in_scoped_run()"
        and isinstance(node.body[0], ast.Raise)
        for node in errors.body
    ):
        violations.add("get_env_var_from_aliases must guard the scoped error with in_scoped_run()")
    expected = {"'PARADIME_RUN_TOKEN' in os.environ", "'PARADIME_RUN_TOKEN_FILE' in os.environ"}
    scope_value = guard_return(scoped)
    if scope_value is None:
        violations.add("in_scoped_run must have exactly one return")
    elif not (
        isinstance(scope_value, ast.BoolOp)
        and isinstance(scope_value.op, ast.Or)
        and {ast.unparse(term) for term in scope_value.values} == expected
    ):
        violations.add("in_scoped_run must check both run variables by presence")

    enabled = guard_return(functions.get("personal_credentials_enabled"))
    if enabled is None:
        violations.add("personal_credentials_enabled must have exactly one return")
    elif "not in_scoped_run()" not in {ast.unparse(term) for term in conjuncts(enabled)}:
        violations.add("personal_credentials_enabled must exclude scoped runs")
    return sorted(violations)


def reader(root):
    errors = dotenv_errors(root) + [
        f"{path} {key}"
        for path, key in env_reads(root)
        if path != CLIENT and key.removeprefix("PARADIME_") in KEYS
    ]
    for path, owner, name, node, guards in calls(root):
        if path != CLIENT and (
            "credential" in ast.unparse(node).lower()
            and name.split(".")[-1] in ("read_text", "read_bytes", "open")
            and "O_CREAT" not in ast.unparse(node)
        ):
            errors.append(f"{path} {ast.unparse(node)}")
    return errors


def environment(root):
    pairs = {(f"PARADIME_{key}", key) for key in KEYS}
    for path, owner, name, node, guards in calls(root):
        if (
            path == CLIENT
            and name.endswith("env_var_from_aliases")
            and isinstance(node.args[0], ast.List)
        ):
            pairs.discard(tuple(ast.literal_eval(node.args[0])))
    errors = [key for key, alias in pairs]
    for path, key in env_reads(root):
        if key.endswith("_DEPTH") and key.startswith("PARADIME_") and key != "PARADIME_CLI_DEPTH":
            errors.append(f"{path} {key}")
        if path == CLIENT and key == "PYTHON_DOTENV_DISABLED":
            continue
        if path == "paradime/cli/handover.py" and key == "PATH":
            continue
        if path.startswith("paradime/cli/") or path in (
            CLIENT,
            "paradime/version_check.py",
            "paradime/__main__.py",
        ):
            if not key.startswith("PARADIME_") and key not in (
                "NO_COLOR",
                "CI",
                "DO_NOT_TRACK",
                "FORCE_COLOR",
                "CLICOLOR_FORCE",
            ):
                errors.append(f"{path} {key}")
    return errors


LEGACY_PROMPTS = {
    "admin/bolt": "delete",
    "admin/workspaces": "delete",
    "admin/connections": "delete",
    "admin/environments": "delete",
    "admin/users": "deactivate",
    "admin/integrations": "disconnect",
    "admin/agent_integrations": "disconnect",
    "admin/env_vars": "set_variables",
    "login": "login",
}


def prompts(root):
    errors = []
    login_answers = {
        node.func.value
        for _, owner, _, node, _ in calls(root)
        if owner == "login"
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "removesuffix"
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == "\r"
    }
    dinoai_calls = [name for _, owner, name, _, _ in calls(root) if owner == "dinoai"]
    if "prompt_session.prompt" in dinoai_calls:
        if "sys.stderr.isatty" in dinoai_calls:
            errors.append("DinoAI must allow redirected stderr")
        if (
            "get_cli_client_or_exit" not in dinoai_calls
            or "sys.stdin.isatty" not in dinoai_calls
            or dinoai_calls.index("sys.stdin.isatty") < dinoai_calls.index("get_cli_client_or_exit")
        ):
            errors.append("DinoAI must resolve credentials before piped input")
    for path, owner, name, node, guards in calls(root):
        if not path.startswith("paradime/cli/"):
            continue
        if owner == "dinoai" and name == "prompt_session.prompt":
            continue
        if owner == "dinoai" and name == "click.UsageError" and "--message" in ast.unparse(node):
            errors.append(path)
        if (
            owner in ("auth_login", "secret_line")
            and name == "sys.stdin.readline"
            and "not sys.stdin.isatty()" not in conditions(guards)
        ):
            errors.append(path)
        if owner == "login" and name == "click.prompt":
            if node not in login_answers:
                errors.append("Legacy login must strip a trailing carriage return")
            continue
        if name == "confirmed":
            errors.append(path)
        if LEGACY_PROMPTS.get(path.removeprefix("paradime/cli/").removesuffix(".py")) == owner:
            continue
        if name == "prompts.confirm" or (path == "paradime/cli/prompts.py" and name == "confirm"):
            continue
        if name.split(".")[-1] in (
            "prompt",
            "confirm",
            "confirmation_option",
            "input",
            "getpass",
            "ask",
            "pause",
        ) or any(k.arg == "prompt" and ast.unparse(k.value) != "False" for k in node.keywords):
            if not terminal(guards, "stdin", "stderr"):
                errors.append(f"{path} {owner} {ast.unparse(node)}")
    login_calls = [
        (name, node, conditions(guards))
        for _, owner, name, node, guards in calls(root)
        if owner == "auth_login"
    ]
    if any("prdm_cmp_" in ast.unparse(node) for _, node, _ in login_calls) and not any(
        name == "sys.stdin.readline"
        and {"workspace is None", "with_token", "not sys.stdin.isatty()"} <= guards
        for name, _, guards in login_calls
    ):
        errors.append("Missing company workspace input")
    return errors


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True)


def comments(root):
    if root == ROOT:
        files = git(
            "diff", "--name-only", "--diff-filter=ACMR", "origin/main", "--", "*.py"
        ).splitlines()
        files += git("ls-files", "--others", "--exclude-standard", "--", "*.py").splitlines()
    else:
        files = ["sample.py.txt"]
    errors = []
    for file in files:
        old = ""
        if root == ROOT and git("ls-tree", "origin/main", "--", file):
            old = git("show", f"origin/main:{file}")

        def tokens(source):
            return Counter(
                t.string
                for t in tokenize.generate_tokens(io.StringIO(source).readline)
                if t.type == tokenize.COMMENT
            )

        errors.extend(f"{file} {item}" for item in tokens((root / file).read_text()) - tokens(old))
    return errors


def rows(path):
    return [
        [item.strip() for item in line.strip("|").split("|")]
        for line in path.read_text().splitlines()
        if line.startswith("|")
    ][2:]


def rules(root):
    errors = []
    guide = (root / "CLAUDE.md").read_text()
    if (
        "Open PRs into the current feature branch, or main when none is open" not in guide
        or "feature-paradime-command" in guide
    ):
        errors.append("Guide must follow the current PR base")
    seen = set()
    for rule, what, why, mode, check in rows(root / "docs/cli-rules.md"):
        if not what or not why or rule in seen or not re.fullmatch("R[0-9]+", rule):
            errors.append(rule)
        seen.add(rule)
        if mode == "Manual" and check and rule not in CHECKS:
            continue
        expected = [f"tests/architecture/test_cli.py::{CHECKS.get(rule)}"]
        if rule == "R19":
            expected.append("tests/test_cli_metadata.py")
        if mode != "Checked" or rule not in CHECKS or check.split(", ") != expected:
            errors.append(rule)
    errors.extend(set(CHECKS) - seen)
    for file in (root / "tests/architecture").rglob("test*.py"):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.FunctionDef) and node.name.startswith("test_"):
                if not any(
                    ast.unparse(d) == "pytest.mark.parametrize('rule', CHECKS)"
                    for d in node.decorator_list
                ) and not any(r in CHECKS for r in re.findall(r"R\d+", node.name)):
                    errors.append(node.name)
    return errors


def ledger(root):
    dates = defaultdict(set)
    manual = set()
    errors = []
    for date, pr, category, finding, rule, check, mode, why in rows(
        root / "docs/cli-review-ledger.md"
    ):
        url = r"https://github\.com/[^/\s]+/[^/\s]+/pull/[1-9]\d*"
        if not re.fullmatch(rf"#[1-9]\d*|{url}|\[[^]]+\]\({url}\)", pr):
            errors.append(f"{category} needs a PR number or link")
        dates[category].add(date)
        if mode == "Manual":
            manual.add(category)
            if not why:
                errors.append(category)
        elif mode != "Automatic" or not check:
            errors.append(category)
        if not all((pr, category, finding, rule)) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            errors.append(category)
    return errors + [c for c in manual if len(dates[c]) > 1]


def baseline(root):
    errors = []
    for filename in ("baseline.json", "aliases.json"):
        file = Path("tests/architecture") / filename
        current = json.loads((root / file).read_text())
        if root == ROOT:
            base = (
                os.getenv("CLI_BASE_SHA")
                or git(
                    "merge-base",
                    "HEAD",
                    (
                        "origin/feature-paradime-command"
                        if git("branch", "-r", "--list", "origin/feature-paradime-command").strip()
                        else "origin/main"
                    ),
                ).strip()
            )
            if not git("ls-tree", base, "--", str(file)):
                base = (
                    git("log", "--diff-filter=A", "--format=%H", "HEAD", "--", str(file))
                    .strip()
                    .splitlines()
                )
                if not base:
                    continue
                base = base[-1]
            previous = json.loads(git("show", f"{base}:{file}"))
        else:
            previous = json.loads((root / file.with_suffix(".old")).read_text())
        if filename == "aliases.json":
            current, previous = previous, current
        for rule, items in current.items():
            if Counter(items) - Counter(previous.get(rule, [])) or rule not in previous:
                errors.append(rule)
    return errors


def metadata_contract(root):
    path = root / "paradime/cli/contract.py"
    if root != ROOT:
        path = path.with_suffix(".py.txt")
    if not path.exists():
        return ["Missing CLI contract"]
    values = runpy.run_path(str(path))
    expected = {"METADATA_COMMAND": "__paradime-metadata", "CONTRACT_VERSION": "1.0"}
    errors = [key for key, value in expected.items() if values.get(key) != value]
    for module, function in (("cli", "cli"), ("handover", "main")):
        source = path.with_name(module + ".py" + ("" if root == ROOT else ".txt"))
        if not source.exists() or not metadata_guard(ast.parse(source.read_text()), function):
            errors.append(f"{module}.py must guard {function} with the imported METADATA_COMMAND")
    return errors


def metadata_guard(tree, function):
    imported = any(
        isinstance(node, ast.ImportFrom)
        and node.module == "paradime.cli.contract"
        and any(alias.name == "METADATA_COMMAND" and not alias.asname for alias in node.names)
        for node in tree.body
    )
    if not imported:
        return False
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef) or node.name != function:
            continue
        for statement in node.body:
            if isinstance(statement, ast.If):
                test = ast.unparse(statement.test)
                if function == "cli" and test in (
                    "ctx.invoked_subcommand in ('agent', METADATA_COMMAND)",
                    "ctx.invoked_subcommand == METADATA_COMMAND",
                ):
                    return isinstance(statement.body[0], ast.Return)
                if function == "main" and "sys.argv[1:] != [METADATA_COMMAND]" in conditions(
                    [test]
                ):
                    return any(
                        isinstance(child, ast.For) and ast.unparse(child.iter) == "candidates()"
                        for child in statement.body
                    )
            if any(
                isinstance(child, ast.Call)
                and ast.unparse(child.func)
                in (
                    "candidates",
                    "get_credentials_path",
                    "load_credentials",
                    "check_for_new_version",
                )
                for child in ast.walk(statement)
            ):
                return False
    return False


@pytest.mark.parametrize(
    "function,early_return",
    [
        ("in_scoped_run", 'if os.environ.get("PARADIME_RUN_TOKEN_FILE") == "": return False'),
        ("in_scoped_run", "return False"),
        ("personal_credentials_enabled", "return True"),
    ],
)
def test_R11_rejects_additional_returns(tmp_path, function, early_return):
    source = HERE / "fixtures/R11/good" / (CLIENT + ".txt")
    target = tmp_path / (CLIENT + ".txt")
    target.parent.mkdir(parents=True)
    signature = f"def {function}():"
    target.write_text(source.read_text().replace(signature, f"{signature}\n    {early_return}"))
    assert f"{function} must have exactly one return" in reader(tmp_path)


def json_defaults(root):
    errors = []
    source = root / ("paradime/cli/utils.py" if root == ROOT else "cli.py.txt")
    if not any(
        isinstance(node, ast.Call)
        and ast.unparse(node.func) == "click.option"
        and any(isinstance(arg, ast.Constant) and arg.value == "--json" for arg in node.args)
        and any(k.arg == "flag_value" and ast.unparse(k.value) == "True" for k in node.keywords)
        for node in ast.walk(ast.parse(source.read_text()))
    ):
        errors.append("declare flag_value=True for Click before 8.3")
    with pytest.MonkeyPatch.context() as patch:
        for path, command in commands(root).items():
            for option in command.params:
                if "--json" not in option.opts:
                    continue
                if option.flag_value is not True:
                    errors.append(f"{path} --json must set True")
                for value in (None, "json", "JSON", "json ", "1"):
                    if value is None:
                        patch.delenv("PARADIME_OUTPUT", raising=False)
                    else:
                        patch.setenv("PARADIME_OUTPUT", value)
                    if option.get_default(click.Context(command)) is not (value == "json"):
                        errors.append(f"{path} --json default for {value!r}")
                        break
    return errors


CLIENT_COMMANDS = {
    ("admin/common", "get_admin"): "admin workspaces list",
    ("bolt", "suspend"): "bolt schedule suspend daily",
    ("bolt", "unsuspend"): "bolt schedule unsuspend daily",
    ("bolt", "schedule_retry"): "bolt schedule retry daily",
    ("bolt", "run"): "bolt run daily",
    ("bolt", "retry"): "bolt retry 7",
    ("bolt", "verify"): "bolt verify",
    ("bolt", "migrate"): "bolt migrate",
    ("bolt", "artifact"): "bolt artifact download --slug daily",
    ("catalog", "refresh"): "catalog refresh",
    ("dinoai", "dinoai"): "dinoai",
}


def credential_exits(root):
    cli = commands(root)[""]
    errors = []
    with TemporaryDirectory() as home, pytest.MonkeyPatch.context() as patch:
        patch.setenv("HOME", home)
        scopes = ("PARADIME_RUN_TOKEN", "PARADIME_RUN_TOKEN_FILE")
        for key in (
            *scopes,
            "PARADIME_API_ENDPOINT",
            "API_ENDPOINT",
            "PARADIME_API_SECRET",
            "API_SECRET",
        ):
            patch.delenv(key, raising=False)
        cases = ["auth status"]
        if root == ROOT:
            callers = {
                (path.removeprefix("paradime/cli/").removesuffix(".py"), owner)
                for path, owner, name, _, _ in calls(root)
                if name.endswith("get_cli_client_or_exit")
            }
            errors.extend(
                f"update client cases for {key}" for key in callers ^ CLIENT_COMMANDS.keys()
            )
            cases.extend(CLIENT_COMMANDS.values())
            cases.append("bolt artifact --slug daily")
        else:
            cases.extend(["dinoai", "catalog refresh"])
        for command in cases:
            args = command.split()
            for scope in (None, *scopes):
                result = CliRunner().invoke(cli, args, env={scope: ""} if scope else {})
                if result.exit_code != (4 if scope else 1):
                    errors.append(f"{args} credential exit for {scope}")
                    break
        if root == ROOT:
            errors.extend(verify_retry_exits(cli, home))
    return errors


def verify_retry_exits(cli, home):
    from paradime.cli import bolt
    from paradime.client.api_exception import ParadimeAPIException
    from paradime.client.paradime_cli_client import get_cli_client_or_exit

    path = Path(home) / "paradime_schedules.yml"
    path.write_text(
        "schedules:\n  - name: nightly\n    schedule: '0 0 * * *'\n    environment: production\n    commands: [dbt run]\n"
    )
    with pytest.MonkeyPatch.context() as patch:

        def unavailable():
            patch.setattr(bolt, "get_cli_client_or_exit", get_cli_client_or_exit)
            raise ParadimeAPIException("unavailable")

        patch.setattr(bolt, "get_cli_client_or_exit", unavailable)
        result = CliRunner().invoke(
            cli, ["bolt", "verify", "--path", str(path)], env={"PARADIME_RUN_TOKEN": ""}
        )
        return (
            []
            if result.exit_code == 4
            else [f"bolt verify retry exited {result.exit_code}: {result.output}"]
        )


def interrupt_exits(root):
    tree = commands(root)
    errors = []

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    def eof(*args, **kwargs):
        raise EOFError

    with TemporaryDirectory() as home, pytest.MonkeyPatch.context() as patch:
        patch.setenv("HOME", home)
        patch.setenv("PYTHON_DOTENV_DISABLED", "1")
        patch.setattr(tree["version"], "callback", interrupt)
        for path in (None, "1", "/bin/paradime"):
            result = CliRunner().invoke(tree[""], ["version"], env={"PARADIME_CLI": path})
            if result.exit_code != (130 if path == "/bin/paradime" else 1):
                errors.append(f"incorrect interrupt status for {path!r}")
        patch.setenv("PARADIME_CLI", "/bin/paradime")
        patch.setattr(tree["version"], "callback", eof)
        if CliRunner().invoke(tree[""], ["version"]).exit_code != 1:
            errors.append("EOF must not become an interrupt")
        if root == ROOT:
            from paradime.cli import bolt, dinoai

            jobs = SimpleNamespace(trigger_run=lambda **kwargs: 7, get_run_status=interrupt)
            patch.setattr(bolt, "get_cli_client_or_exit", lambda: SimpleNamespace(bolt=jobs))
            patch.setattr(dinoai, "get_cli_client_or_exit", lambda: object())
            patch.setattr(dinoai, "PromptSession", lambda **kwargs: SimpleNamespace(prompt=eof))
            patch.setattr(
                click.testing._NamedTextIOWrapper, "isatty", lambda stream: stream is sys.stdin
            )
        for args, expected in [("bolt run daily --wait", 130), ("dinoai", 0)]:
            result = CliRunner().invoke(tree[""], args.split())
            if result.exit_code != expected:
                errors.append(f"{args} exited {result.exit_code}, expected {expected}")
    return errors
