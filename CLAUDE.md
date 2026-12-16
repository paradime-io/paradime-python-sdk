# Working on the Paradime Python SDK

This public package ships the Python client and the Click command used in Bolt schedules. Treat every working invocation as a customer interface. Read [the CLI rules](docs/cli-rules.md) and [the review ledger](docs/cli-review-ledger.md) before editing. Existing commands keep their exact stdout/stderr split, help text, exit codes and acceptance of piped answers. Check against the base before changing a shared helper.

## Twelve rules to remember

1. Keep the `paradime` console script in `paradime-io` forever. An upgrade can delete it if ownership moves.
2. Never depend on or install the Rust `paradime` or `paradime-ctl`. Give install instructions if a requested program is absent.
3. Use `paradime <noun> <verb>`. Nest nouns before the final verb, as in `integration matillion pipeline run`. Check VERBS in the architecture tests. Keep `version` as the public exception.
4. Preserve old names, options, results and exit status. Keep `dinoai` working too.
5. Hand over only to a compatible executable by absolute path. Never launch bare `paradime`.
6. Keep the SDK usable alone. Provide `python -P -m paradime` before enabling handover.
7. Route `agent` only to `paradime-ctl`. Implement no agent operations here.
8. Use results-only stdout for new commands. Keep legacy integration headers and result lines on stdout. Keep banners and update notices off stdout and off pipes. Honour `NO_COLOR`.
9. Use mode 0600 for new credential files. Preserve existing permissions. Read them through one client module.
10. Use `PARADIME_*` for settings. Keep legacy aliases. Never put secrets in arguments.
11. New commands never prompt without a terminal and require `--yes` for destructive actions in scripts. Keep piped answers on existing commands.
12. Write tests first and see them fail. Add no code comments. Every review miss strengthens a check.

## One way to do each risky thing

| Task | How |
| --- | --- |
| Add a spelling | Share the handler. Keep the old help, streams, exit codes, piped input, path and parameters in [the alias table](tests/architecture/aliases.json). Test both spellings with the same inputs. |
| Move a command | Keep `login` for `auth login`, `run <integration>-<action>` for `integration <integration> <action>`, `bolt artifact` for `bolt artifact download` and `admin usage` and `admin setup-status` for their `show` forms. Keep a hidden full command for each old spelling, including its help. |
| Hand over | On Windows run the SDK directly. Elsewhere try the absolute override, interpreter package and absolute PATH entries in order. Exclude self and other shims. Check the file and every ancestor through the filesystem root before using cached or fresh metadata and before launch. Reject world writes even on sticky directories. For group writes require a non-root user, a matching primary group name, no other explicit members and no other UID sharing that primary GID. Probe without credentials or stdin. Guard dispatch with `native_path.is_absolute()`, `compatible_version(native_path)` and `not depth`. Pass `PARADIME_CLI_DEPTH=1` and `PARADIME_SDK_PYTHON=sys.executable` in the child environment. Preserve arguments, streams, working directory and status. Fall back locally before dispatch only. |
| Return to Python | Use the SDK interpreter with `-P -m paradime` so job files cannot shadow dependencies. Leave PYTHONSAFEPATH unchanged for child processes. Call Click directly in `paradime/__main__.py`. Keep handover outside that path. |
| Route agent | Forward the remaining arguments unchanged with `return dispatch("paradime-ctl", args)`. |
| Resolve credentials | Use `paradime/client/paradime_cli_client.py`. Check the saved file for status and overwrite prompts regardless of environment. Treat either `PARADIME_RUN_TOKEN` or `PARADIME_RUN_TOKEN_FILE` as a scoped run by presence alone. Never open or validate the token file. Skip loading personal credentials into the environment for scoped runs or when `PYTHON_DOTENV_DISABLED` matches 1, true, t, yes or y ignoring case but preserving whitespace. Otherwise prefer environment over the legacy file. Keep the prefixed name first in each alias pair. Resolve symlinks before writing. Stage credentials in a fresh sibling file with exclusive `os.open` and mode `0o600`. Publish new files atomically. Update writable targets in place to preserve their inode and permissions, including when the directory denies creation. |
| Handle front door calls | Use `json_flag` with explicit `flag_value=True` for every `--json` option. Only exact `PARADIME_OUTPUT=json` turns it on by default. Use `credential_exit_code()` for missing SDK credentials and API responses with HTTP 401 or 403 (4 in scoped runs, 1 otherwise). Let Ctrl+C reach the root Click group when `PARADIME_CLI` is an absolute path so routed commands exit 130. Keep direct SDK behavior and ordinary aborts unchanged. |
| Print on new commands | Select JSON only by `--json` or `PARADIME_OUTPUT=json`. Stream one object per line. Send errors to stderr with code, message and hint in JSON mode. Preserve human defaults in CI. |
| Prompt on new commands | Check both `sys.stdin.isatty()` and `sys.stderr.isatty()` before asking. Otherwise fail with the missing flag. |
| Fix a baseline item | Remove only the resolved finding from [baseline.json](tests/architecture/baseline.json). Keep the old invocation in the alias table. |

## The words

| Word | Meaning |
| --- | --- |
| noun | Resource or command group |
| verb | Final action on a resource |
| alias | Older spelling that still works |
| program | Separately installed executable |
| front door | The command that chooses a program |
| session | One conversation |
| workspace | Where the command operates |
| profile | Named connection and credential reference |
| contract | Shared rules for arguments, output and exit status |

## Before pushing

Fetch `origin/main` and the feature branch. Run the focused tests and the same verification and build as CI from the repository root.

```sh
uv sync --all-groups
uv run pytest tests/architecture -q
uv run make verify
UV_PYTHON=3.13 uv run --isolated make verify
make verify-lowest
uv build
```

Run `make verify-lowest` on Python 3.11 to exercise minimum direct dependencies independently of the lockfile. Run `make verify` on the newest Python in the CI matrix too: linters read f-strings differently from 3.12 on.

Use one line of five or six natural words per commit. No type prefix, body, trailers, co-author lines or tool attribution anywhere. Open PRs into the current feature branch, or main when none is open. Use PR titles matching `ENG-<n> <summary>`. Open PRs as drafts until their review turn. Marking ready starts the one review. Check every PR against these rules. Record and fix misses in the same PR following the ledger.
