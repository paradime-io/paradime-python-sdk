# SDK command rules

| ID | Rule | Why | Mode | Check or manual reason |
| --- | --- | --- | --- | --- |
| R1 | Keep the paradime script in paradime-io forever. | Moving it lets pip remove the command on upgrade. | Checked | tests/architecture/test_cli.py::script |
| R2 | Keep other Paradime programs out of dependencies. Never install them at runtime. | Users choose their own installs. | Checked | tests/architecture/test_cli.py::dependencies |
| R3 | End new commands with a verb from VERBS after nested nouns. Allow auth status. Allow dinoai and require each old form to share its canonical command except login, which preserves legacy prompts. | Nested nouns keep ownership clear. | Checked | tests/architecture/test_cli.py::grammar |
| R4 | Keep every entry and option in tests/architecture/aliases.json callable, including hidden full commands with original help. | Bolt schedules use these exact spellings. | Checked | tests/architecture/test_cli.py::aliases |
| R5 | Use an absolute native path, verify compatibility and reject repeated dispatch before passing a child depth marker. Check ownership and permissions on file and folder even on cache hits. Skip Python shims. Only a scrubbed, marked absolute metadata probe with stdin disconnected may precede version validation. Leave PYTHONSAFEPATH unchanged. Route ctl separately. On Windows normalize .exe paths, spawn and exit with the child status. | A bare paradime can start itself. | Checked | tests/architecture/test_cli.py::handover |
| R6 | Run SDK Click directly from python -P -m paradime. | The return route must bypass handover. | Checked | tests/architecture/test_cli.py::module |
| R7 | Forward agent arguments only to an absolute paradime-ctl path. Reject relative overrides and skip relative PATH entries. | A second implementation would diverge. | Checked | tests/architecture/test_cli.py::agent |
| R8 | Preserve the exact stdout/stderr split of existing commands, including integration headers. Reserve stdout for results on new commands. Bare invocation prints help and exits zero. Global banners and notices require two output terminals and stderr. | Pipes must receive clean data. | Checked | tests/architecture/test_cli.py::output |
| R9 | Respect NO_COLOR even on a terminal. | Escape sequences can spoil captured output. | Checked | tests/architecture/test_cli.py::colour |
| R10 | Resolve credential links, create an exclusive 0600 file beside the target and replace atomically. Only overwrite an existing regular file if replacement is unavailable. | Changing permissions later exposes secrets briefly. | Checked | tests/architecture/test_cli.py::permissions |
| R11 | Read SDK credentials only in paradime/client/paradime_cli_client.py. | One reader keeps environment precedence consistent. | Checked | tests/architecture/test_cli.py::reader |
| R12 | Prefix SDK settings with PARADIME_ and keep each legacy pair together in the client. Use PARADIME_CLI_DEPTH as the sole handover marker. Read PATH only for absolute program candidates. | Existing jobs depend on both spellings. | Checked | tests/architecture/test_cli.py::environment |
| R13 | Hide terminal tokens with getpass. DinoAI resolves credentials before reading a pipe and prompts on terminal stdin even with redirected stderr. Keep legacy piped answers, help and exit codes. New commands require terminal stdin and stderr to prompt and --yes for scripted destruction. | Scheduled commands cannot answer. | Checked | tests/architecture/test_cli.py::prompts |
| R14 | Add no code comments in Python changes relative to origin/main. | Names and tests should explain new code. | Checked | tests/architecture/test_cli.py::comments |
| R15 | Give each checked rule a test and each test a rule ID. Explain manual rules. | Unlinked rules drift. | Checked | tests/architecture/test_cli.py::rules |
| R16 | Explain manual findings and automate categories seen on two dates. | Repeated misses need regression coverage. | Checked | tests/architecture/test_cli.py::ledger |
| R17 | Remove resolved exceptions and never grow baseline.json or shrink aliases.json. | One fix must never buy permission for another violation. | Checked | tests/architecture/test_cli.py::baseline |
| R18 | Review behavior, test order, commits and PR details before merging. | A passing source check cannot establish intent. | Manual | The checkout lacks the original failing run, PR state and customer schedules. |
| R19 | Share __paradime-metadata and contract version 1.0 through paradime/cli/contract.py. Use the imported METADATA_COMMAND in both the Click early return and the shim discovery guard. Answer locally without credentials, network or handover. | Discovery must work offline and agree with the native CLI. | Checked | tests/architecture/test_cli.py::metadata_contract, tests/test_cli_metadata.py |

Each function receives the repository root. The parameterized test_real compares its findings with the exact baseline. test_planted requires a clean good tree and a failing bad tree for each ID. Fixture Python uses .py.txt so the package tools never import incomplete examples.

These checks cover Click registrations and option spellings, package declarations and recognizable Python calls. They cannot prove the meaning of a verb, the behavior of an indirect call, terminal output from libraries or the safety of a helper by its name. Test changed behavior directly with isolated credentials, fake executables, captured pipes and terminal runs. Compare old and new invocations including results and status. Verify 0600 on disk under a permissive umask.

The baseline is empty. Remove matching findings as fixes land. Compare against the PR base in CI. Keep the alias table even after adding canonical routes.
R8 checks the header helper and its callers. Existing integration handlers in the alias table retain headers on stdout. New commands must not add them.
