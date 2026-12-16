# CLI review ledger

For every miss found by review or CI, fix it in the same PR. Add a rule line, a check and a planted violation with a passing counterpart. Record the finding below with a stable category. Use Automatic or explain why automation is impossible under Manual. When a category appears on two dates, automate it and update earlier rows.

| Date | PR | Category | Finding | Rule | Check that now catches it | Mode | Why no check |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-16 | #171 | lint-python-version | flake8 E231 inside an f-string failed only on Python 3.13 in CI | Before pushing | none | Manual | The difference comes from the interpreter running flake8; the guide now runs verify on the newest CI Python |
| 2026-12-15 | #171 | compatibility | Global stream and prompt rules changed old commands | R8, R13 | output and prompts with legacy and new command fixtures | Automatic | |
| 2026-12-15 | #171 | piped-answers | Pipes failed for login and admin confirmations | R13 | test_piped_login and test_piped_delete plus prompts | Automatic | |
| 2026-12-15 | #171 | safe-imports | Job files could shadow SDK imports | R6 | test_safe_return_path and R5 safe environment | Automatic | |
| 2026-12-15 | #171 | discovery | Fixed paths and repeated probes exposed credentials | R5, R12 | handover, test_probe_cache_and_scrubbing and test_unsafe_permissions_skip_probe | Automatic | |
| 2026-12-15 | #171 | result-streams | Legacy results migrated to stderr | R8 | output and separated integration, artifact and admin stream tests | Automatic | |
| 2026-12-15 | #171 | integration-headers | New command rules could remove legacy stdout headers | R8 | output and test_integration_streams | Automatic | |
| 2026-12-15 | #171 | empty-input | Empty piped DinoAI input returned usage error | R13 | test_empty_dinoai_pipe and prompts | Automatic | |
| 2026-12-15 | #171 | legacy-help | Groups dropped options from legacy help | R4 | test_base_help and hidden command fixtures | Automatic | |
| 2026-12-15 | #171 | bare-help | Bare command printed nothing | R8 | test_bare_help and output | Automatic | |
| 2026-12-15 | #171 | noun-ending | Integration routes ended in nouns | R3 | grammar and test_nested_actions | Automatic | |
| 2026-12-15 | #171 | hidden-token | Terminal token reads could echo secrets | R13 | test_hidden_terminal_token and prompts | Automatic | |
| 2026-12-15 | #171 | company-workspace | Piped company workspace UID was ignored | R13 | test_company_workspace_line and prompts | Automatic | |
| 2026-12-15 | #171 | ctl-path | Relative overrides or PATH directories could run a local ctl | R7 | agent and relative and local ctl tests | Automatic | |
| 2026-12-15 | #171 | windows-launch | Windows dispatch used Unix exec semantics | R5 | handover and Windows path and spawn tests | Automatic | |
| 2026-12-15 | #171 | depth-marker | A second depth marker disabled handover | R12 | environment and test_only_cli_depth_suppresses_handover | Automatic | |
| 2026-12-15 | #171 | probe-coverage | An alternate SDK shim could run and metadata probes lacked stdin coverage | R5 | handover, test_another_shim_is_never_probed, test_probe_cannot_consume_child_input and test_untrusted_owner_never_probed | Automatic | |
| 2026-12-15 | #172 | bolt-deferred-imports | Moving schedule imports for offline discovery lacked Click coverage. | R4, R19 | tests/test_cli_bolt_schedules.py checks verify and migrate output, exit codes, rewrites and imports before version output. | Automatic | |
| 2026-12-15 | #172 | metadata-guards | Checking only constant values missed literal dispatch guards. | R19 | tests/architecture/test_cli.py::metadata_contract checks both imports and guards. tests/test_cli_metadata.py verifies offline behavior. | Automatic | |
| 2026-12-15 | #172 | review-turn | The guide left the timing of review unclear. | R18 | Root guide under Before pushing | Manual | The review queue and the transition from draft to ready are outside the checkout. |
| 2026-12-15 | #170 | dinoai-input | An empty pipe skipped credential checks and redirected stderr disabled prompts | R13 | prompts and DinoAI CLI contract tests | Automatic | |
| 2026-12-15 | #170 | credentials-target | Login replaced symlinks and failed on bind mounts | R10 | permissions, test_legacy_login_preserves_symlink and test_legacy_login_bound_file | Automatic | |
| 2026-12-15 | #170 | safe-path-leak | Handover exported an interpreter setting to all descendants | R5 | handover and test_handover_preserves_python_path_policy | Automatic | |
| 2026-12-15 | #170 | probe-recovery | Timeouts and failed launches suppressed later handovers | R5 | handover, test_slow_first_probe_recovers, test_transient_probe_result_is_not_cached and test_negative_cache_expires_after_one_day | Automatic | |
| 2026-12-15 | #170 | windows-discovery | The SDK attempted an unsupported Windows handover | R5 | handover and test_windows_runs_sdk_without_native_discovery | Automatic | |
| 2026-12-15 | #170 | windows-probes | Other Windows SDK executables were probed and required unused trust code | R5 | Windows candidate rejection fixture and test_windows_runs_sdk_without_native_discovery | Automatic | |
| 2026-12-15 | #170 | agent-wording | Help described forwarding and installation guidance used an internal product name | R7 | agent, test_version_help_and_no_banner and test_ctl_override_path_and_missing | Automatic | |
| 2026-12-15 | #170 | guide-base | Guide named a feature branch that will close | R15 | rules checks the guide wording against a fixed branch fixture | Automatic | |
| 2026-12-15 | #170 | empty-ctl | An empty override blocked ctl discovery on PATH | R7 | agent and test_empty_ctl_override_uses_path | Automatic | |
| 2026-12-15 | #173 | temp-open-coverage | Replacement tests did not exercise exclusive open failures | R10 | test_login_without_writable_temp_directory injects EROFS and EACCES for direct and linked files | Automatic | |
| 2026-12-15 | #173 | temp-open-fallback | Writable mounted credentials were inaccessible when the parent directory denied creation | R10 | permissions and test_login_without_writable_temp_directory | Automatic | |
| 2026-12-15 | #173 | preserve-mode | Existing targets lost their configured permissions and inode | R10 | permissions, test_private_credentials_and_logout, test_legacy_login_preserves_symlink and fallback tests | Automatic | |
| 2026-12-15 | #173 | crlf-login | Legacy login treated a CRLF line ending as an embedded carriage return | R13 | prompts and real piped login tests for CRLF and embedded carriage returns | Automatic | |
| 2026-12-15 | #174 | scoped-run-credentials | Older dotenv versions imported personal keys into scoped runs | R11, R12 | reader, environment and tests/test_cli_scoped_run.py | Automatic | |
| 2026-12-15 | #174 | private-group-install | A pip install under umask 002 made a private group installation unusable | R5 | handover, test_private_group_install_is_trusted and test_unsafe_install_is_refused | Automatic | |
| 2026-12-15 | #174 | primary-gid | An empty member list hid accounts sharing the primary GID | R5 | test_private_group_requires_exclusive_primary_gid covers shared primary groups, root and lookup failures | Automatic | |
| 2026-12-15 | #174 | ancestor-trust | A writable grandparent could replace the binary directory | R5 | test_untrusted_grandparent_prevents_handover and test_cached_binary_loses_trust_when_ancestor_changes | Automatic | |
| 2026-12-15 | #174 | login-status | Scoped status ignored saved credentials | R11 | test_scoped_login_status_and_overwrite_check | Automatic | |
| 2026-12-15 | #174 | dotenv-values | Whitespace and on incorrectly disabled credential loading | R11 | test_normal_login_loading_preserves_environment and test_personal_credentials_stay_out_of_scoped_runs | Automatic | |
| 2026-12-15 | #174 | review-mutations | Checks missed dotenv bypasses, incomplete trust checks and invalid PR references | R5, R11, R16 | handover_source_errors, dotenv_errors and ledger with planted regressions | Automatic | |
| 2026-12-15 | #174 | run-credential-hint | Missing run credentials incorrectly suggested personal login | R11 | test_scoped_missing_secret_explains_run_credentials and test_unscoped_missing_secret_keeps_login_hint | Automatic | |
| 2026-12-15 | #175 | run-token-file | A run using a token file could import personal credentials when the direct token was absent. | R11 | reader and test_run_token_file_blocks_personal_login cover presence, empty values and unavailable files. | Automatic | |
| 2026-12-15 | #175 | scoped-error-guard | A direct token read could bypass file-based scope in credential errors | R11 | direct_run_token_read and the get_env_var_from_aliases guard check | Automatic | |
| 2026-12-15 | #175 | guard-returns | An earlier return could bypass a valid final guard | R11 | guard_return and test_R11_rejects_additional_returns | Automatic | |
| 2026-12-15 | #175 | guard-fixture | The bad fixture no longer exercised the personal credential exclusion | R11 | test_planted asserts the exact exclusion message | Automatic | |
| 2026-12-16 | #176 | json-default | A global --json consumed by the front door left SDK commands in human mode. | R20 | json_defaults and test_front_door_output | Automatic | |
| 2026-12-16 | #176 | scoped-auth-exit | Missing SDK credentials returned 1 in scoped runs, hiding authentication failures. | R21 | credential_exits and test_missing_credentials_exit | Automatic | |
| 2026-12-16 | #176 | routed-interrupt | Click reported Ctrl+C as an ordinary abort through the front door. | R22 | interrupt_exits, test_click_prompt_interrupt and test_dinoai_interrupt | Automatic | |
| 2026-12-16 | #176 | explicit-json | Click 8.1 and 8.2 inverted explicit JSON flags with callable defaults. | R20 | json_defaults checks explicit flag values and verify-lowest exercises Click 8.1.7. | Automatic | |
| 2026-12-16 | #176 | lowest-direct | Minimum dependencies broke workspace parsing and encrypted SFTP key loading. | Before pushing | verify-lowest runs the workspace and SFTP suites. | Automatic | |
| 2026-12-16 | #176 | dinoai-rejoin | A routed interrupt suppressed the rejoin hint and ended interactive turns prematurely. | R22 | test_dinoai_sigint sends SIGINT during polling and at the prompt. | Automatic | |
| 2026-12-16 | #176 | rejected-run-credentials | API rejection of run credentials lost the scoped error and status. | R21 | test_rejected_credentials covers both transports, both scope variables and ordinary failures. | Automatic | |
| 2026-12-16 | #176 | contract-mutations | Checks missed Bolt wait interrupts, EOF changes and credential failures outside DinoAI. | R20, R21, R22 | json_defaults, credential_exits and interrupt_exits exercise the affected paths. | Automatic | |
| 2026-12-16 | #176 | output-scope | The output rule left commands without a JSON flag ambiguous. | R20 | json_defaults limits the rule to commands declaring --json. | Automatic | |
| 2026-12-16 | #176 | saved-status | The scope rule omitted the reason for auth status returning 4 without a saved login. | R21 | test_scoped_login_status_and_overwrite_check and test_missing_credentials_exit | Automatic | |
