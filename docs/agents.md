# Agent setup

[Documentation](README.md) · [Configuration](configuration.md) · [Diagnostics](operations.md#check-a-local-configuration)

An operator installs and signs in to an agent CLI. A client selects an approved **profile** and **workspace** by ID. It never sends the CLI's login credentials, executable path or environment in a run request. A provider may receive prompts or repository content, charge the account and retain native history. Review these policies before sending real work.

## Choose an example

Use the [CLI definitions](../examples/cli-profiles/) from the same source revision as the server. Each JSON file is the value of `profiles[].cli`, **not** a complete server configuration. The shipped definitions restrict tools to read-only analysis. They are not an OS sandbox.

| CLI | Example | Native state in the daemon environment |
|---|---|---|
| Codex | [WSL2 x86_64](../examples/cli-profiles/codex.json) | `CODEX_HOME` or `~/.codex` |
| Claude Code | [Linux x86_64](../examples/cli-profiles/claude-linux.json) or [WSL2 x86_64](../examples/cli-profiles/claude.json) | `CLAUDE_CONFIG_DIR` or `~/.claude` |
| OpenCode | [WSL2 x86_64](../examples/cli-profiles/opencode.json) | `opencode/` under `XDG_DATA_HOME` or `~/.local/share` |

These are profile checks, not a list of supported distributions. All real profiles require [Linux supervision](operations.md#host-requirements). The Claude Linux example drops the WSL2 kernel-name constraint, not its version pin or tool restrictions. Use a distinct profile ID and revision for it. Changing a profile cannot supply a missing kernel feature.

## Authenticate as the service user

Use the same unprivileged account, `HOME`, `PATH`, state directories and keychain environment that the daemon will use. System services do not inherit your interactive shell settings automatically. Stop an existing service before changing credentials. Never share device codes or raw status output. Check the installed CLI's help if its login options differ.

- **Codex:** run `codex login` or, over SSH or without a local browser callback, `codex login --device-auth`. Complete the official device flow for your own request. Check `codex login status`.
- **Claude Code:** run `claude auth login`, then check `loggedIn` and the intended provider with `claude auth status --json`.
- **OpenCode:** use `opencode auth login --standalone` for the provider you intend to use. Inspect `opencode auth list --standalone` and `opencode models --standalone`. A zero exit status or model listing alone does not prove account access.

Use independently provisioned state for a new installation. Do not point a fresh database at native state owned by another installation. Protect the database, profiles, working directories and native history under the service account.

## Configure one agent

Here is a first **Claude Code on Linux** setup. Use an empty, private, persistent directory outside the checkout, with the service user's own login and unused native state. Place copies of [`dummy.json`](../examples/configs/dummy.json) and [`claude-linux.json`](../examples/cli-profiles/claude-linux.json) there as templates. Inspect the CLI definition. From that directory, check that `command -v claude` and `command -v agent-runner-cli-helper` resolve to trusted absolute executable paths. The helper must match the server build.

The following Bash commands create a new configuration, not an upgrade. They replace the dummy profile and grant, allow one existing directory, and increase time and output budgets. Do not run them in an existing installation.

```bash
umask 077
mkdir -m 700 owner repo && openssl rand -hex 32 > client-secret
jq --slurpfile cli claude-linux.json \
   --arg program "$(command -v claude)" \
   --arg helper "$(command -v agent-runner-cli-helper)" '
  .workspaces = {ownership_directory:"owner", entries:[
    {id:"repo", revision:"v1", access:"exclusive", location:{kind:"existing", path:"repo"}}
  ]} |
  .clients[0].profiles = ["claude-linux"] |
  .profiles = [{profile_id:"claude-linux", revision:"v1", workspaces:["repo"],
    max_input_bytes:4096, cli:($cli[0] + {program:$program, helper_program:$helper})}] |
  .run.run_timeout_ms = 180000 | .run.cleanup_grace_ms = 10000 |
  .run.max_result_bytes = 65536 | .transport.max_response_bytes = 2097152
' dummy.json > config.json
```

For a different CLI, use its definition, executable and matching profile ID in both places. For real analysis, point `location.path` at an approved directory containing the intended files. Check its ancestors for configuration the CLI could load. In particular, a personal `.codex` above a workspace can conflict with a separate `CODEX_HOME`; choose a different workspace tree rather than deleting personal files.

`run_timeout_ms` includes time in the queue. Each CLI has its own preflight and execution timeouts. `cleanup_grace_ms` must **exceed** every profile's `signal_grace_ms + kill_grace_ms + pipe_grace_ms` (5000 ms for the shipped Claude examples). The dummy's 1000 ms cleanup grace is too short for any shipped CLI.

## Check before sending work

If `doctor` reports `unsupported CLI authentication or provider override`, check the service environment against the profile's `forbidden_names` and `forbidden_prefixes`. Use a dedicated service environment without the conflicting overrides, not a relaxed profile. Keep credentials out of diagnostic output.

```sh
agent-runner-server --config config.json doctor --profile claude-linux --probe
```

This runs the trusted version probes, not a prompt. A pass does not check authentication, model access or database ownership. Resolve [diagnostic failures](operations.md#check-a-local-configuration) and review the [version policy](#using-the-installed-cli-version) before starting `agent-runner-server --config config.json` in that same environment.

In a second terminal, switch to the directory containing the new `client-secret`. Copy only the `base` and `api()` definitions from the [quick start](../README.md#quick-start-with-the-dummy-backend). Run `api "$base/agents"` and look for `claude-linux` and `repo`. Only if you authorize a provider call, submit this body to `POST /v1/runs`:

```json
{
  "profile_id": "claude-linux",
  "workspace_id": "repo",
  "idempotency_key": "first-claude",
  "input": {"request": "Reply with READY only. Do not use tools."}
}
```

Read [status, result and evidence](api.md#reading-an-outcome). Check the answer yourself. To ask a follow-up, use the returned `session_id` and a new key. A follow-up is a new, potentially billable execution; [replay](api.md#replay-vs-resume) is not.

## Using the installed CLI version

The shipped examples pin exact versions. To try the installed CLI without editing those examples, replace the entire `cli.version` object in your local profile with:

```json
{
  "args": ["--version"],
  "accept_any": true
}
```

Choose either `expected_stdout` or `accept_any: true` explicitly. Omitting both is invalid. With `accept_any`, the CLI must still pass the version probe, helper, platform and executable checks. A successful run reports `cli_version_unpinned`; this is not a compatibility guarantee. Use `doctor --profile <profile_id> --probe` before submitting work.

Version policy controls whether a CLI may run, not whether its usage is trustworthy. Either policy can report usage when the final `--version` probe, adapter, output mode and session match a reviewed decoder. Custom probes and unrecognized modes or versions do not establish usage, even with a pin. Claude native structured output still requires a pinned profile. The `live_client` example supports `--accept-any-version` for a temporary unpinned copy and `--accept-installed-version` to pin the installed version for the test instead.

## Profile changes and session ownership

- Profiles reject unsupported environment overrides at startup, such as `ANTHROPIC_*`, `OPENAI_*` or `OPENCODE_*` for the corresponding CLI. Supported native state locations can instead be selected through the trusted daemon environment (`CLAUDE_CONFIG_DIR`, `CODEX_HOME` or `XDG_DATA_HOME`, respectively).
- When you change a profile definition, change its `revision`. Existing sessions stay bound to the old revision and fail explicitly instead of resuming under different settings.
- A native CLI state directory is owned by the first database that uses it. Keep using that database; do not delete the ownership records to start over.
- Before a resume, the server checks that the native session still exists and rejects a missing one with `native_session_missing`. Using or deleting server-managed sessions from another terminal or tool is not coordinated and is unsupported.
- OpenCode runs a private server per run (`--standalone`) with a dedicated configuration directory. The profile disables project and personal CLI configuration, but OpenCode still reads `~/.agents` if it exists; keep that folder off the account that runs the daemon.

## Testing real integrations

Run from the source root. The default suite needs no CLI or credentials. Tests that call real CLIs are `#[ignore]`d because they send provider requests. Run only the specific test you intend to authorize, with its required environment. See `tests/cli_live.rs` and `tests/cli_server.rs` for integration tests.

For the Linux adapter-only native Claude test, build `agent-runner-cli-helper` first. Set `AGENT_RUNNER_LIVE_CLAUDE` and `AGENT_RUNNER_LIVE_HELPER` to trusted absolute executable paths, and `AGENT_RUNNER_LIVE_CLAUDE_VERSION` to the exact reviewed `--version` output. The test uses the current CLI login, submits two turns with synthetic input, and leaves a native transcript. It can consume quota or incur charges. It does not open a daemon database.

```sh
cargo test --locked --lib runtimes::cli::tests::live_claude_native_output_and_resume -- --exact --ignored --nocapture
```

`examples/live_client` drives a real daemon through scenario files (`cargo run --example live_client -- plan all` shows the steps without starting anything). Its database checks require an existing, compatible test database. A passing `doctor --probe` verifies neither database compatibility nor permission to reuse a CLI state directory.
