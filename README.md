# agent-runner-server

`agent-runner-server` is a local server for running agents as durable, asynchronous jobs over REST and MCP Streamable HTTP. Clients submit work, receive a run ID, and retrieve status and results later without managing CLI processes or keeping a connection open.

It currently supports already-authenticated Codex, Claude Code, and OpenCode CLIs.

The project began as a server-side use case for the `ai-agents` framework. The current implementation supports coding-agent CLIs first; `ai-agents` integration is not yet implemented.

## What it does

- **Asynchronous jobs.** Runs are saved in SQLite before admission is acknowledged and continue after a client disconnects. Repeating the same request with the same `idempotency_key` returns the original receipt, including across REST and MCP.
- **Sessions and workspaces.** Start a new conversation or resume a registered one in an operator-approved directory. Conflicting directories are serialized; independent ones can run in parallel.
- **Managed CLI execution.** Trusted JSON profiles define CLI versions, arguments and environment policy. The server handles timeouts, cancellation and process cleanup through `agent-runner-cli-helper`, which also stops the CLI if the daemon exits.
- **Client-scoped skills.** Clients register immutable Markdown instruction versions and select them per run. The assembled prompt is saved with the run; this does not install native CLI skills or execute skill scripts.
- **Completion inbox.** Completion hooks can leave notifications in a durable, client-scoped inbox.

## Requirements and current limits

- Building from source requires Rust 1.89 or later (edition 2024) and a C compiler for bundled SQLite. Use `--locked` for the tested dependency set.
- CLI backends require Linux with `pidfd_open`, `waitid(P_PIDFD)` and `pidfd_send_signal`. The default requires `PIDFD_SIGNAL_PROCESS_GROUP` (Linux 6.9 or a backport). On a dedicated host without that flag, see [delegated cgroup v2](#delegated-cgroup-v2). A running daemon or a successful dummy run does not establish CLI compatibility.
- The validated CLI examples target WSL2 x86_64. [claude-linux.json](examples/cli-profiles/claude-linux.json) is a starting point for other x86_64 Linux hosts, not a validated deployment. It keeps the Claude version pin and tool restrictions but drops the WSL2 release-name check. Register it under a separate profile ID and revision. Changing the profile or relaxing the CLI version check cannot supply a missing kernel feature.
- The CLI must already be authenticated; the server does not log in for you. Shipped CLI profiles are restricted to read-only analysis, not code modification.
- The server listens on loopback only and authenticates trusted clients with locally provisioned bearer secrets. Remote access and OAuth are not supported. CLIs run as the daemon's OS user; workspace reservations are not an OS sandbox or isolation between untrusted users.
- Prompts, skills and results are stored in SQLite in plaintext. Protect the database and its backups; model usage costs and data transmission follow the CLI/provider configuration.
- Real MCP host integrations have not been validated. Webhook and Notion connectors are synthetic-test-only, not production integrations.

**Database compatibility:** This build initializes an empty database with [one initial schema](migrations/0001_initial.sql) (`application_id=0x41525331`, `user_version=1`). It rejects the previous development databases (including the old v1) rather than migrating or resetting them. An existing database must match both identifiers and the stored application DDL. The resource group and queue deadline fields changed this pre-release schema. Earlier development databases are incompatible even if they also report version 1. There is no automatic migration or reset.

For a fresh setup, use a separate database, ownership directory and independently provisioned CLI state. Do not change SQLite headers or remove ownership records to force a reset. Preserve the original database, workspace and native-state ownership records, journals and any request digest key together. Use the matching earlier build for older data; rolling back only the database can lose launch history.

## Build

```sh
cargo build --locked --release
```

This produces `agent-runner-server` and `agent-runner-cli-helper` in `target/release/` by default. If you configured a different Cargo target directory, use that location in the commands below. The helper is only needed for CLI profiles.

To install both binaries from a checkout or an unpacked crate, run `cargo install --locked --path . --root <prefix>` with your chosen installation directory. Use `<prefix>/bin/agent-runner-server` instead of `target/release/agent-runner-server` below and set `helper_program` to the absolute path of the matching installed helper. Cargo does not install the example profiles or service units into the prefix. Take those from the same source version and adapt their paths before use.

## Quick start with the dummy backend

The dummy backend returns synthetic results without calling a model or requiring CLI credentials. The commands below use `openssl` and `curl`.

1. Create a client secret: 32 random bytes encoded as 64 lowercase hex characters, readable only by you.

   ```sh
   umask 077
   openssl rand -hex 32 > client-secret
   ```

2. Write `config.json` next to it. Relative paths are resolved from the configuration file's directory. This is a small dummy-only configuration; adjust its limits before enabling CLI profiles.

   ```json
   {
     "schema_version": 1,
     "listen": "127.0.0.1:48001",
     "database": "runs.sqlite",
     "access": {"max_request_bytes": 8192, "max_skill_bytes": 1024, "max_identifier_bytes": 128},
     "run": {
       "max_outstanding": 8, "max_workers": 1, "database_queue": 16, "event_buffer": 16,
       "max_events_per_run": 32, "max_event_bytes": 2048, "max_result_bytes": 4096, "max_page_size": 16,
       "run_timeout_ms": 10000, "cleanup_grace_ms": 1000, "poll_interval_ms": 5
     },
     "transport": {
       "max_request_bytes": 16384, "max_response_bytes": 1048576, "max_header_bytes": 8192,
       "max_inflight": 16, "max_connections": 16, "connection_idle_timeout_ms": 4000,
       "connection_max_lifetime_ms": 30000, "requests_per_second": 1000, "burst": 1000,
       "request_timeout_ms": 2000, "shutdown_grace_ms": 2000, "max_mcp_sessions": 4, "mcp_session_idle_ms": 60000
     },
     "clients": [{
       "credential_id": "local", "generation": "local_1", "secret_file": "client-secret",
       "owner_id": "owner", "client_id": "client",
       "scopes": ["run_start", "run_read", "run_cancel", "session_read"],
       "profiles": ["dummy"]
     }],
     "profiles": [{
       "profile_id": "dummy", "revision": "dummy_1", "workspaces": ["scratch"],
       "max_input_bytes": 4096, "scenario": "success"
     }]
   }
   ```

3. Start the server. It prints the listening address and stops cleanly on SIGINT or SIGTERM.

   ```sh
   target/release/agent-runner-server --config config.json
   ```

4. Submit a run. Every request carries `Authorization: Bearer <credential_id>.<secret>`. Replace `<run_id>` below with the ID from the receipt, and repeat the status query until the run reaches a terminal state (`succeeded` for this example) before reading the result.

   ```sh
   TOKEN="local.$(cat client-secret)"
   curl -s -X POST http://127.0.0.1:48001/v1/runs \
     -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"profile_id":"dummy","workspace_id":"scratch","idempotency_key":"first","input":{"request":"hello"}}'
   # -> 202 with {"run_id": "...", "session_id": "...", ...}

   curl -s -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:48001/v1/runs/<run_id>"

   # After the run completes:
   curl -s -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:48001/v1/runs/<run_id>/result"
   ```

## Using Codex, Claude Code or OpenCode

1. Register working directories under `workspaces` and give the profile access to them. CLI profiles require a registry and currently accept `exclusive` access only.

   ```json
   "workspaces": {
     "ownership_directory": "owner",
     "entries": [
       {"id": "repo", "revision": "v1", "access": "exclusive", "location": {"kind": "existing", "path": "/path/to/repo"}},
       {"id": "scratch", "revision": "v1", "access": "exclusive", "location": {"kind": "managed", "root": "sessions", "max_sessions": 10}}
     ]
   }
   ```

2. In the profile, replace `scenario` with `cli` and paste a reviewed definition from [`examples/cli-profiles`](examples/cli-profiles). Usually only `program` and `helper_program` change.

   ```json
   {"profile_id": "codex", "revision": "codex_1", "workspaces": ["repo"], "max_input_bytes": 8192,
    "cli": { "...": "contents of examples/cli-profiles/codex.json with program and helper_program set" }}
   ```

3. Add the chosen `profile_id` to the client's `profiles` array.

4. Adjust the `run` limits before starting:
   - `run_timeout_ms` covers queue waiting as well as execution. Choose a deadline for real CLI work rather than blindly reusing the dummy example's 10 seconds.
   - `cleanup_grace_ms` must exceed every configured CLI profile's cleanup budget (`signal_grace_ms + kill_grace_ms + pipe_grace_ms`). For the shipped Claude profile, this means more than 5000 ms; keeping the dummy example's 1000 ms makes the configuration invalid for any shipped CLI profile.

5. Start the server from an environment where the CLI is already signed in.

### Using the installed CLI version

The shipped examples pin exact versions. To try the installed CLI without editing those examples, replace the entire `cli.version` object in your local profile with:

```json
{
  "args": ["--version"],
  "accept_any": true
}
```

Choose either `expected_stdout` or `accept_any: true` explicitly. Omitting both is invalid. With `accept_any`, the CLI must still pass the version probe, helper, platform and executable checks. A successful run reports `cli_version_unpinned`; this is not a compatibility guarantee. Use `doctor --profile <profile_id> --probe` before submitting work.

Version policy controls whether a CLI may run, not whether its usage is trustworthy. Either policy can report usage when the final `--version` probe, adapter, output mode and session match a reviewed decoder. Custom probes and unrecognized modes or versions do not establish usage, even with a pin. Claude native structured output still requires a pinned profile. The `live_client` example supports `--accept-any-version` for a temporary unpinned copy and `--accept-installed-version` to pin the installed version for the test instead.

Things to know:

- Profiles reject unsupported environment overrides at startup, such as `ANTHROPIC_*`, `OPENAI_*` or `OPENCODE_*` for the corresponding CLI. Supported native state locations can instead be selected through the trusted daemon environment (`CLAUDE_CONFIG_DIR`, `CODEX_HOME` or `XDG_DATA_HOME`, respectively).
- When you change a profile definition, change its `revision`. Existing sessions stay bound to the old revision and fail explicitly instead of resuming under different settings.
- A native CLI state directory is owned by the first database that uses it. Keep using that database; do not delete the ownership records to start over.
- Before a resume, the server checks that the native session still exists and rejects a missing one with `native_session_missing`. Using or deleting server-managed sessions from another terminal or tool is not coordinated and is unsupported.
- OpenCode runs a private server per run (`--standalone`) with a dedicated configuration directory. The profile disables project and personal CLI configuration, but OpenCode still reads `~/.agents` if it exists; keep that folder off the account that runs the daemon.

## Optional execution limits

`run.max_workers` limits active workers. `run.max_outstanding` limits active plus queued requests. To limit a particular resource across clients, add a top-level group and set `resource_group` on each participating profile. This is a configuration **excerpt** to merge into existing settings, not a complete configuration:

```json
{
  "run": {"max_workers": 4, "max_outstanding": 16, "queue_timeout_ms": 30000, "run_timeout_ms": 600000},
  "resource_groups": [{"id": "shared-cli", "max_concurrent": 2}],
  "profiles": [
    {"profile_id": "analysis", "resource_group": "shared-cli"},
    {"profile_id": "review", "resource_group": "shared-cli"}
  ]
}
```

Here `analysis` and `review` can hold at most **two slots combined**, not two each. Use a one-profile group for an individual cap. A profile can belong to at most one group. Group IDs must be unique, use ASCII letters, digits, `_` or `-`, and fit both 128 bytes and `access.max_identifier_bytes`. Limits must be positive integers. Omit either option to disable it; do not use `null`. Clients cannot override these settings in REST or MCP requests.

A full group does not by itself reject admission or occupy a waiting worker. Eligible work in another group can proceed subject to global limits, session protection and workspace ordering. This is neither a guaranteed share nor a provider rate limit. Group occupancy starts at claim, includes preparation and cleanup, and persists across restart if cleanup is uncertain. A session-only restriction after settled cleanup does not hold a slot.

`run.queue_timeout_ms` limits only the time until the first worker claim. It is independent of groups and never extends `run_timeout_ms`. For example, a claim after 20 seconds leaves at most 580 seconds of the overall deadline, not a fresh 600 seconds. Expiry before claim produces `timed_out` with `phase: queue` and `dispatch: proven_unstarted`. Replay returns the same receipt. Recovery never grants a fresh queue deadline, even if a previously claimed job returns to the queue before launch.

Before changing or removing group assignments, drain affected work and resolve uncertain cleanup using [offline maintenance](#failures-cancellation-and-quarantine). A changed binding for a queued, active or cleanup-uncertain run prevents startup. Restore the prior mapping to drain the queue; do not edit the database. Lowering a limit does not terminate existing work. New claims wait until occupancy is below the new limit.

## Check a local configuration

Run `doctor` as the daemon's OS user, with the same environment and trusted configuration. It does not bind the listener, claim workspace ownership or create a session. Only `--storage` opens the run database.

```sh
agent-runner-server --config config.json doctor
agent-runner-server --config config.json doctor --profile codex --json
agent-runner-server --config config.json doctor --profile codex --probe
```

The default checks validate shared settings, secret files and the selected profiles. For CLI profiles, the supervisor checks basic and process-group signaling against its own child before `exec`. It does not run the configured helper or CLI. A dummy-only selection skips that check. `--profile` limits installation checks, not shared JSON, registration or workspace validation. A passing selection does not make a different broken profile startable.

Each selected CLI profile checks its existing workspaces and managed roots for forbidden entries along the ancestor chain. For example, a personal `.codex` above a workspace is not exempt when `CODEX_HOME` points elsewhere. Use a workspace outside the conflicting tree rather than deleting personal configuration. `managed_session_not_checked` means only the root could be checked. The runner rechecks the actual directory before launch.

`--probe` additionally runs the trusted helper and CLI version checks under the configured process limits. Only `version.args: ["--version"]` is accepted by this diagnostic. It sends no prompt. A version match does not verify login, model access, database ownership or a future launch. A third-party executable can have its own side effects.

For an **existing, stopped** installation, stop all writers and keep the files unchanged until this optional check finishes:

```sh
agent-runner-server --config config.json doctor --storage --json
```

`--storage` uses an immutable, read-only SQLite snapshot without locking or recovery. It checks the schema, enrolled input digest key, and configured ownership and journal records for the selected profiles. It cannot establish that writers have stopped, certify a backup or authorize reuse. Missing storage, possible SQLite sidecars and pending recovery are not a pass. Preserve the database and its associated files together; never remove a sidecar or ownership record to force a pass. Omit this option before first startup.

Exit status is 0 when the requested checks pass and 1 for failure, an unknown required check or invalid arguments. `--json` returns `ok`, `os`, `architecture` and `checks`; each check has a `check` name, `status` and optional `profile`, `workspace` and `reason`. `skipped` and `not_applicable` are not proof of a successful check. The report omits secrets, paths and raw program output.

| Reason | What to check |
|---|---|
| `invalid_json:line:column` or `invalid_field:line:column` | JSON syntax, duplicate keys, or a field that does not match the configuration schema |
| `group_flag_rejected` | The basic signal check passed but the group flag returned `EINVAL`. Check kernel support and host policy; the runner does not fall back to numeric group IDs. |
| `delegated_cgroup_v2` (ok) | The diagnostic child joined a private cgroup and the supervisor removed it without executing the target. Check `versions` separately. |
| `cgroup_unavailable` / `cgroup_join_failed` | Check delegation, the unified mount, membership permissions and `cgroup.kill` in the service context. |
| `cgroup_policy_unknown` | A syscall filter or an unreadable policy prevents distinguishing a rejected flag from a policy restriction. Use an approved host; do not relax security policy. |
| `helper_probe_failed` in run evidence | Run `doctor --profile <id> --probe --json` in the service context. A failed supervision check blocks even the helper version check. |
| `pidfd_signal_denied` or `group_signal_denied` | Host permissions or syscall policy, not necessarily a kernel version issue |
| `helper_version_mismatch` or `cli_version_mismatch` | Installed binaries versus the server build and the profile's pinned CLI output |
| `cli_version_unpinned` | The probe accepted a version without establishing compatibility |
| `unsupported_workspace_configuration` | Forbidden entries or inaccessible ancestors in the selected workspace tree |
| `database_incompatible` / `input_policy_unverified` | Database lineage, stored schema, digest key and normalization version |
| `invalid_resource_group` / `unknown_resource_group` / `invalid_queue_timeout` | Group IDs and references, positive limits and deadline range |
| `capacity_binding_mismatch` | `--storage` could not confirm the persisted assignments against the configuration. Restore the original mapping and check outstanding work. |
| `owner_mismatch` / `owner_missing` | Database and native state paths, devices and inodes; preserve the original installation |
| `database_sidecar_unverified` / `checkpoint_unverified` / `journal_pending` | A stopped, consistent snapshot cannot be established; use the matching build and recovery procedure |

## Failures, cancellation and quarantine

An unsuccessful run may leave its session or workspace reserved until an operator confirms it is safe to reuse. Run records survive daemon restarts, but an interrupted CLI run is not automatically resumed or retried. CLI-wide blocks below apply only to runs of the same CLI using the same native state directory.

| What happened | What stays blocked |
|---|---|
| CLI preflight fails (version mismatch, missing native session, ...) | Nothing |
| The CLI exits with an error, or is cancelled or times out, and the helper confirms process cleanup | Only that session's resume |
| CLI cleanup is uncertain, including a daemon restart during execution | New sessions using that native state directory, that session's resume, and its workspace |
| A new session starts but its native ID is never recorded | All runs using that native state directory |
| Workspace preparation leaves uncertain state before the CLI starts | That workspace and session |

Cancellation does not undo external changes. If a run is interrupted, check for effects before deciding whether to submit a new run. Replaying the original request with the same key retrieves the original receipt, not a new attempt.

The daemon never releases these quarantine reservations by itself. Stop the daemon and use the maintenance commands with the same configuration:

```sh
target/release/agent-runner-server --config config.json quarantine list
target/release/agent-runner-server --config config.json quarantine release "<run_id>" --confirm-no-cli-process
```

`list` shows what each entry blocks and whether its recorded helper still runs. Before using `release`, check that no CLI process from the run remains. The command refuses while the recorded helper or a process with a working directory inside the run's workspace is still running. It makes a session with a known native ID resumable again, abandons one without an ID, or releases an unstarted workspace and session.

## API summary

All REST bodies are JSON. MCP clients call the tool with the same arguments.

| Purpose | REST | MCP tool |
|---|---|---|
| Profiles and workspaces you may use | `GET /v1/agents` | `agents_list` |
| Configured output modes | `GET /v1/agents/capabilities` | `agents_capabilities` |
| Submit or replay a run | `POST /v1/runs` | `agents_start` |
| Run status | `GET /v1/runs/{run_id}` | `runs_get` |
| Run result | `GET /v1/runs/{run_id}/result` | `runs_result` |
| Run revisions, timing and optional usage | `GET /v1/runs/{run_id}/metadata` | `runs_metadata` |
| Execution evidence without output | `GET /v1/runs/{run_id}/evidence` | `runs_evidence` |
| Run events | `GET /v1/runs/{run_id}/events?limit=10&after=0` | `runs_events` |
| Cancel a run | `POST /v1/runs/{run_id}/cancel` | `runs_cancel` |
| Skills | `POST /v1/skills`, `GET /v1/skills`, `GET`/`POST /v1/skill-defaults`, ... | `skills_*` |
| Hooks and destinations | `GET /v1/destinations`, `POST /v1/hooks`, `GET`/`POST /v1/hook-defaults`, ... | `destinations_list`, `hooks_*` |
| Inbox | `POST /v1/inbox/list`, `POST /v1/inbox/ack` | `inbox_list`, `inbox_ack` |
| Delivery state | `POST /v1/deliveries/list`, `POST /v1/deliveries/reconcile` | `runs_deliveries`, `delivery_reconcile` |

A run request has `profile_id`, `workspace_id`, `idempotency_key` and `input.request`, plus optional `session`, `skills`, `hooks`, `result_schema` and `native_output`:

- `"session": {"mode": "new"}` (default) starts a session.
- `"session": {"mode": "resume", "session_id": "..."}` continues a server session.
- `"session": {"mode": "resume_native", "native_id": "..."}` continues a session by the CLI's own ID, if it is already registered.

New submissions return `202`, replays `200` with `"replay": true`. A different request with the same key returns `409`, a busy session `409 session_busy`, and a full queue `429`. Run states are `queued`, `preparing`, `running` and the terminal states `succeeded`, `failed`, `cancelled`, `timed_out` and `interrupted`.

MCP is served at `/mcp` and accepts protocol revisions `2026-07-28`, `2025-11-25` and `2025-06-18`.

### Reading execution evidence

Use `runs_evidence` with `run_read` to inspect the outcome without downloading the result. The existing result response still carries the original UTF-8 or base64 bytes. For example, if an executable is replaced before preflight:

```json
{
  "run_id": "example",
  "state": "failed",
  "availability": "available",
  "evidence": {
    "phase": "preflight",
    "dispatch": "proven_unstarted",
    "cleanup": "settled",
    "session_disposition": "not_applicable",
    "warning_observation": null,
    "warning_count": null,
    "warnings_omitted": false,
    "output_omitted": false,
    "validation_passed": null,
    "error": {"category": "compatibility", "code": "executable_changed"}
  }
}
```

`evidence` is null while `pending`, after `expired`, and for `available` results without a recorded observation (including pre-upgrade results). `started_or_unknown` does not prove the agent started. Cleanup and session disposition describe the terminal decision, not current reservations. A warning count of zero with partial coverage is not evidence that every tool succeeded. A null `validation_passed` means no validation decision is reported. Check external effects before retrying.

### Reading run metadata

Use `runs_metadata` with `run_read` in the run's namespace. This is a separate projection, not the `metadata` field on existing responses. It returns `run_id`, `state`, `recorded`, `profile`, `workspace`, `runtime`, `timing` and `usage`. Only callers with `skill_read` can see ordered `skills` references. There are no prompts, paths, native session IDs or raw vendor events. Use short nonsecret revision and skill labels. Labels outside the safe character set or over 128 bytes may be withheld. `skills_omitted` signals omitted references to an authorized caller.

- `recorded: false` means there is no observation record. No current settings are substituted. A new run exposes pinned references before completion; terminal measurements are not live counters. The projection survives result and input expiry.
- `runtime.observed_version` comes from the successful execution-side check, not a query-time probe. It may be null for unrecognized version formats. `version_policy` distinguishes `pinned` and `accept_any` when observed.
- `queue_ms` measures admission to claim, `preparation_ms` claim to backend handoff, and `total_ms` admission to finalization inside the terminal transaction, excluding its commit. `execution_ms` and `cleanup_ms` use helper marker receipt and settled collection, not exact OS event timestamps or model latency. Missing boundaries, including across restarts, are null, not zero. These intervals need not sum to the total.
- `usage` is null without a recorded sample or capability decision. `unsupported` means the backend has no collector, `unavailable` means no trusted report, `partial` means incomplete or differently scoped observations, and `complete` requires verified invocation coverage. Only `usage.invocation` is attributable as a run total. Do not add it to `observations`, sum model breakdowns with overall totals, subtract session snapshots, or treat costs as bills.
- In reviewed versions and modes, Codex reports a session snapshot (cached reads included in input), Claude Code may report overall and per-model values with unknown scope, and OpenCode may report steps (noncached input and visible output). A step subtotal is not a complete invocation. `zero_origin: unknown` indicates possible defaults. Costs preserve decimal strings with currency and basis. A matching version string alone does not validate a different output protocol. Earlier run records are never reinterpreted.
- Usage is limited to 16 models, 32 observations, 1024 step identities and 8192 serialized bytes. The metadata response is capped at 16384 bytes and reduced further for the transport budget. Check `usage.omitted` before interpreting details. Missing measurements do not change the result or cause a retry.

### Selecting an output contract

`agents_capabilities` requires `run_start` and lists only granted profiles. `text`, `result_schema` and `native_output` describe configured output modes, not login, model availability or provider compatibility.

On ordinary profiles, `result_schema` checks the final answer **after** execution; it does not instruct the model. Include the output requirements in your prompt. Each schema node has exactly one type:

- `object`: `properties`, unique `required` names and boolean `additionalProperties`.
- `array`: `items`, `minItems`, `maxItems`. `string`: `enum` (1–128 distinct strings), `minLength`, `maxLength` (Unicode scalar values).
- `number` and `integer`: inclusive `minimum` and `maximum`. `integer` accepts integer tokens representable as signed or unsigned 64-bit integers, not `1.0`. `boolean` and `null` have no additional keywords.

Limits are depth 12 (root at zero), 128 schema nodes, 262144 validated output bytes and the configured request/result limits. Unsupported keywords, inverted bounds and duplicate JSON keys are rejected. Validation failure does not trigger another invocation.

**Experimental Claude native mode:** Create a separate, version-pinned Claude print profile with JSON output for both new and resumed sessions. At the profile level, alongside `cli`, set `native_result_schema` to a bounded object schema. Do not add `--json-schema` to the profile arguments yourself. The runner passes only the operator's schema as a process argument, so keep secrets out of it. Use a new revision when changing the profile. None of the shipped profiles enables this mode.

For a profile named `claude-json` configured with the schema below, submit:

```json
{
  "profile_id": "claude-json", "workspace_id": "repo", "idempotency_key": "color-1",
  "input": {"request": "Pick a color."},
  "native_output": true,
  "result_schema": {"type":"object","properties":{"color":{"type":"string"}},"required":["color"],"additionalProperties":false}
}
```

A `required` profile needs both `native_output: true` and the same schema. An `unavailable` profile rejects native requests. The runner reads `structured_output`, validates it again and returns the JSON as the existing output string. Missing structured output fails without falling back to text. The adapter and helper were tested with live Claude Code 2.1.339 on WSL2 x86_64 for a new session and an explicit resume with a simple object schema. Daemon REST/MCP native-mode tests use fixtures. This does not establish native support for the older version pinned in the shipped example.

## Local operations

Grant `operations_read` explicitly to a trusted operator. These authenticated GET paths are REST-only, not MCP tools. The scope does not grant run access. No query starts a probe, invokes a model or releases a reservation.

| Path | Meaning |
|---|---|
| `/health/live` | Listener responds; not a backend check |
| `/health/ready` | Shared service status and `accepting_runs`. A fresh failed preflight degrades status without blocking other profiles. Saturation is separate. Check the body, not just HTTP success. |
| `/v1/operations/status` | Queued and claimed work, worker and outstanding limits, `workers_full`, `saturated` and configured `queue_timeout_ms` (null if omitted) |
| `/v1/operations/profiles` | Last preflight per profile, wall-clock `checked_ms`, reason, realm and workspace restrictions. Unchecked or stale (60 seconds) is `unknown`. A pass does not verify model access. |
| `/v1/operations/quarantine` | Counts by primary restriction and affected profiles. A held workspace ID is not an exhaustive check of overlapping directories. Release remains offline. |

Grouped entries in `/v1/operations/profiles` include `capacity` with `max_concurrent`, `held`, `queued`, `quarantined` and `full`. These are group totals repeated for each member, not per-profile counts. Do not sum them. `quarantined` is part of `held`. Group saturation is independent of global admission saturation and preflight health.

Profile lists are bounded to 128 and the response budget; check `omitted`. Diagnostics do not guarantee admission or predict whether a specific session can resume.

Linux host examples: [user service](examples/agent-runner-user.service) for an existing login, or [system service](examples/agent-runner.service) for a dedicated unprivileged account. Adapt the executable, config, HOME, PATH, state and working directories first. Provision the matching helper and login as that account, restrict credentials and SQLite to it, and run `doctor` in the same environment. Do not run two instances over one database or native state. Stop before changing credentials, CLI versions or ownership; update profile revisions and check again before restart.

`KillMode=mixed` initially signals the daemon, allowing it to coordinate helper cleanup. Set `TimeoutStopSec` above the configured shutdown and cleanup budgets with margin. A forced cgroup kill can interrupt cleanup; inspect quarantine after restart. Verify both units with `systemd-analyze verify` (use `--user` for the user unit) and exercise stop, restart and forced termination on the target host before deployment. The examples are not turnkey deployments.

### Delegated cgroup v2

For an older Linux host, first confirm that the group flag is unsupported, not blocked by policy. Use a dedicated unprivileged service with a private delegated subtree on the unified `/sys/fs/cgroup` mount and a service manager that cleans the entire unit on daemon death. For the [system service example](examples/agent-runner.service), add this optional drop-in, adapting paths to your installation:

```ini
[Service]
Delegate=yes
Environment=AGENT_RUNNER_CGROUP_V2=1
ExecStartPre=/usr/local/bin/agent-runner-server --config /etc/agent-runner/config.json doctor --probe --json
```

`ExecStartPre` is an optional installation check. It runs configured version probes and a failure blocks startup of the whole unit. Running `doctor` from a login shell, even as the same user, does not test the unit's delegation. Do not grant root privileges or delegate a shared hierarchy. Use trusted agents only: this coordinates cleanup, not isolation from code that can modify cgroup membership.

Native group signaling still takes precedence. Only an explicit opt-in, a successful basic signal check and `EINVAL` for the group flag allow the alternate path. It requires an unfiltered supervisor, a writable non-root subtree and functional `cgroup.kill`. Permission failures and lost identity never select this path. Each supervised process, including probes, joins its own temporary child cgroup before execution. Graceful delivery to current members is best effort; escalation targets the whole leaf. An empty leaf is not proof of a reusable session. Inspect quarantine after crashes.

Isolated x86_64 system services ran synthetic CLI fixtures on `5.15.0-191-generic` with delegation and on `6.12.107+deb13-cloud-amd64` using native signaling. Without opt-in the former rejected the group flag. This does not establish provider compatibility or support for every kernel in either series.

## Optional input retention

By default there is no automatic input deletion. To opt in for **new** runs, add this top-level setting (example durations, not defaults):

```json
{"retention":{"input_retention_ms":604800000,"request_digest_key_file":"secrets/request-digest.key","result_event_retention_ms":2592000000}}
```

Use a separate random 32-byte key encoded as 64 lowercase hex characters in a private regular file, relative to the config directory or absolute. Never reuse client secrets. Both durations are independent, positive and at most 3650 days. Expiration is measured from terminal finalization. Background maintenance clears the normalized input and manifest and removes the assembled prompt and context together after reservations, workspace uncertainty and charged delivery references are cleared. This is asynchronous logical removal, not a guarantee of physical deletion from SQLite, WAL, backups, CLI transcripts or providers. Results, events and delivery copies can contain input. Result expiry removes evidence too; shared skills and run references remain.

Replay uses a versioned HMAC-SHA256 identity from admission onward. Same-key retries still return the original receipt; changed input conflicts. To disable enrollment, remove `input_retention_ms` **but keep the key file configured**. Existing policies and digest-based replay still apply. Back up and test restoration of the key with the matching database and ownership records before enabling deletion. A missing or wrong key or unsupported normalization version prevents service startup for enrolled records. Restore the original key; do not generate a replacement. In-place key rotation is not supported.

## Testing

```sh
cargo test --locked --all-targets
```

The default suite needs no CLI or credentials. Tests that call real CLIs are `#[ignore]`d because they send provider requests. Run only the specific test you intend to authorize, with its required environment. See `tests/cli_live.rs` and `tests/cli_server.rs` for integration tests.

For the Linux adapter-only native Claude test, build `agent-runner-cli-helper` first. Set `AGENT_RUNNER_LIVE_CLAUDE` and `AGENT_RUNNER_LIVE_HELPER` to trusted absolute executable paths, and `AGENT_RUNNER_LIVE_CLAUDE_VERSION` to the exact reviewed `--version` output. The test uses the current CLI login, submits two turns with synthetic input, and leaves a native transcript. It can consume quota or incur charges. It does not open a daemon database.

```sh
cargo test --locked --lib runtimes::cli::tests::live_claude_native_output_and_resume -- --exact --ignored --nocapture
```

`examples/live_client` drives a real daemon through scenario files (`cargo run --example live_client -- plan all` shows the steps without starting anything). Its database checks require an existing, compatible test database. A passing `doctor --probe` verifies neither database compatibility nor permission to reuse a CLI state directory.

## License

Licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
