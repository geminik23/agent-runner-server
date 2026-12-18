# Operations

[Documentation](README.md) · [Configuration](configuration.md) · [Agent setup](agents.md)

## Host requirements

Run the client and daemon in the same loopback network environment. A workstation, on-premises server or cloud VM can host them. The CLI may still contact an external provider. Do not expose the listener to untrusted clients. The daemon, helper and agents share the service account's privileges; workspace coordination is not a sandbox.

Real CLI execution requires Linux with `pidfd_open`, `waitid(P_PIDFD)` and `pidfd_send_signal`. The default path requires `PIDFD_SIGNAL_PROCESS_GROUP` (Linux 6.9 or a backport). On an older kernel, check the [delegated alternative](#delegated-cgroup-v2) in the service itself. Test actual permissions, mounts and process cleanup; a kernel version, a passing dummy request or a working VM does not establish container support.

Start with `doctor` for a new installation. For an interrupted run, read its [evidence](api.md#reading-execution-evidence) and check [current restrictions](#local-operations) before attempting recovery. Commands below assume the matching binaries are on `PATH` and your working directory contains the trusted `config.json`.

## Check a local configuration

Run `doctor` as the daemon's OS user, with the same environment and trusted configuration. It does not bind the listener, claim workspace ownership or create a session. Only `--storage` opens the run database.

```sh
agent-runner-server --config config.json doctor
agent-runner-server --config config.json doctor --profile codex --json
agent-runner-server --config config.json doctor --profile codex --probe
```

The default checks validate shared settings, secret files and the selected profiles. For CLI profiles, the supervisor checks basic and process-group signaling against its own child before `exec`. It does not run the configured helper or CLI. A dummy-only selection skips that check. `--profile` limits installation checks, not shared JSON, registration or workspace validation. A passing selection does not make a different broken profile startable.

Each selected CLI profile checks its existing workspaces and managed roots for forbidden entries along the ancestor chain. For example, a personal `.codex` above a workspace is not exempt when `CODEX_HOME` points elsewhere. Use a workspace outside the conflicting tree rather than deleting personal configuration. `managed_session_not_checked` and `prepared_child_not_checked` mean the profile check covered the root, not an individual session or externally prepared child. The runner rechecks the actual directory before launch.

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
| `invalid_workspace` | Check workspace paths, directory permissions, the private ownership directory and conflicting or nested mounts, including bind aliases. Do not remove host mounts or ownership records to force startup. |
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
| `workspace_in_use` | The proposed root overlaps earlier work. [Settle it under the previous configuration](#changing-workspace-policies) before retrying. |
| `owner_mismatch` / `owner_missing` | Database and native state paths, devices and inodes; preserve the original installation |
| `database_sidecar_unverified` / `checkpoint_unverified` / `journal_pending` | A stopped, consistent snapshot cannot be established; use the matching build and recovery procedure |

## Ownership and restart

The daemon and offline maintenance take the same exclusive locks. If the database or execution state is locked, check for a running or stopping daemon and any maintenance command using the same database, ownership directory or native state. The message does not identify the holder. Wait for shutdown to finish and never delete ownership records or journals to bypass a conflict.

A successful shutdown releases the instance locks, not quarantined resources. If `quarantine release` reports that the release was applied but lock cleanup failed, the change was not rolled back. Check for other owners and inspect `quarantine list` before deciding what to do next.

## Changing workspace policies

Register new jobs under the same prepared root. Releasing the last child does **not** release the root. To switch a tree from `existing` or `managed` to `prepared`:

1. Stop new submissions to that tree. Finish or cancel outstanding runs and check their cleanup. Stop the daemon and resolve any [quarantine](#failures-cancellation-and-quarantine) with the original configuration, including sessions that still need that configuration for maintenance.
2. Use a [version 2 database](#database-compatibility). Replace the old entry rather than configuring both policies at once. With writers stopped, run `doctor --storage` against the proposed configuration. On `workspace_in_use`, return to the old configuration, settle the affected work and retry. Do not move a reserved directory to work around a conflict.
3. Start the daemon. Only startup enrolls new roots; `quarantine list` can reconcile existing records but does not enroll new policies. A rejected digest key or a busy listener does not enroll roots.

New roots commit together. Before the database commit, a failed attempt may leave a `.agent-runner-claim` and an initial witness, but the previous configuration remains usable. After commit, **keep the new policies** even if startup was interrupted before the listener served requests. Retry with the same installation, root paths, policy IDs and namespaces to finish publication. If evidence is incomplete or inconsistent, preserve it and verify the matching backup rather than deleting files. A read-only diagnostic cannot finish a pending claim.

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
agent-runner-server --config config.json quarantine list
agent-runner-server --config config.json quarantine release "<run_id>" --confirm-no-cli-process
```

`list` shows what each entry blocks and whether its recorded helper still runs. Before using `release`, check that no CLI process from the run remains. The command refuses while the recorded helper or a process with a working directory inside the run's workspace is still running. It makes a session with a known native ID resumable again, abandons one without an ID, or releases an unstarted workspace and session.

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

Linux host examples: [user service](../examples/agent-runner-user.service) for an existing login, or [system service](../examples/agent-runner.service) for a dedicated unprivileged account. Adapt the executable, config, HOME, PATH, state and working directories first. Provision the matching helper and login as that account, restrict credentials and SQLite to it, and run `doctor` in the same environment. Do not run two instances over one database or native state. Stop before changing credentials, CLI versions or ownership; update profile revisions and check again before restart.

`KillMode=mixed` initially signals the daemon, allowing it to coordinate helper cleanup. Set `TimeoutStopSec` above the configured shutdown and cleanup budgets with margin. A forced cgroup kill can interrupt cleanup; inspect quarantine after restart. Verify both units with `systemd-analyze verify` (use `--user` for the user unit) and exercise stop, restart and forced termination on the target host before deployment. The examples are not turnkey deployments.

### Delegated cgroup v2

For an older Linux host, first confirm that the group flag is unsupported, not blocked by policy. Use a dedicated unprivileged service with a private delegated subtree on the unified `/sys/fs/cgroup` mount and a service manager that cleans the entire unit on daemon death. For the [system service example](../examples/agent-runner.service), add this optional drop-in, adapting paths to your installation:

```ini
[Service]
Delegate=yes
Environment=AGENT_RUNNER_CGROUP_V2=1
ExecStartPre=/usr/local/bin/agent-runner-server --config /etc/agent-runner/config.json doctor --probe --json
```

`ExecStartPre` is an optional installation check. It runs configured version probes and a failure blocks startup of the whole unit. Running `doctor` from a login shell, even as the same user, does not test the unit's delegation. Do not grant root privileges or delegate a shared hierarchy. Use trusted agents only: this coordinates cleanup, not isolation from code that can modify cgroup membership.

Native group signaling still takes precedence. Only an explicit opt-in, a successful basic signal check and `EINVAL` for the group flag allow the alternate path. It requires an unfiltered supervisor, a writable non-root subtree and functional `cgroup.kill`. Permission failures and lost identity never select this path. Each supervised process, including probes, joins its own temporary child cgroup before execution. Graceful delivery to current members is best effort; escalation targets the whole leaf. An empty leaf is not proof of a reusable session. Inspect quarantine after crashes.


## Database compatibility

The server initializes an empty database with the [initial schema](../migrations/0001_initial.sql) and [version 2 additions](../migrations/0002_prepared_workspaces.sql) (`application_id=0x41525331`, `user_version=2`). Existing supported version 1 databases continue to work **without automatic migration**. Both versions must match their exact schema definitions. A development database can be incompatible even if it reports version 1. The JSON configuration still uses `schema_version: 1`.

**Older binaries that only support version 1 cannot open version 2.** To upgrade an existing installation, stop the daemon and all other writers, preserve a consistent backup of the installation described below, and use the original configuration and service account. Run these commands with the new binary:

```sh
agent-runner-server --config config.json doctor --storage
agent-runner-server --config config.json migrate --to 2
agent-runner-server --config config.json doctor --storage
```

Proceed only after a successful storage check. The migration takes the daemon's database lock, requires an existing supported database and commits the schema and version together. A repeat on a matching version 2 database is a no-op. If interrupted, keep the database and sidecars together, verify the stopped installation and retry only after recovery. There is no in-place downgrade. To enable [prepared workspaces](configuration.md#externally-prepared-directories), migrate using the original configuration before adding the prepared policy.

Keep the root's `.agent-runner-prepared`, `.agent-runner-current` and any `.agent-runner-claim` or `.agent-runner-next` together with the matching database and ownership records. Never remove these files to force registration. A missing policy, changed identity or unmatched recovery record can prevent startup. Use the [configuration matching the committed roots](#changing-workspace-policies). An interrupted update may need a normal restart to reconcile staging; `doctor --storage` does not repair it. Neither the witness nor a reservation detects a simultaneous rollback of the entire installation. Keep different installations' trees disjoint; the runner does not coordinate unrelated processes or scan other installations for parent directories. Quarantine maintenance resolves the registered child, not the full parent. It does not replace explicit workspace release.

For a fresh setup, use a separate database, ownership directory and independently provisioned CLI state. Do not change SQLite headers or remove ownership records to force a reset. Preserve the original database, workspace and native-state ownership records, journals and any request digest key together. Use the matching earlier build for older data; rolling back only the database can lose launch history.
