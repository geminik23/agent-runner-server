# Configuration

[Documentation](README.md) · [Agent setup](agents.md) · [Operations](operations.md)

Start from [a complete dummy configuration](../examples/configs/dummy.json). **Copy it to a private directory before use.** Relative database, secret and workspace paths resolve from the configuration file's directory. The settings below describe JSON fields, not a second file to concatenate. Examples are excerpts unless marked complete.

## Server and credentials

Use `schema_version: 1`. The file must be at most 1 MiB, with no duplicate keys or unknown settings. `listen` requires a numeric loopback address and nonzero port, for example `127.0.0.1:48001`. `database` names a SQLite file; use a new file for a fresh installation. See [database compatibility](operations.md#database-compatibility) before changing an existing installation.

Supply at least one entry in each of `clients` and `profiles`.

| Client field | How to choose it |
|---|---|
| `credential_id`, `secret_file` | The ID goes before the dot in the bearer token. Generate 32 random bytes encoded as 64 lowercase hex characters in a private regular file, not a symlink. On Unix, remove all group and other permissions. |
| `generation` | Identify this credential registration. Do not reuse the generation for a replacement credential; queued work is reauthorized before launch. |
| `owner_id`, `client_id` | Together define the namespace for runs, sessions and idempotency keys. Use distinct namespaces for unrelated clients. |
| `scopes` | Grant only the [operations](api.md#operation-reference) the client needs. `operations_read` is a separate operator grant. |
| `profiles` | IDs of approved execution profiles. A request selects a profile and one of its granted workspace IDs, not a command or filesystem path. |
| `managed_workspace_ids` | Optional list of prepared policy IDs this credential may manage. Requires `workspace_manage` and a matching owner/client namespace. Separate from the profile's execution grants. |
| `destinations`, `reconciliation_destinations` | Optional grants for completion delivery and explicit reconciliation, respectively. |

Each profile has `profile_id`, `revision`, `workspaces`, `max_input_bytes` and exactly one of `scenario` or `cli`. Change the revision when changing the definition. A CLI profile may also define [native structured output](api.md#selecting-an-output-contract). Dummy scenarios are `success`, `delayed-success`, `structured-success`, `warning`, `mixed-warnings`, `partial-warnings`, `incomplete` and `failure`.

## Workspaces

The dummy example uses a logical `scratch` ID without a registry. For CLI execution, register directories and grant their IDs in the profile. Create the directories first. Keep the private ownership directory outside the workspaces and do not put credentials in a working tree.

```json
{
  "workspaces": {
    "ownership_directory": "owner",
    "entries": [
      {"id":"repo", "revision":"v1", "access":"exclusive", "location":{"kind":"existing", "path":"/path/to/repo"}},
      {"id":"scratch", "revision":"v1", "access":"exclusive", "location":{"kind":"managed", "root":"sessions", "max_sessions":10}}
    ]
  }
}
```

`existing` uses the directory you prepared. `managed` allocates a directory per session under a private root; `max_sessions` limits that allocation, not worker concurrency. CLI access is currently `exclusive`. Overlapping directories cannot be used concurrently even if registered under different IDs. An unrelated workspace can proceed if other limits allow it. Preserve ownership records and journals across restarts.

### Externally prepared directories

Use `prepared` on Linux to run in directories created **after startup**, without restarting or editing the configuration per job. Use an ordinary service-account-owned parent such as `jobs` (0700 or 0755; no group/other write). It needs no separate mount, administrator privileges or Git repository. Keep `owner` private (0700). The database, ownership directory, native state, static workspaces and other prepared roots must not overlap the prepared tree. Sibling directories on one filesystem work. Use a supported [v2 database](operations.md#database-compatibility).

Add this entry to `workspaces.entries`:

```json
{
  "id": "analysis",
  "revision": "policy1",
  "access": "exclusive",
  "location": {
    "kind": "prepared",
    "root": "jobs",
    "owner_id": "owner",
    "client_id": "client",
    "max_active": 8,
    "max_history": 36500
  }
}
```

Grant `analysis` in the execution profile's `workspaces`. Give the preparer `workspace_manage` and `"managed_workspace_ids": ["analysis"]`. Both roles may use the same credential or separate credentials in the configured namespace. A management-only client can use `"profiles": []`. Management alone grants no run permission. A reference is not a credential.

The daemon enrolls new roots together during startup, before the first registration. A root stays bound to its installation even with no active children. For routine jobs, keep the policy and register a new child name. Before switching an existing tree to `prepared`, follow [the transition checks](operations.md#changing-workspace-policies).

Choose `1 <= max_active <= max_history <= 1000000`. A release frees an active slot but retains the key, name and reference for safe retries. Never reuse a directory name under the same policy. Size the history limit for the lifetime of the policy; raise it before it fills. There is no automatic eviction. A policy revision change prevents new execution of previous registrations but still allows authorized inspection and release. Do not reassign the root or namespace to a different installation.

See the [register, run and release example](api.md#prepared-workspaces). For Rust callers, account for the new `WorkspaceLocation::Prepared` (Linux), `Scope::WorkspaceManage` and workspace storage errors in exhaustive matches. Use `ClientRegistration::with_managed_workspace_ids` for management grants and `RunHandle::start` for resolution; `authorize_start` alone cannot validate a dynamic reference.

## Request and execution budgets

The numbers in `dummy.json` are examples, not inferred defaults. Durations ending in `_ms` are milliseconds. Keep the file's required fields when editing a section.

| Section | Settings |
|---|---|
| `access` | `max_request_bytes` bounds a start request, `max_skill_bytes` bounds skill content, and `max_identifier_bytes` bounds identifiers. Leave room for the JSON envelope around `input.request`. |
| `run` | `max_workers`, `max_outstanding` and optional `queue_timeout_ms` control [capacity](#optional-execution-limits). `run_timeout_ms` includes queuing. `cleanup_grace_ms` must exceed the largest CLI cleanup budget. |
| `run` storage and events | `database_queue`, `event_buffer`, `max_events_per_run`, `max_event_bytes`, `max_result_bytes`, `max_page_size` bound buffering, storage and pages. `poll_interval_ms` controls polling. |
| `transport` sizes | `max_request_bytes`, `max_response_bytes`, `max_header_bytes` apply to HTTP. Allow at least `access.max_request_bytes + 4096` for requests. |
| `transport` concurrency | `max_inflight`, `max_connections`, `requests_per_second` and `burst` limit traffic independently of run admission. |
| `transport` lifetime | Keep `request_timeout_ms < connection_idle_timeout_ms < connection_max_lifetime_ms`. `shutdown_grace_ms` controls shutdown. `max_mcp_sessions` and `mcp_session_idle_ms` bound MCP transport sessions, not agent conversations. |

For `transport.max_response_bytes`, allow at least `8192 + 16 × max(max_event_bytes × max_page_size, max_result_bytes, max_payload_bytes)`, using the `run` limits and the delivery payload limit (zero if disabled). The budget accounts for encoding overhead. Check the resulting file with [doctor](operations.md#check-a-local-configuration).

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

Before changing or removing group assignments, drain affected work and resolve uncertain cleanup using [offline maintenance](operations.md#failures-cancellation-and-quarantine). A changed binding for a queued, active or cleanup-uncertain run prevents startup. Restore the prior mapping to drain the queue; do not edit the database. Lowering a limit does not terminate existing work. New claims wait until occupancy is below the new limit.

## Completion inbox

Add `delivery` at the top level to enable [completion hooks](api.md#skills-completion-hooks-and-inbox). For example, with the dummy example's event and response limits:

```json
{
  "delivery": {
    "max_pending": 32, "max_workers": 1, "max_payload_bytes": 32768,
    "max_attempts": 3, "delivery_ttl_ms": 3600000, "retention_ms": 86400000,
    "lease_ms": 10000, "timeout_ms": 5000, "retry_ms": 1000, "poll_ms": 250,
    "destinations": [{"id":"local-inbox", "revision":"v1", "kind":"inbox", "deduplication":false}]
  }
}
```

Grant the client `"destinations":["local-inbox"]` and the scopes for its hook and inbox operations. Register and select a hook to receive notifications. A destination alone does not subscribe the client. Keep `lease_ms` above `timeout_ms` and `max_payload_bytes` at least `12 × run.max_event_bytes + 8192`. The `webhook_test` and `notion_mock` connectors are for synthetic loopback tests only, not production integrations.

## Optional input retention

By default there is no automatic input deletion. To opt in for **new** runs, add this top-level setting (example durations, not defaults):

```json
{"retention":{"input_retention_ms":604800000,"request_digest_key_file":"secrets/request-digest.key","result_event_retention_ms":2592000000}}
```

Use a separate random 32-byte key encoded as 64 lowercase hex characters in a private regular file, relative to the config directory or absolute. Never reuse client secrets. Both durations are independent, positive and at most 3650 days. Expiration is measured from terminal finalization. Background maintenance clears the normalized input and manifest and removes the assembled prompt and context together after reservations, workspace uncertainty and charged delivery references are cleared. This is asynchronous logical removal, not a guarantee of physical deletion from SQLite, WAL, backups, CLI transcripts or providers. Results, events and delivery copies can contain input. Result expiry removes evidence too; shared skills and run references remain.

Replay uses a versioned HMAC-SHA256 identity from admission onward. Same-key retries still return the original receipt; changed input conflicts. To disable enrollment, remove `input_retention_ms` **but keep the key file configured**. Existing policies and digest-based replay still apply. Back up and test restoration of the key with the matching database and ownership records before enabling deletion. A missing or wrong key or unsupported normalization version prevents service startup for enrolled records. Restore the original key; do not generate a replacement. In-place key rotation is not supported.
