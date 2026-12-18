# REST and MCP API

[Documentation](README.md) · [First request](../README.md#quick-start-with-the-dummy-backend) · [Configuration](configuration.md)

REST and MCP Streamable HTTP share one execution service. A **run** is one submitted job. A **session** connects turns in an agent conversation. A **profile** is the operator's approved execution configuration. Neither an HTTP connection nor an MCP transport session is the conversation.

## Authentication and transport

Use `Authorization: Bearer <credential_id>.<secret>` on every request to the configured loopback address. Keep the secret local. The credential selects an owner/client namespace, scopes and profile grants. REST POST bodies are JSON (`Content-Type: application/json`). Use the paths in the [operation reference](#operation-reference) without an extra prefix.

For MCP, point a compatible Streamable HTTP client at `/mcp` on the same listener. Supply the same bearer header. Protocol `2026-07-28` uses discovery and stateless requests; `2025-11-25` and `2025-06-18` use initialization and the returned `Mcp-Session-Id`. Use an SDK that sends the negotiated `MCP-Protocol-Version`. For `2026-07-28` tool calls, `Mcp-Method: tools/call` and `Mcp-Name` must match the request. Check `tools/list` for available operations. Verify your particular host before deployment.

Pass the same logical input as tool arguments, including IDs that REST puts in the path. For example, `runs_get` takes `{"run_id":"R1"}`. Inspect the tool result's `structuredContent` and check for errors; a successful HTTP exchange is not a run status. HTTP codes below refer to REST.

## Submit a run

`POST /v1/runs` or `agents_start` with the [dummy profile](../examples/configs/dummy.json):

```json
{
  "profile_id": "dummy",
  "workspace_id": "scratch",
  "idempotency_key": "first",
  "input": {"request": "hello"}
}
```

The server records a new run in SQLite before acknowledging admission. A `202 Accepted` response includes a `Location` header and a receipt, not the run state. Illustrative receipt excerpt (IDs shortened):

```json
{"run_id":"R1", "session_id":"S1", "replay":false}
```

![One possible run: persist the request before returning its ID, execute independently of the caller and serve the saved result later.](assets/run-lifecycle.svg)

Solid arrows are requests and dashed arrows are replies. Admission does not prove that execution has started. A worker can start before the caller sees the receipt or much later. Disconnecting does not cancel the job. A daemon restart preserves records, not a guarantee that an interrupted process will continue.

## Replay vs. resume

![Replay keeps R1 and S1. A follow-up with a new key creates R2 in S1.](assets/replay-vs-resume.svg)

| Intent | Request in the same client namespace | Outcome |
|---|---|---|
| Recover a lost response | Repeat the original body and key | `200`, original `run_id` and `session_id`, `replay: true`, even across REST and MCP |
| Change the question under the original key | Different input with key `first` | `409 idempotency_conflict`, no new run |
| Continue the conversation | New key and `session.mode: resume` with `session_id` | A new run in that session if admitted |
| Start over | New key, omit `session` or set `{"mode":"new"}` | A new run and a new session |

After the first run finishes, replace `S1` with its actual session ID. Both resume modes require `run_start` **and** `session_read`.

```json
{
  "profile_id": "dummy",
  "workspace_id": "scratch",
  "idempotency_key": "next",
  "session": {"mode": "resume", "session_id": "S1"},
  "input": {"request": "What did I just ask?"}
}
```

Dummy returns a scripted answer; this tests identity, not recall. For an already registered native conversation, `{"mode":"resume_native","native_id":"..."}` can replace the `session` value. Keep the original profile revision, workspace and skill bundle. The server does not silently replace a missing native conversation with a new one.

## Prepared workspaces

With the [prepared policy](configuration.md#externally-prepared-directories) configured, a trusted preparer creates `jobs/incident-42` and finishes preparing its contents. Do not replace, repurpose or remove the directory from before registration until release is confirmed. The runner verifies directory identity, **not** a commit, file contents or immutability. Use host controls if those guarantees matter.

1. Send this JSON to `POST /v1/workspaces` with the preparer's bearer token. Only a direct child name is accepted. The name, registration key and optional `preparation_revision` each use 1–128 ASCII letters, digits, `_` or `-`. The revision is a caller-supplied label. Omit it rather than sending `null`.

```json
{"workspace_id":"analysis","directory":"incident-42","registration_key":"register-42","preparation_revision":"snapshot-42"}
```

A successful response contains `workspace_id`, `workspace_ref` and `state`. Save the reference. If the response is lost, repeat the identical registration key and body to recover the same reference and its current state. This does not start a run. Changing the input under that key or registering the same name again with a new key is a conflict.

2. Replace `ws_example` with the returned reference and `codex` with an authorized profile. Send to `POST /v1/runs` or MCP `agents_start`:

```json
{"profile_id":"codex","workspace_id":"analysis","workspace_ref":"ws_example","idempotency_key":"review-42","input":{"request":"Review the failure in the supplied sources."}}
```

The CLI starts in `jobs/incident-42`, not `jobs`. Keep both IDs on [resume](#replay-vs-resume), with a new run key. A different agent needs a new session. `workspace_ref` is mandatory for prepared policies and invalid for all other workspace types. A key replay recovers the original receipt; it does not re-enter the directory.

3. `GET /v1/workspaces/{workspace_ref}` reports the registration state and `blockers`. `ready` is a registration state, not permission to delete files. Wait for `queued`, `running` or `unsettled` work. For `recovery_required` check [offline maintenance](operations.md#failures-cancellation-and-quarantine); for `identity_unverified` preserve the original directory and check its identity. An empty list is not a release.

4. Stop issuing work. To end future runs and resumes for **all** sessions bound to this registration, send the following JSON to `POST /v1/workspaces/{workspace_ref}/release`:

```json
{"confirm_end_sessions":true}
```

A reservation from a previous workspace policy can block registration, execution or release even if there are no runs under the new reference. On `409 workspace_in_use`, preserve the directory and [check the previous policy](operations.md#changing-workspace-policies). A rejected registration consumes no key or capacity.

Busy requests fail without cancelling work or scheduling a later release. Only `state: released` confirms handback. Repeating the release is safe even after external removal. The runner does not delete files, native history or past receipts. The preparer decides whether to keep the files and checks for other users before disposal.

### Try the Python caller

From a Linux checkout containing [the Python example](../examples/prepared_workspace.py) and [Dummy settings](../examples/configs/dummy.json), use Python 3.9+ and the 0.2.0 server. The example was added after the 0.2.0 release; it is not in that archive. You do not need a model account, an SDK or an existing daemon.

```sh
cargo build --locked --bin agent-runner-server
python3 examples/prepared_workspace.py --server target/debug/agent-runner-server
```

If the server is on `PATH`, skip the build and run `python3 examples/prepared_workspace.py`. With a custom target directory, pass the actual binary path. Building may download dependencies. The example itself only uses an ephemeral IPv4 loopback port, a private directory under `/tmp`, a generated credential and a new database. It starts a real server twice and uses one credential for both roles. Dummy returns scripted text; it does **not** read the incident file or demonstrate model recall.

Look for `Replay after restart: same run`, then `Resume: new run, same session`. The caller waits for settlement, confirms release, removes its own child and recovers the first receipt. The final `409 workspace_released` is expected: a new turn is no longer allowed. On success the example removes its disposable installation. On failure it reports the private directory for inspection. Do not share its secret or database. A new invocation creates a separate demo, not a retry of an uncertain request.

## Reading an outcome

Poll `GET /v1/runs/{run_id}` with a bounded wait. `queued`, `preparing` and `running` are nonterminal. Stop at `succeeded`, `failed`, `cancelled`, `timed_out` or `interrupted`. A successful execution does not establish that an answer is correct or an external action succeeded.

- **Result** (`/result`): check `availability` first. `pending` means not ready, `expired` means the payload is no longer available, and `available` includes `revision`, `encoding` and `data`. Decode `base64` to bytes; `utf8` data is already a string. For the dummy example, parse the JSON string in `data` and read `details.outcome.output` to obtain `Scripted dummy output`. Do not assume failed or truncated results have that field.
- **Evidence** (`/evidence`): what the runner could establish about dispatch, cleanup, warnings and validation, without the answer text.
- **Metadata** (`/metadata`): recorded configuration, timing and usage, not an invoice or a live probe.
- **Events** (`/events?limit=10&after=0`): bounded observations. Supply `limit` and use `next_after` for the next page when present.

To cancel, POST `{}` to `/v1/runs/{run_id}/cancel` or call `runs_cancel` with the ID. `cancel_requested` is not confirmed cleanup. Other outcomes include `already_terminal`, `timed_out` and `interrupted`. Read the terminal state and [recovery guidance](operations.md#failures-cancellation-and-quarantine) before making another attempt. Cancellation cannot roll back external effects.

## Errors

REST errors include a code, for example `{"error":{"code":"idempotency_conflict"}}`. A status alone is not a retry policy.

| HTTP | Examples | First check |
|---|---|---|
| 400 | `invalid_request` | JSON syntax, duplicate keys, field names and size limits |
| 401 / 403 | `unauthenticated` / `forbidden` | Bearer credential, scopes and grants |
| 404 | `not_found` | ID and caller namespace |
| 409 | `idempotency_conflict`, `session_busy`, `session_incompatible` | Original request, active turn, profile and session bindings |
| 409 | `workspace_in_use`, `workspace_released` | Inspect blockers or register a new directory; never repurpose the old reference |
| 429 | `workspace_capacity`, `workspace_history_capacity` | Release unused registrations or review the cumulative history limit, respectively |
| 503 | `workspace_unverified` | Check identity, access and recovery evidence before retrying |
| 429 | `queue_full`, `request_rate`, `request_capacity`, `delivery_quota` | Global outstanding limit, transport pressure or delivery quota; a full resource group alone does not reject admission |

If admission is uncertain, repeat the **same** request and key. Do not interpret a lost response as permission to create a new run. Deduplicating submissions does not guarantee exactly-once external effects.

## Operation reference

| REST | MCP tool | Required scopes |
|---|---|---|
| `GET /v1/agents` | `agents_list` | `run_start` |
| `GET /v1/agents/capabilities` | `agents_capabilities` | `run_start` |
| `POST /v1/workspaces` | REST only | `workspace_manage` and policy grant |
| `GET /v1/workspaces/{workspace_ref}` | REST only | `workspace_manage` and policy grant |
| `POST /v1/workspaces/{workspace_ref}/release` | REST only | `workspace_manage` and policy grant |
| `POST /v1/runs` | `agents_start` | `run_start` plus applicable session, skill and hook scopes |
| `GET /v1/runs/{run_id}` | `runs_get` | `run_read` |
| `GET /v1/runs/{run_id}/result` | `runs_result` | `run_read` |
| `GET /v1/runs/{run_id}/evidence` | `runs_evidence` | `run_read` |
| `GET /v1/runs/{run_id}/metadata` | `runs_metadata` | `run_read` |
| `GET /v1/runs/{run_id}/events?limit=10` | `runs_events` | `run_read` |
| `POST /v1/runs/{run_id}/cancel` | `runs_cancel` | `run_cancel` |

[Health and operational queries](operations.md#local-operations) are REST-only and require `operations_read`.

### Skills, completion hooks and inbox

Skills are immutable, versioned Markdown instructions. They do not install CLI extensions, execute scripts or grant permissions. Hooks select configured destinations for terminal events. A failed notification never causes another agent execution.

In a run request, omit `skills` or `hooks` for defaults, use `[]` for none or provide the entire ordered selection (up to 32 references each). For example, `"skills":[{"skill_id":"review","version":"v1"}]` requires `skill_read`; `"hooks":[{"hook_id":"notify","version":"v1"}]` requires `hook_read` and `run_read`. Use a client with these grants, not the minimal dummy client.

| REST | MCP tool | Required scopes |
|---|---|---|
| `GET /v1/skills?limit=10` or `POST /v1/skills/list` | `skills_list` | `skill_read` |
| `GET /v1/skills/{id}/{version}` or `POST /v1/skills/get` | `skills_get` | `skill_read` |
| `POST /v1/skills` | `skills_register` | `skill_read`, `skill_write` |
| `POST /v1/skills/enabled` or `POST /v1/skills/{id}/{version}/enabled` | `skills_set_enabled` | `skill_read`, `skill_write` |
| `GET /v1/skill-defaults` | `skills_defaults` | `skill_read` |
| `POST /v1/skill-defaults` | `skills_set_defaults` | `skill_read`, `skill_write` |
| `GET /v1/destinations` | `destinations_list` | `hook_read` |
| `POST /v1/hooks/list` | `hooks_list` | `hook_read` |
| `POST /v1/hooks/get` | `hooks_get` | `hook_read` |
| `POST /v1/hooks` | `hooks_register` | `hook_read`, `hook_write` |
| `POST /v1/hooks/enabled` | `hooks_set_enabled` | `hook_read`, `hook_write` |
| `GET /v1/hook-defaults` | `hooks_defaults` | `hook_read` |
| `POST /v1/hook-defaults` | `hooks_set_defaults` | `hook_read`, `hook_write` |
| `POST /v1/inbox/list` | `inbox_list` | `inbox_read` |
| `POST /v1/inbox/ack` | `inbox_ack` | `inbox_ack` |
| `POST /v1/deliveries/list` | `runs_deliveries` | `run_read`, `hook_read` |
| `POST /v1/deliveries/reconcile` | `delivery_reconcile` | `run_read`, `hook_read`, `delivery_reconcile` |

List calls take `limit` and an optional `after` cursor. For deliveries include `run_id`; acknowledge an inbox item with `inbox_id`. Reconciliation requires a separate destination grant and an independently confirmed `outcome` (`confirmed_delivered` or `confirmed_not_delivered`) for a `delivery_id`.

## Interpreting the details

### Reading execution evidence

Use `runs_evidence` with `run_read` to inspect the outcome without downloading the result. Use `runs_result` to retrieve the payload as UTF-8 or base64. For example, if an executable is replaced before preflight:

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

`evidence` is null while `pending`, after `expired`, and for `available` results without a recorded observation. `started_or_unknown` does not prove the agent started. Cleanup and session disposition describe the terminal decision, not current reservations. A warning count of zero with partial coverage is not evidence that every tool succeeded. A null `validation_passed` means no validation decision is reported. Check external effects before retrying.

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

A `required` profile needs both `native_output: true` and the same schema. An `unavailable` profile rejects native requests. The runner validates `structured_output` and returns the JSON as an output string. Missing structured output fails the run without falling back to text. Verify that your pinned Claude Code version supports `--json-schema` for both new and resumed sessions.
