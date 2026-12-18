# Agent Runner Server

**A self-hosted execution server for AI agents.**

Run Codex, Claude Code, and OpenCode as asynchronous jobs over REST or MCP. Submit a request, receive a run ID, and retrieve the outcome later without keeping a connection open or managing CLI processes.

The project began as a server-side use case for the [`ai-agents`](https://github.com/geminik23/ai-agents) framework. The current implementation supports coding-agent CLIs first; `ai-agents` integration is not yet implemented.

[Quick start](#quick-start-with-the-dummy-backend) · [Agent setup](docs/agents.md) · [REST and MCP](docs/api.md) · [Operations](docs/operations.md)

![Your application calls Agent Runner over authenticated loopback. The server stores runs in SQLite and supervises one installed CLI, which may contact a model provider.](docs/assets/overview.svg)

<a name="what-it-does"></a>

## Why Agent Runner?

- **Recover a lost receipt.** The server records a run in SQLite before acknowledging it. Repeat the same request with the same key in the same client namespace to recover its ID, even across REST and MCP.
- **Use one API for different agents.** Your application selects an approved profile and workspace instead of constructing commands and passing credentials to each CLI.
- **Use a prepared directory.** [Register an ordinary folder](docs/api.md#prepared-workspaces) without restarting the server, run agents there and release it without deleting its contents.
- **Continue a conversation.** Resume a registered session with a new request. Conflicting workspaces wait; independent ones can run in parallel.
- **Inspect what happened.** The server supervises timeouts, cancellation and cleanup. Read the result and execution evidence before deciding what to do next.

## Supported agents

| Backend | Included example profiles |
|---|---|
| Codex | [WSL2 x86_64](examples/cli-profiles/codex.json) |
| Claude Code | [Linux x86_64](examples/cli-profiles/claude-linux.json) · [WSL2 x86_64](examples/cli-profiles/claude.json) |
| OpenCode | [WSL2 x86_64](examples/cli-profiles/opencode.json) |
| Dummy | [Scripted responses, no model account](examples/configs/dummy.json) |

<a name="build"></a>

## Installation

Use Rust 1.89 or newer (edition 2024) and a C compiler for bundled SQLite. Install the [published crate](https://crates.io/crates/agent-runner-server):

```sh
cargo install --locked agent-runner-server
```

Or run `cargo install --locked --path .` from a source checkout. Keep `agent-runner-server` and `agent-runner-cli-helper` on `PATH` and upgrade them together. Only real agents need the helper. See [building without installing](docs/getting-started.md#install-or-build).

## Quick start with the dummy backend

Try a complete run without sending anything to a model. Use two terminals on the same host, `openssl`, `curl` and `jq`. The demo writes a secret, configuration and SQLite database to a new private directory in `/tmp`.

**Terminal 1 — start the server.** Run from the source root. Cargo installs binaries only; if you installed from the registry, [get the example first](docs/getting-started.md#prepare-an-isolated-demo).

```sh
umask 077
demo=$(mktemp -d /tmp/agent-runner.XXXXXXXX) &&
  cp examples/configs/dummy.json "$demo/config.json" &&
  openssl rand -hex 32 > "$demo/client-secret" &&
  printf 'cd %s\n' "$demo" &&
  agent-runner-server --config "$demo/config.json"
```

**Terminal 2 — submit a request.** Run the `cd` command printed above. Wait for the server to listen on `127.0.0.1:48001`. The helper below passes the bearer header through standard input.

```sh
base=http://127.0.0.1:48001/v1
api() {
  printf 'Authorization: Bearer local.%s\n' "$(cat client-secret)" |
    curl -q -sS --noproxy '*' -H @- "$@"
}
body='{"profile_id":"dummy","workspace_id":"scratch","idempotency_key":"first","input":{"request":"hello"}}'
api -H 'Content-Type: application/json' -d "$body" -o receipt.json -w '%{http_code}\n' "$base/runs"
id=$(jq -er .run_id receipt.json)
jq '{run_id, session_id, replay}' receipt.json
```

Expect `202` and `replay: false`. This is a receipt, not a completed result. Repeat the status query until it says `succeeded`. If it fails, [inspect the evidence](docs/api.md#reading-execution-evidence).

```sh
api "$base/runs/$id" | jq -r .state
```

**Read the answer.** This example returns `Scripted dummy output` inside a UTF-8 JSON string.

```sh
api "$base/runs/$id/result" | jq -r '.data | fromjson | .details.outcome.output'
```

**Repeat the request.** Expect `200`, `replay: true` and `same_run: true`. No second job is created.

```sh
api -H 'Content-Type: application/json' -d "$body" -o replay.json -w '%{http_code}\n' "$base/runs"
jq --arg id "$id" '{replay, same_run: (.run_id == $id)}' replay.json
```

Try [changing the input under the same key](docs/getting-started.md#verify-what-happened) to see a `409` conflict. Stop the server with Ctrl+C in terminal 1 when finished.

<a name="using-codex-claude-code-or-opencode"></a>
<a name="using-the-installed-cli-version"></a>

## Using real agents

Install and authenticate the CLI as the daemon's OS user. [Configure an agent](docs/agents.md) with a matching helper, an approved directory and realistic limits. The included profiles pin CLI versions and restrict tools to read-only analysis. [Accepting the installed version](docs/agents.md#using-the-installed-cli-version) does not guarantee compatibility.

<a name="api-summary"></a>
<a name="reading-execution-evidence"></a>
<a name="reading-run-metadata"></a>
<a name="selecting-an-output-contract"></a>

## REST and MCP

| Action | REST | MCP tool at `/mcp` |
|---|---|---|
| Submit or replay | `POST /v1/runs` | `agents_start` |
| Check status | `GET /v1/runs/{run_id}` | `runs_get` |
| Read output | `GET /v1/runs/{run_id}/result` | `runs_result` |
| Inspect execution | `GET /v1/runs/{run_id}/evidence` | `runs_evidence` |
| Cancel | `POST /v1/runs/{run_id}/cancel` | `runs_cancel` |

See the [API reference](docs/api.md) for permissions, [replay vs. resume](docs/api.md#replay-vs-resume), [metadata](docs/api.md#reading-run-metadata), [structured output](docs/api.md#selecting-an-output-contract), skills and completion notifications. Verify compatibility with your MCP host.

<a name="delegated-cgroup-v2"></a>
<a name="failures-cancellation-and-quarantine"></a>

## Requirements and current limits

- Run the client and server on the same workstation, on-premises host or cloud VM. The listener accepts authenticated loopback traffic only. Direct remote access and OAuth are not supported.
- Real agents require [Linux process supervision](docs/operations.md#host-requirements), normally Linux 6.9 or a backport. Older kernels may qualify for [delegated cgroup v2](docs/operations.md#delegated-cgroup-v2). A dummy run does not test this.
- Trust the service account and agents. Workspaces are not a sandbox. SQLite stores prompts, skills and results in plaintext. Protect backups. CLIs may send data to external providers and incur charges.
- A successful run does not certify the answer. Cancellation is not rollback. Interrupted CLI work is not automatically retried. [Check cleanup and quarantine](docs/operations.md#failures-cancellation-and-quarantine) before starting another attempt.

<a name="optional-execution-limits"></a>
<a name="optional-input-retention"></a>
<a name="check-a-local-configuration"></a>
<a name="local-operations"></a>

## Documentation

[Documentation index](docs/README.md) · [Configuration and limits](docs/configuration.md) · [Retention](docs/configuration.md#optional-input-retention) · [Diagnostics](docs/operations.md#check-a-local-configuration) · [Service deployment](docs/operations.md#local-operations)

Reading on crates.io? See the [source and guides on GitHub](https://github.com/geminik23/agent-runner-server) and select the tag matching your installation.

<a name="testing"></a>

## Development

Run `cargo test --locked --all-targets` without CLI credentials. [Live tests](docs/agents.md#testing-real-integrations) require explicit setup and may incur charges.

## License

[Apache License, Version 2.0](LICENSE-APACHE)
