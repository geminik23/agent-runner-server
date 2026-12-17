# Getting started

[Documentation](README.md) · [Quick start commands](../README.md#quick-start-with-the-dummy-backend) · [Next: a real agent](agents.md)

You can test the full request path with a scripted answer. You need a shell on the server host, an unused loopback port (the example uses `48001`), `openssl`, `curl` with `-H @-` support, and `jq`. No CLI login, provider access or model credits are needed. Installing the software may require network access.

## Install or build

With Rust 1.89 or later, Cargo and a C compiler for bundled SQLite, choose **one** method:

- Install the published package: `cargo install --locked agent-runner-server`.
- Install the version in your source tree: `cargo install --locked --path .` from the source root. For a custom prefix, add `--root /your/prefix` and put its `bin` directory on `PATH`.
- Build without installing: `cargo build --locked --release` from the root. Add the absolute path of `target/release` to `PATH` for this shell, or use the full executable path. If you set a custom Cargo target directory, use that directory instead of `target`.

`--locked` uses the dependency versions in `Cargo.lock`. The binaries are `agent-runner-server` and `agent-runner-cli-helper`. Only real agents need the helper. Always install or upgrade both from the same version. Cargo does not install examples, CLI definitions or service units alongside the binaries.

## Prepare an isolated demo

Use a checkout or unpacked crate containing [the complete example](../examples/configs/dummy.json). If you only have the binaries, save the raw JSON as `dummy.json` in a new directory. Use an example matching your installation. For older releases without that file, follow the README for that release instead.

Follow the [quick start](../README.md#quick-start-with-the-dummy-backend) from the source root. If you saved the file separately, start in its directory and replace only the copy command with `cp dummy.json "$demo/config.json"`. Do not start the server directly against the source file. It resolves `client-secret` and `runs.sqlite` next to its configuration, not next to the binary.

The first terminal prints a `cd` command before starting the server. Run that command in the second terminal on the same host. Keep both working with the same private directory. Don't share the secret or start a second daemon on the same database.

## Verify what happened

The quick start defines `api` in terminal 2, saves `receipt.json` and sets `id`, `body` and `base`. Check the HTTP status separately from the run state:

| Observation | Meaning |
|---|---|
| `202`, `replay: false` | The request was recorded. It may not have started yet. |
| `succeeded` | The synthetic execution finished. |
| `availability: available`, `encoding: utf8` | `data` is a string. For this example, parse it as JSON to find `details.outcome.output`. |
| `200`, `replay: true`, same ID | Repeating the request recovered the receipt, not a second execution. |

After the replay, change **only** the question and keep the original key. Use the same shell as the first request:

```sh
changed=$(printf '%s' "$body" | jq '.input.request = "different"')
api -H 'Content-Type: application/json' -d "$changed" -o conflict.json -w '%{http_code}\n' "$base/runs"
jq -r '.error.code' conflict.json
```

Expected output:

```text
409
idempotency_conflict
```

To check persistence, stop the daemon with Ctrl+C in terminal 1 after the run finishes. Restart it with `agent-runner-server --config "$demo/config.json"` in that same shell. Repeat the original POST from terminal 2, **without** generating a new secret or key. Expect `200` and the same ID. For a new question in the same conversation, see [replay vs. resume](api.md#replay-vs-resume).

## If the example fails

| Symptom | First check |
|---|---|
| Cannot bind or connect | Check the listening address and port. If occupied, change the copied `listen` port and the client's `base` together. Never send the secret to another listener. |
| `secret_permissions` or `secret_unavailable` | Check that `client-secret` is a private regular file next to the copied JSON and readable by the daemon. |
| `401` or `403` | Check the directory, credential ID, secret, profile and grants. Don't print the token. |
| `200` on your first POST | An earlier request with the same key is already recorded in this namespace. |
| No output yet | Check `state` and `availability`; do not parse `data` while pending. For a terminal failure inspect `/evidence`. |

Stop the daemon before removing the disposable demo directory. Only remove the directory created for this exercise; the database contains plaintext and must never be committed. Do not use temporary storage for a persistent installation. A successful demo does not establish [CLI compatibility](agents.md#choose-an-example).
