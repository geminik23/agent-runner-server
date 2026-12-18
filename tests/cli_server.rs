#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::{
    os::unix::{
        ffi::OsStringExt,
        fs::{MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::tempdir;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
fn account_home() -> PathBuf {
    let mut entry = std::mem::MaybeUninit::<libc::passwd>::zeroed();
    let mut buffer = vec![0_u8; 16 * 1024];
    let mut result = std::ptr::null_mut();
    // SAFETY: All pointers refer to live storage during getpwuid_r.
    let status = unsafe {
        libc::getpwuid_r(
            libc::geteuid(),
            entry.as_mut_ptr(),
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    assert_eq!(status, 0);
    assert!(!result.is_null());
    // SAFETY: A successful lookup returns a valid passwd record.
    let directory = unsafe { (*result).pw_dir };
    assert!(!directory.is_null());
    // SAFETY: pw_dir is NUL-terminated and backed by the live buffer.
    PathBuf::from(std::ffi::OsString::from_vec(
        unsafe { std::ffi::CStr::from_ptr(directory) }
            .to_bytes()
            .to_vec(),
    ))
    .canonicalize()
    .unwrap()
}

// A restored directory may have a new inode while its path still belongs to an earlier database.
fn native_owner_records(state: &Path, owner_root: &Path) -> std::io::Result<[PathBuf; 2]> {
    let metadata = std::fs::metadata(state)?;
    let inode = owner_root
        .join(".agent-runner-server-realms")
        .join(format!("i{:x}-{:x}", metadata.dev(), metadata.ino()))
        .join("owner.json");
    let mut path = state
        .parent()
        .expect("state parent")
        .join(".agent-runner-server-realms");
    for chunk in state
        .file_name()
        .expect("state name")
        .as_encoded_bytes()
        .chunks(80)
    {
        let suffix: String = chunk.iter().map(|byte| format!("{byte:02x}")).collect();
        path.push(format!("r{suffix}"));
    }
    Ok([inode, path.join("owner.json")])
}

#[test]
fn native_owner_preflight_recognizes_existing_records_without_modifying_them() {
    let temp = tempdir().unwrap();
    private_dir(&temp.path().join("state"));
    let state = temp.path().join("state");
    let [inode, path] = native_owner_records(&state, temp.path()).unwrap();
    assert!(path.ends_with("r7374617465/owner.json"));
    for owner in [&path, &inode] {
        assert!(!owner.try_exists().unwrap());
        std::fs::create_dir_all(owner.parent().unwrap()).unwrap();
        std::fs::write(owner, b"existing owner").unwrap();
        assert!(
            native_owner_records(&state, temp.path())
                .unwrap()
                .iter()
                .any(|p| p.try_exists().unwrap())
        );
        assert_eq!(std::fs::read(owner).unwrap(), b"existing owner");
        std::fs::remove_file(owner).unwrap();
    }
}

struct RealmCleanup {
    base: PathBuf,
    base_created: bool,
    directories: Vec<(PathBuf, u64, u64)>,
    database: PathBuf,
}
impl RealmCleanup {
    fn new(root: &Path) -> Self {
        let base = account_home().join(".agent-runner-server-realms");
        let base_created = match std::fs::create_dir(&base) {
            Ok(()) => {
                std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();
                true
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(error) => panic!("test realm root: {error}"),
        };
        let mut cleanup = Self {
            base,
            base_created,
            directories: Vec::new(),
            database: root.canonicalize().unwrap().join("runs.sqlite"),
        };
        for name in [".codex", ".claude"] {
            let state = std::fs::metadata(root.join("home").join(name)).unwrap();
            let directory = cleanup
                .base
                .join(format!("i{:x}-{:x}", state.dev(), state.ino()));
            std::fs::create_dir(&directory).expect("test realm anchor must not preexist");
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
            cleanup
                .directories
                .push((directory, state.dev(), state.ino()));
        }
        cleanup
    }
}
impl Drop for RealmCleanup {
    fn drop(&mut self) {
        for (directory, device, inode) in &self.directories {
            let owner = directory.join("owner.json");
            if !owner.exists() {
                let _ = std::fs::remove_dir(directory);
                continue;
            }
            let valid = std::fs::read(&owner)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .is_some_and(|value| {
                    value["state_device"].as_u64() == Some(*device)
                        && value["state_inode"].as_u64() == Some(*inode)
                        && value["database"]["path"]
                            .as_str()
                            .is_some_and(|path| Path::new(path) == self.database)
                });
            if !valid {
                continue;
            }
            let Ok(entries) = std::fs::read_dir(directory) else {
                continue;
            };
            let names: Vec<_> = entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name())
                .collect();
            let allowed = [
                "owner.json",
                "journal.jsonl",
                "journal.seq",
                "journal.epoch",
            ];
            if names
                .iter()
                .any(|name| !allowed.iter().any(|allowed| name == allowed))
            {
                continue;
            }
            for name in names {
                let _ = std::fs::remove_file(directory.join(name));
            }
            let _ = std::fs::remove_dir(directory);
        }
        if self.base_created {
            let _ = std::fs::remove_dir(&self.base);
        }
    }
}

/// Loads the shipped reviewed profile so server tests exercise the operator-facing definition.
fn example_profile(kind: &str) -> serde_json::Value {
    let text = match kind {
        "codex" => include_str!("../examples/cli-profiles/codex.json"),
        "claude" => include_str!("../examples/cli-profiles/claude.json"),
        _ => panic!("unknown example profile"),
    };
    serde_json::from_str(text).expect("example CLI profile")
}
fn private_dir(path: &Path) {
    std::fs::create_dir(path).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}
/// Writes a fake CLI that records its native transcript at `transcript`, a shell path expression.
/// `${sid}` in `transcript` and `output` is the ID passed with `--session-id` or `--resume`, otherwise `default_id`.
fn cli_fixture(path: &Path, version: &str, default_id: &str, transcript: &str, output: &str) {
    let script = format!(
        "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf '%s\\n' '{version}'; exit 0; fi\nprintf x >> \"$0.calls\"\nsid={default_id}; prev=; for arg in \"$@\"; do if [ \"$prev\" = --session-id ] || [ \"$prev\" = --resume ]; then sid=\"$arg\"; fi; prev=\"$arg\"; done\ncat >/dev/null\nmkdir -p \"$(dirname \"{transcript}\")\" && : >> \"{transcript}\"\ncat <<RESULT\n{output}\nRESULT\n"
    );
    std::fs::write(path, script).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

fn isolated_fixture() -> (tempfile::TempDir, RealmCleanup, u16, Value) {
    const ID: &str = "12345678-1234-4234-8234-123456789abc";
    let temp = tempdir().unwrap();
    for name in ["home", "owner", "a", "b"] {
        private_dir(&temp.path().join(name));
    }
    for name in [".codex", ".claude"] {
        private_dir(&temp.path().join("home").join(name));
    }
    let realm_cleanup = RealmCleanup::new(temp.path());
    cli_fixture(
        &temp.path().join("fake-codex"),
        example_profile("codex")["version"]["expected_stdout"]
            .as_str()
            .unwrap(),
        ID,
        &format!("$CODEX_HOME/sessions/2026/11/07/rollout-fixture-{ID}.jsonl"),
        &format!(
            "{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n{{\"type\":\"turn.started\"}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"codex fixture\"}}}}\n{{\"type\":\"turn.completed\",\"usage\":{{\"input_tokens\":123}}}}"
        ),
    );
    cli_fixture(
        &temp.path().join("fake-claude"),
        example_profile("claude")["version"]["expected_stdout"]
            .as_str()
            .unwrap(),
        ID,
        "$CLAUDE_CONFIG_DIR/projects/fixture/${sid}.jsonl",
        "{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"${sid}\",\"result\":\"claude fixture\",\"usage\":{\"input_tokens\":123},\"permission_denials\":[]}",
    );
    cli_fixture(
        &temp.path().join("fake-native"),
        example_profile("claude")["version"]["expected_stdout"]
            .as_str()
            .unwrap(),
        ID,
        "$CLAUDE_CONFIG_DIR/projects/fixture/${sid}.jsonl",
        r#"{"type":"result","subtype":"success","is_error":false,"session_id":"${sid}","result":"not the structured answer","structured_output":{"label":"ok"},"permission_denials":[{"tool_name":"Write"}]}"#,
    );
    let native_schema = json!({"type":"object","properties":{"label":{"type":"string","enum":["ok"]}},"required":["label"],"additionalProperties":false});
    let secret = temp.path().join("secret");
    std::fs::write(&secret, "07".repeat(32)).unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let cli = |kind: &str, program: &str| {
        let mut value = example_profile(kind);
        for (key, limit) in [
            ("program", json!(program)),
            (
                "helper_program",
                json!(env!("CARGO_BIN_EXE_agent-runner-cli-helper")),
            ),
            ("max_stdin_bytes", json!(8192)),
            ("max_stdout_bytes", json!(8192)),
            ("max_stderr_bytes", json!(8192)),
            ("max_line_bytes", json!(4096)),
            ("timeout_ms", json!(10000)),
            ("signal_grace_ms", json!(200)),
            ("kill_grace_ms", json!(200)),
            ("pipe_grace_ms", json!(200)),
        ] {
            value[key] = limit;
        }
        value
    };
    let value = json!({
        "schema_version":1,"listen":format!("127.0.0.1:{port}"),"database":"runs.sqlite",
        "access":{"max_request_bytes":8192,"max_skill_bytes":1024,"max_identifier_bytes":128},
        "run":{"max_outstanding":8,"max_workers":2,"database_queue":16,"event_buffer":16,"max_events_per_run":32,"max_event_bytes":2048,"max_result_bytes":4096,"max_page_size":16,"run_timeout_ms":10000,"cleanup_grace_ms":3000,"poll_interval_ms":5},
        "transport":{"max_request_bytes":16384,"max_response_bytes":1048576,"max_header_bytes":8192,"max_inflight":16,"max_connections":16,"connection_idle_timeout_ms":4000,"connection_max_lifetime_ms":30000,"requests_per_second":1000,"burst":1000,"request_timeout_ms":2000,"shutdown_grace_ms":4000,"max_mcp_sessions":4,"mcp_session_idle_ms":60000},
        "clients":[{"credential_id":"full","generation":"v1","secret_file":"secret","owner_id":"owner","client_id":"client","scopes":["run_start","run_read","run_cancel","session_read","operations_read"],"profiles":["codex","claude","native"]}],
        "workspaces":{"ownership_directory":"owner","entries":[
            {"id":"a","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"a"}},
            {"id":"b","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"b"}}
        ]},
        "profiles":[
            {"profile_id":"codex","revision":"v1","workspaces":["a"],"max_input_bytes":4096,"cli":cli("codex","fake-codex")},
            {"profile_id":"claude","revision":"v1","workspaces":["b"],"max_input_bytes":4096,"cli":cli("claude","fake-claude")},
            {"profile_id":"native","revision":"native_1","workspaces":["b"],"max_input_bytes":4096,"cli":cli("claude","fake-native"),"native_result_schema":native_schema}
        ]
    });
    let config = temp.path().join("config.json");
    std::fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    (temp, realm_cleanup, port, native_schema)
}

fn isolated_command(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_agent-runner-server"));
    command
        .arg("--config")
        .arg(root.join("config.json"))
        .env_clear()
        .env("HOME", root.join("home"))
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null());
    command
}

async fn start_fixture(root: &Path, port: u16) -> (ChildGuard, reqwest::Client, String, String) {
    try_start_fixture(root, port)
        .await
        .expect("fixture server exited")
}

async fn try_start_fixture(
    root: &Path,
    port: u16,
) -> Result<(ChildGuard, reqwest::Client, String, String), std::process::ExitStatus> {
    let child = isolated_command(root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut child = ChildGuard(child);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}");
    let bearer = format!("full.{}", "07".repeat(32));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
                .is_ok_and(|response| response.status() == 200)
            {
                return Ok((child, client, url, bearer));
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                return Err(status);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("fixture server readiness")
}

fn prepared_fixture(root: &Path) -> Value {
    let mut cfg: Value =
        serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    for (id, mode) in [("jobs", 0o755), ("other", 0o700)] {
        let path = root.join(id);
        std::fs::create_dir(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        cfg["workspaces"]["entries"].as_array_mut().unwrap().push(json!({"id":id,"revision":"v1","access":"exclusive","location":{"kind":"prepared","root":id,"max_active":3,"max_history":10,"owner_id":"owner","client_id":"client"}}));
    }
    cfg["profiles"][0]["workspaces"] = json!(["a", "jobs", "other"]);
    for (id, byte, client) in [("manager", "08", "client"), ("foreign", "09", "different")] {
        let secret = root.join(id.to_owned() + ".key");
        std::fs::write(&secret, byte.repeat(32)).unwrap();
        std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
        cfg["clients"].as_array_mut().unwrap().push(json!({"credential_id":id,"generation":"v1","owner_id":"owner","client_id":client,"secret_file":secret,"scopes":["workspace_manage"],"managed_workspace_ids":if id=="manager" {vec!["jobs"]} else {vec![]},"profiles":[]}));
    }
    cfg
}

#[tokio::test]
async fn prepared_overlap_rejected_before_any_ownership_writes() {
    use std::fs;
    let (temp, _cleanup, _, _) = isolated_fixture();
    let root = temp.path();
    let config = root.join("config.json");
    let original = prepared_fixture(root);
    fs::create_dir(root.join("jobs/sub")).unwrap();
    std::os::unix::fs::symlink(root.join("jobs"), root.join("alias")).unwrap();
    for (kind, path) in [
        ("static", "jobs/sub"),
        ("static", "alias"),
        ("root", "jobs/sub"),
        ("owner", "jobs"),
        ("native", "home"),
        ("database", "jobs/state.sqlite"),
    ] {
        let mut cfg = original.clone();
        match kind {
            "static" => cfg["workspaces"]["entries"][0]["location"]["path"] = json!(path),
            "root" => cfg["workspaces"]["entries"][3]["location"]["root"] = json!(path),
            "owner" => cfg["workspaces"]["ownership_directory"] = json!(path),
            "native" => cfg["workspaces"]["entries"][2]["location"]["root"] = json!(path),
            _ => cfg["database"] = json!(path),
        }
        fs::write(&config, serde_json::to_vec(&cfg).unwrap()).unwrap();
        let output = isolated_command(root)
            .args(["quarantine", "list"])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{kind}");
        for name in [
            "runs.sqlite",
            "jobs/state.sqlite",
            "jobs/.agent-runner-prepared",
            "owner/runner-owner.json",
            "other/.agent-runner-prepared",
        ] {
            assert!(!root.join(name).exists(), "{kind} wrote {name}");
        }
    }
}

#[tokio::test]
async fn prepared_transition_requires_legacy_settlement() {
    use std::fs;
    for managed in [false, true] {
        let (temp, _cleanup, port, _) = isolated_fixture();
        let root = temp.path();
        let config = root.join("config.json");
        let mut a: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
        let mut b = prepared_fixture(root);
        b["workspaces"]["entries"].as_array_mut().unwrap().pop();
        b["profiles"][0]["workspaces"] = json!(["a"]);
        b["workspaces"]["entries"][2]["id"] = json!("analysis");
        b["clients"][1]["managed_workspace_ids"] = json!(["analysis"]);
        b["profiles"][1]["workspaces"] = json!(["analysis"]);
        let jobs = root.join("jobs");
        fs::set_permissions(&jobs, fs::Permissions::from_mode(0o700)).unwrap();
        a["workspaces"]["entries"][1]["id"] = json!("legacy");
        a["profiles"][1]["workspaces"] = json!(["legacy"]);
        a["profiles"][2]["workspaces"] = json!(["legacy"]);
        a["workspaces"]["entries"][1]["location"] = if managed {
            json!({"kind":"managed","root":"jobs","max_sessions":4})
        } else {
            fs::create_dir(jobs.join("incident-42")).unwrap();
            json!({"kind":"existing","path":"jobs/incident-42"})
        };
        let save = |cfg: &Value| fs::write(&config, serde_json::to_vec(cfg).unwrap()).unwrap();
        save(&a);
        let exe = root.join("fake-claude");
        let script = fs::read_to_string(&exe).unwrap().replace(
            "printf x >>",
            "echo $$ > starting.pid\nmv starting.pid running.pid\nexec sleep 30\nprintf x >>",
        );
        fs::write(exe, script).unwrap();
        let (mut child, client, url, bearer) = start_fixture(root, port).await;
        let body = json!({"profile_id":"claude","workspace_id":"legacy","idempotency_key":"before","input":{"request":"inspect"}});
        let run = rest_start(&client, &url, &bearer, &body, 202).await;
        let id = run["run_id"].as_str().unwrap();
        let name = if managed {
            run["session_id"].as_str().unwrap()
        } else {
            "incident-42"
        };
        let marker = jobs.join(name).join("running.pid");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let pid = fs::read_to_string(&marker).unwrap();
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            while Path::new("/proc").join(pid.trim()).exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let list = isolated_command(root)
            .args(["quarantine", "list"])
            .output()
            .unwrap();
        assert!(
            list.status.success() && String::from_utf8_lossy(&list.stdout).contains(id),
            "{list:?}"
        );
        let handback = |client: reqwest::Client, url: String| async move {
            let manager = format!("manager.{}", "08".repeat(32));
            let base = format!("{url}/v1/workspaces");
            let registered: Value = client
                .post(&base)
                .bearer_auth(&manager)
                .json(&json!({"workspace_id":"analysis","directory":name,"registration_key":"new"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let reference = registered["workspace_ref"].as_str().expect("registration");
            let view: Value = client
                .get(format!("{base}/{reference}"))
                .bearer_auth(&manager)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let result: Value = client
                .post(format!("{base}/{reference}/release"))
                .bearer_auth(&manager)
                .json(&json!({"confirm_end_sessions":true}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            (view, result)
        };
        save(&b);
        if let Ok((child, client, url, _)) = try_start_fixture(root, port).await {
            let observed = handback(client, url).await;
            stop_live_daemon(child).await;
            panic!("legacy reservation was ignored: {observed:?}");
        }
        let before = fs::read(root.join("runs.sqlite")).unwrap();
        let diagnostic = isolated_command(root)
            .args(["doctor", "--storage", "--json"])
            .output()
            .unwrap();
        assert!(!diagnostic.status.success());
        assert!(
            String::from_utf8_lossy(&diagnostic.stdout).contains("workspace_in_use"),
            "{diagnostic:?}"
        );
        assert_eq!(before, fs::read(root.join("runs.sqlite")).unwrap());
        for name in [
            ".agent-runner-prepared",
            ".agent-runner-claim",
            ".agent-runner-current",
        ] {
            assert!(!jobs.join(name).exists());
        }
        save(&a);
        let release = isolated_command(root)
            .args(["quarantine", "release", id, "--confirm-no-cli-process"])
            .output()
            .unwrap();
        assert!(release.status.success(), "{release:?}");
        save(&b);
        let (child, client, url, bearer) = start_fixture(root, port).await;
        let history: Value = client
            .get(format!("{url}/v1/runs/{id}"))
            .bearer_auth(bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(history["state"], "interrupted");
        let (view, result) = handback(client, url).await;
        assert_eq!(view["blockers"], json!([]));
        assert_eq!(result["state"], "released");
        assert!(marker.exists());
        stop_live_daemon(child).await;
    }
}

#[tokio::test]
async fn prepared_crash_recovery_checks_the_child_and_rejects_stale_queued_credentials() {
    use std::fs;
    let (temp, _cleanup, port, _) = isolated_fixture();
    let root = temp.path();
    let mut cfg = prepared_fixture(root);
    cfg["run"]["max_workers"] = json!(1);
    cfg["profiles"][1]["workspaces"] = json!(["jobs"]);
    let config = root.join("config.json");
    fs::write(&config, serde_json::to_vec(&cfg).unwrap()).unwrap();
    let exe = root.join("fake-claude");
    let script = fs::read_to_string(&exe).unwrap().replace(
        "printf x >>",
        "echo $$ > starting.pid\nmv starting.pid running.pid\nexec sleep 30\nprintf x >>",
    );
    fs::write(exe, script).unwrap();
    let (mut child, client, url, bearer) = start_fixture(root, port).await;
    let manager = format!("manager.{}", "08".repeat(32));
    let mut refs = Vec::new();
    for name in ["active", "waiting", "moved"] {
        fs::create_dir(root.join("jobs").join(name)).unwrap();
        let reply = client
            .post(format!("{url}/v1/workspaces"))
            .bearer_auth(&manager)
            .json(&json!({"workspace_id":"jobs","directory":name,"registration_key":name}))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        refs.push(reply["workspace_ref"].as_str().unwrap().to_owned());
    }
    let request = |profile: &str, index: usize| json!({"profile_id":profile,"workspace_id":"jobs","workspace_ref":refs[index],"idempotency_key":profile,"input":{"request":"inspect"}});
    let run = rest_start(&client, &url, &bearer, &request("claude", 0), 202).await;
    let marker = root.join("jobs/active/running.pid");
    let wait = |marker: PathBuf, present: bool| async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            while marker.exists() != present {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    wait(marker.clone(), true).await;
    let pid = fs::read_to_string(marker)
        .unwrap()
        .trim()
        .parse::<u32>()
        .unwrap();
    let queued = rest_start(&client, &url, &bearer, &request("codex", 1), 202).await;
    let mut replaced = request("codex", 2);
    replaced["idempotency_key"] = json!("replaced");
    let stale = rest_start(&client, &url, &bearer, &replaced, 202).await;
    fs::rename(root.join("jobs/moved"), root.join("jobs/original")).unwrap();
    fs::create_dir(root.join("jobs/moved")).unwrap();
    let confirm = json!({"confirm_end_sessions":true});
    for reference in &refs {
        let response = client
            .post(format!("{url}/v1/workspaces/{reference}/release"))
            .bearer_auth(&manager)
            .json(&confirm)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 409);
    }
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    wait(PathBuf::from(format!("/proc/{pid}")), false).await;
    cfg["clients"][0]["generation"] = json!("replacement");
    fs::write(&config, serde_json::to_vec(&cfg).unwrap()).unwrap();
    let (child, client, url, bearer) = start_fixture(root, port).await;
    wait_for_outcome(
        &client,
        &url,
        &bearer,
        queued["run_id"].as_str().unwrap(),
        "revoked",
        "failed",
    )
    .await;
    wait_for_outcome(
        &client,
        &url,
        &bearer,
        stale["run_id"].as_str().unwrap(),
        "replaced",
        "failed",
    )
    .await;
    let status = format!("{url}/v1/workspaces/{}", refs[2]);
    let moved = client
        .get(status)
        .bearer_auth(&manager)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(
        moved["blockers"]
            .as_array()
            .unwrap()
            .contains(&json!("identity_unverified"))
    );
    let outcome = client
        .get(format!(
            "{url}/v1/runs/{}/result",
            stale["run_id"].as_str().unwrap()
        ))
        .bearer_auth(&bearer)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(
        outcome.to_string().contains("workspace_unavailable"),
        "{outcome}"
    );
    fs::remove_dir(root.join("jobs/moved")).unwrap();
    fs::rename(root.join("jobs/original"), root.join("jobs/moved")).unwrap();
    assert!(!root.join("fake-codex.calls").exists());
    let status = format!("{url}/v1/workspaces/{}", refs[0]);
    let view = client
        .get(&status)
        .bearer_auth(&manager)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(view["blockers"], json!(["recovery_required"]));
    stop_live_daemon(child).await;
    let list = isolated_command(root)
        .args(["quarantine", "list"])
        .output()
        .unwrap();
    assert!(list.status.success(), "{list:?}");
    assert!(
        String::from_utf8_lossy(&list.stdout).contains("jobs/active"),
        "{list:?}"
    );
    let result = isolated_command(root)
        .args([
            "quarantine",
            "release",
            run["run_id"].as_str().unwrap(),
            "--confirm-no-cli-process",
        ])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    let (child, client, url, _) = start_fixture(root, port).await;
    for reference in refs {
        let response = client
            .post(format!("{url}/v1/workspaces/{reference}/release"))
            .bearer_auth(&manager)
            .json(&confirm)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    stop_live_daemon(child).await;
}

#[tokio::test]
async fn prepared_directory_runs_resumes_and_releases_across_transports_and_restart() {
    use std::fs;
    let (temp, _cleanup, port, _) = isolated_fixture();
    let root = temp.path();
    let mut cfg = prepared_fixture(root);
    let config = root.join("config.json");
    fs::write(&config, serde_json::to_vec(&cfg).unwrap()).unwrap();
    let agent = root.join("fake-codex");
    let script = fs::read_to_string(&agent).unwrap().replace(
        "printf x >>",
        "grep -qx prepared-only marker.txt || exit 19\nprintf x >>",
    );
    fs::write(agent, script).unwrap();
    let (daemon, client, url, bearer) = start_fixture(root, port).await;
    let job = root.join("jobs/incident-42");
    fs::create_dir(&job).unwrap();
    fs::write(job.join("marker.txt"), "prepared-only\n").unwrap();
    let manager = format!("manager.{}", "08".repeat(32));
    let registration =
        json!({"workspace_id":"jobs","directory":"incident-42","registration_key":"first"});
    let endpoint = format!("{url}/v1/workspaces");
    assert_eq!(
        client
            .post(&endpoint)
            .bearer_auth(&bearer)
            .json(&registration)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let register = || {
        client
            .post(&endpoint)
            .bearer_auth(&manager)
            .json(&registration)
            .send()
    };
    let (one, two) = tokio::join!(register(), register());
    let entry: Value = one.unwrap().json().await.unwrap();
    assert_eq!(entry["state"], "ready", "{entry}");
    assert_eq!(two.unwrap().json::<Value>().await.unwrap(), entry);
    let reference = entry["workspace_ref"].as_str().unwrap();
    let status = format!("{endpoint}/{reference}");
    let release = format!("{status}/release");
    assert_eq!(
        client
            .get(&status)
            .bearer_auth(format!("foreign.{}", "09".repeat(32)))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let mut request = json!({"profile_id":"codex","workspace_id":"jobs","idempotency_key":"analyze","input":{"request":"inspect"}});
    rest_start(&client, &url, &bearer, &request, 400).await;
    for invalid in [Value::Null, json!(""), json!("../a")] {
        request["workspace_ref"] = invalid;
        rest_start(&client, &url, &bearer, &request, 400).await;
    }
    request["workspace_ref"] = json!(reference);
    request["workspace_id"] = json!("a");
    rest_start(&client, &url, &bearer, &request, 400).await;
    request["workspace_id"] = json!("jobs");
    rest_start(&client, &url, &manager, &request, 403).await;
    let first = rest_start(&client, &url, &bearer, &request, 202).await;
    let replay = mcp(&client, &url, &bearer, "agents_start", request.clone()).await;
    assert_eq!(replay["run_id"], first["run_id"]);
    assert_eq!(replay["replay"], true);
    wait_success(
        &client,
        &url,
        &bearer,
        first["run_id"].as_str().unwrap(),
        "new",
    )
    .await;
    let mut conflict = request.clone();
    conflict["workspace_ref"] = json!("another");
    rest_start(&client, &url, &bearer, &conflict, 409).await;
    stop_live_daemon(daemon).await;
    let before = fs::read(root.join("runs.sqlite")).unwrap();
    let doctor = isolated_command(root)
        .args(["doctor", "--storage", "--json"])
        .output()
        .unwrap();
    assert!(doctor.status.success(), "{doctor:?}");
    assert_eq!(fs::read(root.join("runs.sqlite")).unwrap(), before);
    cfg["clients"][1]["generation"] = json!("rotated");
    fs::write(&config, serde_json::to_vec(&cfg).unwrap()).unwrap();
    let (daemon, client, url, bearer) = start_fixture(root, port).await;
    let mut follow = request.clone();
    for (key, session) in [
        (
            "second",
            json!({"mode":"resume","session_id":first["session_id"]}),
        ),
        (
            "third",
            json!({"mode":"resume_native","native_id":"12345678-1234-4234-8234-123456789abc"}),
        ),
    ] {
        follow["idempotency_key"] = json!(key);
        follow["session"] = session;
        let receipt = mcp(&client, &url, &bearer, "agents_start", follow.clone()).await;
        assert_eq!(receipt["session_id"], first["session_id"]);
        wait_success(
            &client,
            &url,
            &bearer,
            receipt["run_id"].as_str().unwrap(),
            key,
        )
        .await;
    }
    assert_eq!(fs::read(root.join("fake-codex.calls")).unwrap(), b"xxx");
    assert_eq!(
        client
            .post(&release)
            .bearer_auth(&manager)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let view = client
                .get(&status)
                .bearer_auth(&manager)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            if view["blockers"] == json!([]) {
                break;
            }
            assert_eq!(view["blockers"], json!(["unsettled"]));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let confirm = json!({"confirm_end_sessions":true});
    let released = client
        .post(&release)
        .bearer_auth(&manager)
        .json(&confirm)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(released["state"], "released");
    assert!(job.join("marker.txt").is_file());
    fs::remove_dir_all(job).unwrap();
    stop_live_daemon(daemon).await;
    let (daemon, client, url, bearer) = start_fixture(root, port).await;
    assert_eq!(
        client
            .post(&release)
            .bearer_auth(&manager)
            .json(&confirm)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        released
    );
    assert_eq!(
        rest_start(&client, &url, &bearer, &request, 200).await["run_id"],
        first["run_id"]
    );
    follow["idempotency_key"] = json!("after");
    assert_eq!(
        rest_start(&client, &url, &bearer, &follow, 409).await["error"]["code"],
        "workspace_released"
    );
    stop_live_daemon(daemon).await;
}

#[tokio::test]
async fn capacity_limits_skip_full_groups_and_expire_unstarted_cli_runs() {
    for workers in [1, 2] {
        let (temp, _cleanup, port, _) = isolated_fixture();
        let root = temp.path();
        let file = root.join("config.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        config["run"]["max_workers"] = json!(workers);
        config["run"]["queue_timeout_ms"] = json!(700);
        config["run"]["max_outstanding"] = json!(3);
        config["resource_groups"] = json!([{"id":"pool","max_concurrent":1}]);
        for i in [0, 1] {
            config["profiles"][i]["resource_group"] = json!("pool");
        }
        config["profiles"].as_array_mut().unwrap().push(json!({"profile_id":"free","revision":"v1","scenario":"success","workspaces":["free"],"max_input_bytes":4096}));
        config["clients"][0]["profiles"]
            .as_array_mut()
            .unwrap()
            .push(json!("free"));
        std::fs::write(&file, serde_json::to_vec(&config).unwrap()).unwrap();
        let script = root.join("fake-claude");
        let slow = std::fs::read_to_string(&script).unwrap().replace(
            "cat >/dev/null",
            "cat >/dev/null\nwhile [ ! -f ../release ]; do sleep 0.05; done",
        );
        std::fs::write(&script, slow).unwrap();
        let (child, client, url, bearer) = start_fixture(root, port).await;
        let body = |p: &str, w: &str| json!({"profile_id":p,"workspace_id":w,"idempotency_key":p,"input":{"request":"fixture"}});
        let first = rest_start(&client, &url, &bearer, &body("claude", "b"), 202).await;
        tokio::time::timeout(Duration::from_secs(4), async {
            while !root.join("fake-claude.calls").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let b = body("codex", "a");
        let second = rest_start(&client, &url, &bearer, &b, 202).await;
        let replay = mcp(&client, &url, &bearer, "agents_start", b.clone()).await;
        assert_eq!(replay["run_id"], second["run_id"]);
        assert_eq!(replay["replay"], true);
        let mut conflict = b.clone();
        conflict["input"]["request"] = json!("changed");
        rest_start(&client, &url, &bearer, &conflict, 409).await;
        for field in ["resource_group", "queue_timeout_ms"] {
            let mut invalid = b.clone();
            invalid[field] = json!(1);
            rest_start(&client, &url, &bearer, &invalid, 400).await;
        }
        let get = |path: &str| {
            client
                .get(format!("{url}/v1/operations/{path}"))
                .bearer_auth(&bearer)
                .send()
        };
        let status: Value = get("status").await.unwrap().json().await.unwrap();
        assert_eq!(status["workers_full"], workers == 1);
        assert_eq!(status["saturated"], false);
        assert_eq!(status["queue_timeout_ms"], 700);
        let report: Value = get("profiles").await.unwrap().json().await.unwrap();
        for profile in report["profiles"].as_array().unwrap() {
            if matches!(profile["profile_id"].as_str(), Some("codex" | "claude")) {
                assert_eq!(
                    profile["capacity"],
                    json!({"max_concurrent":1,"held":1,"queued":1,"quarantined":0,"full":true})
                );
            } else {
                assert!(profile.get("capacity").is_none());
            }
        }
        if workers == 2 {
            let free = rest_start(&client, &url, &bearer, &body("free", "free"), 202).await;
            wait_success(
                &client,
                &url,
                &bearer,
                free["run_id"].as_str().unwrap(),
                "independent",
            )
            .await;
        }
        let run = second["run_id"].as_str().unwrap();
        wait_for_outcome(&client, &url, &bearer, run, "expired", "timed_out").await;
        let evidence = mcp(
            &client,
            &url,
            &bearer,
            "runs_evidence",
            json!({"run_id":run}),
        )
        .await;
        assert_eq!(evidence["evidence"]["phase"], "queue");
        assert_eq!(evidence["evidence"]["dispatch"], "proven_unstarted");
        assert!(!root.join("fake-codex.calls").exists());
        std::fs::write(root.join("release"), b"ok").unwrap();
        wait_success(
            &client,
            &url,
            &bearer,
            first["run_id"].as_str().unwrap(),
            "holder",
        )
        .await;
        assert_eq!(
            rest_start(&client, &url, &bearer, &b, 200).await["run_id"],
            run
        );
        stop_live_daemon(child).await;
    }
}

#[tokio::test]
async fn unpinned_replay_preserves_metadata_when_another_profile_fails_preflight() {
    let (temp, _cleanup, port, _) = isolated_fixture();
    let file = temp.path().join("config.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    config["profiles"][0]["cli"]["version"]["expected_stdout"] = json!("wrong version");
    config["profiles"][1]["cli"]["version"] = json!({"args":["--version"],"accept_any":true});
    std::fs::write(file, serde_json::to_vec(&config).unwrap()).unwrap();
    let (child, client, url, bearer) = start_fixture(temp.path(), port).await;
    let bad = json!({"profile_id":"codex","workspace_id":"a","idempotency_key":"bad-pin","input":{"request":"fixture"}});
    let rejected = rest_start(&client, &url, &bearer, &bad, 202).await;
    let body = json!({"profile_id":"claude","workspace_id":"b","idempotency_key":"unpinned","input":{"request":"fixture"}});
    let receipt = rest_start(&client, &url, &bearer, &body, 202).await;
    let run = receipt["run_id"].as_str().unwrap();
    wait_success(&client, &url, &bearer, run, "unpinned").await;
    let args = json!({"run_id":run});
    let meta = mcp(&client, &url, &bearer, "runs_metadata", args.clone()).await;
    assert_eq!(meta["runtime"]["version_policy"], "accept_any");
    assert_eq!(
        meta["runtime"]["observed_version"],
        example_profile("claude")["version"]["expected_stdout"]
    );
    assert_eq!(meta["usage"]["status"], "partial");
    assert_eq!(meta["usage"]["observations"][0]["tokens"]["input"], 123);
    assert!(meta["usage"]["invocation"].is_null());
    let result = mcp(&client, &url, &bearer, "runs_result", args.clone()).await;
    let payload: Value = serde_json::from_str(result["data"].as_str().unwrap()).unwrap();
    assert_eq!(
        payload["details"]["warnings"][0]["code"],
        "cli_version_unpinned"
    );
    let replay = mcp(&client, &url, &bearer, "agents_start", body).await;
    assert_eq!(replay["run_id"], run);
    assert_eq!(replay["replay"], true);
    assert_eq!(
        mcp(&client, &url, &bearer, "runs_metadata", args).await,
        meta
    );
    assert_eq!(
        std::fs::read(temp.path().join("fake-claude.calls")).unwrap(),
        b"x"
    );

    let failed = rejected["run_id"].as_str().unwrap();
    wait_for_outcome(&client, &url, &bearer, failed, "bad-pin", "failed").await;
    let evidence = mcp(
        &client,
        &url,
        &bearer,
        "runs_evidence",
        json!({"run_id":failed}),
    )
    .await;
    assert_eq!(evidence["evidence"]["dispatch"], "proven_unstarted");
    assert_eq!(
        evidence["evidence"]["error"]["code"],
        "cli_version_mismatch"
    );
    assert!(!temp.path().join("fake-codex.calls").exists());
    stop_live_daemon(child).await;
    let (child, client, url, bearer) = start_fixture(temp.path(), port).await;
    assert_eq!(
        mcp(
            &client,
            &url,
            &bearer,
            "runs_metadata",
            json!({"run_id":run})
        )
        .await,
        meta
    );
    stop_live_daemon(child).await;
}

#[tokio::test]
async fn custom_probe_and_unreviewed_modes_cannot_enable_usage() {
    let (temp, _cleanup, port, _) = isolated_fixture();
    let file = temp.path().join("config.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    // Both fixtures still emit recognizable version strings and valid outer usage fields.
    config["profiles"][0]["cli"]["version"] =
        json!({"args":["--version","custom"],"accept_any":true});
    config["profiles"][1]["cli"]["new_args"][2] = json!("stream-json");
    std::fs::write(file, serde_json::to_vec(&config).unwrap()).unwrap();
    let (child, client, url, bearer) = start_fixture(temp.path(), port).await;
    for (profile, workspace) in [("codex", "a"), ("claude", "b")] {
        let body = json!({"profile_id":profile,"workspace_id":workspace,"idempotency_key":profile,"input":{"request":"fixture"}});
        let receipt = rest_start(&client, &url, &bearer, &body, 202).await;
        let run = receipt["run_id"].as_str().unwrap();
        wait_success(&client, &url, &bearer, run, profile).await;
        let meta = mcp(
            &client,
            &url,
            &bearer,
            "runs_metadata",
            json!({"run_id":run}),
        )
        .await;
        assert_eq!(meta["usage"]["status"], "unavailable");
    }
    stop_live_daemon(child).await;
}

#[tokio::test]
async fn offline_storage_inspection_never_repairs_or_reassigns_records() {
    let (temp, _cleanup, port, _) = isolated_fixture();
    let root = temp.path();
    let storage = |ok: bool| {
        let output = isolated_command(root)
            .args(["doctor", "--storage", "--json"])
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(output.status.success(), ok, "{report}");
        assert!(output.stderr.is_empty());
        assert!(!report.to_string().contains(root.to_str().unwrap()));
        report["checks"].as_array().unwrap().last().unwrap().clone()
    };
    assert_eq!(storage(false)["reason"], "database_unavailable");
    let db = root.join("runs.sqlite");
    assert!(!db.exists());
    let (child, client, url, bearer) = start_fixture(root, port).await;
    let body = json!({"profile_id":"codex","workspace_id":"a","idempotency_key":"offline","input":{"request":"fixture"}});
    let receipt = rest_start(&client, &url, &bearer, &body, 202).await;
    wait_success(
        &client,
        &url,
        &bearer,
        receipt["run_id"].as_str().unwrap(),
        "offline",
    )
    .await;
    stop_live_daemon(child).await;
    let before = std::fs::read(&db).unwrap();
    let journal = root.join("owner/runner-journal.jsonl");
    let journal_before = std::fs::read(&journal).unwrap();
    assert_eq!(storage(true)["status"], "ok");
    let intent = journal.with_extension("intent");
    std::fs::write(&intent, b"PRIVATE").unwrap();
    assert_eq!(storage(false)["reason"], "checkpoint_unverified");
    assert_eq!(std::fs::read(&intent).unwrap(), b"PRIVATE");
    std::fs::remove_file(intent).unwrap();
    let seq = journal.with_extension("seq");
    let original = std::fs::read(&seq).unwrap();
    std::fs::write(&seq, b"00000000000000000001\n").unwrap();
    assert_eq!(storage(false)["reason"], "journal_pending");
    assert_eq!(std::fs::read(&seq).unwrap(), b"00000000000000000001\n");
    std::fs::write(seq, original).unwrap();
    let [_, path] = native_owner_records(&root.join("home/.codex"), &account_home()).unwrap();
    let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    record["state_device"] = json!(0);
    let changed = serde_json::to_vec(&record).unwrap();
    std::fs::write(&path, &changed).unwrap();
    assert_eq!(storage(false)["reason"], "owner_mismatch");
    assert_eq!(std::fs::read(path).unwrap(), changed);
    assert_eq!(std::fs::read(journal).unwrap(), journal_before);
    assert_eq!(std::fs::read(db).unwrap(), before);
    assert!(!root.join("runs.sqlite-shm").exists());
}

#[tokio::test]
async fn configured_cli_profiles_use_real_server_and_owned_state_without_live_providers() {
    let (temp, realm_cleanup, port, native_schema) = isolated_fixture();
    let created_anchors: Vec<_> = realm_cleanup
        .directories
        .iter()
        .map(|(path, _, _)| path.clone())
        .collect();
    let (child, client, url, bearer) = start_fixture(temp.path(), port).await;
    for (profile, workspace) in [("codex", "a"), ("claude", "b")] {
        let mut session = json!({"mode":"new"});
        for turn in ["new", "resume"] {
            let request = json!({
                "profile_id":profile,"workspace_id":workspace,"session":session,"input":{"request":"fixture prompt"},"idempotency_key":format!("{profile}-{turn}")
            });
            let response = client
                .post(format!("{url}/v1/runs"))
                .bearer_auth(&bearer)
                .json(&request)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 202);
            let receipt: Value = response.json().await.unwrap();
            let run = receipt["run_id"].as_str().unwrap();
            let rpc = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
                "name":"agents_start","arguments":request,
                "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}
            }});
            let response = client
                .post(format!("{url}/mcp"))
                .bearer_auth(&bearer)
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2026-07-28")
                .header("Mcp-Method", "tools/call")
                .header("Mcp-Name", "agents_start")
                .json(&rpc)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let text = response.text().await.unwrap();
            let payload = if text.starts_with('{') {
                text.as_str()
            } else {
                text.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .find(|line| line.starts_with('{'))
                    .expect("MCP JSON payload")
            };
            let replay: Value = serde_json::from_str(payload).unwrap();
            assert_eq!(replay["result"]["structuredContent"]["run_id"], run);
            assert_eq!(replay["result"]["structuredContent"]["replay"], true);
            let state = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let response: Value = client
                        .get(format!("{url}/v1/runs/{run}"))
                        .bearer_auth(&bearer)
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    let state = response["state"].as_str().unwrap();
                    if [
                        "succeeded",
                        "failed",
                        "cancelled",
                        "timed_out",
                        "interrupted",
                    ]
                    .contains(&state)
                    {
                        break state.to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(state, "succeeded", "{profile} {turn}");
            let meta = mcp(
                &client,
                &url,
                &bearer,
                "runs_metadata",
                json!({"run_id":run}),
            )
            .await;
            assert_eq!(
                meta["runtime"]["observed_version"],
                example_profile(profile)["version"]["expected_stdout"]
            );
            assert_eq!(
                meta["usage"]["observations"][0]["tokens"]["input"], 123,
                "{meta}"
            );
            assert!(
                meta["timing"]["execution_ms"].is_u64() && meta["timing"]["cleanup_ms"].is_u64()
            );
            session = json!({"mode":"resume","session_id":receipt["session_id"]});
        }
        // A registered session whose native transcript vanished is rejected before the CLI starts,
        // and the session stays usable once the transcript is back.
        let (store, program) = match profile {
            "codex" => (temp.path().join("home/.codex/sessions"), "fake-codex"),
            _ => (temp.path().join("home/.claude/projects"), "fake-claude"),
        };
        let parked = temp.path().join(format!("parked-{profile}"));
        std::fs::rename(&store, &parked).unwrap();
        let calls = temp.path().join(format!("{program}.calls"));
        let before = std::fs::read(&calls).unwrap().len();
        for (turn, expected) in [("vanished", "failed"), ("restored", "succeeded")] {
            if turn == "restored" {
                std::fs::rename(&parked, &store).unwrap();
            }
            let request = json!({
                "profile_id":profile,"workspace_id":workspace,"session":session,"input":{"request":"fixture prompt"},"idempotency_key":format!("{profile}-{turn}")
            });
            let receipt: Value = client
                .post(format!("{url}/v1/runs"))
                .bearer_auth(&bearer)
                .json(&request)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let run = receipt["run_id"].as_str().unwrap().to_owned();
            let state = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let response: Value = client
                        .get(format!("{url}/v1/runs/{run}"))
                        .bearer_auth(&bearer)
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    let state = response["state"].as_str().unwrap().to_owned();
                    if [
                        "succeeded",
                        "failed",
                        "cancelled",
                        "timed_out",
                        "interrupted",
                    ]
                    .contains(&state.as_str())
                    {
                        break state;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(state, expected, "{profile} {turn}: {receipt}");
            let calls_now = std::fs::read(&calls).unwrap().len();
            if turn == "vanished" {
                let evidence = mcp(
                    &client,
                    &url,
                    &bearer,
                    "runs_evidence",
                    json!({"run_id":run}),
                )
                .await;
                assert_eq!(evidence["evidence"]["dispatch"], "proven_unstarted");
                assert_eq!(
                    evidence["evidence"]["error"]["code"],
                    "native_session_missing"
                );
                assert_eq!(
                    calls_now, before,
                    "{profile}: CLI started for a missing session"
                );
                let result = client
                    .get(format!("{url}/v1/runs/{run}/result"))
                    .bearer_auth(&bearer)
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                assert!(
                    result.contains("native_session_missing"),
                    "{profile}: {result}"
                );
            } else {
                assert_eq!(
                    calls_now,
                    before + 1,
                    "{profile}: restored resume did not run once"
                );
            }
        }
    }
    let modes = mcp(&client, &url, &bearer, "agents_capabilities", json!({})).await;
    assert!(
        modes["profiles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["profile_id"] == "native" && p["native_output"] == "required")
    );
    let mut body = json!({"profile_id":"native","workspace_id":"b","idempotency_key":"native-key","input":{"request":"fixture"},"result_schema":native_schema});
    rest_start(&client, &url, &bearer, &body, 400).await;
    body["native_output"] = json!(true);
    let mut wrong = body.clone();
    wrong["result_schema"] = json!({"type":"object"});
    rest_start(&client, &url, &bearer, &wrong, 400).await;
    assert!(!temp.path().join("fake-native.calls").exists());
    for turn in 0..2 {
        body["idempotency_key"] = json!(format!("native-{turn}"));
        let receipt = rest_start(&client, &url, &bearer, &body, 202).await;
        let run = receipt["run_id"].as_str().unwrap();
        wait_success(&client, &url, &bearer, run, "native").await;
        let replay = mcp(&client, &url, &bearer, "agents_start", body.clone()).await;
        assert_eq!(replay["run_id"], run);
        assert_eq!(replay["replay"], true);
        let evidence = mcp(
            &client,
            &url,
            &bearer,
            "runs_evidence",
            json!({"run_id":run}),
        )
        .await;
        assert_eq!(evidence["evidence"]["validation_passed"], true);
        assert_eq!(evidence["evidence"]["warning_count"], 1);
        let result = mcp(&client, &url, &bearer, "runs_result", json!({"run_id":run})).await;
        let payload: Value = serde_json::from_str(result["data"].as_str().unwrap()).unwrap();
        assert_eq!(payload["details"]["outcome"]["output"], r#"{"label":"ok"}"#);
        assert_eq!(
            payload["details"]["warnings"][0]["code"],
            "permission_denied"
        );
        body["session"] = json!({"mode":"resume","session_id":receipt["session_id"]});
    }
    assert_eq!(
        std::fs::read(temp.path().join("fake-native.calls")).unwrap(),
        b"xx"
    );
    // An executable replaced after startup must fail preflight without sending any input.
    std::fs::rename(
        temp.path().join("fake-native"),
        temp.path().join("parked-native"),
    )
    .unwrap();
    body["idempotency_key"] = json!("changed-binary");
    body["session"] = json!({"mode":"new"});
    let rejected = rest_start(&client, &url, &bearer, &body, 202).await;
    let args = json!({"run_id":rejected["run_id"]});
    let view = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let view = mcp(&client, &url, &bearer, "runs_evidence", args.clone()).await;
            if view["availability"] == "available" {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let get = |path: &str| {
        client
            .get(format!("{url}{path}"))
            .bearer_auth(&bearer)
            .send()
    };
    let ready: Value = get("/health/ready").await.unwrap().json().await.unwrap();
    assert_eq!(ready["status"], "degraded");
    assert_eq!(ready["accepting_runs"], true);
    let profiles: Value = get("/v1/operations/profiles")
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(profiles["profiles"][2]["reason"], "executable_changed");
    assert_eq!(profiles["profiles"][1]["status"], "passed");
    assert!(!profiles.to_string().contains("fake-native"));
    assert_eq!(view["evidence"]["phase"], "preflight");
    assert_eq!(
        view["evidence"]["error"],
        json!({"category":"compatibility","code":"executable_changed"})
    );
    assert_eq!(view["evidence"]["dispatch"], "proven_unstarted");
    let legacy = mcp(&client, &url, &bearer, "runs_result", args).await;
    assert!(
        legacy["data"]
            .as_str()
            .unwrap()
            .contains("backend_compatibility_unavailable")
    );
    assert!(!view.to_string().contains("fake-native"));
    stop_live_daemon(child).await;
    drop(realm_cleanup);
    assert!(created_anchors.iter().all(|path| !path.exists()));
}

#[tokio::test]
async fn helper_cleans_up_a_running_fixture_on_stop_and_daemon_loss() {
    for (crash, cooperative) in [(false, true), (false, false), (true, false)] {
        let (temp, _anchors, port, _) = isolated_fixture();
        let root = temp.path();
        let file = root.join("config.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        config["resource_groups"] = json!([{"id":"pool","max_concurrent":1}]);
        config["profiles"][0]["resource_group"] = json!("pool");
        config["profiles"][1]["resource_group"] = json!("pool");
        config["run"]["queue_timeout_ms"] = json!(1000);
        std::fs::write(&file, serde_json::to_vec(&config).unwrap()).unwrap();
        let script = r#"#!/bin/sh
if [ "$1" = "--version" ]; then echo '2.1.286 (Claude Code)'; exit 0; fi
cat >/dev/null
sleep 30 &
child=$!
trap '' INT
printf '%s %s\n' "$$" "$child" >> "$0.started"
wait
"#;
        // Background shell jobs ignore SIGINT. Only the cooperative fixture stops its child on request.
        let script = if cooperative {
            script.replace(
                "trap '' INT",
                r#"trap 'kill -TERM "$child"; wait "$child"; exit 130' INT"#,
            )
        } else {
            script.to_owned()
        };
        std::fs::write(root.join("fake-claude"), script).unwrap();
        let probe = isolated_command(root)
            .args(["doctor", "--probe", "--json"])
            .output()
            .unwrap();
        assert!(
            probe.status.success(),
            "{}",
            String::from_utf8_lossy(&probe.stdout)
        );
        assert!(!root.join("runs.sqlite").exists());
        let (mut child, client, url, bearer) = start_fixture(root, port).await;
        let body = json!({"profile_id":"claude","workspace_id":"b","input":{"request":"fixture"},"idempotency_key":"interrupted"});
        let receipt = rest_start(&client, &url, &bearer, &body, 202).await;
        let marker = root.join("fake-claude.started");
        let started = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(s) = std::fs::read_to_string(&marker)
                    && s.ends_with('\n')
                {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fixture and its descendant must both start");
        let processes: Vec<_> = started
            .split_whitespace()
            .map(|p| PathBuf::from(format!("/proc/{}", p.parse::<u32>().unwrap())))
            .collect();
        assert_eq!(processes.len(), 2);
        assert!(processes.iter().all(|p| p.exists()));
        if crash {
            child.0.kill().unwrap();
            child.0.wait().unwrap();
        } else {
            stop_live_daemon(child).await;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while processes.iter().any(|p| p.exists()) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("helper must reap both fixture processes");
        let (restarted, client, url, bearer) = start_fixture(root, port).await;
        let replay = rest_start(&client, &url, &bearer, &body, 200).await;
        assert_eq!(replay["run_id"], receipt["run_id"]);
        assert_eq!(replay["replay"], true);
        let view = mcp(
            &client,
            &url,
            &bearer,
            "runs_evidence",
            json!({"run_id":receipt["run_id"]}),
        )
        .await;
        assert_eq!(view["state"], "interrupted");
        assert_eq!(
            view["evidence"]["cleanup"],
            if cooperative { "settled" } else { "uncertain" },
            "crash={crash}, cooperative={cooperative}"
        );
        let summary: Value = client
            .get(format!("{url}/v1/operations/quarantine"))
            .bearer_auth(&bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            summary["counts"][if cooperative { "session_only" } else { "realm" }],
            1,
            "{summary}"
        );
        let profiles: Value = client
            .get(format!("{url}/v1/operations/profiles"))
            .bearer_auth(&bearer)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let profile = profiles["profiles"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["profile_id"] == "claude")
            .unwrap();
        assert_eq!(profile["capacity"]["full"], !cooperative);
        assert_eq!(profile["capacity"]["quarantined"], u64::from(!cooperative));
        // A distinct realm and workspace leave only the recovered group reservation in contention.
        let next = json!({"profile_id":"codex","workspace_id":"a","input":{"request":"fixture"},"idempotency_key":"after-restart"});
        let second = rest_start(&client, &url, &bearer, &next, 202).await;
        let run = second["run_id"].as_str().unwrap();
        if cooperative {
            wait_success(&client, &url, &bearer, run, "released group").await;
        } else {
            wait_for_outcome(&client, &url, &bearer, run, "held group", "timed_out").await;
            let evidence = mcp(
                &client,
                &url,
                &bearer,
                "runs_evidence",
                json!({"run_id":run}),
            )
            .await;
            assert_eq!(evidence["evidence"]["phase"], "queue");
            assert_eq!(evidence["evidence"]["dispatch"], "proven_unstarted");
            assert!(!root.join("fake-codex.calls").exists());
        }
        assert_eq!(
            rest_start(&client, &url, &bearer, &next, 200).await["run_id"],
            run
        );
        stop_live_daemon(restarted).await;
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), started);
    }
}

/// Calls one MCP tool and returns its structured content after rejecting transport and tool errors.
async fn mcp(client: &reqwest::Client, url: &str, bearer: &str, name: &str, args: Value) -> Value {
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":name,"arguments":args,
        "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}
    }});
    let response = client
        .post(format!("{url}/mcp"))
        .bearer_auth(bearer)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", "tools/call")
        .header("Mcp-Name", name)
        .json(&body)
        .send()
        .await
        .expect("MCP request");
    assert_eq!(response.status(), 200, "MCP transport");
    let text = response.text().await.unwrap();
    let payload = if text.starts_with('{') {
        text.as_str()
    } else {
        text.lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .find(|line| line.starts_with('{'))
            .expect("MCP JSON payload")
    };
    let value: Value = serde_json::from_str(payload).unwrap();
    assert_ne!(value["result"]["isError"], true, "MCP tool failure");
    value["result"]["structuredContent"].clone()
}

/// Admits one run through REST and checks the expected admission status.
async fn rest_start(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    body: &Value,
    status: u16,
) -> Value {
    let response = client
        .post(format!("{url}/v1/runs"))
        .bearer_auth(bearer)
        .json(body)
        .send()
        .await
        .expect("REST admission");
    assert_eq!(response.status().as_u16(), status, "REST admission status");
    response.json().await.unwrap()
}

/// Waits for a live run to succeed and fails fast on any other terminal state.
async fn wait_success(client: &reqwest::Client, url: &str, bearer: &str, run: &str, label: &str) {
    wait_for_outcome(client, url, bearer, run, label, "succeeded").await;
}

async fn wait_for_outcome(
    client: &reqwest::Client,
    url: &str,
    bearer: &str,
    run: &str,
    label: &str,
    expected: &str,
) {
    tokio::time::timeout(Duration::from_secs(110), async {
        loop {
            let response = client
                .get(format!("{url}/v1/runs/{run}"))
                .bearer_auth(bearer)
                .send()
                .await
                .expect("run status");
            assert_eq!(response.status(), 200);
            let value: Value = response.json().await.unwrap();
            let state = value["state"].as_str().expect("run state");
            if [
                "succeeded",
                "failed",
                "cancelled",
                "timed_out",
                "interrupted",
            ]
            .contains(&state)
            {
                assert_eq!(state, expected, "{label}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("live run timed out");
}

/// Builds the shipped profile for the executable found in PATH after checking its exact version.
fn live_cli_profile(kind: &str) -> Value {
    let executable = std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .map(|directory| directory.join(kind))
        .find(|path| path.is_file())
        .expect("CLI executable in PATH");
    let mut value = example_profile(kind);
    let version = Command::new(&executable)
        .arg("--version")
        .output()
        .expect("CLI version");
    // An operator may explicitly accept the installed CLI version for a candidate run; the shipped profile is unchanged.
    if std::env::var_os("AGENT_RUNNER_LIVE_ACCEPT_INSTALLED_VERSION").is_some() {
        value["version"]["expected_stdout"] = json!(
            std::str::from_utf8(&version.stdout)
                .expect("UTF-8 CLI version")
                .trim()
        );
    }
    let expected = value["version"]["expected_stdout"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        version.status.success()
            && std::str::from_utf8(&version.stdout).ok().map(str::trim) == Some(expected.as_str()),
        "{kind}: unverified version"
    );
    value["program"] = json!(executable);
    value["helper_program"] = json!(env!("CARGO_BIN_EXE_agent-runner-cli-helper"));
    value
}

/// Starts the daemon from `config` and waits until the authenticated agent list responds.
async fn start_live_daemon(
    config: &Path,
    log: std::fs::File,
    port: u16,
    secret: &str,
) -> (ChildGuard, reqwest::Client, String, String) {
    let child = Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
        .arg("--config")
        .arg(config)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    let mut child = ChildGuard(child);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}");
    let bearer = format!("live.{secret}");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
                .is_ok_and(|response| response.status() == 200)
            {
                break;
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                panic!("daemon exited before readiness: {status}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("daemon readiness");
    (child, client, url, bearer)
}

/// Stops the daemon with SIGTERM and requires a clean exit.
async fn stop_live_daemon(mut child: ChildGuard) {
    // SAFETY: The PID identifies the daemon spawned by this test.
    assert_eq!(unsafe { libc::kill(child.0.id() as i32, libc::SIGTERM) }, 0);
    let status = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon shutdown");
    assert!(status.success());
    drop(child);
}

/// Starts the daemon from `config`, runs the approved REST and MCP new, replay and resume flow, and stops it cleanly.
/// `suffix` keeps idempotency keys unique when the database already holds earlier live runs.
async fn live_rest_mcp_flow(
    config: &Path,
    log: std::fs::File,
    port: u16,
    secret: &str,
    suffix: &str,
) {
    let (child, client, url, bearer) = start_live_daemon(config, log, port, secret).await;

    let new = |profile: &str, workspace: &str, key: &str, token: &str| {
        json!({
            "profile_id":profile,"workspace_id":workspace,"session":{"mode":"new"},
            "idempotency_key":key,"input":{"request":format!("Remember token {token}. Reply OK only. Do not use tools.")}
        })
    };
    let codex = new("codex", "a", &format!("codex-new{suffix}"), "ORBIT642");
    let claude = new("claude", "b", &format!("claude-new{suffix}"), "MEADOW317");
    let a = rest_start(&client, &url, &bearer, &codex, 202).await;
    let b = mcp(&client, &url, &bearer, "agents_start", claude.clone()).await;
    let a_replay = mcp(&client, &url, &bearer, "agents_start", codex).await;
    let b_replay = rest_start(&client, &url, &bearer, &claude, 200).await;
    assert_eq!(a_replay["run_id"], a["run_id"]);
    assert_eq!(b_replay["run_id"], b["run_id"]);
    assert_eq!(a_replay["replay"], true);
    assert_eq!(b_replay["replay"], true);
    let a_id = a["run_id"].as_str().unwrap();
    let b_id = b["run_id"].as_str().unwrap();
    wait_success(&client, &url, &bearer, a_id, "codex new").await;
    wait_success(&client, &url, &bearer, b_id, "claude new").await;
    println!("both new requests completed through the live daemon");
    let resume = |profile: &str, workspace: &str, key: &str, session: &Value| {
        json!({
            "profile_id":profile,"workspace_id":workspace,"session":{"mode":"resume","session_id":session},
            "idempotency_key":key,"input":{"request":"Reply with only the token I asked you to remember. Do not use tools."}
        })
    };
    let a_next = resume(
        "codex",
        "a",
        &format!("codex-resume{suffix}"),
        &a["session_id"],
    );
    let b_next = resume(
        "claude",
        "b",
        &format!("claude-resume{suffix}"),
        &b["session_id"],
    );
    let a_next = mcp(&client, &url, &bearer, "agents_start", a_next).await;
    let b_next = rest_start(&client, &url, &bearer, &b_next, 202).await;
    for (result, token, label) in [
        (&a_next, "ORBIT642", "codex resume"),
        (&b_next, "MEADOW317", "claude resume"),
    ] {
        let run = result["run_id"].as_str().unwrap();
        wait_success(&client, &url, &bearer, run, label).await;
        let view = mcp(&client, &url, &bearer, "runs_result", json!({"run_id":run})).await;
        assert_eq!(view["availability"], "available");
        let data: Value =
            serde_json::from_str(view["data"].as_str().expect("UTF-8 result")).unwrap();
        assert!(
            data["details"]["outcome"]["output"]
                .as_str()
                .is_some_and(|output| output.contains(token)),
            "{label}: context recall failed"
        );
    }
    println!("both explicit continuations recalled their tokens");
    stop_live_daemon(child).await;
}

/// Holds a temporary configuration copy and log for one daemon run over a retained database.
struct ExistingDaemon {
    config: tempfile::NamedTempFile,
    log: std::fs::File,
    port: u16,
    secret: String,
    suffix: String,
}

/// Copies the retained configuration with a fresh port and live CLI profiles, then applies `adjust`.
/// The original configuration and secret stay unchanged, and `suffix` keeps new identifiers unique.
fn prepare_existing_daemon(root: &Path, adjust: impl FnOnce(&mut Value)) -> ExistingDaemon {
    use std::{
        io::{Read, Write},
        os::unix::fs::OpenOptionsExt,
    };
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    let secret = std::fs::read_to_string(root.join("secret")).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    config["listen"] = json!(format!("127.0.0.1:{port}"));
    for profile in config["profiles"].as_array_mut().unwrap() {
        let Some(kind) = profile
            .get("cli")
            .and_then(|cli| cli["kind"].as_str())
            .map(str::to_owned)
        else {
            continue;
        };
        profile["cli"] = live_cli_profile(&kind);
    }
    adjust(&mut config);
    let mut bytes = [0_u8; 8];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut bytes)
        .unwrap();
    let suffix: String = std::iter::once("-".to_owned())
        .chain(bytes.iter().map(|byte| format!("{byte:02x}")))
        .collect();
    let mut copy = tempfile::NamedTempFile::new_in(root).unwrap();
    copy.write_all(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    copy.flush().unwrap();
    let log = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join(format!("server{suffix}.log")))
        .unwrap();
    ExistingDaemon {
        config: copy,
        log,
        port,
        secret,
        suffix,
    }
}

/// Counts runs and sessions with a recorded native ID in a retained database.
fn owned_counts(root: &Path) -> (i64, i64) {
    let db = rusqlite::Connection::open_with_flags(
        root.join("runs.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let runs: i64 = db
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
        .unwrap();
    let sessions: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM sessions WHERE native_id IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    (runs, sessions)
}

/// Returns the explicitly selected retained live directory after checking its location and private permissions.
fn existing_live_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("AGENT_RUNNER_LIVE_EXISTING_DIR")
            .expect("explicit existing test directory"),
    )
    .canonicalize()
    .expect("existing test directory");
    let allowed = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("temp")
        .canonicalize()
        .unwrap();
    assert!(
        root.starts_with(allowed),
        "test directory must be inside the project temp directory"
    );
    assert_eq!(
        std::fs::metadata(&root).unwrap().permissions().mode() & 0o077,
        0
    );
    assert_eq!(
        std::fs::metadata(root.join("runs.sqlite"))
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    assert_eq!(
        std::fs::metadata(root.join("secret"))
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    let db = rusqlite::Connection::open_with_flags(
        root.join("runs.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    agent_runner_server::storage::SqliteStore::verify_schema(&db)
        .expect("retained database must match this build before any live setup");
    root
}

#[tokio::test]
#[ignore = "uses real CLI authentication, sends provider requests, and retains the database and owner records"]
async fn approved_real_cli_daemon_rest_mcp_and_owner_integration() {
    use std::{io::Read, os::unix::fs::OpenOptionsExt};

    let base = PathBuf::from(
        std::env::var_os("AGENT_RUNNER_LIVE_TEST_DIR").expect("explicit persistent test directory"),
    );
    let base = base.canonicalize().expect("existing test directory");
    let allowed = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("temp")
        .canonicalize()
        .unwrap();
    assert!(
        base.starts_with(&allowed),
        "test directory must be inside the project temp directory"
    );
    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME"));
    for (name, variable, default) in [
        ("codex", "CODEX_HOME", ".codex"),
        ("claude", "CLAUDE_CONFIG_DIR", ".claude"),
    ] {
        let state = std::env::var_os(variable)
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(default))
            .canonicalize()
            .expect("CLI state directory");
        for owner in native_owner_records(&state, &account_home()).expect("native owner paths") {
            assert!(
                !owner.try_exists().expect("inspect native state ownership"),
                "{name}: native state already has an owner; use a separate authenticated test state"
            );
        }
    }
    let root = tempfile::Builder::new()
        .prefix("real-daemon-")
        .tempdir_in(&base)
        .unwrap()
        .keep();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    println!("retained test directory: {}", root.display());
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join("runs.sqlite"))
        .unwrap();
    for name in ["owner", "a", "b"] {
        private_dir(&root.join(name));
    }
    let mut bytes = [0_u8; 32];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut bytes)
        .unwrap();
    let secret: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let secret_path = root.join("secret");
    use std::io::Write;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&secret_path)
        .unwrap()
        .write_all(secret.as_bytes())
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let value = json!({
        "schema_version":1,"listen":format!("127.0.0.1:{port}"),"database":"runs.sqlite",
        "access":{"max_request_bytes":16384,"max_skill_bytes":1024,"max_identifier_bytes":128},
        "run":{"max_outstanding":8,"max_workers":2,"database_queue":32,"event_buffer":32,"max_events_per_run":64,"max_event_bytes":4096,"max_result_bytes":16384,"max_page_size":16,"run_timeout_ms":100000,"cleanup_grace_ms":8000,"poll_interval_ms":10},
        "transport":{"max_request_bytes":32768,"max_response_bytes":2097152,"max_header_bytes":8192,"max_inflight":16,"max_connections":16,"connection_idle_timeout_ms":4000,"connection_max_lifetime_ms":30000,"requests_per_second":1000,"burst":1000,"request_timeout_ms":2000,"shutdown_grace_ms":10000,"max_mcp_sessions":4,"mcp_session_idle_ms":60000},
        "clients":[{"credential_id":"live","generation":"v1","secret_file":"secret","owner_id":"fixture","client_id":"fixture","scopes":["run_start","run_read","run_cancel","session_read"],"profiles":["codex","claude"]}],
        "workspaces":{"ownership_directory":"owner","entries":[
            {"id":"a","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"a"}},
            {"id":"b","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"b"}}
        ]},
        "profiles":[
            {"profile_id":"codex","revision":"v1","workspaces":["a"],"max_input_bytes":4096,"cli":live_cli_profile("codex")},
            {"profile_id":"claude","revision":"v1","workspaces":["b"],"max_input_bytes":4096,"cli":live_cli_profile("claude")}
        ]
    });
    let config = root.join("config.json");
    std::fs::write(&config, serde_json::to_vec(&value).unwrap()).unwrap();
    let log = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join("server.log"))
        .unwrap();
    live_rest_mcp_flow(&config, log, port, &secret, "").await;
    let db = rusqlite::Connection::open_with_flags(
        root.join("runs.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let runs: i64 = db
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(runs, 4, "cross-transport replay must not create extra runs");
    let sessions: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM sessions WHERE native_id IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sessions, 2);
    println!("live daemon, cross-transport replay, owned state and durable sessions passed");
}

#[tokio::test]
#[ignore = "reopens an explicitly selected live test database and real CLI owner records without provider requests"]
async fn real_owned_state_reopens_without_provider_requests() {
    use std::io::Write;
    let root = existing_live_root();
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(root.join("config.json")).unwrap()).unwrap();
    let secret = std::fs::read_to_string(root.join("secret")).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    config["listen"] = json!(format!("127.0.0.1:{port}"));
    // Retained databases may predate data-driven CLI profiles; rebuild each definition from the
    // shipped example while keeping the recorded executables, so the stored sessions stay bound.
    for profile in config["profiles"].as_array_mut().unwrap() {
        let Some(old) = profile.get("cli").cloned() else {
            continue;
        };
        let mut cli = example_profile(old["kind"].as_str().unwrap());
        cli["program"] = old["program"].clone();
        cli["helper_program"] = old["helper_program"].clone();
        profile["cli"] = cli;
    }
    let mut config_copy = tempfile::NamedTempFile::new_in(&root).unwrap();
    config_copy
        .write_all(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    config_copy.flush().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
        .arg("--config")
        .arg(config_copy.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut child = ChildGuard(child);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}/v1/agents");
    let bearer = format!("live.{secret}");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = client.get(&url).bearer_auth(&bearer).send().await
                && response.status() == 200
            {
                break;
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                panic!("daemon failed to reopen owned state: {status}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("daemon readiness");
    // SAFETY: The PID identifies the daemon spawned by this test.
    assert_eq!(unsafe { libc::kill(child.0.id() as i32, libc::SIGTERM) }, 0);
    let status = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon shutdown");
    assert!(status.success());
    println!(
        "existing private test database and both native owners reopened without a provider request"
    );
}

#[tokio::test]
#[ignore = "reopens an explicitly selected live test database, sends provider requests, and adds runs to its retained records"]
async fn approved_real_cli_daemon_rest_mcp_on_existing_owned_state() {
    // The native state already belongs to this database, so the live flow reuses it instead of creating a new owner.
    let root = existing_live_root();
    let daemon = prepare_existing_daemon(&root, |_| {});
    let counts = || owned_counts(&root);
    let before = counts();
    live_rest_mcp_flow(
        daemon.config.path(),
        daemon.log,
        daemon.port,
        &daemon.secret,
        &daemon.suffix,
    )
    .await;
    let after = counts();
    assert_eq!(
        after.0 - before.0,
        4,
        "cross-transport replay must not create extra runs"
    );
    assert_eq!(after.1 - before.1, 2);
    println!(
        "live daemon on existing owned state, cross-transport replay and durable sessions passed"
    );
}

#[tokio::test]
#[ignore = "reopens an explicitly selected live test database, sends provider requests, and adds runs, skills and hooks to its retained records"]
async fn approved_real_cli_daemon_skill_and_completion_hooks_on_existing_owned_state() {
    // Inbox delivery is the only destination allowed for real runs; the test connector stays closed to them.
    let root = existing_live_root();
    let daemon = prepare_existing_daemon(&root, |config| {
        config["delivery"] = json!({
            "max_pending":8,"max_payload_bytes":65536,"max_workers":1,"max_attempts":2,
            "delivery_ttl_ms":600000,"retention_ms":600000,"lease_ms":2000,"timeout_ms":1000,"retry_ms":50,"poll_ms":10,
            "destinations":[
                {"id":"inbox","revision":"v1","kind":"inbox"},
                {"id":"test-webhook","revision":"v1","kind":"webhook_test","endpoint":"http://127.0.0.1:9/hook"}
            ]
        });
        let client = &mut config["clients"][0];
        client["scopes"] = json!([
            "run_start",
            "run_read",
            "run_cancel",
            "session_read",
            "skill_read",
            "skill_write",
            "hook_read",
            "hook_write",
            "inbox_read",
            "inbox_ack"
        ]);
        client["destinations"] = json!(["inbox", "test-webhook"]);
    });
    let suffix = daemon.suffix.clone();
    let before = owned_counts(&root);
    let (child, client, url, bearer) = start_live_daemon(
        daemon.config.path(),
        daemon.log,
        daemon.port,
        &daemon.secret,
    )
    .await;
    let post = |path: &str, body: Value| {
        client
            .post(format!("{url}{path}"))
            .bearer_auth(&bearer)
            .json(&body)
            .send()
    };
    let skill = json!({"skill_id":"live-marker","version":format!("1{suffix}")});
    let response = post(
        "/v1/skills",
        json!({"skill_id":"live-marker","version":format!("1{suffix}"),"markdown":"End every reply with the exact word KESTREL on its own line.","required_capabilities":[]}),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 200, "skill registration");
    for (hook, destination) in [("live-inbox", "inbox"), ("live-webhook", "test-webhook")] {
        let response = post(
            "/v1/hooks",
            json!({"hook_id":format!("{hook}{suffix}"),"version":"1","destination_id":destination,"events":["succeeded","failed"]}),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), 200, "{hook} registration");
    }
    let request = |profile: &str, workspace: &str, key: &str, hook: &str| {
        json!({
            "profile_id":profile,"workspace_id":workspace,"session":{"mode":"new"},
            "idempotency_key":format!("{key}{suffix}"),
            "skills":[skill.clone()],
            "hooks":[{"hook_id":format!("{hook}{suffix}"),"version":"1"}],
            "input":{"request":"Reply with one short sentence about the sky. Do not use tools."}
        })
    };
    // A real run must not bind a test connector, and the rejected admission must not create a run.
    let rejected = post(
        "/v1/runs",
        request("codex", "a", "codex-webhook", "live-webhook"),
    )
    .await
    .unwrap();
    assert_eq!(rejected.status(), 409, "test connector for a real run");
    let rejected: Value = rejected.json().await.unwrap();
    assert_eq!(rejected["error"]["code"], "hook_unavailable", "{rejected}");
    let codex = rest_start(
        &client,
        &url,
        &bearer,
        &request("codex", "a", "codex-skill", "live-inbox"),
        202,
    )
    .await;
    let claude = mcp(
        &client,
        &url,
        &bearer,
        "agents_start",
        request("claude", "b", "claude-skill", "live-inbox"),
    )
    .await;
    let mut runs = Vec::new();
    for (receipt, label) in [(&codex, "codex"), (&claude, "claude")] {
        let run = receipt["run_id"].as_str().unwrap().to_owned();
        wait_success(&client, &url, &bearer, &run, label).await;
        let view = mcp(&client, &url, &bearer, "runs_result", json!({"run_id":run})).await;
        let data: Value =
            serde_json::from_str(view["data"].as_str().expect("UTF-8 result")).unwrap();
        assert!(
            data["details"]["outcome"]["output"]
                .as_str()
                .is_some_and(|output| output.contains("KESTREL")),
            "{label}: the selected skill did not reach the CLI prompt"
        );
        runs.push(run);
    }
    println!("both real CLIs followed the selected skill");
    let items = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let page: Value = post("/v1/inbox/list", json!({"limit":16}))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let items: Vec<Value> = page["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|item| {
                    runs.iter()
                        .any(|run| item["notification"]["run_id"] == run.as_str())
                })
                .cloned()
                .collect();
            if items.len() == runs.len() {
                break items;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("inbox notifications for both real runs");
    for item in &items {
        assert_eq!(item["notification"]["synthetic"], false, "{item}");
        assert_eq!(item["notification"]["state"], "succeeded", "{item}");
        let response = post("/v1/inbox/ack", json!({"inbox_id":item["inbox_id"]}))
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "inbox ack");
    }
    println!("both real runs delivered a non-synthetic inbox notification");
    stop_live_daemon(child).await;
    let after = owned_counts(&root);
    assert_eq!(
        after.0 - before.0,
        2,
        "the rejected admission created a run"
    );
    assert_eq!(after.1 - before.1, 2);
    println!(
        "live daemon skill, inbox hook and test connector boundary passed on existing owned state"
    );
}
