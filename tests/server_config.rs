use std::{fs, path::Path, time::Duration};

use agent_runner_server::server::config::PreparedServer;
use serde_json::{Value, json};
use tempfile::tempdir;

fn settings(port: u16) -> Value {
    json!({
        "schema_version":1,"listen":format!("127.0.0.1:{port}"),"database":"runs.sqlite",
        "access":{"max_request_bytes":8192,"max_skill_bytes":1024,"max_identifier_bytes":128},
        "run":{"max_outstanding":8,"max_workers":1,"database_queue":16,"event_buffer":16,"max_events_per_run":32,"max_event_bytes":2048,"max_result_bytes":4096,"max_page_size":16,"run_timeout_ms":10000,"cleanup_grace_ms":1000,"poll_interval_ms":5},
        "transport":{"max_request_bytes":16384,"max_response_bytes":1048576,"max_header_bytes":8192,"max_inflight":16,"max_connections":16,"connection_idle_timeout_ms":4000,"connection_max_lifetime_ms":30000,"requests_per_second":1000,"burst":1000,"request_timeout_ms":2000,"shutdown_grace_ms":2000,"max_mcp_sessions":4,"mcp_session_idle_ms":60000},
        "clients":[{"credential_id":"full","generation":"test_generation","secret_file":"secret","owner_id":"owner","client_id":"client","scopes":["run_start","run_read","run_cancel","session_read"],"profiles":["profile"]}],
        "profiles":[{"profile_id":"profile","revision":"profile_v1","workspaces":["workspace"],"max_input_bytes":4096,"scenario":"success"}]
    })
}
fn write_config(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}
fn secret(path: &Path) {
    fs::write(path, "07".repeat(32)).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[cfg(target_os = "linux")]
async fn check_prepared_startup(failure: &str, nested: bool) {
    use agent_runner_server::{
        application::ServiceError, server::ServerError, storage::StorageError,
    };
    use std::{net::TcpListener, os::unix::fs::PermissionsExt};
    let temp = tempdir().unwrap();
    let root = temp.path();
    let config = root.join("config.json");
    let db = root.join("runs.sqlite");
    for dir in ["owner", "work", "jobs", "jobs/incident-42"] {
        fs::create_dir(root.join(dir)).unwrap();
        fs::set_permissions(root.join(dir), fs::Permissions::from_mode(0o700)).unwrap();
    }
    secret(&root.join("secret"));
    for (name, byte) in [("k1", "51"), ("k2", "52")] {
        secret(&root.join(name));
        fs::write(root.join(name), byte.repeat(32)).unwrap();
    }
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut a = settings(port);
    a["retention"] = json!({"request_digest_key_file":"k1","input_retention_ms":60000});
    let path = if nested { "jobs/incident-42" } else { "work" };
    a["workspaces"] = json!({"ownership_directory":"owner","entries":[{"id":"workspace","revision":"v1","access":"exclusive","location":{"kind":"existing","path":path}}]});
    let mut b = a.clone();
    b["workspaces"]["entries"] = json!([{"id":"analysis","revision":"v1","access":"exclusive","location":{"kind":"prepared","root":"jobs","owner_id":"owner","client_id":"client","max_active":1,"max_history":4}}]);
    b["profiles"][0]["workspaces"] = json!(["analysis"]);
    b["clients"][0]["scopes"]
        .as_array_mut()
        .unwrap()
        .push(json!("workspace_manage"));
    b["clients"][0]["managed_workspace_ids"] = json!(["analysis"]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let post = |endpoint: &str| {
        client
            .post(format!("http://127.0.0.1:{port}/v1/{endpoint}"))
            .bearer_auth(format!("full.{}", "07".repeat(32)))
    };
    let request = json!({"profile_id":"profile","workspace_id":"workspace","input":{"request":"check"},"idempotency_key":"original"});
    let serve = |server: agent_runner_server::server::Server| {
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(server.run(stop.clone()));
        (stop, task)
    };
    let count = || {
        rusqlite::Connection::open(&db)
            .unwrap()
            .query_row("SELECT count(*) FROM prepared_roots", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    write_config(&config, &a);
    let (stop, task) = serve(
        PreparedServer::load(&config)
            .unwrap()
            .start()
            .await
            .unwrap(),
    );
    let first = post("runs").json(&request).send().await.unwrap();
    assert_eq!(first.status(), 202);
    let receipt: Value = first.json().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rusqlite::Connection::open(&db).unwrap().query_row("SELECT EXISTS(SELECT 1 FROM runs JOIN input_retention USING(owner_id,client_id,run_id) WHERE state='succeeded')",[],|r|r.get::<_,bool>(0)).unwrap() { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
    assert!(doctor(root, &["--storage"]).status.success());
    assert_eq!(count(), 0);
    let before = fs::read(&db).unwrap();
    write_config(&config, &b);
    match failure {
        "key" => {
            let mut bad = b.clone();
            bad["retention"]["request_digest_key_file"] = json!("k2");
            write_config(&config, &bad);
            assert!(!doctor(root, &["--storage"]).status.success());
            assert_eq!(fs::read(&db).unwrap(), before);
            assert!(matches!(
                PreparedServer::load(&config).unwrap().start().await,
                Err(ServerError::Service(ServiceError::Storage(
                    StorageError::InvalidState
                )))
            ));
        }
        "bind" => {
            let _port = TcpListener::bind(("127.0.0.1", port)).unwrap();
            assert!(matches!(
                PreparedServer::load(&config).unwrap().start().await,
                Err(ServerError::Bind)
            ));
        }
        "maintenance" => {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
                .arg("--config")
                .arg(&config)
                .args(["quarantine", "list"])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
        _ => unreachable!(),
    }
    write_config(&config, &a);
    let evidence = [
        ".agent-runner-claim",
        ".agent-runner-prepared",
        ".agent-runner-current",
        ".agent-runner-next",
    ]
    .map(|name| root.join("jobs").join(name).exists());
    let diagnostic = doctor(root, &["--storage"]);
    let restored = PreparedServer::load(&config).unwrap().start().await;
    assert!(
        restored.is_ok() && diagnostic.status.success(),
        "{failure}: roots={}, files={evidence:?}, restart={:?}",
        count(),
        restored.err()
    );
    assert_eq!(count(), 0);
    assert_eq!(evidence, [false; 4]);
    let (stop, task) = serve(restored.unwrap());
    let replay = post("runs").json(&request).send().await.unwrap();
    assert_eq!(replay.status(), 200);
    assert_eq!(
        replay.json::<Value>().await.unwrap()["run_id"],
        receipt["run_id"]
    );
    stop.cancel();
    task.await.unwrap().unwrap();
    write_config(&config, &b);
    let (stop, task) = serve(
        PreparedServer::load(&config)
            .unwrap()
            .start()
            .await
            .unwrap(),
    );
    let registered: Value = post("workspaces").json(&json!({"workspace_id":"analysis","directory":"incident-42","registration_key":"register"})).send().await.unwrap().json().await.unwrap();
    assert_eq!(registered["state"], "ready");
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_startup_rejected_key_preserves_previous_setup() {
    for nested in [false, true] {
        check_prepared_startup("key", nested).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_startup_bind_conflict_preserves_previous_setup() {
    check_prepared_startup("bind", true).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_startup_maintenance_does_not_enroll_new_roots() {
    check_prepared_startup("maintenance", true).await;
}

#[test]
fn offline_migration_requires_an_existing_supported_unlocked_database() {
    use rusqlite::Connection;
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    let path = temp.path().join("runs.sqlite");
    write_config(&config, &settings(8512));
    secret(&temp.path().join("secret"));
    let migrate = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
            .arg("--config")
            .arg(&config)
            .args(["migrate", "--to", "2"])
            .output()
            .unwrap()
    };
    assert!(!migrate().status.success());
    assert!(!path.exists());
    let db = Connection::open(&path).unwrap();
    db.execute_batch(include_str!("../migrations/0001_initial.sql"))
        .unwrap();
    db.execute_batch("PRAGMA application_id=0x41525331; PRAGMA user_version=1;")
        .unwrap();
    drop(db);
    let before = fs::read(&path).unwrap();
    assert!(doctor(temp.path(), &["--storage"]).status.success());
    let lock = fs::File::open(&path).unwrap();
    lock.try_lock().unwrap();
    assert!(!migrate().status.success());
    assert_eq!(before, fs::read(&path).unwrap());
    drop(lock);
    let result = migrate();
    assert!(result.status.success(), "{result:?}");
    let after = fs::read(&path).unwrap();
    assert!(migrate().status.success());
    assert!(doctor(temp.path(), &["--storage"]).status.success());
    assert_eq!(after, fs::read(&path).unwrap());
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    db.execute_batch("DROP TABLE prepared_runs").unwrap();
    drop(db);
    let drift = fs::read(&path).unwrap();
    assert!(!migrate().status.success());
    assert_eq!(drift, fs::read(&path).unwrap());
}

fn doctor(dir: &Path, args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
        .env_clear()
        .env("HOME", dir)
        .env("PATH", "/usr/bin:/bin")
        .arg("--config")
        .arg(dir.join("config.json"))
        .arg("doctor")
        .args(args)
        .output()
        .unwrap()
}

fn check_report(dir: &Path, args: &[&str], ok: bool) -> Value {
    let output = doctor(dir, args);
    assert_eq!(
        output.status.code(),
        Some(if ok { 0 } else { 1 }),
        "{output:?}"
    );
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        !text.contains("PRIVATE")
            && !text.contains(&"07".repeat(32))
            && !text.contains(dir.to_str().unwrap())
    );
    let report: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(report["ok"], ok);
    report
}

#[test]
fn doctor_redacts_configuration_errors_and_skips_supervision_for_dummy() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let file = root.join("config.json");
    secret(&root.join("secret"));
    let mut config = settings(48001);
    write_config(&file, &config);
    let report = check_report(root, &["--json", "--probe"], true);
    assert_eq!(report["checks"][1]["status"], "not_applicable");
    let human = doctor(root, &[]);
    assert!(
        human.status.success()
            && String::from_utf8(human.stdout)
                .unwrap()
                .contains("[profile] profile: ok")
    );
    let missing = check_report(root, &["--json", "--profile", "PRIVATE"], false);
    assert_eq!(missing["checks"][1]["reason"], "profile_not_found");
    for args in [
        &["--json", "--json"][..],
        &["--profile"],
        &["--probe", "--bad"],
    ] {
        assert!(!doctor(root, args).status.success());
    }
    config["clients"][0]["PRIVATE"] = json!("PRIVATE");
    write_config(&file, &config);
    let bad = check_report(root, &["--json"], false);
    assert!(
        bad["checks"][0]["reason"]
            .as_str()
            .unwrap()
            .starts_with("invalid_field:")
    );
    for text in ["{\"PRIVATE\":", "{\"PRIVATE\":1,\"PRIVATE\":2}"] {
        fs::write(&file, text).unwrap();
        let bad = check_report(root, &["--json"], false);
        assert!(
            bad["checks"][0]["reason"]
                .as_str()
                .unwrap()
                .starts_with("invalid_json:")
        );
    }
    write_config(&file, &settings(48001));
    fs::write(root.join("secret"), "PRIVATE").unwrap();
    assert_eq!(
        check_report(root, &["--json"], false)["checks"][0]["reason"],
        "secret_encoding"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(root.join("secret"), fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            check_report(root, &["--json"], false)["checks"][0]["reason"],
            "secret_permissions"
        );
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 2);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn doctor_isolates_profiles_and_runs_only_requested_version_checks() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    let root = dir.path();
    let file = root.join("config.json");
    secret(&root.join("secret"));
    for name in ["work", "owner", ".claude"] {
        fs::create_dir(root.join(name)).unwrap();
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o700)).unwrap();
    }
    let install = |name: &str, script: &str| {
        fs::write(
            root.join(name),
            format!(
                "#!/bin/sh\necho PRIVATE >&2\necho called >> \"$HOME/{name}.calls\"\n{script}\n"
            ),
        )
        .unwrap();
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o700)).unwrap();
    };
    install("helper", "echo PRIVATE");
    install(
        "agent",
        "test \"$1\" = --version && echo '2.1.286 (Claude Code)'",
    );
    let mut cli: Value =
        serde_json::from_str(include_str!("../examples/cli-profiles/claude-linux.json")).unwrap();
    cli["program"] = json!("agent");
    cli["helper_program"] = json!("helper");
    let mut config = settings(48001);
    config["workspaces"] = json!({"ownership_directory":"owner","entries":[{"id":"workspace","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"work"}}]});
    config["run"]["cleanup_grace_ms"] = json!(6000);
    config["profiles"].as_array_mut().unwrap().push(json!({"profile_id":"cli","revision":"linux_v1","workspaces":["workspace"],"max_input_bytes":4096,"cli":cli}));
    write_config(&file, &config);
    let report = check_report(root, &["--json"], true);
    assert_eq!(report["checks"][1]["status"], "ok");
    assert_eq!(report["checks"][5]["status"], "skipped");
    assert_eq!(fs::read_dir(root).unwrap().count(), 7);
    let probe = || check_report(root, &["--profile", "cli", "--probe", "--json"], false);
    assert_eq!(probe()["checks"][3]["reason"], "helper_version_mismatch");
    assert!(!root.join("agent.calls").exists());
    config["run"]["cleanup_grace_ms"] = json!(5000);
    write_config(&file, &config);
    assert_eq!(probe()["checks"][2]["reason"], "cleanup_grace_too_short");
    config["run"]["cleanup_grace_ms"] = json!(6000);
    if std::os::unix::fs::MetadataExt::uid(&fs::metadata(root).unwrap()) != 0 {
        fs::set_permissions(root.join("work"), fs::Permissions::from_mode(0o000)).unwrap();
        write_config(&file, &config);
        assert_eq!(probe()["checks"][2]["reason"], "workspace_access_denied");
        fs::set_permissions(root.join("work"), fs::Permissions::from_mode(0o700)).unwrap();
    }
    config["profiles"][1]["cli"]["helper_program"] =
        json!(env!("CARGO_BIN_EXE_agent-runner-cli-helper"));
    write_config(&file, &config);
    let report = check_report(root, &["--probe", "--json", "--profile", "cli"], true);
    assert_eq!(report["checks"][3]["status"], "ok");
    assert_eq!(
        fs::read_to_string(root.join("agent.calls")).unwrap(),
        "called\n"
    );
    config["profiles"][1]["cli"]["version"]["args"] = json!(["-p", "PRIVATE"]);
    write_config(&file, &config);
    assert_eq!(probe()["checks"][3]["reason"], "unsupported_probe_args");
    assert_eq!(
        fs::read_to_string(root.join("agent.calls")).unwrap(),
        "called\n"
    );
    config["profiles"][1]["cli"]["version"]["args"] = json!(["--version"]);
    config["profiles"][1]["cli"]["version"]["expected_stdout"] = json!("PRIVATE");
    write_config(&file, &config);
    assert_eq!(probe()["checks"][3]["reason"], "cli_version_mismatch");
    install("agent", "touch \"$HOME/agent\"; echo PRIVATE");
    assert_eq!(probe()["checks"][3]["reason"], "executable_changed");
    install("agent", "exec sleep 5");
    config["profiles"][1]["cli"]["preflight_timeout_ms"] = json!(300);
    config["profiles"][1]["cli"]["signal_grace_ms"] = json!(50);
    write_config(&file, &config);
    assert_eq!(probe()["checks"][3]["reason"], "cli_probe_timeout");
    config["profiles"][1]["cli"]["program"] = json!("PRIVATE");
    write_config(&file, &config);
    assert_eq!(probe()["checks"][2]["reason"], "invalid CLI executable");
    config["profiles"][1]["cli"]["platform"]["kernel_release_contains"] =
        json!(["unlikely-PRIVATE"]);
    write_config(&file, &config);
    let mixed = check_report(root, &["--json"], false);
    assert_eq!(mixed["checks"][2]["status"], "ok");
    assert_eq!(mixed["checks"][4]["reason"], "unsupported CLI environment");
    check_report(root, &["--json", "--profile", "profile"], true);
    assert!(PreparedServer::load(&file).is_err());
    assert!(!root.join("runs.sqlite").exists());
    for name in ["owner", ".claude", "work"] {
        assert_eq!(fs::read_dir(root.join(name)).unwrap().count(), 0);
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn doctor_checks_workspace_ancestors_per_profile_without_materializing_sessions() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempdir().unwrap();
    let root = temp.path();
    secret(&root.join("secret"));
    for name in ["owner", ".codex", "isolated", "work", "managed"] {
        fs::create_dir(root.join(name)).unwrap();
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut config = settings(48001);
    config["workspaces"] = json!({"ownership_directory":"owner","entries":[
        {"id":"workspace","revision":"v1","access":"exclusive","location":{"kind":"existing","path":"work"}},
        {"id":"managed","revision":"v1","access":"exclusive","location":{"kind":"managed","root":"managed","max_sessions":8}}
    ]});
    let mut cli: Value =
        serde_json::from_str(include_str!("../examples/cli-profiles/codex.json")).unwrap();
    cli["platform"] = json!({});
    cli["program"] = json!("/usr/bin/true");
    cli["helper_program"] = json!(env!("CARGO_BIN_EXE_agent-runner-cli-helper"));
    config["run"]["cleanup_grace_ms"] = json!(6000);
    config["profiles"].as_array_mut().unwrap().push(json!({"profile_id":"cli","revision":"v1","workspaces":["workspace","managed"],"max_input_bytes":4096,"cli":cli}));
    let file = root.join("config.json");
    write_config(&file, &config);
    let ok = check_report(root, &["--json", "--profile", "cli"], true);
    assert!(
        ok["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["workspace"] == "managed" && c["status"] == "skipped")
    );
    fs::rename(root.join("work"), root.join("original")).unwrap();
    fs::create_dir_all(root.join("work/.codex")).unwrap();
    let bad = check_report(root, &["--json"], false);
    assert!(
        bad["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["profile"] == "cli"
                && c["workspace"] == "workspace"
                && c["reason"] == "unsupported_workspace_configuration")
    );
    check_report(root, &["--json", "--profile", "profile"], true);
    fs::remove_dir(root.join("work/.codex")).unwrap();
    config["profiles"][1]["cli"]["environment"]["default_state_directory"] = json!("isolated");
    write_config(&file, &config);
    let isolated = check_report(root, &["--json", "--profile", "cli"], false);
    assert_eq!(
        isolated["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["reason"] == "unsupported_workspace_configuration")
            .count(),
        2
    );
    assert!(!root.join("runs.sqlite").exists());
    for name in ["owner", "managed", "isolated"] {
        assert_eq!(fs::read_dir(root.join(name)).unwrap().count(), 0);
    }
}

#[test]
fn storage_diagnostic_is_opt_in_and_refuses_ambiguous_snapshots() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    secret(&root.join("secret"));
    let mut config = settings(48001);
    let name = "snapshot#1?mode=rw.sqlite";
    config["database"] = json!(name);
    write_config(&root.join("config.json"), &config);
    let path = root.join(name);
    let inspect = |pass| check_report(root, &["--json", "--storage"], pass);
    assert_eq!(inspect(false)["checks"][4]["status"], "unknown");
    assert!(!path.exists());
    drop(agent_runner_server::storage::SqliteStore::open(&path).unwrap());
    assert_eq!(inspect(true)["checks"][4]["status"], "ok");
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = root.join(format!("{name}{suffix}"));
        fs::write(&sidecar, b"PRIVATE").unwrap();
        assert_eq!(
            inspect(false)["checks"][4]["reason"],
            "database_sidecar_unverified"
        );
        assert_eq!(fs::read(&sidecar).unwrap(), b"PRIVATE");
        fs::remove_file(sidecar).unwrap();
    }
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("DROP TRIGGER attempt_prompt_snapshots_immutable")
        .unwrap();
    drop(db);
    let before = fs::read(&path).unwrap();
    check_report(root, &["--json"], true);
    assert_eq!(
        inspect(false)["checks"][4]["reason"],
        "database_incompatible"
    );
    assert_eq!(fs::read(path).unwrap(), before);
    assert_eq!(fs::read_dir(root).unwrap().count(), 3);
    assert!(!doctor(root, &["--storage", "--storage"]).status.success());
}

#[test]
fn trusted_configuration_rejects_invalid_limits_unknown_fields_and_public_binding() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let value = settings(48001);
    write_config(&config, &value);
    assert!(PreparedServer::load(&config).is_ok());
    assert!(!temp.path().join("runs.sqlite").exists());
    let mut retention = value.clone();
    retention["retention"] = json!({"result_event_retention_ms": 1000});
    write_config(&config, &retention);
    assert!(PreparedServer::load(&config).is_ok());
    retention["retention"]["result_event_retention_ms"] = json!(0);
    write_config(&config, &retention);
    assert!(PreparedServer::load(&config).is_err());
    retention["retention"]["result_event_retention_ms"] = json!(u64::MAX);
    write_config(&config, &retention);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["listen"] = json!("0.0.0.0:48001");
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["listen"] = json!("127.0.0.1:0");
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["clients"][0]["secret"] = json!("not allowed");
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["transport"]["max_response_bytes"] = json!(8192);
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["clients"][0]["generation"] = json!("");
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    fs::write(&config, br#"{"schema_version":1,"schema_version":1}"#).unwrap();
    assert!(PreparedServer::load(&config).is_err());
}

#[test]
fn capacity_configuration_validates_limits_bindings_and_omission() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    secret(&root.join("secret"));
    let file = root.join("config.json");
    let check = |config: &Value, valid| {
        write_config(&file, config);
        assert_eq!(PreparedServer::load(&file).is_ok(), valid);
        check_report(root, &["--json"], valid)
    };
    let mut base = settings(48001);
    check(&base, true);
    base["run"]["queue_timeout_ms"] = json!(500);
    check(&base, true);
    for bad in [
        json!(0),
        json!(-1),
        json!(null),
        json!(i64::MAX),
        json!(u64::MAX),
    ] {
        let mut c = base.clone();
        c["run"]["queue_timeout_ms"] = bad;
        check(&c, false);
    }
    base["profiles"][0]["resource_group"] = json!("pool");
    assert_eq!(
        check(&base, false)["checks"][0]["reason"],
        "unknown_resource_group"
    );
    base["resource_groups"] = json!([{"id":"pool","max_concurrent":4}]);
    check(&base, true);
    base["run"]
        .as_object_mut()
        .unwrap()
        .remove("queue_timeout_ms");
    check(&base, true);
    for bad in [json!(0), json!(-1), json!(null), json!(u64::MAX)] {
        let mut c = base.clone();
        c["resource_groups"][0]["max_concurrent"] = bad;
        check(&c, false);
    }
    for id in ["", "bad id", "PRIVATE/path", &"a".repeat(129)] {
        let mut c = base.clone();
        c["resource_groups"][0]["id"] = json!(id);
        assert_eq!(
            check(&c, false)["checks"][0]["reason"],
            "invalid_resource_group"
        );
    }
    let duplicate = base["resource_groups"][0].clone();
    base["resource_groups"]
        .as_array_mut()
        .unwrap()
        .push(duplicate);
    check(&base, false);
    assert!(!root.join("runs.sqlite").exists());
}

#[test]
fn delivery_configuration_accepts_only_explicit_loopback_test_destinations() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let mut value = settings(48001);
    value["clients"][0]["destinations"] = json!(["test", "inbox"]);
    value["delivery"] = json!({"max_pending":8,"max_payload_bytes":32768,"max_workers":1,"max_attempts":2,"delivery_ttl_ms":10000,"retention_ms":1000,"lease_ms":1000,"timeout_ms":500,"retry_ms":20,"poll_ms":5,"destinations":[
        {"id":"test","revision":"v1","kind":"webhook_test","endpoint":"http://127.0.0.1:8888/hook"},
        {"id":"inbox","revision":"v1","kind":"inbox"}
    ]});
    write_config(&config, &value);
    assert!(PreparedServer::load(&config).is_ok());
    for endpoint in [
        "http://example.com:8888/hook",
        "http://localhost:8888/hook",
        "https://127.0.0.1:8888/hook",
        "http://user@127.0.0.1:8888/hook",
        "http://127.0.0.1:8888/hook?target=evil",
    ] {
        let mut invalid = value.clone();
        invalid["delivery"]["destinations"][0]["endpoint"] = json!(endpoint);
        write_config(&config, &invalid);
        assert!(PreparedServer::load(&config).is_err(), "{endpoint}");
        assert!(!temp.path().join("runs.sqlite").exists());
    }
    let mut invalid = value.clone();
    invalid["transport"]["max_response_bytes"] = json!(12288);
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value.clone();
    invalid["clients"][0]["destinations"] = json!(["missing"]);
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut without_delivery = settings(48001);
    without_delivery["clients"][0]["reconciliation_destinations"] = json!(["removed-destination"]);
    write_config(&config, &without_delivery);
    assert!(PreparedServer::load(&config).is_ok());
    let mut invalid = value.clone();
    invalid["delivery"]["delivery_ttl_ms"] = json!(i64::MAX);
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    let mut invalid = value;
    invalid["delivery"]["max_payload_bytes"] = json!(1024);
    write_config(&config, &invalid);
    assert!(PreparedServer::load(&config).is_err());
    assert!(!temp.path().join("runs.sqlite").exists());
}

#[tokio::test]
async fn existing_small_response_configuration_remains_startable() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut value = settings(port);
    value["run"]["max_event_bytes"] = json!(256);
    value["run"]["max_page_size"] = json!(1);
    value["transport"]["max_response_bytes"] = json!(73728);
    write_config(&config, &value);
    let prepared = PreparedServer::load(&config).unwrap();
    assert!(!temp.path().join("runs.sqlite").exists());
    let server = prepared.start().await.unwrap();
    let stop = agent_runner_server::core::CancellationToken::new();
    stop.cancel();
    server.run(stop).await.unwrap();
}

#[cfg(unix)]
#[test]
fn secret_files_must_be_private_regular_files_with_exact_encoding() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    let path = temp.path().join("secret");
    write_config(&config, &settings(48001));
    secret(&path);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(PreparedServer::load(&config).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, "07".repeat(31)).unwrap();
    assert!(PreparedServer::load(&config).is_err());
    fs::write(&path, "07".repeat(32)).unwrap();
    let link = temp.path().join("secret-link");
    symlink(&path, &link).unwrap();
    let mut value = settings(48001);
    value["clients"][0]["secret_file"] = json!("secret-link");
    write_config(&config, &value);
    assert!(PreparedServer::load(&config).is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn binary_starts_from_protected_config_accepts_a_dummy_run_and_stops_on_sigterm() {
    use std::{
        io::Read,
        process::{Child, Command, Stdio},
    };
    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    write_config(&config, &settings(port));
    let child = Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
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
            match client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
            {
                Ok(r) if r.status() == 200 => break,
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    })
    .await
    .expect("binary did not become ready");
    let body = json!({"profile_id":"profile","workspace_id":"workspace","input":{"request":"private fixture"},"idempotency_key":"binary-test"});
    let response = client
        .post(format!("{url}/v1/runs"))
        .bearer_auth(&bearer)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let run = response.json::<Value>().await.unwrap();
    let run_id = run["run_id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let value = client
                .get(format!("{url}/v1/runs/{run_id}"))
                .bearer_auth(&bearer)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            if value["state"] == "succeeded" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(child.0.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(s) = child.0.try_wait().unwrap() {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("binary did not stop");
    assert!(status.success());
    let mut output = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut output)
        .unwrap();
    assert!(!output.contains(&bearer));
    assert!(!output.contains("private fixture"));
}

#[cfg(unix)]
#[tokio::test]
async fn forced_daemon_crash_does_not_repeat_a_started_dummy_run() {
    use std::process::{Child, Command, Stdio};
    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    fn spawn(config: &Path) -> ChildGuard {
        ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_agent-runner-server"))
                .arg("--config")
                .arg(config)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut value = settings(port);
    value["profiles"][0]["scenario"] = json!("delayed-success");
    write_config(&config, &value);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}");
    let bearer = format!("full.{}", "07".repeat(32));
    let mut child = spawn(&config);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
                .is_ok_and(|r| r.status() == 200)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first daemon did not start");
    let request = json!({"profile_id":"profile","workspace_id":"workspace","input":{"request":"synthetic crash fixture"},"idempotency_key":"crash-test"});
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
    let session = receipt["session_id"].as_str().unwrap();
    let path = temp.path().join("runs.sqlite");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let connection = rusqlite::Connection::open(&path).unwrap();
            let observed: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE run_id=?1 AND spawn_intent=1) AND EXISTS(SELECT 1 FROM events WHERE run_id=?1 AND kind='run.started') AND EXISTS(SELECT 1 FROM events WHERE run_id=?1 AND kind='run.session')", [run], |row| row.get(0)).unwrap_or(false);
            if observed { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.expect("dummy launch was not recorded");
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let mut restarted = spawn(&config);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
                .is_ok_and(|r| r.status() == 200)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("restarted daemon did not start");
    let response = client
        .post(format!("{url}/v1/runs"))
        .bearer_auth(&bearer)
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let replay: Value = response.json().await.unwrap();
    assert_eq!(replay["run_id"], run);
    assert_eq!(replay["replay"], true);
    let status: Value = client
        .get(format!("{url}/v1/runs/{run}"))
        .bearer_auth(&bearer)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["state"], "interrupted");
    let mut resume = request;
    resume["idempotency_key"] = json!("resume-after-crash");
    resume["session"] = json!({"mode":"resume","session_id":session});
    assert_eq!(
        client
            .post(format!("{url}/v1/runs"))
            .bearer_auth(&bearer)
            .json(&resume)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let db = rusqlite::Connection::open(&path).unwrap();
    let (starts, terminals): (i64, i64) = db
        .query_row(
            "SELECT SUM(kind='run.started'),SUM(kind='run.finished') FROM events WHERE run_id=?1",
            [run],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((starts, terminals), (1, 1));
    let (cleanup, reserved, native): (String, String, String) = db
        .query_row(
            "SELECT cleanup,reserved_run_id,native_id FROM sessions WHERE session_id=?1",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(cleanup, "uncertain");
    assert_eq!(reserved, run);
    drop(db);
    resume["idempotency_key"] = json!("native-after-crash");
    resume["session"] = json!({"mode":"resume_native","native_id":native});
    assert_eq!(
        client
            .post(format!("{url}/v1/runs"))
            .bearer_auth(&bearer)
            .json(&resume)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    restarted.0.kill().unwrap();
    restarted.0.wait().unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn quarantine_commands_release_a_session_left_by_a_crashed_daemon() {
    use std::process::{Child, Command, Output, Stdio};
    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    let binary = env!("CARGO_BIN_EXE_agent-runner-server");
    let spawn = |config: &Path| {
        ChildGuard(
            Command::new(binary)
                .arg("--config")
                .arg(config)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    };
    let quarantine = |config: &Path, args: &[&str]| -> Output {
        Command::new(binary)
            .arg("--config")
            .arg(config)
            .arg("quarantine")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    let temp = tempdir().unwrap();
    let config = temp.path().join("config.json");
    secret(&temp.path().join("secret"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut value = settings(port);
    value["profiles"][0]["scenario"] = json!("delayed-success");
    let removed = value.clone();
    value["resource_groups"] = json!([{"id":"pool","max_concurrent":1}]);
    value["profiles"][0]["resource_group"] = json!("pool");
    write_config(&config, &value);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}");
    let bearer = format!("full.{}", "07".repeat(32));
    let ready = || async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !client
                .get(format!("{url}/v1/agents"))
                .bearer_auth(&bearer)
                .send()
                .await
                .is_ok_and(|r| r.status() == 200)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("daemon did not start");
    };
    let mut child = spawn(&config);
    ready().await;
    let request = json!({"profile_id":"profile","workspace_id":"workspace","input":{"request":"quarantine fixture"},"idempotency_key":"quarantine-test"});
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
    let session = receipt["session_id"].as_str().unwrap().to_owned();
    let path = temp.path().join("runs.sqlite");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let connection = rusqlite::Connection::open(&path).unwrap();
            let observed: bool = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE run_id=?1 AND kind='run.session')",
                    [&run],
                    |row| row.get(0),
                )
                .unwrap_or(false);
            if observed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("dummy session was not recorded");
    let busy = quarantine(&config, &["list"]);
    assert!(!busy.status.success());
    assert!(
        String::from_utf8_lossy(&busy.stderr).contains("database or execution state is locked")
    );
    child.0.kill().unwrap();
    child.0.wait().unwrap();

    write_config(&config, &removed);
    let check = check_report(temp.path(), &["--storage", "--json"], false);
    assert_eq!(check["checks"][4]["reason"], "capacity_binding_mismatch");
    assert!(
        PreparedServer::load(&config)
            .unwrap()
            .start()
            .await
            .is_err()
    );
    let listed = quarantine(&config, &["list"]);
    assert!(listed.status.success());
    let text = String::from_utf8_lossy(&listed.stdout);
    assert!(text.contains(&run) && text.contains("interrupted") && text.contains("bound_session"));
    let check = check_report(temp.path(), &["--storage", "--json"], false);
    assert_eq!(check["checks"][4]["reason"], "capacity_binding_mismatch");
    let unconfirmed = quarantine(&config, &["release", &run]);
    assert!(!unconfirmed.status.success());
    let unknown = quarantine(
        &config,
        &["release", "run_missing", "--confirm-no-cli-process"],
    );
    assert!(!unknown.status.success());
    let released = quarantine(&config, &["release", &run, "--confirm-no-cli-process"]);
    assert!(
        released.status.success(),
        "{}",
        String::from_utf8_lossy(&released.stderr)
    );
    assert!(String::from_utf8_lossy(&released.stdout).contains("can be resumed"));
    check_report(temp.path(), &["--storage", "--json"], true);
    let empty = quarantine(&config, &["list"]);
    assert!(String::from_utf8_lossy(&empty.stdout).contains("no quarantined runs"));

    let _restarted = spawn(&config);
    ready().await;
    let mut resume = request;
    resume["idempotency_key"] = json!("resume-after-release");
    resume["session"] = json!({"mode":"resume","session_id":session});
    let response = client
        .post(format!("{url}/v1/runs"))
        .bearer_auth(&bearer)
        .json(&resume)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
}

#[tokio::test]
async fn input_policy_is_opt_in_and_uses_a_dedicated_key() {
    // Concurrent fork/exec fixtures can briefly inherit the database lock across this immediate restart.
    const NAME: &str = "input_policy_is_opt_in_and_uses_a_dedicated_key";
    if !std::env::args().skip(1).eq(["--exact", NAME]) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME])
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}"
        );
        return;
    }
    let temp = tempdir().unwrap();
    let root = temp.path();
    let config = root.join("config.json");
    secret(&root.join("secret"));
    secret(&root.join("digest"));
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut value = settings(port);
    for invalid in [
        json!({"input_retention_ms":1}),
        json!({"request_digest_key_file":"digest","input_retention_ms":1}),
    ] {
        value["retention"] = invalid;
        write_config(&config, &value);
        assert!(PreparedServer::load(&config).is_err());
    }
    fs::write(root.join("digest"), "51".repeat(32)).unwrap();
    let server = PreparedServer::load(&config)
        .unwrap()
        .start()
        .await
        .unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(server.run(stop.clone()));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let submit = |prompt: &str| {
        client.post(format!("http://127.0.0.1:{port}/v1/runs")).bearer_auth(format!("full.{}","07".repeat(32))).json(&json!({"profile_id":"profile","workspace_id":"workspace","input":{"request":prompt},"idempotency_key":"digest"})).send()
    };
    let first = submit("unique input").await.unwrap();
    assert_eq!(first.status(), 202);
    let receipt: Value = first.json().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let purged: bool = rusqlite::Connection::open(root.join("runs.sqlite"))
                .unwrap()
                .query_row("SELECT purged FROM input_retention", [], |r| r.get(0))
                .unwrap();
            if purged {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let replay = submit("unique input").await.unwrap();
    assert_eq!(replay.status(), 200);
    assert_eq!(
        replay.json::<Value>().await.unwrap()["run_id"],
        receipt["run_id"]
    );
    assert_eq!(submit("different").await.unwrap().status(), 409);
    stop.cancel();
    task.await.unwrap().unwrap();
    value["retention"] = json!({"request_digest_key_file":"digest"});
    write_config(&config, &value);
    fs::write(root.join("digest"), "52".repeat(32)).unwrap();
    let report = check_report(root, &["--storage", "--json"], false);
    assert_eq!(report["checks"][4]["reason"], "input_policy_unverified");
    assert!(matches!(
        PreparedServer::load(&config).unwrap().start().await,
        Err(agent_runner_server::server::ServerError::Service(
            agent_runner_server::application::ServiceError::Storage(
                agent_runner_server::storage::StorageError::InvalidState
            )
        ))
    ));
    fs::write(root.join("digest"), "51".repeat(32)).unwrap();
    let server = PreparedServer::load(&config)
        .unwrap()
        .start()
        .await
        .unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(server.run(stop.clone()));
    assert_eq!(submit("unique input").await.unwrap().status(), 200);
    stop.cancel();
    task.await.unwrap().unwrap();
}
