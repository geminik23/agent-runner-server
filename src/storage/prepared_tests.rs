use super::*;
use crate::{
    core::SessionRef,
    storage::{
        AdmissionOutcome,
        service_tests::{admission, finish_before_launch, success},
    },
    workspace::{WorkspaceConfig, WorkspaceEntry, WorkspaceLocation, WorkspaceRegistry},
};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
};
use tempfile::{TempDir, tempdir};

struct Fixture {
    _dir: TempDir,
    db: PathBuf,
    root: PathBuf,
    ownership: Directory,
    ns: Namespace,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let db = dir.path().join("runs.sqlite");
        let root = dir.path().join("prepared");
        let owner = dir.path().join("owner");
        for path in [&root, &owner] {
            fs::create_dir(path).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        for name in ["a", "b", "c"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        Self {
            _dir: dir,
            db,
            root,
            ownership: Directory::inspect(&owner).unwrap(),
            ns: admission("x").namespace,
        }
    }
    fn policy(&self) -> Policy {
        Policy {
            id: "analysis".into(),
            revision: "p1".into(),
            namespace: self.ns.clone(),
            max_active: 2,
            max_history: 3,
        }
    }
    fn attach(&self, store: &mut SqliteStore, policy: Policy) -> Result<(), StorageError> {
        store.attach_prepared(
            policy,
            Directory::inspect(&self.root).unwrap(),
            &self.ownership,
        )
    }
    fn open(&self) -> SqliteStore {
        let mut store = SqliteStore::open(&self.db).unwrap();
        self.attach(&mut store, self.policy()).unwrap();
        store
    }
    fn register(&self, store: &mut SqliteStore, name: &str) -> String {
        store
            .register_prepared(&self.ns, "analysis", name, name, None)
            .unwrap()
            .reference
    }
    fn request(&self, store: &SqliteStore, key: &str, reference: &str) -> ServiceAdmission {
        let mut input = admission(key);
        input.workspace_id = "analysis".into();
        input.workspace = Some(
            store
                .resolve_prepared(&self.ns, "analysis", reference)
                .unwrap(),
        );
        input
            .normalized_request
            .extend_from_slice(reference.as_bytes());
        input.independent_new_sessions = true;
        input
    }
}

#[test]
fn ownership_survives_stopped_installation_and_prevents_static_reentry() {
    let f = Fixture::new();
    let mut raw = SqliteStore::open(&f.db).unwrap();
    fs::set_permissions(&f.root, fs::Permissions::from_mode(0o755)).unwrap();
    let active = f.open();
    assert!(f.attach(&mut raw, f.policy()).is_err());
    drop(active);
    let mut other = SqliteStore::open(f.db.with_extension("other")).unwrap();
    assert!(f.attach(&mut other, f.policy()).is_err());
    let mut policy = f.policy();
    policy.namespace.client_id = "another".into();
    assert!(f.attach(&mut raw, policy).is_err());
    for path in [f.root.clone(), f.root.join("a")] {
        assert!(
            WorkspaceRegistry::prepare(
                WorkspaceConfig {
                    ownership_directory: f.ownership.path.clone(),
                    entries: vec![WorkspaceEntry {
                        id: "bypass".into(),
                        revision: "v1".into(),
                        access: WorkspaceAccess::Exclusive,
                        location: WorkspaceLocation::Existing { path }
                    }]
                },
                Path::new(".")
            )
            .unwrap()
            .check_new_database(&[])
            .is_err()
        );
    }
    f.attach(&mut raw, f.policy()).unwrap();
}

#[test]
fn ordinary_directories_keep_their_modes_and_untrusted_writers_are_rejected() {
    for mode in [0o700, 0o755, 0o777] {
        let f = Fixture::new();
        fs::set_permissions(&f.root, fs::Permissions::from_mode(mode)).unwrap();
        let mut db = SqliteStore::open(&f.db).unwrap();
        assert_eq!(f.attach(&mut db, f.policy()).is_ok(), mode != 0o777);
        assert_eq!(
            fs::metadata(&f.root).unwrap().permissions().mode() & 0o777,
            mode
        );
    }
}

#[test]
fn reserved_paths_reject_preexisting_static_plans_and_missing_references() {
    let f = Fixture::new();
    let mut store = f.open();
    for path in [
        f.root.parent().unwrap().to_owned(),
        f.root.clone(),
        f.root.join("a"),
    ] {
        let mut bypass = admission("bypass");
        bypass.workspace = Some(WorkspacePlan {
            id: bypass.workspace_id.clone(),
            revision: "v1".into(),
            prepared_ref: None,
            access: WorkspaceAccess::Exclusive,
            location: Location::Existing {
                directory: Directory::inspect(&path).unwrap(),
            },
        });
        assert!(store.service_admit(&bypass).is_err());
    }
    let mut missing = admission("missing");
    missing.workspace_id = "analysis".into();
    assert!(store.service_admit(&missing).is_err());
    assert!(store.service_claim(1000).unwrap().is_none());
}

#[test]
fn a_static_daemon_cannot_claim_or_recover_jobs_without_their_root() {
    let f = Fixture::new();
    let mut store = f.open();
    let a = f.register(&mut store, "a");
    store
        .service_admit(&f.request(&store, "first", &a))
        .unwrap();
    drop(store);
    assert!(crate::application::open_owned_store(&f.db, None, &[], None).is_err());
    assert!(matches!(
        SqliteStore::diagnostic_snapshot(&f.db, None),
        Err("owner_unverified")
    ));
    let mut store = f.open();
    assert!(store.service_claim(1000).unwrap().is_some());
}

#[test]
fn missing_evidence_is_not_recreated_for_a_bound_root() {
    for name in [".agent-runner-current", ".agent-runner-prepared"] {
        let f = Fixture::new();
        let mut store = f.open();
        let a = f.register(&mut store, "a");
        fs::remove_file(f.root.join(name)).unwrap();
        assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
        drop(store);
        let mut store = SqliteStore::open(&f.db).unwrap();
        assert!(f.attach(&mut store, f.policy()).is_err());
        assert!(!f.root.join(name).exists());
    }
}

#[test]
fn registration_replay_conflicts_limits_and_no_run_release() {
    let f = Fixture::new();
    let mut store = f.open();
    let a = f.register(&mut store, "a");
    let b = f.register(&mut store, "b");
    assert_ne!(a, b);
    assert_eq!(a, f.register(&mut store, "a"));
    assert!(matches!(
        store.register_prepared(&f.ns, "analysis", "a", "a", Some("v")),
        Err(StorageError::IdempotencyConflict)
    ));
    assert!(matches!(
        store.register_prepared(&f.ns, "analysis", "different", "a", None),
        Err(StorageError::IdempotencyConflict)
    ));
    assert!(matches!(
        store.register_prepared(&f.ns, "analysis", "c", "c", None),
        Err(StorageError::WorkspaceCapacity)
    ));
    let mut foreign = f.ns.clone();
    foreign.owner_id = "other".into();
    assert!(matches!(
        store.release_prepared(&foreign, "analysis", &a, true),
        Err(StorageError::NotFound)
    ));
    assert!(store.prepared_status(&foreign, "analysis", &a).is_err());
    assert!(store.resolve_prepared(&foreign, "analysis", &a).is_err());
    assert!(
        store
            .register_prepared(&foreign, "analysis", "a", "a", None)
            .is_err()
    );
    assert!(
        store
            .release_prepared(&f.ns, "analysis", &a, false)
            .is_err()
    );
    let released = store.release_prepared(&f.ns, "analysis", &a, true).unwrap();
    assert!(released.released);
    fs::remove_dir(f.root.join("a")).unwrap();
    let c = f.register(&mut store, "c");
    drop(store);
    let mut store = f.open();
    assert_eq!(
        released,
        store
            .register_prepared(&f.ns, "analysis", "a", "a", None)
            .unwrap()
    );
    assert_eq!(
        released,
        store.release_prepared(&f.ns, "analysis", &a, true).unwrap()
    );
    store.release_prepared(&f.ns, "analysis", &c, true).unwrap();
    store.release_prepared(&f.ns, "analysis", &b, true).unwrap();
    assert!(matches!(
        store.register_prepared(&f.ns, "analysis", "d", "d", None),
        Err(StorageError::WorkspaceHistoryCapacity)
    ));
    assert!(matches!(
        store.register_prepared(&f.ns, "analysis", "again", "a", None),
        Err(StorageError::IdempotencyConflict)
    ));
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT (SELECT count(*) FROM runs)+(SELECT count(*) FROM sessions)",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn replacement_alias_escape_and_stale_admission_are_rejected() {
    let f = Fixture::new();
    let mut store = f.open();
    symlink(f.root.join("a"), f.root.join("alias")).unwrap();
    for name in ["", ".", "..", "/tmp", "a/b", "alias", "absent"] {
        assert!(
            store
                .register_prepared(&f.ns, "analysis", "key", name, None)
                .is_err()
        );
    }
    let a = f.register(&mut store, "a");
    let pending = f.request(&store, "old", &a);
    fs::rename(f.root.join("a"), f.root.join("moved")).unwrap();
    fs::create_dir(f.root.join("a")).unwrap();
    assert!(
        store
            .register_prepared(&f.ns, "analysis", "moved", "moved", None)
            .is_err()
    );
    assert!(store.resolve_prepared(&f.ns, "analysis", &a).is_err());
    assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
    assert!(store.service_admit(&pending).is_err());
    assert!(store.service_claim(1000).unwrap().is_none());
}

#[test]
fn idle_registration_can_be_returned_but_not_run_after_policy_change() {
    let f = Fixture::new();
    let mut db = f.open();
    let a = f.register(&mut db, "a");
    drop(db);
    let mut db = SqliteStore::open(&f.db).unwrap();
    let mut policy = f.policy();
    policy.revision = "p2".into();
    f.attach(&mut db, policy).unwrap();
    assert!(matches!(
        db.resolve_prepared(&f.ns, "analysis", &a),
        Err(StorageError::SessionIncompatible)
    ));
    assert!(
        db.release_prepared(&f.ns, "analysis", &a, true)
            .unwrap()
            .released
    );
}

#[test]
fn queued_stops_and_recovery_settle_without_worker() {
    for cause in 0..3 {
        let f = Fixture::new();
        let mut db = f.open();
        let a = f.register(&mut db, "a");
        let AdmissionOutcome::Accepted(run) = db.service_admit(&f.request(&db, "q", &a)).unwrap()
        else {
            panic!()
        };
        match cause {
            0 => {
                db.service_stop(
                    &f.ns,
                    &run.run_id,
                    crate::storage::service::StopCause::Cancelled,
                    1001,
                )
                .unwrap();
            }
            1 => {
                db.service_deadline_maintenance(11000).unwrap();
            }
            _ => {
                drop(db);
                db = f.open();
                db.service_recover(11000).unwrap();
            }
        }
        assert!(
            db.release_prepared(&f.ns, "analysis", &a, true)
                .unwrap()
                .released
        );
    }
}

#[test]
fn admission_and_release_serialize_both_orders_and_preserve_replay() {
    let f = Fixture::new();
    let mut store = f.open();
    let a = f.register(&mut store, "a");
    let b = f.register(&mut store, "b");
    let first = f.request(&store, "first", &a);
    let stale = f.request(&store, "late", &a);
    let different = f.request(&store, "first", &b);
    store.service_admit(&first).unwrap();
    assert!(matches!(
        store.service_admit(&different),
        Err(StorageError::IdempotencyConflict)
    ));
    assert!(matches!(
        store.release_prepared(&f.ns, "analysis", &a, true),
        Err(StorageError::WorkspaceInUse)
    ));
    drop(store);
    let mut store = f.open();
    assert_eq!(
        store.prepared_status(&f.ns, "analysis", &a).unwrap().1,
        ["queued"]
    );
    let job = store.service_claim(1000).unwrap().unwrap();
    store.settle_prepared_use(&f.ns, &job.run_id).unwrap();
    assert_eq!(
        store
            .connection
            .query_row("SELECT settled FROM prepared_runs", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
    finish_before_launch(&mut store, &job);
    assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
    store.settle_prepared_use(&f.ns, &job.run_id).unwrap();
    store.release_prepared(&f.ns, "analysis", &a, true).unwrap();
    fs::remove_dir(f.root.join("a")).unwrap();
    drop(store);
    let mut store = f.open();
    assert!(matches!(
        store.service_admit(&stale),
        Err(StorageError::WorkspaceReleased)
    ));
    assert!(
        matches!(store.service_admit(&first),Ok(AdmissionOutcome::Existing(run)) if run.run_id==job.run_id)
    );
    assert!(store.service_claim(1001).unwrap().is_none());
}

#[test]
fn shared_generation_serializes_and_an_idle_session_ends_only_on_release() {
    let f = Fixture::new();
    let mut store = f.open();
    let a = f.register(&mut store, "a");
    let b = f.register(&mut store, "b");
    for (key, id) in [("first", &a), ("second", &a), ("independent", &b)] {
        store.service_admit(&f.request(&store, key, id)).unwrap();
    }
    let first = store.service_claim(1000).unwrap().unwrap();
    let independent = store.service_claim(1000).unwrap().unwrap();
    assert!(store.service_claim(1000).unwrap().is_none());
    store.service_launch(&first, 1001).unwrap();
    store
        .service_event(
            &first,
            "run.session",
            b"{}",
            Some(&SessionRef {
                runtime: "dummy".into(),
                state_realm: "dummy".into(),
                native_id: "native".into(),
            }),
            8,
        )
        .unwrap();
    store
        .service_finish(&first, &success(), 1002, 1024)
        .unwrap();
    store.settle_prepared_use(&f.ns, &first.run_id).unwrap();
    assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
    let second = store.service_claim(1003).unwrap().unwrap();
    finish_before_launch(&mut store, &second);
    store.settle_prepared_use(&f.ns, &second.run_id).unwrap();
    let mut resume = f.request(&store, "resume", &a);
    resume.resume_session_id = Some(first.session_id.clone());
    let mut wrong = f.request(&store, "wrong", &b);
    wrong.resume_native_id = Some("native".into());
    assert!(matches!(
        store.service_admit(&wrong),
        Err(StorageError::SessionIncompatible)
    ));
    store.release_prepared(&f.ns, "analysis", &a, true).unwrap();
    assert!(store.service_admit(&resume).is_err());
    resume.resume_session_id = None;
    resume.resume_native_id = Some("native".into());
    assert!(store.service_admit(&resume).is_err());
    assert_eq!(
        store.prepared_status(&f.ns, "analysis", &b).unwrap().1,
        ["running"]
    );
    finish_before_launch(&mut store, &independent);
}

#[test]
fn interrupted_registration_and_release_recover_only_the_committed_generation() {
    for stage in [1, 2] {
        let f = Fixture::new();
        let mut store = f.open();
        store.prepared.get_mut("analysis").unwrap().anchor.interrupt = stage;
        assert!(
            store
                .register_prepared(&f.ns, "analysis", "a", "a", None)
                .is_err()
        );
        assert!(
            store
                .register_prepared(&f.ns, "analysis", "a", "a", None)
                .is_err()
        );
        drop(store);
        let mut store = f.open();
        let count = store
            .connection
            .query_row("SELECT count(*) FROM prepared_workspaces", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, stage as i64 - 1);
        let a = f.register(&mut store, "a");
        store.prepared.get_mut("analysis").unwrap().anchor.interrupt = stage;
        assert!(store.release_prepared(&f.ns, "analysis", &a, true).is_err());
        drop(store);
        let mut store = f.open();
        assert_eq!(
            store
                .prepared_status(&f.ns, "analysis", &a)
                .unwrap()
                .0
                .released,
            stage == 2
        );
        assert!(
            store
                .release_prepared(&f.ns, "analysis", &a, true)
                .unwrap()
                .released
        );
    }
}

#[test]
fn interrupted_first_registration_and_database_only_restore_never_invent_a_new_key() {
    let f = Fixture::new();
    drop(f.open());
    let before = fs::read(&f.db).unwrap();
    fs::write(f.root.join(".agent-runner-next"), b"partial").unwrap();
    fs::set_permissions(
        f.root.join(".agent-runner-next"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let mut store = f.open();
    let first = store
        .register_prepared(&f.ns, "analysis", "a", "a", Some("snapshot"))
        .unwrap();
    let second = store
        .register_prepared(&f.ns, "analysis", "b", "b", Some("snapshot"))
        .unwrap();
    assert_ne!(first.reference, second.reference);
    drop(store);
    fs::write(&f.db, before).unwrap();
    let mut store = SqliteStore::open(&f.db).unwrap();
    assert!(f.attach(&mut store, f.policy()).is_err());
}

#[test]
fn database_only_rollback_after_release_without_runs_cannot_revive_a_reference() {
    let f = Fixture::new();
    let mut store = f.open();
    let a = f.register(&mut store, "a");
    drop(store);
    let before = fs::read(&f.db).unwrap();
    let mut store = f.open();
    store.release_prepared(&f.ns, "analysis", &a, true).unwrap();
    drop(store);
    fs::write(&f.db, before).unwrap();
    let mut store = SqliteStore::open(&f.db).unwrap();
    assert!(f.attach(&mut store, f.policy()).is_err());
    assert!(store.resolve_prepared(&f.ns, "analysis", &a).is_err());
}
