use super::*;
use crate::storage::SqliteStore;
use std::{fs::TryLockError, os::unix::fs::MetadataExt};

fn config(root: &Path) -> WorkspaceConfig {
    ensure_private_directory(&root.join("owner")).unwrap();
    fs::create_dir(root.join("work")).unwrap();
    WorkspaceConfig {
        ownership_directory: root.join("owner"),
        entries: vec![WorkspaceEntry {
            id: "work".into(),
            revision: "v1".into(),
            access: WorkspaceAccess::Exclusive,
            location: WorkspaceLocation::Existing {
                path: root.join("work"),
            },
        }],
    }
}

fn registry(root: &Path) -> WorkspaceRegistry {
    WorkspaceRegistry::prepare(config(root), root).unwrap()
}

fn assert_exclusive(path: &Path) {
    let other = File::open(path).unwrap();
    assert!(matches!(
        other.try_lock_shared(),
        Err(TryLockError::WouldBlock)
    ));
    assert!(matches!(other.try_lock(), Err(TryLockError::WouldBlock)));
}

#[test]
fn shared_preflight_does_not_block_the_next_exclusive_owner() {
    let temp = tempfile::tempdir().unwrap();
    let registry = registry(temp.path());
    let db = temp.path().join("db");
    let store = SqliteStore::open(&db).unwrap();
    drop(registry.acquire_owner(&db, &[], &store).unwrap());
    let layout = registry.owner_layout(Some(&db), &[]).unwrap();
    let shared = preflight_owner(&layout.common, &layout.database)
        .unwrap()
        .unwrap();
    let copy = shared.file().try_clone().unwrap();
    let reader = File::open(&layout.common).unwrap();
    reader.try_lock_shared().unwrap();
    let writer = File::open(&layout.common).unwrap();
    assert!(matches!(writer.try_lock(), Err(TryLockError::WouldBlock)));
    shared.release().unwrap();
    assert!(matches!(writer.try_lock(), Err(TryLockError::WouldBlock)));
    reader.unlock().unwrap();
    let _owner = registry
        .acquire_owner(&db, &[], &store)
        .expect("shared preflight copy blocked exclusive acquisition");
    drop(copy);
    assert_exclusive(&layout.common);
}

fn reacquire_with_copy(index: usize) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let registry = registry(root);
    let db = root.join("db");
    let store = SqliteStore::open(&db).unwrap();
    let states = if index == 0 {
        vec![]
    } else {
        ensure_private_directory(&root.join("state")).unwrap();
        vec![("test".into(), root.join("state"), root.to_owned())]
    };
    let layout = registry.owner_layout(Some(&db), &states).unwrap();
    let path = match index {
        0 => &layout.common,
        1 => &layout.native[0].inode,
        _ => &layout.native[0].path,
    };
    let owner = registry.acquire_owner(&db, &states, &store).unwrap();
    let held = owner.guards[index].file();
    let identity = |m: fs::Metadata| (m.dev(), m.ino());
    assert_eq!(
        identity(held.metadata().unwrap()),
        identity(fs::metadata(path).unwrap())
    );
    drop(held.try_clone().unwrap());
    assert_exclusive(path);
    let copy = held.try_clone().unwrap();
    drop(owner);
    let _owner = registry
        .acquire_owner(&db, &states, &store)
        .expect("exclusive owner copy blocked shared preflight");
    drop(copy);
    assert_exclusive(path);
}

#[test]
fn common_owner_reopens_with_retained_copy() {
    reacquire_with_copy(0);
}

#[test]
fn native_inode_reopens_with_retained_copy() {
    reacquire_with_copy(1);
}

#[test]
fn native_path_reopens_with_retained_copy() {
    reacquire_with_copy(2);
}

#[test]
fn partial_native_conflict_releases_only_our_locks() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let registry = registry(root);
    let db = root.join("db");
    ensure_private_directory(&root.join("state")).unwrap();
    let states = [("test".into(), root.join("state"), root.to_owned())];
    let open = || crate::application::open_owned_store(&db, Some(&registry), &states, None);
    open().unwrap().close().unwrap();
    let layout = registry.owner_layout(Some(&db), &states).unwrap();
    let native = &layout.native[0];
    // An independent reader passes preflight but blocks the last exclusive acquisition.
    let reader = File::open(&native.path).unwrap();
    reader.try_lock_shared().unwrap();
    assert!(matches!(open(), Err(ServiceError::AlreadyRunning)));
    for path in [&db, &layout.common, &native.inode] {
        let probe = File::open(path).unwrap();
        probe.try_lock().unwrap();
        probe.unlock().unwrap();
    }
    assert!(matches!(
        File::open(&native.path).unwrap().try_lock(),
        Err(TryLockError::WouldBlock)
    ));
    reader.unlock().unwrap();
    open().unwrap().close().unwrap();
}

#[test]
fn maintenance_and_preflight_report_unlock_errors_and_close_other_guards() {
    use crate::{file_lock::FAIL_UNLOCK, maintenance::Maintenance};
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("db");
    let config = config(temp.path());
    let open = || Maintenance::open(&db, &[], Some(config.clone()));
    open().unwrap().close().unwrap();
    let maintenance = open().unwrap();
    FAIL_UNLOCK.set(true);
    assert!(matches!(
        maintenance.close(),
        Err(ServiceError::Unavailable)
    ));
    // Only the common owner failed to unlock. The database must still have been released.
    let probe = File::open(&db).unwrap();
    probe.try_lock().unwrap();
    probe.unlock().unwrap();

    let other = tempfile::tempdir().unwrap();
    let other_db = other.path().join("db");
    let registry = registry(other.path());
    let store = SqliteStore::open(&other_db).unwrap();
    registry
        .acquire_owner(&other_db, &[], &store)
        .unwrap()
        .close()
        .unwrap();
    FAIL_UNLOCK.set(true);
    assert!(matches!(
        registry.acquire_owner(&other_db, &[], &store),
        Err(ServiceError::Unavailable)
    ));
}

#[test]
fn fork_copy_cannot_extend_or_break_ownership() {
    use std::{
        os::{fd::AsRawFd, unix::net::UnixStream},
        process::Command,
        time::Duration,
    };
    const ROLE: &str = "AGENT_RUNNER_FORK_LOCK_TEST";
    if std::env::var_os(ROLE).is_none() {
        let name = std::thread::current().name().unwrap().to_owned();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(ROLE, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }

    assert!(std::env::args().skip(1).eq([
        "--exact",
        std::thread::current().name().unwrap(),
        "--nocapture"
    ]));
    let temp = tempfile::tempdir().unwrap();
    let registry = registry(temp.path());
    let db = temp.path().join("db");
    let store = SqliteStore::open(&db).unwrap();
    let path = temp.path().join("owner/runner-owner.json");
    let owner = registry.acquire_owner(&db, &[], &store).unwrap();
    let held = owner.guards[0].file().as_raw_fd();
    let (mut parent, child) = UnixStream::pair().unwrap();
    for socket in [&parent, &child] {
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
    }
    let (a, b) = (parent.as_raw_fd(), child.as_raw_fd());
    let mut byte = 1_u8;
    // SAFETY: The isolated child only uses inherited descriptors, async-signal-safe calls and _exit.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        // SAFETY: Both buffers point at one live byte. No destructor runs in the child.
        unsafe {
            libc::close(a);
            let ok = libc::fcntl(held, libc::F_GETFD) >= 0
                && libc::write(b, (&raw const byte).cast(), 1) == 1
                && libc::read(b, (&raw mut byte).cast(), 1) == 1
                && libc::close(held) == 0;
            libc::_exit(if ok { 0 } else { 1 });
        }
    }
    drop(child);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        parent.read_exact(std::slice::from_mut(&mut byte)).unwrap();
        assert_exclusive(&path);
        owner.close().unwrap();
        let next = registry.acquire_owner(&db, &[], &store).unwrap();
        parent.write_all(&[1]).unwrap();
        next
    }));
    drop(parent);
    let mut status = 0;
    loop {
        // SAFETY: Only the forked child is waited on, with writable status storage.
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        if waited == pid {
            break;
        }
        assert_eq!(
            std::io::Error::last_os_error().kind(),
            std::io::ErrorKind::Interrupted
        );
    }
    let _next = result.unwrap();
    assert_eq!(status, 0);
    assert_exclusive(&path);
}
