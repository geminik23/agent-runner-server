//! Negative controls for delayed reaping. No numeric signals are sent by these tests.

use super::*;
use std::process::Stdio;

const LIMIT: Duration = Duration::from_secs(3);

// Keep signal dispositions, the Tokio orphan queue and the cleanup semaphore private to each case.
#[test]
fn competing_waiters() {
    const CASE: &str = "AGENT_RUNNER_WAITER_CASE";
    const NAME: &str = "process::identity::ownership::competing_waiters";
    let isolated = std::env::args().skip(1).eq(["--exact", NAME]);
    let Some(case) = std::env::var(CASE).ok().filter(|_| isolated) else {
        for case in [
            "waiter",
            "ignore",
            "no_cld_wait",
            "tokio",
            "runner",
            "exec_error",
            "after_go",
        ] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME])
                .env(CASE, case)
                .output()
                .unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{case}: {output:?}"
            );
        }
        return;
    };
    match case.as_str() {
        "ignore" | "no_cld_wait" => auto_reap(case == "ignore"),
        _ => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                match case.as_str() {
                    "exec_error" | "after_go" => failed_launch(&case).await,
                    _ => compete(&case).await,
                }
                let _permits = tokio::time::timeout(
                    LIMIT,
                    CLEANUP_SLOTS.acquire_many(MAX_SUPERVISED_PROCESSES as u32),
                )
                .await
                .expect("cleanup permit not returned")
                .unwrap();
            }),
    }
}

fn observe(fd: &OwnedFd) -> rustix::io::Result<bool> {
    waitid(
        WaitId::PidFd(fd.as_fd()),
        WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG,
    )
    .map(|status| status.is_some())
}

fn auto_reap(ignore: bool) {
    // SAFETY: This isolated test process has no other children or runtime signal handlers.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = if ignore { libc::SIG_IGN } else { libc::SIG_DFL };
        if !ignore {
            action.sa_flags = libc::SA_NOCLDWAIT;
        }
        assert_eq!(libc::sigemptyset(&mut action.sa_mask), 0);
        assert_eq!(
            libc::sigaction(libc::SIGCHLD, &action, std::ptr::null_mut()),
            0
        );
    }
    let mut child = std::process::Command::new("/bin/cat")
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let group = OwnedGroup::open(child.id()).unwrap();
    let fd = group.fd.as_ref().unwrap();
    assert_eq!(observe(fd), Ok(false));
    drop(child.stdin.take());
    let deadline = std::time::Instant::now() + LIMIT;
    while observe(fd) == Ok(false) {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(observe(fd), Err(rustix::io::Errno::CHILD));
    assert_eq!(child.wait().unwrap_err().raw_os_error(), Some(libc::ECHILD));
}

async fn expect_reaped(fd: &OwnedFd) {
    tokio::time::timeout(LIMIT, async {
        loop {
            match observe(fd) {
                Err(rustix::io::Errno::CHILD) => return,
                Ok(_) => tokio::time::sleep(Duration::from_millis(2)).await,
                Err(error) => panic!("unexpected wait error: {error}"),
            }
        }
    })
    .await
    .expect("child remained waitable");
}

fn command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut cmd = Command::new(program);
    cmd.as_std_mut().process_group(0);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

async fn compete(case: &str) {
    let token = CancellationToken::new();
    let (mut child, group, _) = spawn(
        command("/bin/cat"),
        &token,
        &token,
        Instant::now() + LIMIT,
        LIMIT,
        LIMIT,
    )
    .await
    .unwrap();
    let fd = group.fd.as_ref().unwrap().try_clone().unwrap();
    let input = child.stdin.take().unwrap();
    assert_eq!(observe(&fd), Ok(false));
    match case {
        "waiter" => {
            drop(input);
            tokio::time::timeout(LIMIT, async {
                while !observe(&fd).unwrap() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .unwrap();
            // WNOWAIT does not reserve the exit for the async Child handle.
            let other = fd.try_clone().unwrap();
            std::thread::spawn(move || {
                assert!(
                    waitid(
                        WaitId::PidFd(other.as_fd()),
                        WaitIdOptions::EXITED | WaitIdOptions::NOHANG
                    )
                    .unwrap()
                    .is_some()
                );
            })
            .join()
            .unwrap();
            assert_eq!(
                child.wait().await.unwrap_err().raw_os_error(),
                Some(libc::ECHILD)
            );
        }
        "tokio" => {
            // The live orphan is queued before EOF. The Runner has not handed the group off yet.
            drop(child);
            assert_eq!(observe(&fd), Ok(false));
            drop(input);
            expect_reaped(&fd).await;
        }
        "runner" => {
            // Keep Tokio's Child alive so only the Runner reaper can consume the exit.
            drop(group);
            expect_reaped(&fd).await;
            assert_eq!(
                child.try_wait().unwrap_err().raw_os_error(),
                Some(libc::ECHILD)
            );
            return;
        }
        _ => panic!("unexpected test case"),
    }
    assert_eq!(observe(&fd), Err(rustix::io::Errno::CHILD));
    assert!(reap_ready(&fd));
    drop(group);
}

async fn failed_launch(case: &str) {
    static TOKEN: OnceLock<CancellationToken> = OnceLock::new();
    static FD: OnceLock<OwnedFd> = OnceLock::new();
    fn record(group: &OwnedGroup) -> Result<(), io::ErrorKind> {
        group.probe()?;
        FD.set(group.fd.as_ref().unwrap().try_clone().unwrap())
            .unwrap();
        Ok(())
    }
    fn cancel_after_exec(cmd: &mut Command) -> io::Result<Child> {
        let child = cmd.spawn()?;
        TOKEN.get().unwrap().cancel();
        // Hold the blocking spawn result until cancellation has actually stopped the target.
        let deadline = std::time::Instant::now() + LIMIT;
        while !observe(FD.get().unwrap()).unwrap() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(child)
    }
    let token = TOKEN.get_or_init(CancellationToken::new);
    let dir = tempfile::tempdir().unwrap();
    let error = case == "exec_error";
    let cmd = if error {
        command(dir.path().join("missing"))
    } else {
        command("/bin/cat")
    };
    let result = spawn_checked(
        cmd,
        token,
        token,
        Instant::now() + LIMIT,
        LIMIT,
        LIMIT,
        LaunchPolicy {
            probe: record,
            spawn: if error {
                Command::spawn
            } else {
                cancel_after_exec
            },
            diagnosis: None,
        },
    )
    .await;
    if error {
        assert!(matches!(
            result,
            Err(ProcessError::StartedUnsettled {
                kind: io::ErrorKind::NotFound,
                ..
            })
        ));
    } else {
        let (mut child, group, _) = result.unwrap();
        assert!(!child.wait().await.unwrap().success());
        drop(group);
    }
    assert_eq!(observe(FD.get().unwrap()), Err(rustix::io::Errno::CHILD));
}
