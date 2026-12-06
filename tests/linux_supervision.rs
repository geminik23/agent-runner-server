#![cfg(target_os = "linux")]
//! Test-only ownership experiment. The daemon does not select this supervision strategy.

use rustix::process::{
    Pid, PidfdFlags, Signal, WaitId, WaitIdOptions, getpgid, kill_process_group, pidfd_open,
    pidfd_send_signal, waitid,
};
use std::{
    fs,
    io::{Read, Write},
    os::{fd::AsFd, unix::process::CommandExt},
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const ROLE: &str = "RUNNER_ISOLATED_OWNER_TEST";
const NAME: &str = "isolated_owner";

fn until(mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(6);
    while !done() {
        assert!(Instant::now() < end, "fixture did not settle");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn owner(mode: &str) {
    // SAFETY: Query only the current disposition. No other thread in this fixture changes it.
    let action = unsafe {
        let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
        assert_eq!(
            libc::sigaction(libc::SIGCHLD, std::ptr::null(), action.as_mut_ptr()),
            0
        );
        action.assume_init()
    };
    assert_eq!(action.sa_sigaction, libc::SIG_DFL);
    assert_eq!(action.sa_flags & libc::SA_NOCLDWAIT, 0);
    let helper = env!("CARGO_BIN_EXE_agent-runner-cli-helper");
    if mode == "version" {
        let output = Command::new(helper).arg("--version").output().unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            concat!("agent-runner-cli-helper ", env!("CARGO_PKG_VERSION"))
        );
        return;
    }
    let mut command = if mode == "direct" {
        Command::new("/bin/sh")
    } else {
        let mut command = Command::new(helper);
        command.args([
            "--parent",
            &std::process::id().to_string(),
            "--stop-grace-ms",
            "200",
            "--",
            "/bin/sh",
        ]);
        command
    };
    let mut child = command
        .args(["-c", "trap '' TERM; echo $$ > target; exec /bin/sleep 15"])
        .stdin(Stdio::null())
        .process_group(0)
        .spawn()
        .unwrap();
    let leader = Pid::from_raw(child.id() as i32).unwrap();
    let fd = pidfd_open(leader, PidfdFlags::empty()).unwrap();
    assert_eq!(getpgid(Some(leader)).unwrap(), leader);
    fs::write("leader", child.id().to_string()).unwrap();
    let mut request = [0];
    let n = std::io::stdin().read(&mut request).unwrap();
    assert!(n == 0 || request == [1]);
    // Only this isolated process waits for the leader. Never signal after consuming the exit.
    let observe = || {
        waitid(
            WaitId::PidFd(fd.as_fd()),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG,
        )
        .unwrap()
    };
    assert!(observe().is_none());
    if matches!(mode, "helper_death" | "delayed_reap") {
        pidfd_send_signal(&fd, Signal::KILL).unwrap();
        until(|| observe().is_some());
        if mode == "helper_death" {
            // Negative control: consuming the leader here leaves no group cleanup authority.
            assert!(!child.wait().unwrap().success());
            return;
        }
        assert_eq!(getpgid(Some(leader)).unwrap(), leader);
        assert!(observe().is_some());
    }
    kill_process_group(leader, Signal::KILL).unwrap();
    until(|| observe().is_some());
    assert!(!child.wait().unwrap().success());
    assert!(matches!(
        waitid(
            WaitId::PidFd(fd.as_fd()),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG
        ),
        Err(rustix::io::Errno::CHILD)
    ));
}

fn read_pid(path: &Path) -> Pid {
    let mut pid = None;
    until(|| {
        pid = fs::read_to_string(path)
            .ok()
            .and_then(|text| text.trim().parse().ok())
            .and_then(Pid::from_raw);
        pid.is_some()
    });
    pid.unwrap()
}

#[test]
fn isolated_owner() {
    if let Ok(mode) = std::env::var(ROLE) {
        assert!(std::env::args().skip(1).eq(["--exact", NAME]));
        owner(&mode);
        return;
    }
    // SAFETY: This single-test integration binary adopts only its own disposable fixture tree.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    for mode in [
        "version",
        "cancel",
        "disconnect",
        "parent_death",
        "direct",
        "helper_death",
        "delayed_reap",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME])
            .env_clear()
            .env(ROLE, mode)
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        if mode == "version" {
            assert!(supervisor.wait().unwrap().success());
            continue;
        }
        let leader = read_pid(&dir.path().join("leader"));
        let target = read_pid(&dir.path().join("target"));
        assert_eq!(getpgid(Some(target)).unwrap(), leader);
        let target_fd = pidfd_open(target, PidfdFlags::empty()).unwrap();
        match mode {
            "cancel" | "helper_death" | "delayed_reap" => {
                supervisor.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
            }
            "disconnect" => drop(supervisor.stdin.take()),
            _ => supervisor.kill().unwrap(),
        }
        let mut status = None;
        until(|| {
            status = supervisor.try_wait().unwrap();
            status.is_some()
        });
        assert_eq!(
            status.unwrap().success(),
            matches!(
                mode,
                "cancel" | "disconnect" | "helper_death" | "delayed_reap"
            )
        );
        if matches!(mode, "direct" | "helper_death") {
            // Without a surviving watcher the target is still alive. Clean it up by its pinned handle.
            assert_eq!(leader == target, mode == "direct");
            assert!(
                waitid(
                    WaitId::PidFd(target_fd.as_fd()),
                    WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT
                )
                .unwrap()
                .is_none()
            );
            pidfd_send_signal(&target_fd, Signal::KILL).unwrap();
        }
        // Never count the test harness adopting and reaping these processes as daemon cleanup evidence.
        for pid in [(mode == "parent_death").then_some(leader), Some(target)]
            .into_iter()
            .flatten()
        {
            until(|| {
                waitid(
                    WaitId::Pid(pid),
                    WaitIdOptions::EXITED | WaitIdOptions::NOHANG,
                )
                .unwrap()
                .is_some()
            });
        }
        assert!(matches!(
            waitid(WaitId::All, WaitIdOptions::EXITED | WaitIdOptions::NOHANG),
            Err(rustix::io::Errno::CHILD)
        ));
    }
}
