//! Optional cgroup v2 leaves for a trusted, delegated service. Never attach by numeric PID.
use super::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use std::{
    ffi::CString,
    fs::{self, File},
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::fs::FileExt},
    path::{Component, Path, PathBuf},
};

const ROOT: &str = "/sys/fs/cgroup";

pub(super) fn candidate() -> Option<PathBuf> {
    if std::env::var_os("AGENT_RUNNER_CGROUP_V2").as_deref() != Some("1".as_ref()) {
        return None;
    }
    let membership = fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = service_path(&membership)?;
    let secret = super::nonce().ok()?;
    let id = u128::from_ne_bytes(secret[..16].try_into().unwrap());
    Some(
        Path::new(ROOT)
            .join(relative)
            .join(format!("runner-{id:032x}")),
    )
}

fn service_path(membership: &str) -> Option<&str> {
    let relative = membership.lines().find_map(|s| s.strip_prefix("0::/"))?;
    if relative.is_empty()
        || relative.contains('\0')
        || !Path::new(relative)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
    {
        return None;
    }
    Some(relative)
}

// A syscall filter can synthesize EINVAL. An operator opt-in is not permission to bypass it.
pub(super) fn unfiltered() -> bool {
    fs::read_to_string("/proc/thread-self/status").is_ok_and(|s| {
        s.lines().any(|line| {
            line.strip_prefix("Seccomp:")
                .is_some_and(|v| v.trim() == "0")
        })
    })
}

pub(super) fn procs(path: &Path) -> CString {
    CString::new(path.join("cgroup.procs").as_os_str().as_encoded_bytes()).unwrap()
}

// Called between fork and exec. A zero in cgroup.procs migrates only the writing process.
pub(super) fn join(path: &CString) -> io::Result<()> {
    // SAFETY: The path is prepared before fork, and open/write/close are async-signal-safe.
    unsafe {
        let fd = libc::open(
            path.as_ptr(),
            libc::O_WRONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        );
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let result = super::child_write(fd, b"0");
        libc::close(fd);
        result
    }
}

pub(super) struct Leaf {
    path: PathBuf,
    kill: File,
    events: File,
    members: File,
    removed: bool,
}

impl Leaf {
    pub(super) fn create(path: PathBuf) -> io::Result<Self> {
        let parent = File::open(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: The directory descriptor stays open and fstatfs initializes stat on success.
        let kind = unsafe {
            if libc::fstatfs(parent.as_raw_fd(), stat.as_mut_ptr()) != 0 {
                return Err(io::Error::last_os_error());
            }
            stat.assume_init().f_type
        };
        if kind != libc::CGROUP2_SUPER_MAGIC {
            return Err(io::ErrorKind::Unsupported.into());
        }
        fs::create_dir(&path)?;
        let open = || -> io::Result<_> {
            let mut kill = File::options().write(true).open(path.join("cgroup.kill"))?;
            let events = File::open(path.join("cgroup.events"))?;
            let members = File::open(path.join("cgroup.procs"))?;
            // The new, empty leaf must support forced cleanup before any target joins it.
            kill.write_all(b"1")?;
            Ok((kill, events, members))
        };
        match open() {
            Ok((kill, events, members)) => Ok(Self {
                path,
                kill,
                events,
                members,
                removed: false,
            }),
            Err(error) => {
                let _ = fs::remove_dir(path);
                Err(error)
            }
        }
    }

    pub(super) fn verify(&self, pid: u32) -> io::Result<()> {
        let mut buf = [0; 64];
        let len = self.members.read_at(&mut buf, 0)?;
        if &buf[..len] != format!("{pid}\n").as_bytes() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    pub(super) fn signal(&self, signal: Signal) -> io::Result<()> {
        if signal == Signal::KILL {
            return self.kill.write_all_at(b"1", 0);
        }
        // Graceful delivery is best effort. Pin identities before rechecking membership;
        // cgroup.kill covers late forks, detached sessions and incomplete snapshots.
        let relative = self
            .path
            .strip_prefix(ROOT)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        let mut snapshot = String::new();
        (&self.members).take(65536).read_to_string(&mut snapshot)?;
        if snapshot.len() == 65536 || snapshot.lines().count() > 1024 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        for line in snapshot.lines() {
            let Some(pid) = line.parse().ok().and_then(Pid::from_raw) else {
                continue;
            };
            let fd = match pidfd_open(pid, PidfdFlags::empty()) {
                Ok(fd) => fd,
                Err(rustix::io::Errno::SRCH) => continue,
                Err(e) => return Err(e.into()),
            };
            let membership = match fs::read_to_string(format!("/proc/{line}/cgroup")) {
                Ok(s) => s,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if service_path(&membership).map(Path::new) == Some(relative)
                && let Err(e) = pidfd_send_signal(fd, signal)
                && e != rustix::io::Errno::SRCH
            {
                return Err(e.into());
            }
        }
        Ok(())
    }

    pub(super) fn remove_empty(&mut self) -> bool {
        if self.removed {
            return true;
        }
        let mut buf = [0; 256];
        if self
            .events
            .read_at(&mut buf, 0)
            .is_ok_and(|n| buf[..n].starts_with(b"populated 0\n"))
            && fs::remove_dir(&self.path).is_ok()
        {
            self.removed = true;
        }
        self.removed
    }
}

impl Drop for Leaf {
    fn drop(&mut self) {
        let _ = self.remove_empty();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_is_relative_to_the_unified_mount_and_exact() {
        for invalid in [
            "0::/",
            "0:://outside",
            "0::/../outside",
            "0::/a/../b",
            "1:cpu:/service",
        ] {
            assert_eq!(service_path(invalid), None);
        }
        let path = service_path("1:cpu:/elsewhere\n0::/system.slice/service/runner-abc\n");
        assert_eq!(path, Some("system.slice/service/runner-abc"));
        assert_ne!(path, service_path("0::/system.slice/service/runner-abcd"));
    }

    #[test]
    fn regular_directories_are_never_used_as_delegated_groups() {
        let dir = tempfile::tempdir().unwrap();
        let leaf = dir.path().join("runner-test");
        assert!(Leaf::create(leaf.clone()).is_err());
        assert!(!leaf.exists());
    }
}
