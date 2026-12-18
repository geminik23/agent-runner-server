//! Persistent installation ownership and an independent witness for database-only restores.
use super::{
    Directory, DirectoryFile, FileLock, MountEntry, MountRoot, ServiceError, lock_owner_file,
    open_owner, private_directory, verify_owner,
};
use crate::storage::Namespace;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const OWNER: &str = ".agent-runner-prepared";
const CURRENT: &str = ".agent-runner-current";
const NEXT: &str = ".agent-runner-next";
const INITIAL: &str = "00000000000000000000000000000000";

// An ordinary parent could be selected by another installation without visiting its children.
// A whole, unaliased mount makes that parent fail the existing nested mount check.
fn isolated_mount(root: &Directory, mounts: &[u8]) -> Result<(), ServiceError> {
    let mut found = false;
    for line in mounts.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let (_, entry) = MountEntry::parse(line).map_err(|_| ServiceError::InvalidConfiguration)?;
        if let MountRoot::Directory { device, root: base } = entry.root
            && device == (libc::major(root.device), libc::minor(root.device))
        {
            if found || entry.point != root.path || base != Path::new("/") {
                return Err(ServiceError::InvalidConfiguration);
            }
            found = true;
        }
    }
    if !found {
        return Err(ServiceError::InvalidConfiguration);
    }
    Ok(())
}

pub(crate) fn reject_reserved_tree(path: &Path) -> Result<(), ServiceError> {
    for ancestor in path.ancestors() {
        if !matches!(fs::symlink_metadata(ancestor.join(OWNER)), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            return Err(ServiceError::InvalidConfiguration);
        }
    }
    Ok(())
}

pub(crate) struct Anchor {
    pub root: Directory,
    pub identity: Vec<u8>,
    record: serde_json::Value,
    directory: File,
    lock: FileLock,
    #[cfg(test)]
    pub interrupt: u8,
}

fn invalid<T>(_: T) -> ServiceError {
    ServiceError::InvalidConfiguration
}
fn unavailable<T>(_: T) -> ServiceError {
    ServiceError::Unavailable
}

impl Anchor {
    pub fn acquire(
        root: Directory,
        database: &Path,
        ownership: &Directory,
        id: &str,
        revision: &str,
        ns: &Namespace,
        fresh: bool,
    ) -> Result<Self, ServiceError> {
        private_directory(&root.path)?;
        private_directory(&ownership.path)?;
        if !root.unchanged()
            || !ownership.unchanged()
            || root.device == ownership.device
                && (root.resource_path.starts_with(&ownership.resource_path)
                    || ownership.resource_path.starts_with(&root.resource_path))
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        let database = DirectoryFile::inspect(database)?;
        if root.device == database.device && database.path.starts_with(&root.path) {
            return Err(ServiceError::InvalidConfiguration);
        }
        let record = serde_json::json!({
            "database": database, "ownership": ownership, "root": root,
            "workspace_id": id, "revision": revision, "owner": ns.owner_id, "client": ns.client_id
        });
        let identity = serde_json::to_vec(&record).map_err(invalid)?;
        if identity.len() > 16_384 {
            return Err(ServiceError::InvalidConfiguration);
        }
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&root.path)
            .map_err(invalid)?;
        let meta = directory.metadata().map_err(unavailable)?;
        if (meta.dev(), meta.ino()) != (root.device, root.inode) {
            return Err(ServiceError::InvalidConfiguration);
        }
        let owner = anchored(&directory, OWNER);
        if open_owner(&owner)?.is_none()
            && (!fresh
                || open_owner(&anchored(&directory, CURRENT))?.is_some()
                || open_owner(&anchored(&directory, NEXT))?.is_some())
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        let (lock, created) = lock_owner_file(&owner, &record)?;
        let anchor = Self {
            root,
            identity,
            record,
            directory,
            lock,
            #[cfg(test)]
            interrupt: 0,
        };
        if created {
            if !fresh || anchor.read(NEXT)?.is_some() {
                return Err(ServiceError::InvalidConfiguration);
            }
            anchor.write_new(CURRENT, INITIAL)?;
        }
        Ok(anchor)
    }

    pub fn require_isolated_mount(root: &Directory) -> Result<(), ServiceError> {
        let mut bytes = Vec::new();
        File::open("/proc/self/mountinfo")
            .map_err(invalid)?
            .take(4 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(invalid)?;
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(ServiceError::InvalidConfiguration);
        }
        isolated_mount(root, &bytes)
    }

    pub fn child(&self, name: &str) -> Result<Directory, ServiceError> {
        if !super::valid_id(name) {
            return Err(ServiceError::InvalidConfiguration);
        }
        let path = self.root.path.join(name);
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(anchored(&self.directory, name))
            .map_err(invalid)?;
        let meta = file.metadata().map_err(invalid)?;
        let child = Directory::inspect(&path)?;
        if child.path != path
            || child.device != self.root.device
            || child.resource_path != self.root.resource_path.join(name)
            || (meta.dev(), meta.ino()) != (child.device, child.inode)
            || !self.root.unchanged()
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        Ok(child)
    }

    fn read(&self, name: &str) -> Result<Option<String>, ServiceError> {
        let Some(file) = open_owner(&anchored(&self.directory, name))? else {
            return Ok(None);
        };
        let mut text = String::new();
        file.take(33).read_to_string(&mut text).map_err(invalid)?;
        if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ServiceError::InvalidConfiguration);
        }
        Ok(Some(text))
    }

    fn write_new(&self, name: &str, token: &str) -> Result<(), ServiceError> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(anchored(&self.directory, name))
            .map_err(unavailable)?;
        file.write_all(token.as_bytes())
            .and_then(|_| file.sync_all())
            .and_then(|_| self.directory.sync_all())
            .map_err(unavailable)
    }

    pub fn recover(&self, expected: Option<&str>) -> Result<(), ServiceError> {
        let current = self
            .read(CURRENT)?
            .ok_or(ServiceError::InvalidConfiguration)?;
        let expected = expected.unwrap_or(INITIAL);
        if current == expected {
            // An interrupted write before commit may have left a short private staging file.
            let next = anchored(&self.directory, NEXT);
            if open_owner(&next)?.is_some() {
                fs::remove_file(next).map_err(unavailable)?;
            }
            self.directory.sync_all().map_err(unavailable)?;
        } else if self.read(NEXT)?.as_deref() == Some(expected) {
            self.publish()?;
        } else {
            return Err(ServiceError::InvalidConfiguration);
        }
        self.check(expected)
    }

    pub fn check(&self, expected: &str) -> Result<(), ServiceError> {
        let file = open_owner(&anchored(&self.directory, OWNER))?
            .ok_or(ServiceError::InvalidConfiguration)?;
        let meta = file.metadata().map_err(unavailable)?;
        let locked = self.lock.file().metadata().map_err(unavailable)?;
        if (meta.dev(), meta.ino()) != (locked.dev(), locked.ino())
            || !self.root.unchanged()
            || self.read(CURRENT)?.as_deref() != Some(expected)
            || self.read(NEXT)?.is_some()
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        private_directory(&self.root.path)?;
        verify_owner(&file, &self.record)
    }

    pub fn stage(&self, token: &str) -> Result<(), ServiceError> {
        self.write_new(NEXT, token)
    }
    pub fn publish(&self) -> Result<(), ServiceError> {
        fs::rename(
            anchored(&self.directory, NEXT),
            anchored(&self.directory, CURRENT),
        )
        .and_then(|_| self.directory.sync_all())
        .map_err(unavailable)
    }
}

// The original root descriptor, not a newly resolved client-visible path, owns these files.
fn anchored(directory: &File, name: &str) -> PathBuf {
    use std::os::fd::AsRawFd;
    PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd())).join(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prepared_mount_rejects_alias_and_ordinary_subdirectory() {
        let dir = tempfile::tempdir().unwrap();
        let mut root = Directory::inspect(dir.path()).unwrap();
        root.device = libc::makedev(8, 2);
        root.path = "/isolated".into();
        let one = "4 1 8:2 / /isolated rw - ext4 /dev/test rw\n";
        isolated_mount(&root, one.as_bytes()).unwrap();
        assert!(
            isolated_mount(
                &root,
                format!("{one}5 1 8:2 /sub /alias rw - ext4 /dev/test rw\n").as_bytes()
            )
            .is_err()
        );
        root.path.push("sub");
        assert!(isolated_mount(&root, one.as_bytes()).is_err());
    }
}
