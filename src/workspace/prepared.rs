//! Persistent installation ownership and an independent witness for database-only restores.
use super::{
    Directory, DirectoryFile, FileLock, ServiceError, lock_owner_file, open_owner,
    private_directory, verify_owner,
};
use crate::storage::Namespace;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const OWNER: &str = ".agent-runner-prepared";
// A claim reserves this root for a retry without excluding the old static configuration.
const CLAIM: &str = ".agent-runner-claim";
const CURRENT: &str = ".agent-runner-current";
const NEXT: &str = ".agent-runner-next";
pub(crate) const INITIAL: &str = "00000000000000000000000000000000";

pub(crate) fn check_root(root: &Directory) -> Result<(), ServiceError> {
    use std::os::unix::fs::PermissionsExt;
    let meta = fs::metadata(&root.path).map_err(invalid)?;
    let mode = meta.permissions().mode();
    // SAFETY: geteuid only reads the effective user ID.
    if meta.uid() != unsafe { libc::geteuid() }
        || mode & 0o700 != 0o700
        || mode & 0o022 != 0
        || !root.unchanged()
    {
        return Err(ServiceError::InvalidConfiguration);
    }
    reject_reserved_tree(
        root.path
            .parent()
            .ok_or(ServiceError::InvalidConfiguration)?,
    )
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
    pending: bool,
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
    fn record(
        root: &Directory,
        database: &Path,
        ownership: &Directory,
        id: &str,
        ns: &Namespace,
    ) -> Result<serde_json::Value, ServiceError> {
        check_root(root)?;
        private_directory(&ownership.path)?;
        if !ownership.unchanged()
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
            "workspace_id": id, "owner": ns.owner_id, "client": ns.client_id
        });
        Ok(record)
    }

    pub fn has_evidence(root: &Directory) -> bool {
        [OWNER, CLAIM, CURRENT, NEXT].iter().any(|name| {
            !matches!(fs::symlink_metadata(root.path.join(name)), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        })
    }

    // The diagnostic path must not create locks, advance a witness, or remove staging files.
    pub fn inspect(
        root: &Directory,
        database: &Path,
        ownership: &Directory,
        id: &str,
        ns: &Namespace,
        identity: &[u8],
        witness: &str,
    ) -> Result<(), ServiceError> {
        let record = Self::record(root, database, ownership, id, ns)?;
        if open_owner(&root.path.join(CLAIM))?.is_some()
            || serde_json::to_vec(&record).map_err(invalid)? != identity
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        let owner =
            open_owner(&root.path.join(OWNER))?.ok_or(ServiceError::InvalidConfiguration)?;
        verify_owner(&owner, &record)?;
        let mut current = String::new();
        open_owner(&root.path.join(CURRENT))?
            .ok_or(ServiceError::InvalidConfiguration)?
            .take(33)
            .read_to_string(&mut current)
            .map_err(invalid)?;
        if current != witness || open_owner(&root.path.join(NEXT))?.is_some() {
            return Err(ServiceError::InvalidConfiguration);
        }
        Ok(())
    }

    pub fn identity(
        root: &Directory,
        database: &Path,
        ownership: &Directory,
        id: &str,
        ns: &Namespace,
    ) -> Result<Vec<u8>, ServiceError> {
        let record = Self::record(root, database, ownership, id, ns)?;
        let identity = serde_json::to_vec(&record).map_err(invalid)?;
        if identity.len() > 16_384 {
            return Err(ServiceError::InvalidConfiguration);
        }
        Ok(identity)
    }

    pub fn preflight_claim(root: &Directory, identity: &[u8]) -> Result<(), ServiceError> {
        if open_owner(&root.path.join(OWNER))?.is_some()
            || open_owner(&root.path.join(NEXT))?.is_some()
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        let staged = open_owner(&root.path.join(CLAIM))?;
        if let Some(file) = &staged {
            verify_owner(file, &serde_json::from_slice(identity).map_err(invalid)?)?;
        }
        if let Some(file) = open_owner(&root.path.join(CURRENT))? {
            let mut token = String::new();
            file.take(33).read_to_string(&mut token).map_err(invalid)?;
            if staged.is_none() || token != INITIAL {
                return Err(ServiceError::InvalidConfiguration);
            }
        }
        Ok(())
    }

    pub fn acquire(
        root: Directory,
        identity: Vec<u8>,
        witness: Option<&str>,
    ) -> Result<Self, ServiceError> {
        let record = serde_json::from_slice(&identity).map_err(invalid)?;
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
        let claim = anchored(&directory, CLAIM);
        // Never recreate a missing committed record. A staged claim is resumable only
        // for the original installation and the initial, never-used witness.
        let staged = open_owner(&claim)?;
        let existing = open_owner(&owner)?;
        let pending = existing.is_none();
        let lock = match (existing, staged, witness) {
            (Some(file), None, Some(_)) => FileLock::exclusive(file)?,
            (None, Some(file), None | Some(INITIAL)) => FileLock::exclusive(file)?,
            (None, None, None) => {
                // Serialize creation across databases, including a concurrent claim rename.
                let _guard = FileLock::exclusive(directory.try_clone().map_err(unavailable)?)?;
                if [OWNER, CLAIM, CURRENT, NEXT]
                    .iter()
                    .any(|name| !matches!(open_owner(&anchored(&directory, name)), Ok(None)))
                {
                    return Err(ServiceError::InvalidConfiguration);
                }
                lock_owner_file(&claim, &record)?.0
            }
            _ => return Err(ServiceError::InvalidConfiguration),
        };
        let anchor = Self {
            root,
            identity,
            record,
            directory,
            lock,
            pending,
            #[cfg(test)]
            interrupt: 0,
        };
        let file = open_owner(if pending { &claim } else { &owner })?
            .ok_or(ServiceError::InvalidConfiguration)?;
        anchor.verify_locked(&file)?;
        if pending {
            if open_owner(&owner)?.is_some()
                || open_owner(&anchored(&anchor.directory, NEXT))?.is_some()
            {
                return Err(ServiceError::InvalidConfiguration);
            }
            if anchor.read(CURRENT)?.is_none() && witness.is_none() {
                anchor.write_new(CURRENT, INITIAL)?;
            }
            if anchor.read(CURRENT)?.as_deref() != Some(INITIAL) {
                return Err(ServiceError::InvalidConfiguration);
            }
            anchor.directory.sync_all().map_err(unavailable)?;
        }
        Ok(anchor)
    }

    pub fn finish_claim(&mut self) -> Result<(), ServiceError> {
        if self.pending {
            let claim = anchored(&self.directory, CLAIM);
            let owner = anchored(&self.directory, OWNER);
            let file = open_owner(&claim)?.ok_or(ServiceError::InvalidConfiguration)?;
            self.verify_locked(&file)?;
            if open_owner(&owner)?.is_some() {
                return Err(ServiceError::InvalidConfiguration);
            }
            fs::rename(claim, owner)
                .and_then(|_| self.directory.sync_all())
                .map_err(unavailable)?;
            self.pending = false;
            self.check(INITIAL)?;
        }
        Ok(())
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

    pub fn recover(&self, expected: &str) -> Result<(), ServiceError> {
        let current = self
            .read(CURRENT)?
            .ok_or(ServiceError::InvalidConfiguration)?;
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
        if self.read(CURRENT)?.as_deref() != Some(expected)
            || self.read(NEXT)?.is_some()
            || open_owner(&anchored(&self.directory, CLAIM))?.is_some()
        {
            return Err(ServiceError::InvalidConfiguration);
        }
        self.verify_locked(&file)
    }

    fn verify_locked(&self, file: &File) -> Result<(), ServiceError> {
        let meta = file.metadata().map_err(unavailable)?;
        let locked = self.lock.file().metadata().map_err(unavailable)?;
        if (meta.dev(), meta.ino()) != (locked.dev(), locked.ino()) {
            return Err(ServiceError::InvalidConfiguration);
        }
        check_root(&self.root)?;
        verify_owner(file, &self.record)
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
