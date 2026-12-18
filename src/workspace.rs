//! Trusted workspace selection, stable directory identities, and runner ownership.

#[cfg(all(test, target_os = "linux"))]
mod file_lock_ownership;
pub(crate) mod journal;
#[cfg(target_os = "linux")]
pub(crate) mod prepared;

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{application::ServiceError, file_lock::FileLock};

/// Selects the scheduling policy for a trusted workspace.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAccess {
    /// Shared execution is available only to a backend with verified read-only capability.
    SharedRead,
    /// Conflicting workspaces are executed exclusively.
    Exclusive,
}

/// Selects a static directory, a session directory factory, or a policy for external directories.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkspaceLocation {
    Existing {
        path: PathBuf,
    },
    Managed {
        root: PathBuf,
        max_sessions: usize,
    },
    /// An operator-approved parent, never the working directory of a run.
    #[cfg(target_os = "linux")]
    Prepared {
        root: PathBuf,
        owner_id: String,
        client_id: String,
        max_active: u32,
        max_history: u32,
    },
}

/// Registers one workspace under an operator-controlled identifier and revision.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceEntry {
    pub id: String,
    pub revision: String,
    pub access: WorkspaceAccess,
    pub location: WorkspaceLocation,
}

/// Configures workspace registration and the common runner ownership directory.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceConfig {
    pub ownership_directory: PathBuf,
    pub entries: Vec<WorkspaceEntry>,
}

impl WorkspaceConfig {
    pub(crate) fn resolve_relative(&mut self, root: &Path) {
        self.ownership_directory = root.join(&self.ownership_directory);
        for entry in &mut self.entries {
            match &mut entry.location {
                WorkspaceLocation::Existing { path } => *path = root.join(&*path),
                WorkspaceLocation::Managed { root: managed, .. } => *managed = root.join(&*managed),
                #[cfg(target_os = "linux")]
                WorkspaceLocation::Prepared { root: parent, .. } => *parent = root.join(&*parent),
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Directory {
    pub path: PathBuf,
    pub resource_path: PathBuf,
    pub device: u64,
    pub inode: u64,
    pub ancestors: Vec<(u64, u64)>,
}

impl Directory {
    pub(crate) fn inspect(path: &Path) -> Result<Self, ServiceError> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = path;
            return Err(ServiceError::InvalidConfiguration);
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let canonical =
                fs::canonicalize(path).map_err(|_| ServiceError::InvalidConfiguration)?;
            if !canonical.is_absolute()
                || canonical == Path::new("/")
                || canonical.to_str().is_none_or(|text| text.len() > 1024)
            {
                return Err(ServiceError::InvalidConfiguration);
            }
            let metadata =
                fs::metadata(&canonical).map_err(|_| ServiceError::InvalidConfiguration)?;
            if !metadata.is_dir() {
                return Err(ServiceError::InvalidConfiguration);
            }
            let resource_path = linux_resource_path(&canonical)?;
            let mut ancestors = Vec::new();
            for path in canonical.ancestors() {
                if ancestors.len() >= 128 {
                    return Err(ServiceError::InvalidConfiguration);
                }
                let ancestor =
                    fs::metadata(path).map_err(|_| ServiceError::InvalidConfiguration)?;
                if !ancestor.is_dir() {
                    return Err(ServiceError::InvalidConfiguration);
                }
                ancestors.push((ancestor.dev(), ancestor.ino()));
            }
            let current =
                fs::metadata(&canonical).map_err(|_| ServiceError::InvalidConfiguration)?;
            if (current.dev(), current.ino()) != (metadata.dev(), metadata.ino()) {
                return Err(ServiceError::InvalidConfiguration);
            }
            Ok(Self {
                path: canonical,
                resource_path,
                device: metadata.dev(),
                inode: metadata.ino(),
                ancestors,
            })
        }
    }

    #[cfg(target_os = "linux")]
    fn overlaps(&self, other: &Self) -> bool {
        self.ancestors.contains(&(other.device, other.inode))
            || other.ancestors.contains(&(self.device, self.inode))
            || (self.device == other.device
                && (self.resource_path.starts_with(&other.resource_path)
                    || other.resource_path.starts_with(&self.resource_path)))
    }

    pub(crate) fn unchanged(&self) -> bool {
        Self::inspect(&self.path).is_ok_and(|current| current == *self)
    }
}

#[cfg(target_os = "linux")]
fn linux_resource_path(path: &Path) -> Result<PathBuf, ServiceError> {
    linux_resource_path_with_policy(path, true)
}

#[cfg(target_os = "linux")]
fn linux_resource_path_with_policy(
    path: &Path,
    reject_nested: bool,
) -> Result<PathBuf, ServiceError> {
    let mut bytes = Vec::new();
    File::open("/proc/self/mountinfo")
        .map_err(|_| ServiceError::InvalidConfiguration)?
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ServiceError::InvalidConfiguration)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(ServiceError::InvalidConfiguration);
    }
    mount_resource_path_with_policy(path, &bytes, reject_nested)
        .map_err(|_| ServiceError::InvalidConfiguration)
}

#[cfg(all(test, target_os = "linux"))]
fn mount_resource_path(path: &Path, bytes: &[u8]) -> Result<PathBuf, MountError> {
    mount_resource_path_with_policy(path, bytes, true)
}

#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
enum MountError {
    InvalidEntry,
    AmbiguousPath,
    NamespaceOverlap,
}

#[cfg(target_os = "linux")]
enum MountRoot {
    Directory { device: (u32, u32), root: PathBuf },
    Namespace { parent: u32 },
}

#[cfg(target_os = "linux")]
struct MountEntry {
    point: PathBuf,
    root: MountRoot,
}

#[cfg(target_os = "linux")]
impl MountEntry {
    fn parse(line: &[u8]) -> Result<(u32, Self), MountError> {
        let mut fields = line.split(|&b| b == b' ').filter(|field| !field.is_empty());
        let id = mount_number(fields.next().ok_or(MountError::InvalidEntry)?)?;
        let parent = mount_number(fields.next().ok_or(MountError::InvalidEntry)?)?;
        let mut device = fields
            .next()
            .ok_or(MountError::InvalidEntry)?
            .splitn(2, |&b| b == b':');
        let device = (
            mount_number(device.next().ok_or(MountError::InvalidEntry)?)?,
            mount_number(device.next().ok_or(MountError::InvalidEntry)?)?,
        );
        let root = fields.next().ok_or(MountError::InvalidEntry)?;
        let point = mount_path(fields.next().ok_or(MountError::InvalidEntry)?)?;
        // Per-mount options precede a variable number of optional fields.
        if fields.next() == Some(b"-") || !fields.any(|v| v == b"-") {
            return Err(MountError::InvalidEntry);
        }
        let kind = fields.next().ok_or(MountError::InvalidEntry)?;
        if fields.nth(1).is_none() {
            return Err(MountError::InvalidEntry);
        }
        let root = if kind == b"nsfs" {
            if !namespace_root(root) {
                return Err(MountError::InvalidEntry);
            }
            MountRoot::Namespace { parent }
        } else {
            MountRoot::Directory {
                device,
                root: mount_path(root)?,
            }
        };
        Ok((id, Self { point, root }))
    }

    fn resource(&self, path: &Path) -> Result<((u32, u32), PathBuf), MountError> {
        let MountRoot::Directory { device, root } = &self.root else {
            return Err(MountError::AmbiguousPath);
        };
        let relative = path
            .strip_prefix(&self.point)
            .map_err(|_| MountError::AmbiguousPath)?;
        Ok((*device, root.join(relative)))
    }
}

#[cfg(target_os = "linux")]
fn mount_number(bytes: &[u8]) -> Result<u32, MountError> {
    if bytes.len() > 1 && bytes.starts_with(b"0") || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(MountError::InvalidEntry);
    }
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(MountError::InvalidEntry)
}

#[cfg(target_os = "linux")]
fn namespace_root(root: &[u8]) -> bool {
    // nsfs_show_path prints the namespace kind and ns_common.inum, not a directory.
    let Some(colon) = root.iter().position(|&b| b == b':') else {
        return false;
    };
    matches!(
        &root[..colon],
        b"net" | b"mnt" | b"pid" | b"user" | b"uts" | b"ipc" | b"cgroup" | b"time"
    ) && root[colon..]
        .strip_prefix(b":[")
        .and_then(|v| v.strip_suffix(b"]"))
        .is_some_and(|v| matches!(mount_number(v), Ok(1..)))
}

#[cfg(target_os = "linux")]
fn mount_path(field: &[u8]) -> Result<PathBuf, MountError> {
    use std::os::unix::ffi::OsStringExt;
    let decoded = decode_mount_field(field).map_err(|_| MountError::InvalidEntry)?;
    if !decoded.starts_with(b"/")
        || decoded.contains(&0)
        || decoded
            .split(|&b| b == b'/')
            .any(|part| matches!(part, b"." | b".."))
    {
        return Err(MountError::InvalidEntry);
    }
    Ok(PathBuf::from(std::ffi::OsString::from_vec(decoded)))
}

#[cfg(target_os = "linux")]
fn mount_resource_path_with_policy(
    path: &Path,
    bytes: &[u8],
    reject_nested: bool,
) -> Result<PathBuf, MountError> {
    let mut mounts = HashMap::new();
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let (id, entry) = MountEntry::parse(line)?;
        if mounts.insert(id, entry).is_some() {
            return Err(MountError::InvalidEntry);
        }
    }
    let mut points = std::collections::HashSet::new();
    let mut enclosing: Option<&MountEntry> = None;
    for entry in mounts.values() {
        let point = &entry.point;
        if matches!(entry.root, MountRoot::Namespace { .. }) {
            if path.starts_with(point) || point.starts_with(path) {
                return Err(MountError::NamespaceOverlap);
            }
        } else if path.starts_with(point) {
            if !points.insert(point) {
                return Err(MountError::AmbiguousPath);
            }
            if enclosing.is_none_or(|current| point.starts_with(&current.point)) {
                enclosing = Some(entry);
            }
        } else if reject_nested && point.starts_with(path) {
            return Err(MountError::AmbiguousPath);
        }
    }
    let (device, resource) = enclosing.ok_or(MountError::AmbiguousPath)?.resource(path)?;
    if resource.to_str().is_none_or(|text| text.len() > 2048) {
        return Err(MountError::InvalidEntry);
    }
    // A namespace attachment outside the visible path may still overlap a bind alias.
    // Resolve it on its parent filesystem, independent of mountinfo row order.
    for entry in mounts.values() {
        if let MountRoot::Namespace { parent } = entry.root {
            let host = mounts.get(&parent).ok_or(MountError::AmbiguousPath)?;
            let (host_device, attachment) = host.resource(&entry.point)?;
            if host_device == device
                && (resource.starts_with(&attachment) || attachment.starts_with(&resource))
            {
                return Err(MountError::NamespaceOverlap);
            }
        }
    }
    Ok(resource)
}

#[cfg(target_os = "linux")]
fn decode_mount_field(field: &[u8]) -> Result<Vec<u8>, ServiceError> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut index = 0;
    while index < field.len() {
        if field[index] == b'\\' {
            let digits = field
                .get(index + 1..index + 4)
                .ok_or(ServiceError::InvalidConfiguration)?;
            if digits.iter().any(|digit| !(b'0'..=b'7').contains(digit)) {
                return Err(ServiceError::InvalidConfiguration);
            }
            let value = u16::from(digits[0] - b'0') * 64
                + u16::from(digits[1] - b'0') * 8
                + u16::from(digits[2] - b'0');
            decoded.push(u8::try_from(value).map_err(|_| ServiceError::InvalidConfiguration)?);
            index += 4;
        } else {
            decoded.push(field[index]);
            index += 1;
        }
    }
    Ok(decoded)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Location {
    Existing {
        directory: Directory,
    },
    Managed {
        root: Directory,
        max_sessions: usize,
    },
}

/// A pinned logical workspace; this value never contains a client-supplied path.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspacePlan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared_ref: Option<String>,
    pub id: String,
    pub revision: String,
    pub access: WorkspaceAccess,
    pub location: Location,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaterializeError {
    NotCreated,
    Uncertain,
}

impl WorkspacePlan {
    pub(crate) fn resource_path(&self, session_id: &str) -> Result<PathBuf, ServiceError> {
        match &self.location {
            Location::Existing { directory } => Ok(directory.path.clone()),
            Location::Managed { root, .. } => {
                if session_id.is_empty()
                    || !session_id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
                {
                    return Err(ServiceError::InvalidConfiguration);
                }
                Ok(root.path.join(session_id))
            }
        }
    }

    pub(crate) fn resource_ancestors(&self) -> (&[(u64, u64)], bool) {
        match &self.location {
            Location::Existing { directory } => (&directory.ancestors, true),
            Location::Managed { root, .. } => (&root.ancestors, false),
        }
    }

    pub(crate) fn resource_key(&self, session_id: &str) -> Result<String, ServiceError> {
        let (directory, relative) = match &self.location {
            Location::Existing { directory } => (directory, None),
            Location::Managed { root, .. } => {
                self.resource_path(session_id)?;
                (root, Some(session_id))
            }
        };
        let path = relative.map_or_else(
            || directory.resource_path.clone(),
            |id| directory.resource_path.join(id),
        );
        let text = path.to_str().ok_or(ServiceError::InvalidConfiguration)?;
        let text = if text == "/" { "" } else { text };
        Ok(format!("{:x}:{text}", directory.device))
    }

    pub(crate) fn managed_root(&self) -> Option<(&Path, usize)> {
        match &self.location {
            Location::Existing { .. } => None,
            Location::Managed { root, max_sessions } => Some((&root.path, *max_sessions)),
        }
    }

    pub(crate) fn managed_capacity_key(&self) -> Result<Option<(String, usize)>, ServiceError> {
        match &self.location {
            Location::Existing { .. } => Ok(None),
            Location::Managed { root, max_sessions } => {
                let path = root
                    .resource_path
                    .to_str()
                    .ok_or(ServiceError::InvalidConfiguration)?;
                Ok(Some((
                    format!("{:x}:{}", root.device, if path == "/" { "" } else { path }),
                    *max_sessions,
                )))
            }
        }
    }

    /// Creates a new managed directory only before the first binding is recorded.
    pub(crate) fn materialize(
        &self,
        session_id: &str,
        bound: Option<Directory>,
    ) -> Result<Directory, MaterializeError> {
        #[cfg(target_os = "linux")]
        if self.prepared_ref.is_none() {
            // A root may have been reserved since this static plan was loaded.
            let directory = match &self.location {
                Location::Existing { directory }
                | Location::Managed {
                    root: directory, ..
                } => directory,
            };
            prepared::reject_reserved_tree(&directory.path)
                .map_err(|_| MaterializeError::NotCreated)?;
        }
        match (&self.location, bound) {
            (Location::Existing { directory }, None) if directory.unchanged() => {
                Ok(directory.clone())
            }
            (Location::Existing { directory }, Some(bound))
                if *directory == bound && bound.unchanged() =>
            {
                Ok(bound)
            }
            (Location::Managed { root, .. }, Some(bound))
                if root.unchanged()
                    && self.resource_path(session_id).ok().as_ref() == Some(&bound.path)
                    && bound.unchanged() =>
            {
                Ok(bound)
            }
            (Location::Managed { root, .. }, None) if root.unchanged() => {
                let path = self
                    .resource_path(session_id)
                    .map_err(|_| MaterializeError::NotCreated)?;
                create_managed_directory(root, session_id, &path)
            }
            _ => Err(MaterializeError::NotCreated),
        }
    }
}

#[cfg(target_os = "linux")]
fn create_managed_directory(
    root: &Directory,
    session_id: &str,
    path: &Path,
) -> Result<Directory, MaterializeError> {
    use std::os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    };
    let parent = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&root.path)
        .map_err(|_| MaterializeError::NotCreated)?;
    let metadata = parent
        .metadata()
        .map_err(|_| MaterializeError::NotCreated)?;
    if !metadata.is_dir() || (metadata.dev(), metadata.ino()) != (root.device, root.inode) {
        return Err(MaterializeError::NotCreated);
    }
    let name = std::ffi::CString::new(session_id).map_err(|_| MaterializeError::NotCreated)?;
    // SAFETY: The directory descriptor and NUL-terminated validated session name remain valid for mkdirat.
    let created = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) };
    if created != 0 {
        return Err(match std::io::Error::last_os_error().kind() {
            std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::AlreadyExists
            | std::io::ErrorKind::NotFound => MaterializeError::NotCreated,
            _ => MaterializeError::Uncertain,
        });
    }
    parent.sync_all().map_err(|_| MaterializeError::Uncertain)?;
    // SAFETY: openat uses a valid parent descriptor and validated name; successful descriptors are immediately owned by File.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(MaterializeError::Uncertain);
    }
    // SAFETY: fd is a newly returned, uniquely owned descriptor.
    let child = unsafe { File::from_raw_fd(fd) };
    let child_metadata = child.metadata().map_err(|_| MaterializeError::Uncertain)?;
    let directory = Directory::inspect(path).map_err(|_| MaterializeError::Uncertain)?;
    if directory.path != path
        || (directory.device, directory.inode) != (child_metadata.dev(), child_metadata.ino())
    {
        return Err(MaterializeError::Uncertain);
    }
    Ok(directory)
}

#[cfg(not(target_os = "linux"))]
fn create_managed_directory(
    _root: &Directory,
    _session_id: &str,
    _path: &Path,
) -> Result<Directory, MaterializeError> {
    Err(MaterializeError::NotCreated)
}

/// A prepared registry of canonical paths controlled by the service operator.
#[derive(Clone)]
pub(crate) struct WorkspaceRegistry {
    pub(crate) ownership_directory: Directory,
    entries: HashMap<String, WorkspacePlan>,
    #[cfg(target_os = "linux")]
    pub(crate) prepared: HashMap<String, (crate::storage::prepared::Policy, Directory)>,
}

impl WorkspaceRegistry {
    pub(crate) fn prepare(config: WorkspaceConfig, root: &Path) -> Result<Self, ServiceError> {
        if config.entries.is_empty() {
            return Err(ServiceError::InvalidConfiguration);
        }
        let ownership_directory = Directory::inspect(&root.join(config.ownership_directory))?;
        private_directory(&ownership_directory.path)?;
        let mut entries = HashMap::new();
        #[cfg(target_os = "linux")]
        let mut prepared = HashMap::new();
        for entry in config.entries {
            if !valid_id(&entry.id) || !valid_id(&entry.revision) {
                return Err(ServiceError::InvalidConfiguration);
            }
            #[cfg(target_os = "linux")]
            if prepared.contains_key(&entry.id) {
                return Err(ServiceError::InvalidConfiguration);
            }
            let location = match entry.location {
                #[cfg(target_os = "linux")]
                WorkspaceLocation::Prepared {
                    root: path,
                    owner_id,
                    client_id,
                    max_active,
                    max_history,
                } => {
                    if entries.contains_key(&entry.id)
                        || entry.access != WorkspaceAccess::Exclusive
                        || owner_id.is_empty()
                        || client_id.is_empty()
                        || !(1..=1_000_000).contains(&max_history)
                        || !(1..=max_history).contains(&max_active)
                    {
                        return Err(ServiceError::InvalidConfiguration);
                    }
                    let path = root.join(path);
                    if !fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir()) {
                        return Err(ServiceError::InvalidConfiguration);
                    }
                    let directory = Directory::inspect(&path)?;
                    prepared::check_root(&directory)?;
                    let policy = crate::storage::prepared::Policy {
                        id: entry.id.clone(),
                        revision: entry.revision,
                        namespace: crate::storage::Namespace {
                            owner_id,
                            client_id,
                        },
                        max_active,
                        max_history,
                    };
                    prepared.insert(entry.id, (policy, directory));
                    continue;
                }
                WorkspaceLocation::Existing { path } => Location::Existing {
                    directory: Directory::inspect(&root.join(path))?,
                },
                WorkspaceLocation::Managed {
                    root: managed,
                    max_sessions,
                } => {
                    if max_sessions == 0 || max_sessions > 1_000_000 {
                        return Err(ServiceError::InvalidConfiguration);
                    }
                    let directory = Directory::inspect(&root.join(managed))?;
                    private_directory(&directory.path)?;
                    Location::Managed {
                        root: directory,
                        max_sessions,
                    }
                }
            };
            let plan = WorkspacePlan {
                prepared_ref: None,
                id: entry.id.clone(),
                revision: entry.revision,
                access: entry.access,
                location,
            };
            if entries.insert(entry.id, plan).is_some() {
                return Err(ServiceError::InvalidConfiguration);
            }
        }
        if entries.values().any(|entry| {
            let directory = match &entry.location {
                Location::Existing { directory } => directory,
                Location::Managed { root, .. } => root,
            };
            directory.device == ownership_directory.device
                && (directory
                    .resource_path
                    .starts_with(&ownership_directory.resource_path)
                    || ownership_directory
                        .resource_path
                        .starts_with(&directory.resource_path))
        }) {
            return Err(ServiceError::InvalidConfiguration);
        }
        #[cfg(target_os = "linux")]
        for (id, (_, root)) in &prepared {
            if root.overlaps(&ownership_directory)
                || prepared
                    .iter()
                    .any(|(other, (_, dir))| id != other && root.overlaps(dir))
                || entries.values().any(|entry| {
                    root.overlaps(match &entry.location {
                        Location::Existing { directory } => directory,
                        Location::Managed { root, .. } => root,
                    })
                })
            {
                return Err(ServiceError::InvalidConfiguration);
            }
        }
        Ok(Self {
            ownership_directory,
            entries,
            #[cfg(target_os = "linux")]
            prepared,
        })
    }

    pub(crate) fn get(&self, id: &str) -> Option<&WorkspacePlan> {
        self.entries.get(id)
    }

    pub(crate) fn is_prepared(&self, id: &str) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.prepared.contains_key(id)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = id;
            false
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn check_paths(
        &self,
        database: &Path,
        states: &[(String, PathBuf, PathBuf)],
    ) -> Result<(), ServiceError> {
        if self.prepared.is_empty() {
            return Ok(());
        }
        let parent = database
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = fs::canonicalize(parent).map_err(|_| ServiceError::InvalidConfiguration)?;
        let resource = linux_resource_path_with_policy(&parent, false)?;
        use std::os::unix::fs::MetadataExt;
        let device = fs::metadata(&parent)
            .map_err(|_| ServiceError::InvalidConfiguration)?
            .dev();
        for (_, root) in self.prepared.values() {
            if !database.exists() && prepared::Anchor::has_evidence(root) {
                return Err(ServiceError::InvalidConfiguration);
            }
            if (root.device == device && resource.starts_with(&root.resource_path))
                || fs::canonicalize(database).is_ok_and(|db| db.starts_with(&root.path))
            {
                return Err(ServiceError::InvalidConfiguration);
            }
            for (_, state, home) in states {
                let state = Directory::inspect(state)?;
                let home =
                    fs::canonicalize(home).map_err(|_| ServiceError::InvalidConfiguration)?;
                let state_owner = state
                    .path
                    .parent()
                    .ok_or(ServiceError::InvalidConfiguration)?
                    .join(".agent-runner-server-realms");
                if root.overlaps(&state)
                    || [home.join(".agent-runner-server-realms"), state_owner]
                        .iter()
                        .any(|path| root.path.starts_with(path) || path.starts_with(&root.path))
                {
                    return Err(ServiceError::InvalidConfiguration);
                }
            }
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn attach(
        &self,
        store: &mut crate::storage::SqliteStore,
    ) -> Result<(), ServiceError> {
        for (policy, root) in self.prepared.values() {
            store.attach_prepared(policy.clone(), root.clone(), &self.ownership_directory)?;
        }
        Ok(())
    }

    /// A missing database must not be recreated over retained ownership evidence.
    pub(crate) fn check_new_database(
        &self,
        states: &[(String, PathBuf, PathBuf)],
    ) -> Result<(), ServiceError> {
        self.owner_layout(None, states)?.preflight()
    }

    fn owner_layout(
        &self,
        database: Option<&Path>,
        states: &[(String, PathBuf, PathBuf)],
    ) -> Result<OwnerLayout, ServiceError> {
        if !self.ownership_directory.unchanged() {
            return Err(ServiceError::InvalidConfiguration);
        }
        // Configuration parsing is shared with per-profile diagnostics. Check ownership here
        // so one inaccessible workspace cannot mask the diagnostics of unrelated profiles.
        #[cfg(target_os = "linux")]
        for plan in self.entries.values() {
            let directory = match &plan.location {
                Location::Existing { directory }
                | Location::Managed {
                    root: directory, ..
                } => directory,
            };
            prepared::reject_reserved_tree(&directory.path)?;
        }
        let database = database.map(DirectoryFile::inspect).transpose()?;
        let mut layout = OwnerLayout {
            common: self.ownership_directory.path.join("runner-owner.json"),
            database: serde_json::to_value(&database).map_err(|_| ServiceError::Unavailable)?,
            native: Vec::new(),
            realms: HashMap::new(),
        };
        let mut seen = HashMap::new();
        for (realm, path, owner_root) in states {
            let state = Directory::inspect(path)?;
            let owner_root =
                fs::canonicalize(owner_root).map_err(|_| ServiceError::InvalidConfiguration)?;
            if let Some((index, old_root)) = seen.get(&(state.device, state.inode)) {
                if old_root != &owner_root {
                    return Err(ServiceError::InvalidConfiguration);
                }
                layout.realms.insert(realm.clone(), *index);
                continue;
            }
            #[cfg(target_os = "linux")]
            let home_resource = {
                use std::os::unix::fs::MetadataExt;
                let metadata =
                    fs::metadata(&owner_root).map_err(|_| ServiceError::InvalidConfiguration)?;
                if !metadata.is_dir() {
                    return Err(ServiceError::InvalidConfiguration);
                }
                (
                    metadata.dev(),
                    linux_resource_path_with_policy(&owner_root, false)?
                        .join(".agent-runner-server-realms"),
                )
            };
            #[cfg(not(target_os = "linux"))]
            return Err(ServiceError::InvalidConfiguration);
            #[cfg(target_os = "linux")]
            if self.prepared.values().any(|(_, root)| {
                root.device == home_resource.0
                    && (home_resource.1.starts_with(&root.resource_path)
                        || root.resource_path.starts_with(&home_resource.1))
            }) {
                return Err(ServiceError::InvalidConfiguration);
            }
            if self.entries.values().any(|entry| {
                let directory = match &entry.location {
                    Location::Existing { directory } => directory,
                    Location::Managed { root, .. } => root,
                };
                directory.device == home_resource.0
                    && (home_resource.1.starts_with(&directory.resource_path)
                        || directory.resource_path.starts_with(&home_resource.1))
            }) {
                return Err(ServiceError::InvalidConfiguration);
            }
            let state_parent = state
                .resource_path
                .parent()
                .ok_or(ServiceError::InvalidConfiguration)?;
            let owner_resource = state_parent.join(".agent-runner-server-realms");
            #[cfg(target_os = "linux")]
            if self.prepared.values().any(|(_, root)| {
                root.device == state.device
                    && (owner_resource.starts_with(&root.resource_path)
                        || root.resource_path.starts_with(&owner_resource))
            }) {
                return Err(ServiceError::InvalidConfiguration);
            }
            if self.entries.values().any(|entry| {
                let directory = match &entry.location {
                    Location::Existing { directory } => directory,
                    Location::Managed { root, .. } => root,
                };
                directory.device == state.device
                    && (owner_resource.starts_with(&directory.resource_path)
                        || directory.resource_path.starts_with(&owner_resource))
            }) {
                return Err(ServiceError::InvalidConfiguration);
            }
            let visible = visible_state_path(&state)?;
            let parent = visible.parent().ok_or(ServiceError::InvalidConfiguration)?;
            let home_base = owner_root.join(".agent-runner-server-realms");
            let inode_directory = home_base.join(format!("i{:x}-{:x}", state.device, state.inode));
            let mut directory = parent.join(".agent-runner-server-realms");
            let mut directories = vec![home_base, inode_directory.clone(), directory.clone()];
            let name = state
                .resource_path
                .file_name()
                .ok_or(ServiceError::InvalidConfiguration)?;
            for chunk in name.as_encoded_bytes().chunks(80) {
                let mut encoded = String::from("r");
                for byte in chunk {
                    use std::fmt::Write as _;
                    write!(&mut encoded, "{byte:02x}").map_err(|_| ServiceError::Unavailable)?;
                }
                directory.push(encoded);
                directories.push(directory.clone());
            }
            let inode_record = serde_json::json!({"database":database,"state_device":state.device,"state_inode":state.inode});
            let mut path_record = inode_record.clone();
            path_record["state_resource"] = serde_json::json!(state.resource_path);
            let identity = (state.device, state.inode);
            layout.native.push(NativeOwner {
                directories,
                inode: inode_directory.join("owner.json"),
                inode_record,
                path: directory.join("owner.json"),
                path_record,
                state,
            });
            // The common journal occupies index zero.
            let index = layout.native.len();
            layout.realms.insert(realm.clone(), index);
            seen.insert(identity, (index, owner_root));
        }
        Ok(layout)
    }

    pub(crate) fn inspect_storage(
        &self,
        database: &Path,
        states: &[(String, PathBuf, PathBuf)],
        store: &crate::storage::SqliteStore,
    ) -> Result<(), &'static str> {
        let layout = self
            .owner_layout(Some(database), states)
            .map_err(|_| "owner_unverified")?;
        let check = |path: &Path, expected: &serde_json::Value| {
            let reason = |e| match e {
                ServiceError::InvalidConfiguration => "owner_mismatch",
                _ => "owner_unverified",
            };
            let file = open_owner(path).map_err(reason)?.ok_or("owner_missing")?;
            verify_owner(&file, expected).map_err(reason)?;
            Ok::<_, &'static str>(file)
        };
        let common = check(&layout.common, &layout.database)?;
        journal::Journal::inspect(
            &layout.common.with_file_name("runner-journal.jsonl"),
            &common,
            store,
        )?;
        for owner in layout.native {
            owner.check_directories().map_err(|_| "owner_unverified")?;
            check(&owner.path, &owner.path_record)?;
            let inode = check(&owner.inode, &owner.inode_record)?;
            journal::Journal::inspect(&owner.inode.with_file_name("journal.jsonl"), &inode, store)?;
        }
        Ok(())
    }

    pub(crate) fn acquire_owner(
        &self,
        database: &Path,
        states: &[(String, PathBuf, PathBuf)],
        store: &crate::storage::SqliteStore,
    ) -> Result<WorkspaceOwnership, ServiceError> {
        let layout = self.owner_layout(Some(database), states)?;
        // Reject stale identities across all realms before creating anchors or recovering a journal.
        layout.preflight()?;
        let (guard, fresh) = lock_owner_file(&layout.common, &layout.database)?;
        let common = journal::Journal::open(
            &layout.common.with_file_name("runner-journal.jsonl"),
            fresh,
            guard.file(),
            store,
        )?;
        let mut ownership = WorkspaceOwnership {
            journals: vec![common],
            guards: vec![guard],
            realms: layout.realms,
        };
        for owner in layout.native {
            if !owner.state.unchanged() {
                return Err(ServiceError::InvalidConfiguration);
            }
            for directory in &owner.directories {
                ensure_private_directory(directory)?;
            }
            let (inode, fresh) = lock_owner_file(&owner.inode, &owner.inode_record)?;
            let (path, _) = lock_owner_file(&owner.path, &owner.path_record)?;
            ownership.journals.push(journal::Journal::open(
                &owner.inode.with_file_name("journal.jsonl"),
                fresh,
                inode.file(),
                store,
            )?);
            ownership.guards.extend([inode, path]);
        }
        Ok(ownership)
    }
}

struct OwnerLayout {
    common: PathBuf,
    database: serde_json::Value,
    native: Vec<NativeOwner>,
    realms: HashMap<String, usize>,
}

struct NativeOwner {
    directories: Vec<PathBuf>,
    state: Directory,
    inode: PathBuf,
    inode_record: serde_json::Value,
    path: PathBuf,
    path_record: serde_json::Value,
}

impl OwnerLayout {
    fn preflight(&self) -> Result<(), ServiceError> {
        let common = preflight_owner(&self.common, &self.database)?;
        if common.is_none() {
            require_absent_journal(&self.common.with_file_name("runner-journal.jsonl"))?;
        } else if self.database.is_null() {
            return Err(ServiceError::InvalidConfiguration);
        }
        for owner in &self.native {
            owner.check_directories()?;
            let inode = preflight_owner(&owner.inode, &owner.inode_record)?;
            let path = preflight_owner(&owner.path, &owner.path_record)?;
            if inode.is_none() {
                if path.is_some() {
                    return Err(ServiceError::InvalidConfiguration);
                }
                require_absent_journal(&owner.inode.with_file_name("journal.jsonl"))?;
            } else if self.database.is_null() {
                return Err(ServiceError::InvalidConfiguration);
            }
            if let Some(path) = path {
                path.release()?;
            }
            if let Some(inode) = inode {
                inode.release()?;
            }
        }
        if let Some(common) = common {
            common.release()?;
        }
        Ok(())
    }
}

impl NativeOwner {
    fn check_directories(&self) -> Result<(), ServiceError> {
        for path in &self.directories {
            match fs::symlink_metadata(path) {
                Ok(m) if m.is_dir() => private_directory(path)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                _ => return Err(ServiceError::InvalidConfiguration),
            }
        }
        Ok(())
    }
}

fn require_absent_journal(path: &Path) -> Result<(), ServiceError> {
    for ext in ["jsonl", "epoch", "seq", "intent"] {
        if !matches!(fs::symlink_metadata(path.with_extension(ext)), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            return Err(ServiceError::InvalidConfiguration);
        }
    }
    Ok(())
}

fn open_owner(path: &Path) -> Result<Option<File>, ServiceError> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = match options.open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(ServiceError::Unavailable),
    };
    validate_owner_file(&file)?;
    Ok(Some(file))
}

fn preflight_owner(
    path: &Path,
    expected: &serde_json::Value,
) -> Result<Option<FileLock>, ServiceError> {
    let Some(file) = open_owner(path)? else {
        return Ok(None);
    };
    // Never trust a record that another owner may still be writing.
    let guard = FileLock::shared(file)?;
    verify_owner(guard.file(), expected)?;
    Ok(Some(guard))
}

fn verify_owner(file: &File, expected: &serde_json::Value) -> Result<(), ServiceError> {
    let mut bytes = Vec::new();
    file.take(16_385)
        .read_to_end(&mut bytes)
        .map_err(|_| ServiceError::Unavailable)?;
    if bytes.len() > 16_384
        || crate::validation::parse_unique_json(&bytes).ok().as_ref() != Some(expected)
    {
        return Err(ServiceError::InvalidConfiguration);
    }
    Ok(())
}

pub(crate) struct WorkspaceOwnership {
    // Field order also protects journals on partial construction and early returns.
    journals: Vec<journal::Journal>,
    guards: Vec<FileLock>,
    realms: HashMap<String, usize>,
}

impl WorkspaceOwnership {
    pub(crate) fn close(self) -> Result<(), ServiceError> {
        drop(self.journals);
        let mut result = Ok(());
        for guard in self.guards.into_iter().rev() {
            result = result.and(guard.release());
        }
        result
    }

    pub(crate) fn start(
        &mut self,
        key: journal::JournalKey,
        store: &mut crate::storage::SqliteStore,
    ) -> Result<bool, ServiceError> {
        let index = self.realms.get(&key.state_realm).copied().unwrap_or(0);
        if !self.journals[0].ensure_capacity(&key, store)?
            || (index != 0 && !self.journals[index].ensure_capacity(&key, store)?)
        {
            return Ok(false);
        }
        self.journals[0].start(key.clone())?;
        if index != 0 {
            self.journals[index].start(key)?;
        }
        Ok(true)
    }
    pub(crate) fn settle(&mut self, key: &journal::JournalKey) -> Result<(), ServiceError> {
        let index = self.realms.get(&key.state_realm).copied().unwrap_or(0);
        if index != 0 {
            self.journals[index].settle(key)?;
        }
        self.journals[0].settle(key)
    }
    #[cfg(test)]
    pub(crate) fn set_journal_capacity(&mut self, capacity: u64) {
        for journal in &mut self.journals {
            journal.set_capacity(capacity);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_checkpoint_fault(&mut self, stage: u8) {
        for journal in &mut self.journals {
            journal.set_checkpoint_fault(stage);
        }
    }

    #[cfg(test)]
    pub(crate) fn checkpoint_hit(&self) -> Option<u8> {
        self.journals[0].checkpoint_hit
    }

    pub(crate) fn verify(&self, store: &crate::storage::SqliteStore) -> Result<(), ServiceError> {
        for journal in &self.journals {
            journal.verify(store)?;
        }
        Ok(())
    }
    pub(crate) fn reconcile(
        &mut self,
        store: &mut crate::storage::SqliteStore,
    ) -> Result<(), ServiceError> {
        self.verify(store)?;
        for journal in &mut self.journals {
            journal.reconcile(store)?;
        }
        Ok(())
    }
}

fn validate_owner_file(_file: &File) -> Result<(), ServiceError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let metadata = _file.metadata().map_err(|_| ServiceError::Unavailable)?;
        // SAFETY: geteuid reads the current process credential without modifying it.
        let uid = unsafe { libc::geteuid() };
        if !metadata.is_file()
            || metadata.nlink() != 1
            || metadata.uid() != uid
            || metadata.permissions().mode() & 0o077 != 0
        {
            return Err(ServiceError::InvalidConfiguration);
        }
    }
    Ok(())
}

fn lock_owner_file(
    path: &Path,
    record: &serde_json::Value,
) -> Result<(FileLock, bool), ServiceError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let (file, fresh) = match options.open(path) {
        Ok(file) => (file, true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            options.create_new(false);
            (
                options.open(path).map_err(|_| ServiceError::Unavailable)?,
                false,
            )
        }
        Err(_) => return Err(ServiceError::Unavailable),
    };
    validate_owner_file(&file)?;
    let guard = FileLock::exclusive(file)?;
    let mut file = guard.file();
    let mut bytes = Vec::new();
    (&mut file)
        .take(16_385)
        .read_to_end(&mut bytes)
        .map_err(|_| ServiceError::Unavailable)?;
    if bytes.len() > 16_384 {
        return Err(ServiceError::InvalidConfiguration);
    }
    if fresh && bytes.is_empty() {
        let encoded = serde_json::to_vec(record).map_err(|_| ServiceError::Unavailable)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| ServiceError::Unavailable)?;
        file.write_all(&encoded)
            .map_err(|_| ServiceError::Unavailable)?;
        file.sync_all().map_err(|_| ServiceError::Unavailable)?;
        File::open(path.parent().ok_or(ServiceError::InvalidConfiguration)?)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| ServiceError::Unavailable)?;
    } else if fresh || crate::validation::parse_unique_json(&bytes).ok().as_ref() != Some(record) {
        return Err(ServiceError::InvalidConfiguration);
    }
    Ok((guard, fresh))
}

fn ensure_private_directory(path: &Path) -> Result<(), ServiceError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(path) {
            Ok(()) => {
                File::open(path.parent().ok_or(ServiceError::InvalidConfiguration)?)
                    .and_then(|directory| directory.sync_all())
                    .map_err(|_| ServiceError::Unavailable)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(_) => return Err(ServiceError::Unavailable),
        }
        let metadata = fs::symlink_metadata(path).map_err(|_| ServiceError::Unavailable)?;
        if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
            return Err(ServiceError::InvalidConfiguration);
        }
        private_directory(path)?;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        Err(ServiceError::InvalidConfiguration)
    }
}

#[cfg(target_os = "linux")]
fn visible_state_path(state: &Directory) -> Result<PathBuf, ServiceError> {
    use std::os::unix::{ffi::OsStringExt, fs::MetadataExt};
    let mut bytes = Vec::new();
    File::open("/proc/self/mountinfo")
        .map_err(|_| ServiceError::InvalidConfiguration)?
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ServiceError::InvalidConfiguration)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(ServiceError::InvalidConfiguration);
    }
    let relative = state
        .resource_path
        .strip_prefix("/")
        .map_err(|_| ServiceError::InvalidConfiguration)?;
    let mut candidates = Vec::new();
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let fields: Vec<_> = line
            .split(|byte| *byte == b' ')
            .filter(|field| !field.is_empty())
            .collect();
        if fields.len() < 6 {
            return Err(ServiceError::InvalidConfiguration);
        }
        let root = PathBuf::from(std::ffi::OsString::from_vec(decode_mount_field(fields[3])?));
        if root != Path::new("/") {
            continue;
        }
        let point = PathBuf::from(std::ffi::OsString::from_vec(decode_mount_field(fields[4])?));
        let candidate = point.join(relative);
        if fs::metadata(&candidate).is_ok_and(|metadata| {
            metadata.is_dir() && metadata.dev() == state.device && metadata.ino() == state.inode
        }) {
            candidates.push(candidate);
        }
    }
    candidates.sort();
    let candidate = candidates
        .into_iter()
        .next()
        .ok_or(ServiceError::InvalidConfiguration)?;
    fs::canonicalize(candidate).map_err(|_| ServiceError::InvalidConfiguration)
}

#[cfg(not(target_os = "linux"))]
fn visible_state_path(_state: &Directory) -> Result<PathBuf, ServiceError> {
    Err(ServiceError::InvalidConfiguration)
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct DirectoryFile {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl DirectoryFile {
    fn inspect(path: &Path) -> Result<Self, ServiceError> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = path;
            return Err(ServiceError::InvalidConfiguration);
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let path = fs::canonicalize(path).map_err(|_| ServiceError::Unavailable)?;
            let meta = fs::metadata(&path).map_err(|_| ServiceError::Unavailable)?;
            if !meta.is_file() || meta.nlink() != 1 {
                return Err(ServiceError::InvalidConfiguration);
            }
            Ok(Self {
                path,
                device: meta.dev(),
                inode: meta.ino(),
            })
        }
    }
}

pub(crate) fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn private_directory(path: &Path) -> Result<(), ServiceError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let metadata = fs::metadata(path).map_err(|_| ServiceError::InvalidConfiguration)?;
        // SAFETY: geteuid reads the current process credential without modifying it.
        let uid = unsafe { libc::geteuid() };
        if metadata.uid() != uid || metadata.permissions().mode() & 0o077 != 0 {
            return Err(ServiceError::InvalidConfiguration);
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    const BASE: &str = "10 1 8:1 / / rw - ext4 /dev/test rw\n";
    const ALIAS: &str = "11 10 8:1 /data/repo /alias rw - ext4 /dev/test rw\n";

    #[test]
    fn unrelated_namespace_mounts_preserve_resource_and_capacity_keys() {
        let keys = |path: &str, mounts: &str| {
            let directory = Directory {
                path: path.into(),
                resource_path: mount_resource_path(Path::new(path), mounts.as_bytes()).unwrap(),
                device: 0x801,
                inode: 42,
                ancestors: vec![(0x801, 42)],
            };
            let mut plan = WorkspacePlan {
                prepared_ref: None,
                id: "repo".into(),
                revision: "v1".into(),
                access: WorkspaceAccess::Exclusive,
                location: Location::Existing {
                    directory: directory.clone(),
                },
            };
            let existing = plan.resource_key("s1").unwrap();
            plan.location = Location::Managed {
                root: directory,
                max_sessions: 4,
            };
            (
                existing,
                plan.resource_key("s1").unwrap(),
                plan.managed_capacity_key().unwrap(),
            )
        };
        let baseline = format!("{BASE}{ALIAS}");
        let expected = keys("/data/repo", &baseline);
        assert_eq!(
            expected,
            (
                "801:/data/repo".into(),
                "801:/data/repo/s1".into(),
                Some(("801:/data/repo".into(), 4))
            )
        );
        // Joining an empty suffix at a bind mount root preserves a trailing slash in stored keys.
        let alias_keys = keys("/alias", &baseline);
        assert_eq!(alias_keys.0, "801:/data/repo/");
        assert_eq!(
            keys("/alias/src", &baseline),
            keys("/data/repo/src", &baseline)
        );
        let net = "12 10 0:4 net:[4026531992] /run/netns/demo rw - nsfs nsfs rw\n";
        let mnt = "13 10 0:4 mnt:[42] /data/repo-other/space\\040name rw shared:1 master:2 - nsfs nsfs rw\n";
        for mounts in [
            format!("{baseline}{net}"),
            format!("{mnt}{net}{ALIAS}{BASE}"),
        ] {
            assert_eq!(keys("/data/repo", &mounts), expected);
            assert_eq!(keys("/alias", &mounts), alias_keys);
            assert_eq!(
                keys("/alias/src", &mounts),
                keys("/data/repo/src", &baseline)
            );
        }
    }

    #[test]
    fn namespace_mounts_require_disjoint_paths_even_for_owner_roots() {
        let target = Path::new("/work/a b");
        for kind in ["net", "mnt", "pid", "user", "uts", "ipc", "cgroup", "time"] {
            for point in [
                "/work",
                r"/work/a\040b",
                r"/work/a\040b/ns",
                r"/work/a\040backup/ns",
            ] {
                let info = format!(
                    "{BASE}20 10 0:4 {kind}:[4294967295] {point} rw future:1 - nsfs nsfs rw\n"
                );
                for nested in [false, true] {
                    let got = mount_resource_path_with_policy(target, info.as_bytes(), nested);
                    if point.ends_with("backup/ns") {
                        assert_eq!(got.unwrap(), target);
                    } else {
                        assert_eq!(got, Err(MountError::NamespaceOverlap));
                    }
                }
            }
        }
        let ordinary = format!("{BASE}20 10 8:1 /src /work/child rw - ext4 /dev/test rw\n");
        let owner = Path::new("/work");
        assert_eq!(
            mount_resource_path_with_policy(owner, ordinary.as_bytes(), false).unwrap(),
            owner
        );
        assert_eq!(
            mount_resource_path(owner, ordinary.as_bytes()),
            Err(MountError::AmbiguousPath)
        );
    }

    #[test]
    fn namespace_attachments_are_checked_through_bind_aliases_in_both_directions() {
        for (path, parent, point) in [
            ("/alias", 10, "/data/repo/handle"),
            ("/data/repo", 11, "/alias/handle"),
        ] {
            let ns = format!("12 {parent} 0:4 net:[123] {point} rw - nsfs nsfs rw\n");
            for info in [format!("{BASE}{ALIAS}{ns}"), format!("{ns}{ALIAS}{BASE}")] {
                assert_eq!(
                    mount_resource_path(Path::new(path), info.as_bytes()),
                    Err(MountError::NamespaceOverlap)
                );
            }
        }
        let other = "11 10 8:2 /data/repo /alias rw - ext4 /dev/other rw\n";
        let info = format!("{BASE}{other}12 11 0:4 net:[123] /alias/handle rw - nsfs nsfs rw\n");
        assert_eq!(
            mount_resource_path(Path::new("/data/repo"), info.as_bytes()).unwrap(),
            Path::new("/data/repo")
        );
    }

    #[test]
    fn namespace_exclusion_never_guesses_the_attachment_parent() {
        for parent in ["99", "12", "11"] {
            let info =
                format!("{BASE}{ALIAS}12 {parent} 0:4 net:[9] /run/demo rw - nsfs nsfs rw\n");
            assert_eq!(
                mount_resource_path(Path::new("/work"), info.as_bytes()),
                Err(MountError::AmbiguousPath)
            );
        }
    }

    #[test]
    fn malformed_mounts_are_not_treated_as_unrelated_namespaces() {
        let target = Path::new("/work");
        for root in [
            "net:[]",
            "net:[0]",
            "net:[+1]",
            "net:[01]",
            "mnt:[-1]",
            "pid:[4294967296]",
            "net:[42]extra",
            "unknown:[1]",
            "net:1",
            "/net:[1]",
            r"net:[\061]",
        ] {
            let info = format!("{BASE}12 10 0:4 {root} /run/demo rw - nsfs nsfs rw\n");
            assert_eq!(
                mount_resource_path(target, info.as_bytes()),
                Err(MountError::InvalidEntry),
                "{root}"
            );
        }
        for line in [
            "12 10 0:4 net:[1] /run/demo rw - ext4 nsfs rw",
            "12 10 0:4 relative /run/demo rw - ext4 /dev/test rw",
            "12 10 0:4 net:[1] demo rw - nsfs nsfs rw",
            "12 10 0:4 net:[1] /run/../work rw - nsfs nsfs rw",
            r"12 10 0:4 net:[1] /run/bad\777 rw - nsfs nsfs rw",
            "12 10 0:4 net:[1] /run/demo rw nsfs nsfs rw",
            "12 10 0:4 net:[1] /run/demo rw - nsfs",
            "10 10 0:4 net:[1] /run/demo rw - nsfs nsfs rw",
        ] {
            let info = format!("{BASE}{line}\n");
            assert_eq!(
                mount_resource_path(target, info.as_bytes()),
                Err(MountError::InvalidEntry),
                "{line}"
            );
        }
    }

    #[test]
    fn mount_aliases_resolve_to_the_same_underlying_resource() {
        let mounts = b"10 1 8:1 / / rw - ext4 /dev/test rw\n11 10 8:1 /home/repo /alias rw - ext4 /dev/test rw\n";
        assert_eq!(
            mount_resource_path(Path::new("/home/repo/src"), mounts).unwrap(),
            Path::new("/home/repo/src")
        );
        assert_eq!(
            mount_resource_path(Path::new("/alias/src"), mounts).unwrap(),
            Path::new("/home/repo/src")
        );
    }

    #[test]
    fn nested_mounts_are_rejected_and_escaped_names_are_decoded() {
        let mounts = b"10 1 8:1 / / rw - ext4 /dev/test rw\n11 10 8:1 /other /home/repo/vendor rw - ext4 /dev/test rw\n";
        assert!(mount_resource_path(Path::new("/home/repo"), mounts).is_err());
        assert_eq!(
            decode_mount_field(br"path\040with\134slash").unwrap(),
            b"path with\\slash"
        );
        assert!(decode_mount_field(br"path\777").is_err());
    }

    #[test]
    fn stacked_mountpoints_are_rejected_instead_of_guessing_which_mount_is_visible() {
        let mounts = b"10 1 8:1 / / rw - ext4 /dev/test rw\n11 10 8:1 /old /alias rw - ext4 /dev/test rw\n12 10 8:1 /new /alias rw - ext4 /dev/test rw\n";
        assert!(mount_resource_path(Path::new("/alias/repo"), mounts).is_err());
    }
}
