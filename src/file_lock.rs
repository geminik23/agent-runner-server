//! Process-owned locks for the service database and ownership records.

use std::fs::{File, TryLockError};

use crate::application::ServiceError;

pub(crate) struct FileLock {
    file: File,
    owner: Option<u32>,
}

impl FileLock {
    pub(crate) fn shared(file: File) -> Result<Self, ServiceError> {
        file.try_lock_shared()
            .map_err(|e| lock_error("shared", e))?;
        Ok(Self::acquired(file))
    }

    pub(crate) fn exclusive(file: File) -> Result<Self, ServiceError> {
        file.try_lock().map_err(|e| lock_error("exclusive", e))?;
        Ok(Self::acquired(file))
    }

    fn acquired(file: File) -> Self {
        Self {
            file,
            owner: Some(std::process::id()),
        }
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn release(mut self) -> Result<(), ServiceError> {
        self.unlock()
    }

    fn unlock(&mut self) -> Result<(), ServiceError> {
        let Some(owner) = self.owner.take() else {
            return Ok(());
        };
        // A fork copy shares the lock with the parent. Only the acquiring process may unlock it.
        if owner != std::process::id() {
            return Err(ServiceError::Unavailable);
        }
        #[cfg(test)]
        if FAIL_UNLOCK.replace(false) {
            return Err(ServiceError::Unavailable);
        }
        self.file.unlock().map_err(|_| ServiceError::Unavailable)
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        // Closing this descriptor alone need not release a lock shared with a fork or dup copy.
        let _ = self.unlock();
    }
}

fn lock_error(_mode: &str, error: TryLockError) -> ServiceError {
    #[cfg(test)]
    eprintln!("{_mode} lock failed: {error:?}");
    match error {
        TryLockError::WouldBlock => ServiceError::AlreadyRunning,
        TryLockError::Error(_) => ServiceError::Unavailable,
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static FAIL_UNLOCK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(test, target_os = "linux"))]
mod file_lock_ownership {
    use super::*;
    use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};

    #[test]
    fn unusable_descriptor_is_not_contention() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for acquire in [FileLock::shared, FileLock::exclusive] {
            let path_only = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_PATH)
                .open(file.path())
                .unwrap();
            assert!(matches!(acquire(path_only), Err(ServiceError::Unavailable)));
        }
    }

    #[test]
    fn failed_acquisition_and_failed_release_do_not_unlock_again() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let lock = FileLock::exclusive(file.reopen().unwrap()).unwrap();
        let copy = lock.file().try_clone().unwrap();
        FAIL_UNLOCK.set(true);
        assert!(matches!(
            FileLock::exclusive(file.reopen().unwrap()),
            Err(ServiceError::AlreadyRunning)
        ));
        assert!(matches!(lock.release(), Err(ServiceError::Unavailable)));
        // A second unlock in Drop would have released the retained copy's lock.
        assert!(matches!(
            file.as_file().try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        drop(copy);
    }
}
