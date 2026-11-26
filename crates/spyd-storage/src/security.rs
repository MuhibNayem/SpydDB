//! Filesystem permissions for the store.
//!
//! The store keeps its data in a memory mapped file and its recovery log in a
//! directory of segment files. Both hold the same rows, so leaving them
//! readable by every account on the machine would expose the data to every
//! local user, and leaving the directories writable by others would allow a
//! local user to replace a segment or the data file with a file of their own.
//!
//! The store therefore creates its directories and files with owner-only
//! permissions and, in a production deployment, refuses to start when a path
//! that already exists is reachable by the group or by other users. Refusing
//! to start is the only safe response: a database that silently accepts
//! world-readable files gives the operator a guarantee that the data is
//! protected when it is not.

use std::fs::{File, OpenOptions};
use std::path::Path;

use spyd_core::error::SecurityError;
use spyd_core::{SpydError, SpydResult};

/// Permission bits that only the owner of a file may hold.
pub const PRIVATE_FILE_MODE: u32 = 0o600;

/// Permission bits that only the owner of a directory may hold.
pub const PRIVATE_DIRECTORY_MODE: u32 = 0o700;

/// The permission bits of a path, limited to the bits that carry meaning.
#[cfg(unix)]
fn permission_bits(metadata: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o777
}

/// The permission bits of a path on platforms that do not carry them.
#[cfg(not(unix))]
fn permission_bits(_metadata: &std::fs::Metadata) -> u32 {
    PRIVATE_FILE_MODE
}

/// Create a directory that only the owner can enter.
///
/// The mode is applied when the directory is created, so the directory is
/// never visible to other users even for the duration of the call.
pub fn create_private_directory(path: &Path) -> SpydResult<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);

    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(PRIVATE_DIRECTORY_MODE);
    }

    builder.create(path)?;
    Ok(())
}

/// Open a regular file without following a symbolic link at its leaf.
/// Use this for server-managed paths that must never read a special file.
pub fn open_regular_file(path: &Path) -> std::io::Result<File> {
    if !std::fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "expected a regular file",
        ));
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "expected a regular file",
        ));
    }
    Ok(file)
}

/// Open a file, creating it with owner-only permissions when it is missing.
pub fn open_private_file(path: &Path) -> SpydResult<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(PRIVATE_FILE_MODE);
    }

    Ok(options.open(path)?)
}

/// Disable core dumps for the process.
///
/// A core file can contain decrypted pages, keys, and query text. The database
/// disables them before it opens any data, so a later crash cannot write that
/// memory to disk. The call is process-wide and idempotent.
#[cfg(unix)]
pub fn disable_core_dumps() -> SpydResult<()> {
    let limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the pointer names a valid process limit structure for the
    // duration of the call, and setrlimit does not retain it.
    if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &limit) } != 0 {
        return Err(SpydError::Security(SecurityError::InsecurePermissions(
            format!(
                "core dumps cannot be disabled: {}",
                std::io::Error::last_os_error()
            ),
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn disable_core_dumps() -> SpydResult<()> {
    Ok(())
}

/// Lock all current and future process memory.
///
/// Used only when the operator explicitly requires it. A failure is fatal for
/// the open: a database that silently allows decrypted pages to reach swap is
/// not the database the configuration promised.
#[cfg(unix)]
pub fn lock_process_memory() -> SpydResult<()> {
    // SAFETY: mlockall changes process-wide limits only and retains no
    // pointers.
    if unsafe { libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE) } != 0 {
        return Err(SpydError::Security(SecurityError::InsecurePermissions(
            format!(
                "process memory cannot be locked: {}",
                std::io::Error::last_os_error()
            ),
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn lock_process_memory() -> SpydResult<()> {
    Err(SpydError::Security(SecurityError::InsecurePermissions(
        "locking process memory is not supported on this platform".to_owned(),
    )))
}

/// Lock a mapped or heap region so that it cannot be written to swap.
///
/// The operating system may reject the call when the memlock limit is too
/// small. Callers decide whether that is fatal for their deployment.
#[cfg(unix)]
pub fn lock_memory(pointer: *const u8, length: usize) -> SpydResult<()> {
    if length == 0 {
        return Ok(());
    }
    // SAFETY: the caller guarantees that the range is mapped and remains
    // mapped for the duration of the call.
    if unsafe { libc::mlock(pointer.cast(), length) } != 0 {
        return Err(SpydError::Security(SecurityError::InsecurePermissions(
            format!(
                "memory cannot be locked: {}",
                std::io::Error::last_os_error()
            ),
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn lock_memory(_pointer: *const u8, _length: usize) -> SpydResult<()> {
    Ok(())
}

#[cfg(unix)]
pub fn unlock_memory(pointer: *const u8, length: usize) {
    if length > 0 {
        // SAFETY: the range was locked by this process and is still mapped
        // when the caller invokes this.
        unsafe {
            libc::munlock(pointer.cast(), length);
        }
    }
}

#[cfg(not(unix))]
pub fn unlock_memory(_pointer: *const u8, _length: usize) {}

/// Flush dirty pages of a memory mapping to the file.
///
/// This is separate from `fsync`: an `fsync` of the descriptor does not
/// necessarily flush dirty mapped pages, and a backup copied from the file
/// would then miss them.
#[cfg(unix)]
pub fn sync_memory(pointer: *const u8, length: usize) -> SpydResult<()> {
    if length == 0 {
        return Ok(());
    }
    // SAFETY: the caller guarantees that the range is mapped and writable.
    if unsafe { libc::msync(pointer.cast_mut().cast(), length, libc::MS_SYNC) } != 0 {
        return Err(SpydError::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn sync_memory(_pointer: *const u8, _length: usize) -> SpydResult<()> {
    Ok(())
}

/// Name of the file whose lock marks a store as open.
pub const LOCK_FILE_NAME: &str = "LOCK";

/// Take the exclusive lock of the store in `directory`.
///
/// The lock belongs to the open file that is returned and is released when the
/// file is closed, including when the process dies, so a crash never leaves a
/// store locked. A second engine on the same store, in this process or in
/// another one, is refused instead of writing the same files as the first.
pub fn lock_store(directory: &Path) -> SpydResult<File> {
    let path = directory.join(LOCK_FILE_NAME);
    let file = open_private_file(&path)?;

    match file.try_lock() {
        Ok(()) => {
            log::info!(
                "the store at {} is locked by this engine",
                directory.display()
            );
            Ok(file)
        }
        Err(std::fs::TryLockError::WouldBlock) => {
            log::warn!(
                "the store at {} is already open in another engine",
                directory.display()
            );
            Err(SpydError::Storage(
                spyd_core::error::StorageError::StoreLocked(directory.display().to_string()),
            ))
        }
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Take the shared lock of the store in `directory`.
///
/// Readers hold the store in shared, so that they may share it with each
/// other, and a writer is kept out. A store that a writer holds cannot be read
/// at the same time: the writer changes the shape of the tree while it runs,
/// and a reader that walked the tree at the same time could reach a page that
/// the writer has already released and given to another part of the tree.
pub fn lock_store_shared(directory: &Path) -> SpydResult<File> {
    let path = directory.join(LOCK_FILE_NAME);

    // A reader must not need the permission to write in order to read. The
    // lock file of a store that already exists is opened read only, so a store
    // that sits on a filesystem that no longer accepts writes stays readable.
    // Only a store that has no lock file yet needs one to be created, which is
    // the one case in which the directory has to be writable.
    let file = match OpenOptions::new().read(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => open_private_file(&path)?,
        Err(error) => return Err(error.into()),
    };

    match file.try_lock_shared() {
        Ok(()) => {
            log::info!(
                "the store at {} is shared with this reader",
                directory.display()
            );
            Ok(file)
        }
        Err(std::fs::TryLockError::WouldBlock) => {
            log::warn!(
                "the store at {} is held by a writer, so it cannot be read",
                directory.display()
            );
            Err(SpydError::Storage(
                spyd_core::error::StorageError::StoreLocked(directory.display().to_string()),
            ))
        }
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Refuse to use a directory that the group or other users can reach.
pub fn ensure_private_directory(path: &Path) -> SpydResult<()> {
    let metadata = std::fs::metadata(path)?;
    let bits = permission_bits(&metadata);

    if bits & !PRIVATE_DIRECTORY_MODE != 0 {
        return Err(SpydError::Security(SecurityError::InsecurePermissions(
            format!(
                "directory {} is accessible to the group or to other users (mode {:04o})",
                path.display(),
                bits
            ),
        )));
    }

    Ok(())
}

/// Refuse to use a file that the group or other users can reach.
pub fn ensure_private_file(path: &Path) -> SpydResult<()> {
    let metadata = std::fs::metadata(path)?;
    let bits = permission_bits(&metadata);

    if bits & !PRIVATE_FILE_MODE != 0 {
        return Err(SpydError::Security(SecurityError::InsecurePermissions(
            format!(
                "file {} is accessible to the group or to other users (mode {:04o})",
                path.display(),
                bits
            ),
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[cfg(unix)]
    #[test]
    fn core_dumps_are_disabled() {
        disable_core_dumps().unwrap();
        let mut limit = libc::rlimit {
            rlim_cur: 1,
            rlim_max: 1,
        };
        // SAFETY: the pointer names a valid limit structure.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) }, 0);
        assert_eq!(limit.rlim_cur, 0);
    }

    #[test]
    fn test_a_private_directory_only_allows_its_owner() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("store");

        create_private_directory(&path).unwrap();

        ensure_private_directory(&path).unwrap();
    }

    #[test]
    fn test_a_directory_that_others_can_reach_is_refused() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("store");
        create_private_directory(&path).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(ensure_private_directory(&path).is_err());
        }
    }

    #[test]
    fn test_a_private_file_only_allows_its_owner() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");

        open_private_file(&path).unwrap();

        ensure_private_file(&path).unwrap();
    }

    #[test]
    fn test_a_file_that_others_can_read_is_refused() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("data.db");
        open_private_file(&path).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert!(ensure_private_file(&path).is_err());
        }
    }
}
