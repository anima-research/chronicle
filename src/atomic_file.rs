//! Publish one metadata checkpoint without truncating its previous version.

use crate::error::Result;
use parking_lot::Mutex;
use same_file::Handle;
use sha2::{Digest, Sha256};
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

/// Starts the name of every staging file: a save writes one beside its
/// checkpoint and renames it over the checkpoint.
pub(crate) const STAGING_PREFIX: &str = ".chronicle-checkpoint-";

/// How many symbolic links a save follows to the file it replaces. Linux
/// bounds a path lookup the same way, failing with ELOOP.
const MAX_LINKS: usize = 40;

/// Remembers the last checkpoint this writer published, including one whose
/// directory it couldn't sync.
/// The serialized digest avoids a second in-memory copy of large field indexes.
/// File identity prevents a deleted/replaced checkpoint from being skipped.
#[derive(Debug, Default)]
pub(crate) struct Checkpoint {
    saved: Mutex<Option<SavedCheckpoint>>,
    /// Whether this writer has said that it saves without syncing its
    /// checkpoint's directory, which it may not open.
    unsynced_directory_reported: AtomicBool,
}

#[derive(Debug)]
struct SavedCheckpoint {
    path: PathBuf,
    digest: [u8; 32],
    /// The caller's count of changes to the saved value, if it gave one
    /// (`save_versioned`): the same count again means the same bytes.
    version: Option<u128>,
    identity: Handle,
    stamp: FileStamp,
}

impl SavedCheckpoint {
    /// Whether `path` names the file this save published, unchanged since.
    fn still_published(&self, path: &Path) -> bool {
        // A name that is no longer a regular file goes on to publish,
        // which refuses it. Opening a FIFO here would wait for a writer.
        self.path == path
            && fs::metadata(path).is_ok_and(|metadata| metadata.is_file())
            && Handle::from_path(path).is_ok_and(|current| {
                current == self.identity
                    && current
                        .as_file()
                        .metadata()
                        .and_then(FileStamp::read)
                        .ok()
                        .as_ref()
                        == Some(&self.stamp)
            })
    }
}

#[derive(Debug, PartialEq)]
struct FileStamp {
    len: u64,
    modified: SystemTime,
    #[cfg(unix)]
    changed: (i64, i64),
}

impl FileStamp {
    fn read(metadata: Metadata) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }
}

// A cloned manager owns a new checkpoint writer. It must establish durability
// itself rather than inherit another manager's publication acknowledgement.
impl Clone for Checkpoint {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl Checkpoint {
    /// Save `chunks` as the checkpoint at `path`, unless this writer last saved
    /// the same bytes there and the file is unchanged. A save whose directory
    /// couldn't be synced still counts, so a later save of the same bytes
    /// doesn't retry that sync.
    pub(crate) fn save(&self, path: &Path, chunks: &[&[u8]]) -> Result<()> {
        self.save_versioned(path, None, chunks)
    }

    /// Whether this writer's last save at `path` was of the value at
    /// `version` and the file it published is still there unchanged. A
    /// caller that counts the changes to its value asks this first and skips
    /// encoding a value it already saved: for a large field index, encoding
    /// and hashing the bytes cost far more than the write the digest skips.
    pub(crate) fn holds_version(&self, path: &Path, version: u128) -> bool {
        let saved = self.saved.lock();
        saved
            .as_ref()
            .is_some_and(|previous| previous.version == Some(version) && previous.still_published(path))
    }

    /// The length of the file this writer last saved at `path`, while that
    /// file is still there unchanged.
    pub(crate) fn saved_len(&self, path: &Path) -> Option<u64> {
        let saved = self.saved.lock();
        saved
            .as_ref()
            .filter(|previous| previous.still_published(path))
            .map(|previous| previous.stamp.len)
    }

    /// `save`, remembering that the bytes are the value at `version` (see
    /// `holds_version`). `None` remembers no version.
    pub(crate) fn save_versioned(
        &self,
        path: &Path,
        version: Option<u128>,
        chunks: &[&[u8]],
    ) -> Result<()> {
        self.save_with_version(path, version, chunks, || {
            let published = atomic_write(path, |file| {
                for chunk in chunks {
                    file.write_all(chunk)?;
                }
                Ok(())
            })?;
            if let Some(error) = published.unsynced_directory {
                if !self
                    .unsynced_directory_reported
                    .swap(true, Ordering::Relaxed)
                {
                    tracing::warn!(
                        path = %path.display(),
                        %error,
                        "saving this checkpoint without syncing its directory, which this \
                         process may not open: a power loss may roll the newest save back"
                    );
                }
            }
            Ok(published.file)
        })
    }

    #[cfg(test)]
    fn save_with(
        &self,
        path: &Path,
        chunks: &[&[u8]],
        publish: impl FnOnce() -> Result<File>,
    ) -> Result<()> {
        self.save_with_version(path, None, chunks, publish)
    }

    fn save_with_version(
        &self,
        path: &Path,
        version: Option<u128>,
        chunks: &[&[u8]],
        publish: impl FnOnce() -> Result<File>,
    ) -> Result<()> {
        let mut hash = Sha256::new();
        for chunk in chunks {
            hash.update(chunk);
        }
        let digest: [u8; 32] = hash.finalize().into();
        let mut saved = self.saved.lock();
        if let Some(previous) = saved.as_mut() {
            if previous.digest == digest && previous.still_published(path) {
                // The same bytes under another count: remember the newer one,
                // so the next `holds_version` of it skips the encoding.
                if version.is_some() {
                    previous.version = version;
                }
                return Ok(());
            }
        }

        // Clear BEFORE attempting publication: rename may succeed and then
        // directory sync fail. Retrying must run all barriers in that case.
        *saved = None;
        let file = publish()?;

        // Failure to obtain a cache identity is not a failed checkpoint: the
        // publication above has already happened. It just prevents skipping
        // the next save. Concurrent out-of-band file edits are not supported.
        if let Ok(identity) = Handle::from_file(file) {
            if let Ok(stamp) = identity.as_file().metadata().and_then(FileStamp::read) {
                *saved = Some(SavedCheckpoint {
                    path: path.to_owned(),
                    digest,
                    version,
                    identity,
                    stamp,
                });
            }
        }
        Ok(())
    }
}

/// A checkpoint `atomic_write` has published: its new file, still open, and
/// why its directory wasn't synced, if it wasn't.
#[derive(Debug)]
struct Published {
    file: File,
    unsynced_directory: Option<io::Error>,
}

/// Write a complete checkpoint beside its destination, sync it, then replace
/// the destination atomically. Readers see either the old file or the new one.
/// This is a per-file guarantee, not a transaction across metadata files.
///
/// Unix also syncs the directory, so the replacement survives a power loss.
/// Where the writer may not open the directory, the save goes without that
/// sync and says why in what it returns. Where the system doesn't sync
/// directories (EBADF or EINVAL from the sync), it goes without it silently.
/// Windows supports the file sync and atomic replacement, but has no portable
/// directory-sync equivalent here. Errors before replacement leave the old
/// checkpoint intact; a directory-sync error is returned after replacement.
///
/// A symbolic link at `path` is followed, as git follows one at a lockfile's
/// target, and the file it leads to is replaced in its own directory. The link
/// stays, and so does the volume it points to. On Unix a save refuses a target
/// that isn't a regular file, such as a device, which a rename would replace
/// for everyone using it.
///
/// The replacement is a new file, so any ACL it has comes from its directory's
/// defaults, as for any new file there. On Unix it takes the old file's owner
/// and group as far as the writer may set them, and its mode, less setuid
/// where it couldn't take the owner, and less setgid and the group's bits
/// where it couldn't take the group.
///
/// A save that fails before the rename removes its staging file. A process
/// killed before then leaves it behind. Loaders only open the final names, and
/// the next `Store::open` removes the ones in the store directory.
fn atomic_write(path: &Path, write: impl FnOnce(&mut File) -> Result<()>) -> Result<Published> {
    #[cfg(unix)]
    let named = path;
    let path = resolve_links(path)?;
    // A bare relative filename has an empty parent, which means the current
    // directory rather than a directory that can be opened by its empty name.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));

    #[cfg(unix)]
    let (directory, unsynced_directory) = match File::open(parent) {
        Ok(directory) => (Some(directory), None),
        Err(error) if directory_open_refused(&error) => (
            None,
            Some(io::Error::new(
                error.kind(),
                format!(
                    "cannot open checkpoint directory {} to sync it: {error}",
                    parent.display()
                ),
            )),
        ),
        Err(error) => return Err(error.into()),
    };
    #[cfg(not(unix))]
    let unsynced_directory = None;

    #[cfg(unix)]
    let previous = match fs::metadata(&path) {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    #[cfg(unix)]
    if previous.as_ref().is_some_and(|previous| !previous.is_file()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "cannot save checkpoint {}: {} isn't a regular file, so nothing was \
                 written; make the checkpoint a regular file, or a link to one",
                named.display(),
                path.display()
            ),
        )
        .into());
    }

    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    // A first checkpoint gets File::create's mode, 0666 less the umask. A
    // replacement stays private until it takes the old file's mode.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(
        &mut options,
        if previous.is_some() { 0o600 } else { 0o666 },
    );
    let mut temporary = tempfile::Builder::new()
        .prefix(STAGING_PREFIX)
        .make_in(parent, |name| options.open(name))?;

    write(temporary.as_file_mut())?;
    #[cfg(unix)]
    if let Some(previous) = &previous {
        use std::os::unix::fs::MetadataExt;
        carry_over(
            temporary.as_file(),
            previous.uid(),
            previous.gid(),
            previous.mode(),
        )?;
    }
    temporary.as_file().sync_all()?;

    // std's rename converts long Windows paths, which tempfile's persist
    // passes to MoveFileExW unconverted. If the rename fails, dropping
    // `staging` deletes whatever is at the staging name. A rename that took
    // effect despite reporting an error has moved the file off that name, so
    // the cleanup can't reach a published checkpoint. `file` stays open
    // across the rename, which Windows allows because std opens every file
    // sharing delete access.
    let (file, mut staging) = temporary.into_parts();
    fs::rename(&staging, &path).map_err(|error| {
        // The OS error alone names neither the file nor the step, and this is
        // where a single-file bind mount or a sticky directory refuses a save.
        io::Error::new(
            error.kind(),
            format!(
                "cannot rename the new checkpoint over {}: {error}",
                path.display()
            ),
        )
    })?;
    staging.disable_cleanup(true);

    #[cfg(unix)]
    if let Some(directory) = &directory {
        sync_directory(directory).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "the new checkpoint {} is in place, but syncing its directory {} \
                     failed: {error}",
                    path.display(),
                    parent.display()
                ),
            )
        })?;
    }

    Ok(Published {
        file,
        unsynced_directory,
    })
}

/// The file a save replaces: `path` itself, or where the symbolic links at
/// `path` lead, whether or not that file exists yet.
fn resolve_links(path: &Path) -> io::Result<PathBuf> {
    let mut target = path.to_owned();
    let mut followed = 0;
    loop {
        match fs::symlink_metadata(&target) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                if followed == MAX_LINKS {
                    return Err(io::Error::new(
                        io::ErrorKind::Other,
                        format!(
                            "checkpoint {} leads through more than {MAX_LINKS} symbolic links",
                            path.display()
                        ),
                    ));
                }
                followed += 1;
                // A relative link is resolved from the directory holding it.
                let link = fs::read_link(&target)?;
                target = target.parent().unwrap_or(Path::new("")).join(link);
            }
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => return Ok(target),
        }
    }
}

/// Give a replacement the old file's owner and group, as far as the writer
/// may set them, and then its mode, less setuid where the owner didn't carry
/// over and less setgid and the group's bits where the group didn't. Each is
/// changed only where it differs, so a filesystem that reports one owner and
/// mode for every file is never asked to change them.
#[cfg(unix)]
fn carry_over(file: &File, uid: u32, gid: u32, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mut staged = file.metadata()?;
    if (staged.uid(), staged.gid()) != (uid, gid) {
        restore_owner(file, uid, gid)?;
        staged = file.metadata()?;
    }
    // Setuid runs a file as its owner, so it's kept only where the owner
    // carried over. The group class bits and setgid were granted to the old
    // group, so where the group didn't carry over, the group the file has
    // instead gets none of them. cp keeps the group bits, and drops every
    // special bit whenever it can't set both ids (coreutils copy.c, after
    // set_owner); cp makes a copy, where this replaces a file in place.
    let mut mode = mode & 0o7777;
    if staged.uid() != uid {
        mode &= !(libc::S_ISUID as u32);
    }
    if staged.gid() != gid {
        mode &= !(libc::S_ISGID as u32 | 0o070);
    }
    if staged.mode() & 0o7777 != mode {
        file.set_permissions(fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

/// Set a replacement's owner and group, or else its group alone, as cp does.
/// The errors cp's `chown_failure_ok` accepts mean the writer may not keep
/// ownership, and the file stays the writer's: EPERM without the privilege,
/// EINVAL for an id this user namespace doesn't map, and EACCES, which Linux
/// CIFS returns instead of EPERM (https://bugs.gnu.org/65599). Any other
/// error fails the save.
#[cfg(unix)]
fn restore_owner(file: &File, uid: u32, gid: u32) -> io::Result<()> {
    use std::os::unix::fs::fchown;
    match fchown(file, Some(uid), Some(gid)) {
        Err(error) if ownership_refused(&error) => match fchown(file, None, Some(gid)) {
            Err(error) if ownership_refused(&error) => Ok(()),
            other => other,
        },
        other => other,
    }
}

/// Whether a failed fchown means the writer may not keep ownership, as
/// coreutils' `chown_failure_ok` reads it, rather than that the save failed.
#[cfg(unix)]
fn ownership_refused(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EPERM | libc::EINVAL | libc::EACCES)
    )
}

/// Sync the directory a checkpoint was renamed in, so that the rename
/// survives a power loss.
#[cfg(unix)]
fn sync_directory(directory: &File) -> io::Result<()> {
    match directory.sync_all() {
        Err(error) if directory_sync_refused(&error) => Ok(()),
        other => other,
    }
}

/// Whether a failed directory sync means the system doesn't sync
/// directories. PostgreSQL reads EBADF and EINVAL that way ("Some OSes don't
/// allow us to fsync directories at all", src/backend/storage/file/fd.c,
/// fsync_fname_ext). A save there goes without the directory sync, as saves
/// went when they rewrote checkpoints in place.
#[cfg(unix)]
fn directory_sync_refused(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EBADF | libc::EINVAL))
}

/// Whether failing to open a checkpoint's directory means the writer may not
/// open it, as in a directory it can write but not read, rather than that the
/// save failed. A save there goes without the directory sync: PostgreSQL's
/// fsync_fname_ext returns success when opening a directory fails with
/// EACCES (src/backend/storage/file/fd.c), and SQLite's unixSync goes on
/// when it can't open the directory (src/os_unix.c).
#[cfg(unix)]
fn directory_open_refused(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EACCES | libc::EPERM))
}

#[cfg(unix)]
pub(crate) fn sync_directory_at(directory: &Path) -> io::Result<()> {
    match File::open(directory) {
        Ok(directory) => sync_directory(&directory),
        Err(error) if directory_open_refused(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

// Windows has no portable directory sync, and checkpoint saves go without it
// there too.
#[cfg(not(unix))]
pub(crate) fn sync_directory_at(_directory: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) fn sync_directory_at_unflushed(directory: &Path) -> io::Result<()> {
    match File::open(directory) {
        Ok(directory) => sync_directory_unflushed(&directory),
        Err(error) if directory_open_refused(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(not(unix))]
pub(crate) fn sync_directory_at_unflushed(_directory: &Path) -> io::Result<()> {
    Ok(())
}

// On Apple targets std's sync_all is fcntl(F_FULLFSYNC), which asks the drive
// to write back its whole cache. fsync(2) moves a directory's changes to the
// drive without that, and Devices::flush then flushes each drive once.
#[cfg(target_vendor = "apple")]
fn sync_directory_unflushed(directory: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    retried(|| unsafe { libc::fsync(directory.as_raw_fd()) })
}

#[cfg(target_vendor = "apple")]
fn retried(call: impl Fn() -> libc::c_int) -> io::Result<()> {
    loop {
        if call() != -1 {
            return Ok(());
        }
        match io::Error::last_os_error() {
            error if error.kind() == io::ErrorKind::Interrupted => {}
            error if directory_sync_refused(&error) => return Ok(()),
            error => return Err(error),
        }
    }
}

#[cfg(all(unix, not(target_vendor = "apple")))]
fn sync_directory_unflushed(directory: &File) -> io::Result<()> {
    sync_directory(directory)
}

#[cfg(target_vendor = "apple")]
fn flush_device_of(directory: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let directory = match File::open(directory) {
        Ok(directory) => directory,
        Err(error) if directory_open_refused(&error) => return Ok(()),
        Err(error) => return Err(error),
    };
    retried(|| unsafe { libc::fcntl(directory.as_raw_fd(), libc::F_FULLFSYNC) })
}

#[cfg(not(target_vendor = "apple"))]
fn flush_device_of(_directory: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
thread_local! {
    static FLUSHED: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
pub(crate) fn flushed_devices() -> Vec<PathBuf> {
    FLUSHED.with(|flushed| flushed.take())
}

#[derive(Default)]
pub(crate) struct Devices {
    devices: Vec<(u64, PathBuf)>,
    #[cfg(test)]
    pub(crate) noted: Vec<PathBuf>,
}

impl Devices {
    #[cfg(unix)]
    pub(crate) fn note(&mut self, directory: &Path) -> io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let device = fs::metadata(directory)?.dev();
        #[cfg(test)]
        self.noted.push(directory.to_owned());
        if !self.devices.iter().any(|(each, _)| *each == device) {
            self.devices.push((device, directory.to_owned()));
        }
        Ok(())
    }

    #[cfg(not(unix))]
    pub(crate) fn note(&mut self, _directory: &Path) -> io::Result<()> {
        Ok(())
    }

    pub(crate) fn flush(&self) -> std::result::Result<(), (PathBuf, io::Error)> {
        for (_, directory) in &self.devices {
            #[cfg(test)]
            FLUSHED.with(|flushed| flushed.borrow_mut().push(directory.clone()));
            flush_device_of(directory).map_err(|error| (directory.clone(), error))?;
        }
        Ok(())
    }
}

/// Sync the directory a save of the checkpoint at `path` renames into: the
/// one holding the file its symbolic links lead to, as `atomic_write` finds
/// it, or `path`'s own where it is no link. An error names that directory.
#[cfg(unix)]
pub(crate) fn sync_directory_of(path: &Path) -> io::Result<()> {
    let target = resolve_links(path)?;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_owned();
    sync_directory_at(&parent).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("cannot sync {}, the directory holding {}: {error}", parent.display(), target.display()),
        )
    })
}

/// Remove the staging files that interrupted saves left in the store
/// directory. The caller holds the store lock, so no save of this store is in
/// progress, and nothing reads them. One that can't be removed is reported
/// and left, and so are all of them in a directory this process can't list,
/// such as one it may write but not read. A linked checkpoint's stage is
/// written beside the file the link leads to, which may lie outside this
/// directory. Another store whose checkpoint links into this directory stages
/// here outside this lock, and a save of it whose stage this removes fails,
/// leaving its checkpoint as it was.
pub(crate) fn remove_staging_files(directory: &Path) {
    remove_files_staged_as(directory, STAGING_PREFIX, "checkpoint", "save");
}

pub(crate) fn remove_files_staged_as(directory: &Path, prefix: &str, what: &str, by: &str) {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(
                directory = %directory.display(),
                %error,
                "could not look for {what} staging files left by interrupted {by}s"
            );
            return;
        }
    };
    for entry in entries.flatten() {
        let staged = entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_bytes());
        if !staged || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        let path = entry.path();
        match fs::remove_file(&path) {
            Ok(()) => tracing::warn!(
                path = %path.display(),
                "removed a {what} staging file left by an interrupted {by}"
            ),
            Err(error) => tracing::warn!(
                path = %path.display(),
                %error,
                "could not remove a {what} staging file left by an interrupted {by}"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::process::Command;
    use tempfile::TempDir;

    #[test]
    fn unchanged_checkpoint_skips_publication_but_changed_bytes_replace_it() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let checkpoint = Checkpoint::default();
        checkpoint.save(&path, &[b"old", b" bytes"]).unwrap();
        let before = Handle::from_path(&path).unwrap();
        let stamp = FileStamp::read(before.as_file().metadata().unwrap()).unwrap();

        checkpoint
            .save_with(&path, &[b"old bytes"], || {
                panic!("unchanged durable checkpoint must not publish");
            })
            .unwrap();
        assert_eq!(Handle::from_path(&path).unwrap(), before);
        assert_eq!(
            FileStamp::read(fs::metadata(&path).unwrap()).unwrap(),
            stamp
        );

        checkpoint.save(&path, &[b"new bytes"]).unwrap();
        assert_ne!(Handle::from_path(&path).unwrap(), before);
        assert_eq!(fs::read(&path).unwrap(), b"new bytes");
    }

    #[test]
    fn a_version_is_held_only_while_its_file_is_unchanged() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state-indexes.bin");
        let checkpoint = Checkpoint::default();
        assert!(!checkpoint.holds_version(&path, 1));
        checkpoint.save_versioned(&path, Some(1), &[b"one"]).unwrap();
        assert!(checkpoint.holds_version(&path, 1));
        assert!(!checkpoint.holds_version(&path, 2), "another count is another value");
        assert!(!checkpoint.holds_version(&dir.path().join("other.bin"), 1));

        // The same bytes under a newer count: no publication, and the newer
        // count is held from then on.
        let before = Handle::from_path(&path).unwrap();
        checkpoint
            .save_with_version(&path, Some(2), &[b"one"], || {
                panic!("unchanged bytes must not publish");
            })
            .unwrap();
        assert_eq!(Handle::from_path(&path).unwrap(), before);
        assert!(checkpoint.holds_version(&path, 2));

        // A plain save of other bytes forgets the count.
        checkpoint.save(&path, &[b"two"]).unwrap();
        assert!(!checkpoint.holds_version(&path, 2));

        checkpoint.save_versioned(&path, Some(3), &[b"three"]).unwrap();
        fs::write(&path, b"edited").unwrap();
        assert!(!checkpoint.holds_version(&path, 3), "a file changed under it");
        checkpoint.save_versioned(&path, Some(3), &[b"three"]).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"three");
        fs::remove_file(&path).unwrap();
        assert!(!checkpoint.holds_version(&path, 3), "a removed file");

        // A failed publication holds nothing, so the next save of the same
        // count publishes.
        checkpoint.save_versioned(&path, Some(4), &[b"four"]).unwrap();
        let failed = checkpoint.save_with_version(&path, Some(5), &[b"five"], || {
            Err(io::Error::new(io::ErrorKind::Other, "publication failed").into())
        });
        assert!(failed.is_err());
        assert!(!checkpoint.holds_version(&path, 4));
        assert!(!checkpoint.holds_version(&path, 5));
        assert!(checkpoint.clone().saved.lock().is_none(), "a clone holds no version");
    }

    #[test]
    fn failed_publication_invalidates_prior_acknowledgement() {
        for replace_first in [false, true] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("state.bin");
            let checkpoint = Checkpoint::default();
            checkpoint.save(&path, &[b"old"]).unwrap();
            let result = checkpoint.save_with(&path, &[b"new"], || {
                if replace_first {
                    // Model an error after rename, such as failed directory sync.
                    // The caller must not infer success from the new file's bytes.
                    atomic_write(&path, |file| Ok(file.write_all(b"new")?))?;
                }
                Err(io::Error::new(io::ErrorKind::Other, "publication failed").into())
            });
            assert!(result.is_err());
            assert!(checkpoint.saved.lock().is_none());
            let current = Handle::from_path(&path).unwrap();
            let bytes: &[u8] = if replace_first { b"new" } else { b"old" };

            // Even equal on-disk content must be republished after the error.
            checkpoint.save(&path, &[bytes]).unwrap();
            assert_ne!(Handle::from_path(&path).unwrap(), current);
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn missing_replaced_and_modified_destinations_are_repaired() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let checkpoint = Checkpoint::default();
        checkpoint.save(&path, &[b"expected"]).unwrap();

        atomic_write(&path, |file| Ok(file.write_all(b"replaced")?)).unwrap();
        checkpoint.save(&path, &[b"expected"]).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"expected");

        fs::write(&path, b"short").unwrap();
        checkpoint.save(&path, &[b"expected"]).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"expected");

        fs::remove_file(&path).unwrap();
        checkpoint.save(&path, &[b"expected"]).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"expected");
    }

    #[test]
    fn another_path_or_writer_must_establish_its_own_durability() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let alias = dir.path().join("alias.bin");
        let checkpoint = Checkpoint::default();
        checkpoint.save(&path, &[b"same"]).unwrap();
        let original = Handle::from_path(&path).unwrap();

        // A second hard-link name has not had its directory entry synced by us.
        fs::hard_link(&path, &alias).unwrap();
        checkpoint.save(&alias, &[b"same"]).unwrap();
        assert_ne!(Handle::from_path(&alias).unwrap(), original);

        let before = Handle::from_path(&alias).unwrap();
        checkpoint.clone().save(&alias, &[b"same"]).unwrap();
        assert_ne!(Handle::from_path(&alias).unwrap(), before);
        let before = Handle::from_path(&alias).unwrap();
        Checkpoint::default().save(&alias, &[b"same"]).unwrap();
        assert_ne!(Handle::from_path(&alias).unwrap(), before);
    }

    #[cfg(unix)]
    #[test]
    fn devices_flush_each_device_once() {
        let dir = TempDir::new().unwrap();
        let inner = dir.path().join("inner");
        fs::create_dir(&inner).unwrap();
        let mut devices = Devices::default();
        devices.note(dir.path()).unwrap();
        devices.note(&inner).unwrap();
        flushed_devices();
        devices.flush().unwrap();
        assert_eq!(flushed_devices(), [dir.path().to_owned()]);
    }

    // A directory the writer can write and search but not read, as at mode
    // 0300, is saved in without its sync, and each writer says so once.
    #[cfg(unix)]
    #[test]
    fn unreadable_directory_is_saved_without_its_sync() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let checkpoint = Checkpoint::default();
        checkpoint.save(&path, &[b"previous checkpoint"]).unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o300)).unwrap();
        // Restore even after an assertion failure, so TempDir can clean up.
        struct Restore<'a>(&'a Path);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                fs::set_permissions(self.0, fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let _restore = Restore(dir.path());
        if File::open(dir.path()).is_ok() {
            eprintln!("directory access checks bypassed by this user; permission probe skipped");
            return;
        }
        let log = logged(|| {
            checkpoint.save(&path, &[b"second"]).unwrap();
            checkpoint.save(&path, &[b"third"]).unwrap();
            // The save that went without the directory sync still counts, so
            // the same bytes again aren't published again.
            let published = fs::metadata(&path).unwrap().ino();
            checkpoint.save(&path, &[b"third"]).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().ino(), published);
        });
        assert_eq!(fs::read(&path).unwrap(), b"third");
        assert_eq!(
            log.matches("without syncing its directory").count(),
            1,
            "{log}"
        );
        assert!(log.contains(&format!("path={}", path.display())), "{log}");
        assert!(
            log.contains(&format!(
                "cannot open checkpoint directory {}",
                dir.path().display()
            )),
            "{log}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_a_refused_directory_open_is_passed_over() {
        for errno in [libc::EACCES, libc::EPERM] {
            assert!(
                directory_open_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
        for errno in [libc::ENOENT, libc::ENOTDIR, libc::EIO] {
            assert!(
                !directory_open_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
    }

    /// What `f` logs through `tracing` on this thread.
    #[cfg(unix)]
    fn logged(f: impl FnOnce()) -> String {
        #[derive(Clone, Default)]
        struct Buffer(std::sync::Arc<Mutex<Vec<u8>>>);
        impl Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let bytes = buffer.0.lock().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn partial_write_error_preserves_previous_checkpoint() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"complete previous checkpoint").unwrap();

        let result = atomic_write(&path, |file| {
            file.write_all(b"partial")?;
            assert_eq!(fs::read(&path)?, b"complete previous checkpoint");
            Err(io::Error::new(io::ErrorKind::Other, "injected write failure").into())
        });

        assert!(result.is_err());
        assert_eq!(fs::read(&path).unwrap(), b"complete previous checkpoint");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn failed_first_write_leaves_no_checkpoint() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let result = atomic_write(&path, |file| {
            file.write_all(b"partial")?;
            Err(io::Error::new(io::ErrorKind::Other, "injected write failure").into())
        });
        assert!(result.is_err());
        assert!(!path.exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn replacement_keeps_old_open_file_intact() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("branches.bin");
        atomic_write(&path, |file| Ok(file.write_all(b"old checkpoint")?)).unwrap();
        let mut old_file = File::open(&path).unwrap();

        atomic_write(&path, |file| Ok(file.write_all(b"new")?)).unwrap();

        let mut old_bytes = Vec::new();
        old_file.read_to_end(&mut old_bytes).unwrap();
        assert_eq!(old_bytes, b"old checkpoint");
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn replacement_failure_is_reported_and_cleans_temporary_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"old checkpoint").unwrap();
        // A directory takes the checkpoint's place after the check Unix makes
        // of it, so on every platform the rename itself fails.
        let result = atomic_write(&path, |file| {
            fs::remove_file(&path)?;
            fs::create_dir(&path)?;
            Ok(file.write_all(b"checkpoint")?)
        });
        match result {
            Err(crate::StoreError::Io(error)) => assert!(
                error.to_string().contains(&format!(
                    "cannot rename the new checkpoint over {}",
                    path.display()
                )),
                "{error}"
            ),
            other => panic!("expected the rename to fail, got {other:?}"),
        }
        assert!(path.is_dir());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn first_checkpoint_uses_normal_creation_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let ordinary = dir.path().join("ordinary");
        File::create(&ordinary).unwrap();
        let path = dir.path().join("state.bin");
        atomic_write(&path, |file| Ok(file.write_all(b"checkpoint")?)).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            fs::metadata(&ordinary).unwrap().permissions().mode() & 0o777,
        );
    }

    #[cfg(unix)]
    #[test]
    fn replacement_preserves_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        atomic_write(&path, |file| Ok(file.write_all(b"new")?)).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    // A rename needs the directory's write permission, not the file's, so a
    // read-only checkpoint no longer stops a save.
    #[cfg(unix)]
    #[test]
    fn read_only_checkpoint_is_replaced() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
        atomic_write(&path, |file| Ok(file.write_all(b"new")?)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o444
        );
    }

    // A private store's checkpoint must not be readable by others while its
    // replacement is written: anyone who opened the stage then could read it.
    #[cfg(unix)]
    #[test]
    fn replacement_stays_private_while_written() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        atomic_write(&path, |file| {
            let mode = file.metadata()?.permissions().mode();
            assert_eq!(mode & 0o077, 0, "stage mode {mode:o} grants others access");
            Ok(file.write_all(b"new")?)
        })
        .unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    fn ids() -> (u32, Vec<u32>) {
        // SAFETY: getgroups writes at most `len` ids into a buffer of that size.
        let euid = unsafe { libc::geteuid() };
        let len = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        let mut groups = vec![0; len.max(0) as usize];
        let len = unsafe { libc::getgroups(len, groups.as_mut_ptr()) };
        groups.truncate(len.max(0) as usize);
        groups.push(unsafe { libc::getegid() });
        (euid, groups.into_iter().map(|gid| gid as u32).collect())
    }

    // Whether this account may give its file the group `gid`. Membership alone
    // doesn't decide that everywhere (CAP_CHOWN, macOS's implicit groups).
    #[cfg(unix)]
    fn may_set_group(dir: &Path, gid: u32) -> bool {
        let probe = File::create(dir.join("probe")).unwrap();
        std::os::unix::fs::fchown(&probe, None, Some(gid)).is_ok()
    }

    // A writer that may not take on the old owner or group keeps the file as
    // its own. Neither setuid nor setgid carries over to an id it wasn't set
    // for, and the group the file keeps gets none of the old group's access.
    #[cfg(unix)]
    #[test]
    fn ownership_the_writer_may_not_set_is_left_and_what_it_granted_dropped() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let (euid, groups) = ids();
        if euid == 0 {
            eprintln!("running as root, which may set any owner; probe skipped");
            return;
        }
        let dir = TempDir::new().unwrap();
        let Some(foreign) = (0..4096)
            .filter(|gid| !groups.contains(gid))
            .find(|&gid| !may_set_group(dir.path(), gid))
        else {
            eprintln!("this account may set every group it was tried with; probe skipped");
            return;
        };
        let file = File::create(dir.path().join("stage")).unwrap();
        let before = file.metadata().unwrap();
        carry_over(&file, 0, foreign, 0o6664).unwrap();
        let after = file.metadata().unwrap();
        assert_eq!((after.uid(), after.gid()), (before.uid(), before.gid()));
        assert_eq!(after.permissions().mode() & 0o7777, 0o604);
    }

    // Where both ids carry over, so does everything the mode grants them.
    #[cfg(unix)]
    #[test]
    fn special_bits_survive_where_both_ids_carry_over() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = TempDir::new().unwrap();
        let file = File::create(dir.path().join("stage")).unwrap();
        let ids = file.metadata().unwrap();
        carry_over(&file, ids.uid(), ids.gid(), 0o6640).unwrap();
        assert_eq!(
            file.metadata().unwrap().permissions().mode() & 0o7777,
            0o6640
        );
    }

    // A file whose owner, group and mode already match isn't asked to change
    // them, which a filesystem reporting one owner and mode for every file
    // may refuse. Changing either, even to the same values, sets the ctime.
    #[cfg(unix)]
    #[test]
    fn matching_owner_and_mode_are_left_alone() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = TempDir::new().unwrap();
        let file = File::create(dir.path().join("stage")).unwrap();
        file.set_permissions(fs::Permissions::from_mode(0o640))
            .unwrap();
        let before = file.metadata().unwrap();
        // Past the coarse clock tick that ctime is stamped from.
        std::thread::sleep(std::time::Duration::from_millis(50));
        carry_over(&file, before.uid(), before.gid(), before.mode()).unwrap();
        let after = file.metadata().unwrap();
        assert_eq!(
            (after.ctime(), after.ctime_nsec()),
            (before.ctime(), before.ctime_nsec())
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_the_refusals_cp_accepts_leave_ownership_to_the_writer() {
        for errno in [libc::EPERM, libc::EINVAL, libc::EACCES] {
            assert!(
                ownership_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
        for errno in [libc::EIO, libc::ENOSPC] {
            assert!(
                !ownership_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
    }

    // Linux answers an fsync of /dev/null with EINVAL, as a system that
    // doesn't sync directories answers a directory's, so this reaches the
    // pass-over itself.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_directory_sync_the_system_refuses_is_passed_over() {
        let null = File::open("/dev/null").unwrap();
        let refused = null.sync_all().unwrap_err();
        assert_eq!(refused.raw_os_error(), Some(libc::EINVAL), "{refused}");
        sync_directory(&null).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn only_a_refused_directory_sync_is_passed_over() {
        for errno in [libc::EBADF, libc::EINVAL] {
            assert!(
                directory_sync_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
        for errno in [libc::EIO, libc::ENOSPC] {
            assert!(
                !directory_sync_refused(&io::Error::from_raw_os_error(errno)),
                "{errno}"
            );
        }
    }

    // Where the writer may set the old group, the group carries over even
    // though the owner can't, and so does setgid, which runs as that group.
    #[cfg(unix)]
    #[test]
    fn group_carries_over_when_the_owner_cannot() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let (euid, groups) = ids();
        if euid == 0 {
            eprintln!("running as root, which may set any owner; probe skipped");
            return;
        }
        let dir = TempDir::new().unwrap();
        let file = File::create(dir.path().join("stage")).unwrap();
        let current = file.metadata().unwrap().gid();
        let Some(other) = groups
            .into_iter()
            .find(|&gid| gid != current && may_set_group(dir.path(), gid))
        else {
            eprintln!("this account may set no group but its file's own; probe skipped");
            return;
        };
        carry_over(&file, 0, other, 0o6640).unwrap();
        let after = file.metadata().unwrap();
        assert_eq!((after.uid(), after.gid()), (euid, other));
        assert_eq!(after.permissions().mode() & 0o7777, 0o2640);
    }

    #[cfg(unix)]
    #[test]
    fn linked_checkpoint_is_replaced_where_its_links_lead() {
        use std::os::unix::fs::symlink;
        let store = TempDir::new().unwrap();
        let volume = TempDir::new().unwrap();
        let path = store.path().join("state.bin");
        let target = volume.path().join("state.bin");
        // A relative link to an absolute one, before the target exists.
        symlink("hop", &path).unwrap();
        symlink(&target, store.path().join("hop")).unwrap();

        for bytes in [b"first".as_slice(), b"second".as_slice()] {
            atomic_write(&path, |file| {
                // The stage is written beside the target, not the link.
                assert_eq!(staged(volume.path()), 1);
                assert_eq!(staged(store.path()), 0);
                Ok(file.write_all(bytes)?)
            })
            .unwrap();
            assert_eq!(fs::read(&target).unwrap(), bytes);
            assert_eq!(fs::read_link(&path).unwrap(), Path::new("hop"));
            assert_eq!(fs::read_link(store.path().join("hop")).unwrap(), target);
            assert_eq!(fs::read_dir(store.path()).unwrap().count(), 2);
            assert_eq!(fs::read_dir(volume.path()).unwrap().count(), 1);
        }
    }

    #[cfg(unix)]
    #[test]
    fn target_that_is_not_a_regular_file_fails_the_save() {
        use std::os::unix::fs::{symlink, FileTypeExt};
        let store = TempDir::new().unwrap();
        let elsewhere = TempDir::new().unwrap();
        let fifo = elsewhere.path().join("fifo");
        let name = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let linked = store.path().join("state-indexes.bin");
        symlink(&fifo, &linked).unwrap();
        let directory = store.path().join("state.bin");
        fs::create_dir(&directory).unwrap();

        for path in [&linked, &directory] {
            let result = atomic_write(path, |_| {
                panic!("a target that isn't a regular file must fail before writing")
            });
            match result {
                Err(crate::StoreError::Io(error)) => {
                    assert!(error.to_string().contains("isn't a regular file"), "{error}")
                }
                other => panic!("expected the save to refuse {path:?}, got {other:?}"),
            }
        }
        assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());
        assert_eq!(fs::read_dir(elsewhere.path()).unwrap().count(), 1);
        assert!(directory.is_dir());
        assert_eq!(fs::read_dir(store.path()).unwrap().count(), 2);
    }

    // A name that stops being a regular file after a save is refused when the
    // same bytes are saved again, rather than opened for the unchanged-bytes
    // check: opening a FIFO for reading waits for a writer.
    #[cfg(unix)]
    #[test]
    fn same_bytes_over_a_name_that_became_a_fifo_are_refused_without_waiting() {
        use std::os::unix::fs::{symlink, FileTypeExt, OpenOptionsExt};
        use std::sync::{mpsc, Arc};
        let store = TempDir::new().unwrap();
        let elsewhere = TempDir::new().unwrap();
        let path = store.path().join("state-indexes.bin");
        let checkpoint = Arc::new(Checkpoint::default());
        checkpoint.save(&path, &[b"index"]).unwrap();
        let fifo = elsewhere.path().join("fifo");
        let name = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        fs::remove_file(&path).unwrap();
        symlink(&fifo, &path).unwrap();

        let (sent, received) = mpsc::channel();
        let (saver, target) = (Arc::clone(&checkpoint), path.clone());
        std::thread::spawn(move || {
            let result = saver.save(&target, &[b"index"]).map_err(|e| e.to_string());
            sent.send(result).unwrap();
        });
        // Far above what the save takes; it only bounds a save that waits.
        let result = match received.recv_timeout(std::time::Duration::from_secs(30)) {
            Ok(result) => result,
            Err(_) => {
                // Release a save waiting in the FIFO's open before failing.
                let _ = OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&fifo);
                panic!("the save of the same bytes waited on the FIFO");
            }
        };
        let error = result.expect_err("a FIFO at the checkpoint's name must be refused");
        assert!(error.contains("isn't a regular file"), "{error}");
        assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());
    }

    #[cfg(unix)]
    #[test]
    fn link_cycle_fails_the_save() {
        use std::os::unix::fs::symlink;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        symlink("loop", &path).unwrap();
        symlink("state.bin", dir.path().join("loop")).unwrap();
        let result = atomic_write(&path, |_| panic!("a looping path must fail before writing"));
        assert_link_bound(result);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    // Linux follows forty links in a path and refuses the forty-first.
    #[cfg(unix)]
    #[test]
    fn forty_links_are_followed_and_a_forty_first_is_refused() {
        use std::os::unix::fs::symlink;
        let dir = TempDir::new().unwrap();
        // link0 -> link1 -> ... -> link39 -> state.bin
        let mut next = PathBuf::from("state.bin");
        for n in (0..MAX_LINKS).rev() {
            symlink(&next, dir.path().join(format!("link{n}"))).unwrap();
            next = PathBuf::from(format!("link{n}"));
        }
        atomic_write(&dir.path().join("link0"), |file| {
            Ok(file.write_all(b"forty")?)
        })
        .unwrap();
        assert_eq!(fs::read(dir.path().join("state.bin")).unwrap(), b"forty");

        let path = dir.path().join("one-more");
        symlink("link0", &path).unwrap();
        let result = atomic_write(&path, |_| {
            panic!("forty-one links must fail before writing")
        });
        assert_link_bound(result);
        assert_eq!(fs::read(dir.path().join("state.bin")).unwrap(), b"forty");
    }

    #[cfg(unix)]
    fn assert_link_bound(result: Result<Published>) {
        match result {
            Err(crate::StoreError::Io(error)) => assert!(
                error
                    .to_string()
                    .contains(&format!("more than {MAX_LINKS} symbolic links")),
                "{error}"
            ),
            other => panic!("expected the link bound to refuse the save, got {other:?}"),
        }
    }

    #[cfg(unix)]
    fn staged(dir: &Path) -> usize {
        fs::read_dir(dir)
            .unwrap()
            .filter(|entry| {
                let name = entry.as_ref().unwrap().file_name();
                name.as_encoded_bytes()
                    .starts_with(STAGING_PREFIX.as_bytes())
            })
            .count()
    }

    // The cleanup at the rename relies on tempfile removing a stage by its
    // name: once the file has been renamed away, dropping its TempPath leaves
    // it where it went, even while the stage's own handle is open.
    #[test]
    fn dropping_a_staging_path_after_its_rename_leaves_the_renamed_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        let mut temporary = tempfile::Builder::new()
            .prefix(STAGING_PREFIX)
            .make_in(dir.path(), |name| {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(name)
            })
            .unwrap();
        temporary.as_file_mut().write_all(b"published").unwrap();
        let (file, staging) = temporary.into_parts();
        fs::rename(&staging, &path).unwrap();
        drop(staging);
        drop(file);
        assert_eq!(fs::read(&path).unwrap(), b"published");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    // main saved through std, which converts long paths; tempfile's persist
    // hands MoveFileExW the plain path, which fails past MAX_PATH.
    #[cfg(windows)]
    #[test]
    fn ordinary_long_paths_support_creation_and_replacement() {
        use std::os::windows::ffi::OsStrExt;
        let root = TempDir::new().unwrap();
        let mut parent = root.path().to_owned();
        for _ in 0..6 {
            parent.push("checkpoint-long-path-segment-without-verbatim-prefix");
        }
        fs::create_dir_all(&parent).unwrap();
        let path = parent.join("state.bin");
        assert!(path.as_os_str().encode_wide().count() > 300);
        assert!(!path.to_string_lossy().starts_with(r"\\?\"));
        for bytes in [b"first".as_slice(), b"replacement".as_slice()] {
            atomic_write(&path, |file| Ok(file.write_all(bytes)?)).unwrap();
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
        let verbatim = fs::canonicalize(&path).unwrap();
        atomic_write(&verbatim, |file| Ok(file.write_all(b"verbatim")?)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"verbatim");
    }

    // This child exits inside the actual writer, bypassing all Rust destructors.
    // The parent verifies that even a synced but unfinished temp is never read
    // as the checkpoint, and that an abandoned temp does not block the next save.
    #[test]
    fn interrupted_writer_child() {
        let Some(path) = std::env::var_os("CHRONICLE_ATOMIC_WRITE_CHILD_PATH") else {
            return;
        };
        atomic_write(Path::new(&path), |file| {
            file.write_all(b"unfinished checkpoint")?;
            file.sync_all()?;
            std::process::exit(73);
        })
        .unwrap();
        panic!("child should exit before publication");
    }

    #[test]
    fn process_exit_during_write_preserves_checkpoint() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.bin");
        fs::write(&path, b"previous checkpoint").unwrap();

        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "atomic_file::tests::interrupted_writer_child"])
            .env("CHRONICLE_ATOMIC_WRITE_CHILD_PATH", &path)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        assert_eq!(fs::read(&path).unwrap(), b"previous checkpoint");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);

        atomic_write(&path, |file| Ok(file.write_all(b"next checkpoint")?)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"next checkpoint");

        // The abandoned stage is what the store's next open sweeps.
        remove_staging_files(dir.path());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(fs::read(&path).unwrap(), b"next checkpoint");
    }
}
