//! A lock that counts the write guards taken on it.

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::sync::atomic::{AtomicU64, Ordering};

/// An `RwLock` whose `generation` moves on every `write()`, so a checkpoint of
/// the value can tell that nothing was written since it last saved without
/// encoding the value again.
///
/// The count moves while the write guard is held. A reader that holds a read
/// guard sees the generation of the value it reads: no writer can take the
/// lock until that guard is dropped, and the increment of the last writer
/// happened before its guard was released. A write guard that changes
/// nothing still moves the count, so a save after it encodes again: that
/// costs time, never a missed save.
#[derive(Debug, Default)]
pub(crate) struct Tracked<T> {
    lock: RwLock<T>,
    generation: AtomicU64,
}

impl<T> Tracked<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            lock: RwLock::new(value),
            generation: AtomicU64::new(0),
        }
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, T> {
        self.lock.read()
    }

    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, T> {
        let guard = self.lock.write();
        self.generation.fetch_add(1, Ordering::AcqRel);
        guard
    }

    /// The number of write guards taken so far. Read it while holding a read
    /// guard to know which value the guard shows.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_write_guard_moves_the_generation() {
        let tracked = Tracked::new(1);
        assert_eq!(tracked.generation(), 0);
        let _ = *tracked.read();
        assert_eq!(tracked.generation(), 0, "a read guard leaves it");
        *tracked.write() = 2;
        assert_eq!(tracked.generation(), 1);
        drop(tracked.write());
        assert_eq!(tracked.generation(), 2, "a write guard that changed nothing moves it too");
    }
}
