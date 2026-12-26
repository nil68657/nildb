//! Growing a file ahead of its writes.
//!
//! On APFS a write that changes a file's length waits for every
//! `F_FULLFSYNC` in flight on the volume, from any process. Measured on
//! 2026-10-20 with two other processes syncing in a loop: 4 KiB appends fell
//! from about 570,000 to 2,600 in two seconds, appends into space allocated
//! with `F_PREALLOCATE` but past the end of file fell the same way, and
//! writes inside the file's length kept their rate. A file written one commit
//! at a time past its end (the B+ tree data file before a sync lets freed
//! pages be reused, the LSM write-ahead log) therefore reserves space with
//! [`extend`] and writes inside it.

use std::fs::File;

/// Smallest and largest step by which a file grows.
pub const GROW_MIN: u64 = 1 << 20;
pub const GROW_MAX: u64 = 64 << 20;

/// The length a file of `len` bytes grows to so that `end` bytes fit: the
/// larger of `end` and `len` plus an eighth of `len` (at least GROW_MIN, at
/// most GROW_MAX), rounded up to a multiple of `align`.
pub fn grow_target(len: u64, end: u64, align: u64) -> u64 {
    let step = (len / 8).clamp(GROW_MIN, GROW_MAX);
    end.max(len + step).div_ceil(align.max(1)) * align.max(1)
}

/// Makes `file`, now `len` bytes long, `target` bytes long. The new space is
/// allocated first (`F_PREALLOCATE` on macOS, contiguous if it can be) so
/// that later writes into it do not allocate; if that fails, `set_len`
/// leaves it sparse, which is what a plain write past the end would do.
pub fn extend(file: &File, len: u64, target: u64) -> std::io::Result<()> {
    if target <= len {
        return Ok(());
    }
    preallocate(file, target - len);
    file.set_len(target)
}

#[cfg(target_os = "macos")]
fn preallocate(file: &File, len: u64) {
    use std::os::fd::AsRawFd;
    // fstore_t and the constants from <sys/fcntl.h>.
    #[repr(C)]
    struct FStore {
        flags: u32,
        posmode: i32,
        offset: i64,
        length: i64,
        bytesalloc: i64,
    }
    const F_PREALLOCATE: i32 = 42;
    const F_ALLOCATECONTIG: u32 = 0x2;
    const F_ALLOCATEALL: u32 = 0x4;
    const F_PEOFPOSMODE: i32 = 3;
    unsafe extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    let Ok(length) = i64::try_from(len) else {
        return;
    };
    for flags in [F_ALLOCATECONTIG | F_ALLOCATEALL, F_ALLOCATEALL] {
        let mut st = FStore {
            flags,
            posmode: F_PEOFPOSMODE,
            offset: 0,
            length,
            bytesalloc: 0,
        };
        // SAFETY: st is a valid fstore_t that outlives the call.
        if unsafe { fcntl(file.as_raw_fd(), F_PREALLOCATE, &mut st as *mut FStore) } != -1 {
            return;
        }
    }
}

#[cfg(not(target_os = "macos"))]
fn preallocate(_file: &File, _len: u64) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_are_an_eighth_between_the_bounds() {
        assert_eq!(grow_target(0, 8192, 4096), GROW_MIN);
        assert_eq!(grow_target(GROW_MIN, GROW_MIN + 1, 4096), 2 * GROW_MIN);
        assert_eq!(grow_target(256 << 20, (256 << 20) + 1, 4096), 288 << 20);
        assert_eq!(
            grow_target(4 << 30, (4 << 30) + 1, 4096),
            (4 << 30) + GROW_MAX
        );
        assert_eq!(grow_target(0, 3 * GROW_MIN + 5, 4096), 3 * GROW_MIN + 4096);
    }

    #[test]
    fn extend_sets_the_length() {
        let p = std::env::temp_dir().join(format!("nil-grow-test-{}", std::process::id()));
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&p)
            .unwrap();
        extend(&f, 0, GROW_MIN).unwrap();
        assert_eq!(f.metadata().unwrap().len(), GROW_MIN);
        extend(&f, GROW_MIN, 4096).unwrap();
        assert_eq!(f.metadata().unwrap().len(), GROW_MIN);
        drop(f);
        let _ = std::fs::remove_file(&p);
    }
}
