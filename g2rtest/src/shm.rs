use std::os::unix::io::RawFd;
use std::ptr;

use anyhow::{Context, Result};
use libc::{self, c_void};
use nix::sys::stat::fstat;

/// MappedRegion wraps a shared memory area mapped from a file descriptor.
pub struct MappedRegion {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for MappedRegion {}
unsafe impl Sync for MappedRegion {}

impl MappedRegion {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    pub unsafe fn as_slice(&self) -> &[u8] {
        std::slice::from_raw_parts(self.ptr, self.len)
    }

    pub unsafe fn as_mut_slice(&self) -> &mut [u8] {
        std::slice::from_raw_parts_mut(self.ptr, self.len)
    }
}

impl Drop for MappedRegion {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len != 0 {
            unsafe {
                let _ = libc::munmap(self.ptr.cast::<c_void>(), self.len);
            }
        }
    }
}

/// Map the full contents of `fd` into memory as a shared, read/write region.
pub fn map_fd(fd: RawFd) -> Result<MappedRegion> {
    let stat = fstat(fd).context("fstat failed")?;
    let len: usize = stat
        .st_size
        .try_into()
        .context("shared memory region larger than addressable space")?;
    if len == 0 {
        anyhow::bail!("shared memory region has zero length");
    }
    let ptr = unsafe {
        libc::mmap(
            ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        anyhow::bail!("mmap failed");
    }

    Ok(MappedRegion {
        ptr: ptr as *mut u8,
        len,
    })
}
