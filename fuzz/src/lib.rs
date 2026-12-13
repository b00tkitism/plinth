//! Shared by every fuzz target: an allocator that aborts on any single
//! allocation over `ALLOC_MAX`, so a length taken from the input and
//! allocated before its bytes are read is a crash libFuzzer reports. (Its
//! `-malloc_limit_mb` needs sanitizer hooks; these targets build without a
//! sanitizer, and an untouched huge allocation never shows in RSS.)

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write as _;

/// Largest single allocation any input up to `-max_len` may justify.
pub const ALLOC_MAX: usize = 64 << 20;

struct Capped;

// SAFETY: forwards to `System` unchanged, or aborts.
unsafe impl GlobalAlloc for Capped {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        check(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn check(size: usize) {
    if size > ALLOC_MAX {
        // Formatting an integer into stderr does not allocate.
        let _ = writeln!(std::io::stderr(), "fuzz: allocation of {size} bytes (over {ALLOC_MAX})");
        std::process::abort();
    }
}

#[global_allocator]
static ALLOC: Capped = Capped;
