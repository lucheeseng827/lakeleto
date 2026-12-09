//! What a thread holds on the heap, counted for the tests that bound what a piece of work
//! allocates: the library's test binary allocates through [`Counting`].
//!
//! Each thread keeps its own count, so tests running side by side don't see each other's
//! allocations. The counts are `const` thread-locals with no destructor: reading them allocates
//! nothing, so the allocator can read them.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    /// The bytes this thread holds now.
    static HELD: Cell<usize> = const { Cell::new(0) };
    /// The most it has held at once since [`peak`] last began.
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

fn grew(by: usize) {
    let _ = HELD.try_with(|held| {
        let now = held.get().saturating_add(by);
        held.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

fn shrank(by: usize) {
    let _ = HELD.try_with(|held| held.set(held.get().saturating_sub(by)));
}

/// The system allocator, counting what each thread holds.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        shrank(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            // The old block and the new can both be held while it moves.
            grew(new_size);
            shrank(layout.size());
        }
        p
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Count `bytes` this thread allocated as no longer its own: it hands them to another thread,
/// which frees them. Only the YAML reader hands memory between threads.
#[cfg(feature = "yaml")]
pub(crate) fn handed_off(bytes: usize) {
    shrank(bytes);
}

/// Count `bytes` another thread allocated as this one's: it was handed them, and frees them.
#[cfg(feature = "yaml")]
pub(crate) fn taken_over(bytes: usize) {
    grew(bytes);
}

/// `f`'s result, and the most this thread held on the heap at once while it ran, beyond what it
/// held when `f` began.
pub(crate) fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let base = HELD.with(Cell::get);
    PEAK.with(|peak| peak.set(base));
    let out = f();
    (out, PEAK.with(Cell::get).saturating_sub(base))
}
