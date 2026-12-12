//! A hostile or desynchronised server must not make the client allocate what the
//! message header merely *claims*. (cargo-fuzz found `Message::parse` reserving the whole
//! declared length of up to 4 GiB the moment it saw a header.)
//!
//! This file holds a single test: it swaps in a global allocator that records the largest
//! single allocation, which would pick up allocations of tests running beside it.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use common::backend as be;
use common::*;
use sqlahydrate::sio::Core;

struct Largest;

static LARGEST: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Largest {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LARGEST.fetch_max(new_size, Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: Largest = Largest;

fn ready_core() -> Core {
    let mut core = Core::new(&scripted_config("u", None));
    core.take_out();
    core.feed(&be::greeting());
    assert!(core.is_ready());
    core
}

#[test]
fn memory_follows_the_bytes_received_not_the_length_declared() {
    for declared in [0x3fff_ffffu32, 0x2000_0000, 0x0100_0000] {
        let mut core = ready_core();
        LARGEST.store(0, Ordering::Relaxed);
        let mut message = vec![b'D'];
        message.extend_from_slice(&declared.to_be_bytes());
        message.extend_from_slice(&[0; 100]);
        core.feed(&message);
        for _ in 0..200 {
            core.feed(&[0; 1000]);
        }
        let largest = LARGEST.load(Ordering::Relaxed);
        assert!(largest < 1 << 20, "declared {declared} bytes: a single {largest}-byte allocation");
        assert!(core.failure().is_none(), "an incomplete message is not an error until EOF");
    }

    // An honestly large message still arrives in full when it comes in many pieces.
    let mut core = ready_core();
    let cell = vec![b'x'; 3 << 20];
    let mut row = vec![b'D'];
    row.extend_from_slice(&((2 + 4 + cell.len() + 4) as u32).to_be_bytes());
    row.extend_from_slice(&1i16.to_be_bytes());
    row.extend_from_slice(&(cell.len() as i32).to_be_bytes());
    row.extend_from_slice(&cell);
    for piece in row.chunks(4096) {
        core.feed(piece);
    }
    assert!(core.failure().is_none());
}
