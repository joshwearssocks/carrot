//! Bounded reusable storage for benchmark transmit payloads.
//!
//! A slot is returned to the free list only after `Core::payload_in_use`
//! reports that no queued, retry, or pending-send frame references it. The
//! pointer conversion is confined to this module; callers use the pool
//! synchronously and never mutate a slot while it is marked in use.

use crate::{Arena, ArenaError};
use carrot_core::core::Core;

pub struct PayloadPool {
    arena: Arena,
    slot_size: usize,
    max_slots: usize,
    slots: Vec<&'static mut [u8]>,
    in_use: Vec<bool>,
    active: Vec<usize>,
    free: Vec<usize>,
}

impl PayloadPool {
    pub fn new(arena_bytes: usize, slot_size: usize) -> Self {
        assert!(slot_size > 0, "payload slot size must be nonzero");
        let max_slots = (arena_bytes / slot_size).clamp(1, 4096);
        Self {
            arena: Arena::new(arena_bytes),
            slot_size,
            max_slots,
            slots: Vec::new(),
            in_use: Vec::new(),
            active: Vec::new(),
            free: Vec::new(),
        }
    }

    pub fn release_unused<
        'a,
        const MAX_FRAMES: usize,
        const MAX_ORIGINS: usize,
        const MAX_DELIVERED: usize,
        const REASSEMBLY_SIZE: usize,
        const MAX_EVENTS: usize,
    >(
        &mut self,
        core: &Core<'a, MAX_FRAMES, MAX_ORIGINS, MAX_DELIVERED, REASSEMBLY_SIZE, MAX_EVENTS>,
    ) {
        let mut still_active = Vec::with_capacity(self.active.len());
        for index in self.active.drain(..) {
            if self.in_use[index] && !core.payload_in_use(self.slots[index]) {
                self.in_use[index] = false;
                self.free.push(index);
            } else {
                still_active.push(index);
            }
        }
        self.active = still_active;
    }

    pub fn alloc(&mut self) -> Result<&'static mut [u8], ArenaError> {
        let index = if let Some(index) = self.free.pop() {
            self.in_use[index] = true;
            self.active.push(index);
            index
        } else {
            if self.slots.len() >= self.max_slots {
                return Err(ArenaError::Full);
            }
            let slot = self.arena.alloc(self.slot_size)?;
            let index = self.slots.len();
            self.slots.push(slot);
            self.in_use.push(true);
            self.active.push(index);
            index
        };
        // Safety: the pool exclusively owns this slot while `in_use` is true.
        // `release_unused` clears that state only after the core reports no
        // remaining frame references. No other mutable slice to the slot is
        // created by the pool.
        let pointer = self.slots[index].as_mut_ptr();
        Ok(unsafe { core::slice::from_raw_parts_mut(pointer, self.slot_size) })
    }
}
