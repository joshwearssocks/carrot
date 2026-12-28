//! Fixed-slot payload pool for borrowed core payloads.
//!
//! Backing storage is one leaked allocation (the CLI is a process-lifetime
//! consumer). A slot may be handed out to at most one caller at a time and
//! is released only when the core confirms no queued, retry, pending-send,
//! reorder, or borrowed-delivery frame references it
//! (`Core::payload_in_use`) — the benchmark pool discipline, kept local so
//! the transfer library stays dependency-light.

use carrot_core::Core;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolError {
    Full,
    UnknownSlot,
}

pub struct SlotPool {
    backing: &'static mut [u8],
    slot_size: usize,
    slot_count: usize,
    free: Vec<usize>,
    in_use: Vec<bool>,
    active: Vec<usize>,
}

impl SlotPool {
    pub fn new(slot_count: usize, slot_size: usize) -> Self {
        assert!(slot_size > 0 && slot_count > 0);
        let backing = vec![0u8; slot_count.saturating_mul(slot_size)].into_boxed_slice();
        let backing: &'static mut [u8] = Box::leak(backing);
        Self {
            backing,
            slot_size,
            slot_count,
            free: (0..slot_count).rev().collect(),
            in_use: vec![false; slot_count],
            active: Vec::new(),
        }
    }

    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    pub fn capacity(&self) -> usize {
        self.slot_count
    }

    pub fn in_use(&self) -> usize {
        self.slot_count - self.free.len()
    }

    /// Allocate a slot: its index plus a `'static` slice the core can
    /// borrow. SAFETY contract: the free list guarantees at most one live
    /// `&mut` per slot index; `release` happens only after the core drops
    /// every reference (enforced through `release_unused`).
    pub fn alloc(&mut self) -> Result<(usize, &'static mut [u8]), PoolError> {
        let index = self.free.pop().ok_or(PoolError::Full)?;
        self.in_use[index] = true;
        self.active.push(index);
        let slot = unsafe {
            std::slice::from_raw_parts_mut(
                self.backing.as_mut_ptr().add(index * self.slot_size),
                self.slot_size,
            )
        };
        Ok((index, slot))
    }

    /// Scan allocated slots and return those the core no longer references.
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
            let slot: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    self.backing.as_ptr().add(index * self.slot_size),
                    self.slot_size,
                )
            };
            if self.in_use[index] && !core.payload_in_use(slot) {
                self.in_use[index] = false;
                self.free.push(index);
            } else {
                still_active.push(index);
            }
        }
        self.active = still_active;
    }

    /// Mark a slot free without consulting the core. Only used by tests;
    /// production paths use `release_unused`.
    #[cfg(test)]
    fn release_forced(&mut self, index: usize) -> Result<(), PoolError> {
        if index >= self.slot_count || !self.in_use[index] {
            return Err(PoolError::UnknownSlot);
        }
        self.in_use[index] = false;
        self.free.push(index);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alloc_disjoint_slots_reports_full_and_double_release() {
        let mut pool = SlotPool::new(2, 8);
        assert_eq!(pool.capacity(), 2);
        let (a, first) = pool.alloc().unwrap();
        first.copy_from_slice(b"content!");
        let (b, second) = pool.alloc().unwrap();
        assert_ne!(a, b);
        assert_eq!(second, &[0u8; 8], "fresh slot starts zeroed");
        assert_eq!(pool.alloc().err(), Some(PoolError::Full));
        assert_eq!(pool.in_use(), 2);
        pool.release_forced(a).unwrap();
        pool.release_forced(a).unwrap_err();
        let (again, slot) = pool.alloc().unwrap();
        assert_eq!(again, a);
        assert_eq!(slot, b"content!", "storage persists across reuse");
        slot.copy_from_slice(b"replaced");
        assert_eq!(
            unsafe {
                std::slice::from_raw_parts(pool.backing.as_ptr().add(a * pool.slot_size()), 8)
            },
            b"replaced"
        );
    }
}
