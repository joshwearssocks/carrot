pub mod metrics;
pub mod pool;
pub mod profile;
pub mod transport;

#[derive(Debug)]
pub enum ArenaError {
    Full,
}

/// A process-lifetime, fixed-capacity arena for borrowed benchmark messages.
/// The single backing allocation is leaked for the life of the CLI process;
/// individual messages are disjoint slices of that allocation.
pub struct Arena {
    remaining: &'static mut [u8],
}

impl Arena {
    pub fn new(capacity: usize) -> Self {
        let backing = vec![0u8; capacity].into_boxed_slice();
        Self {
            remaining: Box::leak(backing),
        }
    }

    pub fn alloc(&mut self, length: usize) -> Result<&'static mut [u8], ArenaError> {
        if length > self.remaining.len() {
            return Err(ArenaError::Full);
        }
        let current = core::mem::take(&mut self.remaining);
        let (head, tail) = current.split_at_mut(length);
        self.remaining = tail;
        Ok(head)
    }
}

#[cfg(test)]
mod tests {
    use super::Arena;

    #[test]
    fn arena_allocates_disjoint_slices_and_reports_full() {
        let mut arena = Arena::new(8);
        let first = arena.alloc(3).unwrap();
        let second = arena.alloc(5).unwrap();
        assert_eq!(first.len(), 3);
        assert_eq!(second.len(), 5);
        assert!(arena.alloc(1).is_err());
    }
}
