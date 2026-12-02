use std::collections::BTreeMap;

/// Error returned without discarding the fetched chunk, so the coordinator can
/// stop fetching, advance the missing sequence, and retry the same item.
#[derive(Debug, PartialEq, Eq)]
pub enum OrderedPushError<T> {
    AlreadyEmitted { sequence: usize, item: T },
    Duplicate { sequence: usize, item: T },
    AtCapacity { sequence: usize, item: T },
}

/// Buffers out-of-order fetch completions and releases only contiguous chunks.
/// `max_pending` bounds completed future chunks held while an earlier fetch is
/// still running; callers should apply backpressure when `AtCapacity` is returned.
#[derive(Debug)]
pub struct OrderedChunkBuffer<T> {
    next_sequence: usize,
    max_pending: usize,
    pending: BTreeMap<usize, T>,
}

impl<T> OrderedChunkBuffer<T> {
    pub fn new(first_sequence: usize, max_pending: usize) -> Self {
        Self {
            next_sequence: first_sequence,
            max_pending,
            pending: BTreeMap::new(),
        }
    }

    pub fn next_sequence(&self) -> usize {
        self.next_sequence
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn push(&mut self, sequence: usize, item: T) -> Result<Vec<T>, OrderedPushError<T>> {
        if sequence < self.next_sequence {
            return Err(OrderedPushError::AlreadyEmitted { sequence, item });
        }
        if self.pending.contains_key(&sequence) {
            return Err(OrderedPushError::Duplicate { sequence, item });
        }
        if sequence > self.next_sequence && self.pending.len() >= self.max_pending {
            return Err(OrderedPushError::AtCapacity { sequence, item });
        }

        if sequence > self.next_sequence {
            self.pending.insert(sequence, item);
            return Ok(Vec::new());
        }

        let mut ready = vec![item];
        self.next_sequence += 1;
        while let Some(next) = self.pending.remove(&self.next_sequence) {
            ready.push(next);
            self.next_sequence += 1;
        }
        Ok(ready)
    }
}
