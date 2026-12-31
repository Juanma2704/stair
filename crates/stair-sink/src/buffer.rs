// SPDX-License-Identifier: Apache-2.0
//! Drain-on-flush buffer. [`Buffer::take`] empties before the caller writes.

/// Items queued for one flush. Generic so the Sink task can store [`Event`]s
/// without this crate naming Kafka types.
pub struct Buffer<T> {
    items: Vec<T>,
}

impl<T> Buffer<T> {
    /// Empty buffer.
    #[must_use]
    pub const fn new() -> Self {
        Self { items: Vec::new() }
    }

    /// Append `item`.
    pub fn push(&mut self, item: T) {
        self.items.push(item);
    }

    /// Buffered count.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether [`Self::len`] is zero.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Take ownership of everything buffered. The buffer is empty afterwards,
    /// whether or not the caller's write succeeds.
    #[must_use]
    pub fn take(&mut self) -> Vec<T> {
        std::mem::take(&mut self.items)
    }

    /// Discard without returning items (handler `discard`).
    pub fn clear(&mut self) {
        self.items.clear();
    }
}

impl<T> Default for Buffer<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_empties_even_when_the_caller_then_fails() {
        let mut buf = Buffer::new();
        buf.push("a");
        buf.push("b");
        assert_eq!(buf.len(), 2);

        let batch = buf.take();
        assert_eq!(batch, vec!["a", "b"]);
        assert!(buf.is_empty());

        let write_failed = true;
        assert!(write_failed);
        assert!(buf.is_empty(), "failed write must not restore taken items");
        assert!(buf.take().is_empty());
    }

    #[test]
    fn clear_is_discard() {
        let mut buf = Buffer::new();
        buf.push(1);
        buf.push(2);
        buf.clear();
        assert!(buf.is_empty());
        assert_eq!(buf.len(), 0);
    }
}
