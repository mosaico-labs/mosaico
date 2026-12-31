use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Used to handle placeholders across different stacked compilers.
#[derive(Clone)]
pub struct Placeholder {
    counter: Arc<AtomicUsize>,
}

impl Placeholder {
    /// Creates a new placeholder.
    pub fn new() -> Self {
        Self {
            counter: Arc::new(AtomicUsize::new(1)),
        }
    }

    /// Consumes a placeholder, i.e. returns the current placeholder
    /// and increments the placeholder value.
    pub fn consume(&mut self) -> usize {
        self.counter.fetch_add(1, Ordering::SeqCst)
    }
}
