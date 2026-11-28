use std::collections::{BTreeMap, VecDeque};

/// One lazily materialized member of a job array.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArrayItem {
    pub index: u64,
    pub input: String,
    pub attempt: u32,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ArrayProgress {
    pub total: u64,
    pub materialized: u64,
    pub running: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub retries: u64,
}

/// Bounded producer for independent array tasks.
///
/// Inputs remain in the iterator until capacity is available. Failed items are
/// retried ahead of new work without exceeding `queue_bound` or `concurrency`.
pub struct LazyTaskArray<I>
where
    I: Iterator<Item = String>,
{
    inputs: I,
    queue_bound: usize,
    concurrency: usize,
    max_attempts: u32,
    next_index: u64,
    retry: VecDeque<ArrayItem>,
    active: BTreeMap<u64, ArrayItem>,
    exhausted: bool,
    progress: ArrayProgress,
}

impl<I> LazyTaskArray<I>
where
    I: Iterator<Item = String>,
{
    pub fn new(
        inputs: I,
        total: u64,
        queue_bound: usize,
        concurrency: usize,
        max_attempts: u32,
    ) -> Self {
        assert!(queue_bound > 0);
        assert!(concurrency > 0);
        assert!(max_attempts > 0);
        Self {
            inputs,
            queue_bound: queue_bound.max(concurrency),
            concurrency,
            max_attempts,
            next_index: 0,
            retry: VecDeque::new(),
            active: BTreeMap::new(),
            exhausted: false,
            progress: ArrayProgress {
                total,
                ..ArrayProgress::default()
            },
        }
    }

    pub fn fill(&mut self) -> Vec<ArrayItem> {
        let available = self
            .concurrency
            .saturating_sub(self.active.len())
            .min(self.queue_bound.saturating_sub(self.active.len()));
        let mut result = Vec::with_capacity(available);
        for _ in 0..available {
            let item = if let Some(item) = self.retry.pop_front() {
                item
            } else if let Some(input) = self.inputs.next() {
                let item = ArrayItem {
                    index: self.next_index,
                    input,
                    attempt: 1,
                };
                self.next_index += 1;
                self.progress.materialized += 1;
                item
            } else {
                self.exhausted = true;
                break;
            };
            self.active.insert(item.index, item.clone());
            result.push(item);
        }
        self.progress.running = self.active.len() as u64;
        result
    }

    /// Records completion and returns whether another attempt will be made.
    pub fn complete(&mut self, index: u64, success: bool) -> bool {
        let Some(mut item) = self.active.remove(&index) else {
            return false;
        };
        let retrying = !success && item.attempt < self.max_attempts;
        if success {
            self.progress.succeeded += 1;
        } else if retrying {
            item.attempt += 1;
            self.progress.retries += 1;
            self.retry.push_back(item);
        } else {
            self.progress.failed += 1;
        }
        self.progress.running = self.active.len() as u64;
        retrying
    }

    pub fn progress(&self) -> &ArrayProgress {
        &self.progress
    }

    pub fn is_finished(&self) -> bool {
        self.exhausted && self.retry.is_empty() && self.active.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn materialization_is_bounded_and_retries_precede_new_work() {
        let inputs = (0..10).map(|n| format!("input-{n}"));
        let mut array = LazyTaskArray::new(inputs, 10, 3, 2, 2);
        let first = array.fill();
        assert_eq!(
            first.iter().map(|item| item.index).collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(array.complete(0, false));
        let next = array.fill();
        assert_eq!((next[0].index, next[0].attempt), (0, 2));
        assert_eq!(array.progress().materialized, 2);
        assert!(!array.complete(0, false));
        assert_eq!(array.progress().failed, 1);
    }
}
