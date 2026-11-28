use std::collections::{BTreeMap, BTreeSet};

use crate::{TaskStatus, WorkflowPlan};

/// Keeps only unresolved dependencies. Each completion visits its own outgoing edges.
pub(crate) struct ReadyQueue<'a> {
    ready: BTreeSet<&'a str>,
    remaining: BTreeMap<&'a str, usize>,
    dependants: BTreeMap<&'a str, Vec<&'a str>>,
}

impl<'a> ReadyQueue<'a> {
    pub(crate) fn new(plan: &'a WorkflowPlan, complete: impl Fn(&str) -> bool) -> Self {
        let mut queue = Self {
            ready: BTreeSet::new(),
            remaining: BTreeMap::new(),
            dependants: BTreeMap::new(),
        };
        for (id, task) in &plan.tasks {
            if complete(id) {
                continue;
            }
            let mut count = 0;
            for dependency in &task.dependencies {
                if !complete(dependency) {
                    queue.dependants.entry(dependency).or_default().push(id);
                    count += 1;
                }
            }
            queue.remaining.insert(id, count);
            if count == 0 {
                queue.ready.insert(id);
            }
        }
        queue
    }

    pub(crate) fn pop(&mut self) -> Option<&'a str> {
        let id = self.ready.pop_first()?;
        self.remaining.remove(id);
        Some(id)
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub(crate) fn complete(&mut self, id: &str, status: &TaskStatus) -> Vec<(&'a str, &'a str)> {
        let mut blocked = Vec::new();
        let mut outgoing = self
            .dependants
            .remove_entry(id)
            .into_iter()
            .collect::<Vec<_>>();
        while let Some((source, dependants)) = outgoing.pop() {
            for child in dependants {
                if status.satisfies_dependency() {
                    if let Some(count) = self.remaining.get_mut(child) {
                        *count -= 1;
                        if *count == 0 {
                            self.ready.insert(child);
                        }
                    }
                } else if self.remaining.remove(child).is_some() {
                    self.ready.remove(child);
                    blocked.push((child, source));
                    if let Some(entry) = self.dependants.remove_entry(child) {
                        outgoing.push(entry);
                    }
                }
            }
        }
        blocked
    }
}

/// Drive the production ready queue with instantaneous, successful tasks.
/// Times this function's setup and traversal separately from process and artifact I/O.
pub fn benchmark_dependencies(plan: &WorkflowPlan) -> usize {
    let mut queue = ReadyQueue::new(plan, |_| false);
    let mut completed = 0;
    while let Some(id) = queue.pop() {
        queue.complete(id, &TaskStatus::Succeeded);
        completed += 1;
    }
    completed
}
