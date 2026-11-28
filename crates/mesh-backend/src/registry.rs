use std::{collections::BTreeMap, sync::Arc};

use crate::{BackendError, BackendKind, BackendResult, ExecutionBackend, WorkloadImplementation};

#[derive(Default)]
pub struct BackendRegistry {
    backends: BTreeMap<BackendKind, Arc<dyn ExecutionBackend>>,
}

impl BackendRegistry {
    pub fn register(&mut self, backend: Arc<dyn ExecutionBackend>) -> BackendResult<()> {
        let kind = backend.capabilities().backend;
        if self.backends.insert(kind.clone(), backend).is_some() {
            return Err(BackendError::Execution(format!(
                "backend {} is already registered",
                kind.name()
            )));
        }
        Ok(())
    }

    pub fn get(&self, kind: &BackendKind) -> Option<&Arc<dyn ExecutionBackend>> {
        self.backends.get(kind)
    }

    pub fn compatible<'a>(
        &'a self,
        implementations: &'a [WorkloadImplementation],
    ) -> Vec<(&'a WorkloadImplementation, &'a Arc<dyn ExecutionBackend>)> {
        implementations
            .iter()
            .filter_map(|implementation| {
                let backend = self.backends.get(&implementation.backend)?;
                backend
                    .compatible(implementation)
                    .compatible
                    .then_some((implementation, backend))
            })
            .collect()
    }
}
