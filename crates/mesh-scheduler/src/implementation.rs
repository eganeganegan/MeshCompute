use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::ResourceVector;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Implementation {
    pub id: String,
    pub backend: String,
    pub os: Option<String>,
    pub architectures: BTreeSet<String>,
    pub required_features: BTreeSet<String>,
    pub resources: ResourceVector,
    /// Implementations are interchangeable only when this ID is identical.
    pub numerical_contract: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ImplementationWorker {
    pub id: String,
    pub os: String,
    pub architecture: String,
    pub backends: BTreeSet<String>,
    pub features: BTreeSet<String>,
    pub available: ResourceVector,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ImplementationSelection {
    pub implementation_id: String,
    pub worker_id: String,
    pub predicted_duration_ms: u64,
    pub explanation: String,
}

/// Select one implementation without relaxing its numerical contract. Unknown
/// predictions rank last; stable IDs break ties for reproducibility.
pub fn select_implementation(
    required_contract: &str,
    implementations: &[Implementation],
    workers: &[ImplementationWorker],
    predictions_ms: &BTreeMap<(String, String), u64>,
) -> Option<ImplementationSelection> {
    let mut candidates = Vec::new();
    for implementation in implementations {
        if implementation.numerical_contract != required_contract {
            continue;
        }
        for worker in workers {
            let compatible = implementation.os.as_ref().is_none_or(|os| os == &worker.os)
                && (implementation.architectures.is_empty()
                    || implementation.architectures.contains(&worker.architecture))
                && worker.backends.contains(&implementation.backend)
                && implementation.required_features.is_subset(&worker.features)
                && implementation.resources.fits(worker.available);
            if compatible {
                let predicted = predictions_ms
                    .get(&(implementation.id.clone(), worker.id.clone()))
                    .copied();
                candidates.push((predicted, implementation, worker));
            }
        }
    }
    candidates.sort_by(|a, b| {
        a.0.unwrap_or(u64::MAX)
            .cmp(&b.0.unwrap_or(u64::MAX))
            .then_with(|| a.1.id.cmp(&b.1.id))
            .then_with(|| a.2.id.cmp(&b.2.id))
    });
    candidates.first().map(
        |(prediction, implementation, worker)| ImplementationSelection {
            implementation_id: implementation.id.clone(),
            worker_id: worker.id.clone(),
            predicted_duration_ms: prediction.unwrap_or(u64::MAX),
            explanation: prediction.map_or_else(
                || {
                    format!(
                        "compatible {} implementation; no performance history",
                        implementation.backend
                    )
                },
                |duration| {
                    format!(
                        "compatible {} implementation predicted in {duration} ms",
                        implementation.backend
                    )
                },
            ),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resources(gpus: u32) -> ResourceVector {
        ResourceVector {
            cpu: 1,
            memory_bytes: 1024,
            gpus,
            gpu_memory_bytes: if gpus == 0 { 0 } else { 1024 },
        }
    }

    #[test]
    fn chooses_fastest_compatible_equivalent_implementation() {
        let implementations = [
            Implementation {
                id: "cpu".into(),
                backend: "native".into(),
                os: None,
                architectures: BTreeSet::new(),
                required_features: BTreeSet::new(),
                resources: resources(0),
                numerical_contract: "matmul-f32-v1".into(),
            },
            Implementation {
                id: "gpu".into(),
                backend: "metal".into(),
                os: Some("macos".into()),
                architectures: BTreeSet::from(["aarch64".into()]),
                required_features: BTreeSet::from(["apple7".into()]),
                resources: resources(1),
                numerical_contract: "matmul-f32-v1".into(),
            },
        ];
        let workers = [ImplementationWorker {
            id: "apple".into(),
            os: "macos".into(),
            architecture: "aarch64".into(),
            backends: BTreeSet::from(["native".into(), "metal".into()]),
            features: BTreeSet::from(["apple7".into()]),
            available: ResourceVector {
                cpu: 8,
                memory_bytes: 1 << 30,
                gpus: 1,
                gpu_memory_bytes: 1 << 30,
            },
        }];
        let predictions = BTreeMap::from([
            (("cpu".into(), "apple".into()), 100),
            (("gpu".into(), "apple".into()), 10),
        ]);
        let selected =
            select_implementation("matmul-f32-v1", &implementations, &workers, &predictions)
                .unwrap();
        assert_eq!(selected.implementation_id, "gpu");
    }

    #[test]
    fn never_substitutes_a_different_numerical_contract() {
        let implementations = [Implementation {
            id: "fast-f32".into(),
            backend: "metal".into(),
            os: None,
            architectures: BTreeSet::new(),
            required_features: BTreeSet::new(),
            resources: resources(0),
            numerical_contract: "approximate-v2".into(),
        }];
        let workers = [ImplementationWorker {
            id: "worker".into(),
            os: "macos".into(),
            architecture: "aarch64".into(),
            backends: BTreeSet::from(["metal".into()]),
            features: BTreeSet::new(),
            available: resources(0),
        }];
        assert!(
            select_implementation("strict-v1", &implementations, &workers, &BTreeMap::new())
                .is_none()
        );
    }
}
