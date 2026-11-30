use crate::{
    Capacity, DistributedArray, NumericalContext, PartitionPlan, Precision, Shard,
    arrays::intersection,
    context::{Op, check_stop},
    kernels,
    precision::sum,
    weighted_counts,
};
use anyhow::{Result, ensure};
use mesh_collective::Reduction;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SolverConfig {
    pub rtol: f64,
    pub atol: f64,
    pub max_iterations: usize,
    pub local_sweeps: usize,
    pub residual_replacement: usize,
}
impl Default for SolverConfig {
    fn default() -> Self {
        Self {
            rtol: 1e-10,
            atol: 0.0,
            max_iterations: 1000,
            local_sweeps: 1,
            residual_replacement: 50,
        }
    }
}
impl SolverConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.rtol.is_finite()
                && self.atol.is_finite()
                && self.rtol >= 0.0
                && self.atol >= 0.0
                && self.max_iterations <= 100000
                && (1..=1000).contains(&self.local_sweeps),
            "invalid solver configuration"
        );
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SolverStatus {
    Converged,
    IterationLimit,
    NonPositiveCurvature,
    Stagnated,
}
pub struct SolverResult {
    pub solution: DistributedArray,
    pub status: SolverStatus,
    pub iterations: usize,
    pub residual_norms: Vec<f64>,
    pub tolerance: f64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MonteCarlo {
    pub samples: usize,
    pub hits: u64,
    pub estimate: f64,
    pub standard_error: f64,
    pub seed: u64,
    pub local_samples: Vec<usize>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Histogram {
    pub edges: Vec<f64>,
    pub counts: Vec<u64>,
    pub underflow: u64,
    pub overflow: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RebalancePolicy {
    pub smoothing: f64,
    pub min_improvement: f64,
    pub max_migration_fraction: f64,
}
impl Default for RebalancePolicy {
    fn default() -> Self {
        Self {
            smoothing: 0.5,
            min_improvement: 0.1,
            max_migration_fraction: 0.5,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RebalanceReport {
    pub applied: bool,
    pub old_predicted_time: f64,
    pub new_predicted_time: f64,
    pub migration_fraction: f64,
    pub old_local_elements: Vec<usize>,
    pub new_local_elements: Vec<usize>,
}

impl NumericalContext {
    pub async fn matvec(
        &self,
        a: &DistributedArray,
        x: &DistributedArray,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("matvec", &a.plan, &x.plan, a.precision, x.precision))
            .await?;
        ensure!(
            a.plan.shape.len() == 2
                && x.plan.shape.len() == 1
                && a.plan.shape[1] == x.plan.shape[0]
                && a.precision == x.precision,
            "matvec shape/precision mismatch"
        );
        let p = a.precision;
        let plan = self.plan(a.plan.shape.clone(), 0, p)?;
        let a = op.repartition(a, plan).await?;
        let global = Arc::new(op.global(x).await?);
        let outplan = self.plan(vec![a.plan.shape[0]], 0, p)?;
        let mut output = vec![];
        for (id, values) in op.local_values(&a).await? {
            let x = global.clone();
            let rows = a.plan.shards[id].shape[0];
            let result = op
                .compute(move |stop| kernels::matvec(&values, &x, rows, p, stop))
                .await?;
            output.push((id, result));
        }
        let result = op.array(outplan, p, output).await?;
        op.finish(result).await
    }
    /// 2D SUMMA, with weighted Cartesian row/column cuts and local k-ordered GEMM.
    pub async fn matmul(
        &self,
        a: &DistributedArray,
        b: &DistributedArray,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("summa", &a.plan, &b.plan, a.precision, b.precision))
            .await?;
        ensure!(
            a.plan.shape.len() == 2
                && b.plan.shape.len() == 2
                && a.plan.shape[1] == b.plan.shape[0]
                && a.precision == b.precision,
            "GEMM shape/precision mismatch"
        );
        let p = a.precision;
        let (m, k, n) = (a.plan.shape[0], a.plan.shape[1], b.plan.shape[1]);
        let mut rows = (self.size() as f64).sqrt() as usize;
        while self.size() % rows != 0 {
            rows -= 1;
        }
        if self.capacities.iter().any(|c| c.weight == 0.0) {
            rows = 1;
        }
        let cols = self.size() / rows;
        let row_caps: Vec<_> = (0..rows)
            .map(|i| aggregate_capacity(&self.capacities[i * cols..(i + 1) * cols]))
            .collect();
        let col_caps: Vec<_> = (0..cols)
            .map(|j| {
                aggregate_capacity(
                    &(0..rows)
                        .map(|i| self.capacities[i * cols + j].clone())
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        let rc = cuts(weighted_counts(m, &row_caps, 0)?);
        let cc = cuts(weighted_counts(n, &col_caps, 0)?);
        let panels = k.div_ceil(self.tuning.panel_width);
        let kc: Vec<_> = (0..=panels)
            .map(|i| (i * self.tuning.panel_width).min(k))
            .collect();
        let mut ashards = vec![];
        let mut bshards = vec![];
        let mut cshards = vec![];
        let mut aload = vec![0; self.size()];
        let mut bload = vec![0; self.size()];
        for i in 0..rows {
            for t in 0..panels {
                let owner = panel_owner(
                    &(i * cols..(i + 1) * cols).collect::<Vec<_>>(),
                    (rc[i + 1] - rc[i]) * (kc[t + 1] - kc[t]),
                    &mut aload,
                    &self.capacities,
                    p,
                )?;
                ashards.push(Shard {
                    owner,
                    origin: vec![rc[i], kc[t]],
                    shape: vec![rc[i + 1] - rc[i], kc[t + 1] - kc[t]],
                });
            }
        }
        for t in 0..panels {
            for j in 0..cols {
                let owner = panel_owner(
                    &(0..rows).map(|i| i * cols + j).collect::<Vec<_>>(),
                    (kc[t + 1] - kc[t]) * (cc[j + 1] - cc[j]),
                    &mut bload,
                    &self.capacities,
                    p,
                )?;
                bshards.push(Shard {
                    owner,
                    origin: vec![kc[t], cc[j]],
                    shape: vec![kc[t + 1] - kc[t], cc[j + 1] - cc[j]],
                });
            }
        }
        for i in 0..rows {
            for j in 0..cols {
                cshards.push(Shard {
                    owner: i * cols + j,
                    origin: vec![rc[i], cc[j]],
                    shape: vec![rc[i + 1] - rc[i], cc[j + 1] - cc[j]],
                });
            }
        }
        let ap = a.plan.explicit(vec![m, k], ashards, "summa-A", p)?;
        let bp = b.plan.explicit(vec![k, n], bshards, "summa-B", p)?;
        let cp = a.plan.explicit(vec![m, n], cshards, "summa-C", p)?;
        for rank in 0..self.size() {
            let scratch =
                (ap.local_elements(rank) + bp.local_elements(rank) + cp.local_elements(rank)) * 16
                    + 2 * self.tuning.panel_width * (m + n) * 8;
            ensure!(
                scratch as u64 <= self.capacities[rank].memory_bytes,
                "SUMMA scratch exceeds admitted host/staging memory"
            );
        }
        let a = op.repartition(a, ap).await?;
        let b = op.repartition(b, bp).await?;
        let av: BTreeMap<_, _> = op.local_values(&a).await?.into_iter().collect();
        let bv: BTreeMap<_, _> = op.local_values(&b).await?.into_iter().collect();
        let i = self.rank() / cols;
        let j = self.rank() % cols;
        let lm = rc[i + 1] - rc[i];
        let ln = cc[j + 1] - cc[j];
        let mut c = vec![0.0; lm * ln];
        if panels > 0 {
            let mut current = op
                .panels(&a.plan, &b.plan, &av, &bv, [rows, cols, panels, 0], p)
                .await?;
            for t in 0..panels {
                let width = kc[t + 1] - kc[t];
                let (aa, bb) = current;
                if self.tuning.overlap && t + 1 < panels {
                    let computation = op
                        .compute(move |stop| kernels::gemm(&aa, &bb, c, [lm, width, ln], p, stop));
                    let communication =
                        op.panels(&a.plan, &b.plan, &av, &bv, [rows, cols, panels, t + 1], p);
                    let (next_c, next_panel) = tokio::try_join!(computation, communication)?;
                    c = next_c;
                    current = next_panel;
                } else {
                    c = op
                        .compute(move |stop| kernels::gemm(&aa, &bb, c, [lm, width, ln], p, stop))
                        .await?;
                    current = if t + 1 < panels {
                        op.panels(&a.plan, &b.plan, &av, &bv, [rows, cols, panels, t + 1], p)
                            .await?
                    } else {
                        (vec![], vec![])
                    };
                }
            }
        }
        let result = op.array(cp, p, vec![(self.rank(), c)]).await?;
        op.finish(result).await
    }
    pub async fn conjugate_gradient(
        &self,
        a: &DistributedArray,
        b: &DistributedArray,
        x0: Option<&DistributedArray>,
        config: &SolverConfig,
    ) -> Result<SolverResult> {
        let op = self
            .begin(&(
                "cg",
                &a.plan,
                &b.plan,
                x0.map(|x| (&x.plan, x.precision)),
                a.precision,
                config,
            ))
            .await?;
        config.validate()?;
        let LinearSystem {
            matrix,
            plan,
            values: rhs,
            mut x,
            ..
        } = op.system(a, b, x0).await?;
        let p = a.precision;
        let rows = x.len();
        let (actual, initial_norm) = op.true_residual(&matrix, &plan, &x, &rhs, p).await?;
        let mut r: Vec<_> = actual.into_iter().map(|v| p.store(v)).collect();
        let mut direction = r.clone();
        let mut rr = op
            .reduce(&[kernels::dot(&r, &r, p)], p, Reduction::Sum)
            .await?[0];
        let bnorm = op
            .reduce(
                &[kernels::dot(&rhs, &rhs, Precision::F64)],
                Precision::F64,
                Reduction::Sum,
            )
            .await?[0]
            .sqrt();
        let tolerance = config.atol.max(config.rtol * bnorm);
        let mut history = vec![initial_norm];
        let mut iterations = 0;
        let mut status = if initial_norm <= tolerance {
            SolverStatus::Converged
        } else {
            SolverStatus::IterationLimit
        };
        while status != SolverStatus::Converged && iterations < config.max_iterations {
            let ad = op.row_matvec(&matrix, &plan, &direction, p).await?;
            let pap = op
                .reduce(&[kernels::dot(&direction, &ad, p)], p, Reduction::Sum)
                .await?[0];
            if pap <= 0.0 {
                status = SolverStatus::NonPositiveCurvature;
                break;
            }
            let alpha = p.div(rr, pap);
            let d = direction.clone();
            let mut nx = x;
            let mut nr = r;
            let (updated_x, updated_r) = op
                .compute(move |stop| {
                    for i in 0..rows {
                        check_stop(stop)?;
                        nx[i] = p.store(p.add(nx[i], p.mul(alpha, d[i])));
                        nr[i] = p.store(p.add(nr[i], -p.mul(alpha, ad[i])));
                    }
                    Ok((nx, nr))
                })
                .await?;
            x = updated_x;
            r = updated_r;
            iterations += 1;
            // Validate actual b-Ax in f64 on stored inputs/iterates, rather than
            // declaring convergence from the recursively updated residual.
            let (actual, norm) = op.true_residual(&matrix, &plan, &x, &rhs, p).await?;
            history.push(norm);
            if norm <= tolerance {
                status = SolverStatus::Converged;
                break;
            }
            let replacement =
                config.residual_replacement > 0 && iterations % config.residual_replacement == 0;
            if replacement {
                r = actual.into_iter().map(|v| p.store(v)).collect();
            }
            let next = op
                .reduce(&[kernels::dot(&r, &r, p)], p, Reduction::Sum)
                .await?[0];
            if rr == 0.0 || next == 0.0 {
                status = SolverStatus::Stagnated;
                break;
            }
            let beta = p.div(next, rr);
            direction = if replacement {
                r.clone()
            } else {
                r.iter()
                    .zip(&direction)
                    .map(|(&r, &d)| p.store(p.add(r, p.mul(beta, d))))
                    .collect()
            };
            rr = next;
        }
        let solution = op.array(plan, p, vec![(self.rank(), x)]).await?;
        op.finish(SolverResult {
            solution,
            status,
            iterations,
            residual_norms: history,
            tolerance,
        })
        .await
    }
    /// local_sweeps > 1 is block-Jacobi with frozen remote values; true residuals
    /// are checked after each outer exchange, never inferred from update size.
    pub async fn jacobi(
        &self,
        a: &DistributedArray,
        b: &DistributedArray,
        x0: Option<&DistributedArray>,
        config: &SolverConfig,
    ) -> Result<SolverResult> {
        let op = self
            .begin(&(
                "jacobi",
                &a.plan,
                &b.plan,
                x0.map(|x| &x.plan),
                a.precision,
                config,
            ))
            .await?;
        config.validate()?;
        let system = op.system(a, b, x0).await?;
        let p = a.precision;
        let LinearSystem {
            matrix,
            plan,
            values: rhs,
            mut x,
            start,
            ..
        } = system;
        let n = plan.shape[0];
        let rows = x.len();
        let matrix = Arc::new(matrix);
        let rhs = Arc::new(rhs);
        ensure!(
            (0..rows).all(|i| matrix[i * n + start + i] != 0.0),
            "Jacobi has a zero diagonal"
        );
        let normb = op
            .reduce(
                &[kernels::dot(&rhs, &rhs, Precision::F64)],
                Precision::F64,
                Reduction::Sum,
            )
            .await?[0]
            .sqrt();
        let tolerance = config.atol.max(config.rtol * normb);
        let mut history = vec![];
        let mut status = SolverStatus::IterationLimit;
        let mut iterations = 0;
        let mut global = op.vector_global(&plan, &x, p).await?;
        loop {
            let a = matrix.clone();
            let b = rhs.clone();
            let vector = global.clone();
            let local = op
                .compute(move |stop| {
                    let ax = kernels::matvec(&a, &vector, rows, Precision::F64, stop)?;
                    Ok(sum(
                        ax.iter().zip(b.iter()).map(|(&a, &b)| {
                            let r = b - a;
                            r * r
                        }),
                        Precision::F64,
                    ))
                })
                .await?;
            let residual = op.reduce(&[local], Precision::F64, Reduction::Sum).await?[0].sqrt();
            history.push(residual);
            if residual <= tolerance {
                status = SolverStatus::Converged;
                break;
            }
            if iterations >= config.max_iterations {
                break;
            }
            let a = matrix.clone();
            let b = rhs.clone();
            let sweeps = config.local_sweeps;
            x = op
                .compute(move |stop| {
                    let mut current = x;
                    for _ in 0..sweeps {
                        let mut next = vec![0.0; rows];
                        for i in 0..rows {
                            check_stop(stop)?;
                            let off = sum(
                                (0..n).filter(|&j| j != start + i).map(|j| {
                                    let value = if (start..start + rows).contains(&j) {
                                        current[j - start]
                                    } else {
                                        global[j]
                                    };
                                    p.mul(a[i * n + j], value)
                                }),
                                p,
                            );
                            next[i] = p.store(p.div(p.add(b[i], -off), a[i * n + start + i]));
                        }
                        current = next;
                    }
                    Ok(current)
                })
                .await?;
            iterations += 1;
            global = op.vector_global(&plan, &x, p).await?;
        }
        let solution = op.array(plan, p, vec![(self.rank(), x)]).await?;
        op.finish(SolverResult {
            solution,
            status,
            iterations,
            residual_norms: history,
            tolerance,
        })
        .await
    }
    pub async fn monte_carlo(&self, samples: usize, seed: u64) -> Result<MonteCarlo> {
        let op = self.begin(&("counter-monte-carlo", samples, seed)).await?;
        ensure!(
            (1..=1_000_000_000).contains(&samples),
            "Monte Carlo sample count outside 1..1B"
        );
        let counts = weighted_counts(samples, &self.capacities, 0)?;
        let start = counts[..self.rank()].iter().sum();
        let count = counts[self.rank()];
        let hits = op
            .compute(move |stop| kernels::monte_carlo(seed, start, count, stop))
            .await?;
        let hits = op.counts(&[hits]).await?[0];
        let probability = hits as f64 / samples as f64;
        op.finish(MonteCarlo {
            samples,
            hits,
            estimate: 4.0 * probability,
            standard_error: 4.0 * (probability * (1.0 - probability) / samples as f64).sqrt(),
            seed,
            local_samples: counts,
        })
        .await
    }
    pub async fn histogram(&self, array: &DistributedArray, edges: &[f64]) -> Result<Histogram> {
        let op = self
            .begin(&("histogram", &array.plan, array.precision, edges))
            .await?;
        ensure!(
            (2..=1_000_001).contains(&edges.len())
                && edges.iter().all(|x| x.is_finite())
                && edges.windows(2).all(|w| w[0] < w[1]),
            "histogram edges must be finite and strictly increasing"
        );
        let data = op.local_values(array).await?;
        let edges = edges.to_vec();
        let edge_copy = edges.clone();
        let counts = op
            .compute(move |stop| {
                let mut counts = vec![0u64; edge_copy.len() + 1];
                let bins = edge_copy.len() - 1;
                for (i, x) in data.into_iter().flat_map(|(_, v)| v).enumerate() {
                    if i % 4096 == 0 {
                        check_stop(stop)?;
                    }
                    let bin = if x < edge_copy[0] {
                        bins
                    } else if x > edge_copy[bins] {
                        bins + 1
                    } else if x == edge_copy[bins] {
                        bins - 1
                    } else {
                        edge_copy.partition_point(|&e| e <= x) - 1
                    };
                    counts[bin] += 1;
                }
                Ok(counts)
            })
            .await?;
        let counts = op.counts(&counts).await?;
        let bins = edges.len() - 1;
        op.finish(Histogram {
            edges,
            counts: counts[..bins].to_vec(),
            underflow: counts[bins],
            overflow: counts[bins + 1],
        })
        .await
    }
    pub async fn nbody(
        &self,
        positions: &DistributedArray,
        masses: &DistributedArray,
        g: f64,
        softening: f64,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&(
                "direct-nbody",
                &positions.plan,
                &masses.plan,
                positions.precision,
                masses.precision,
                g,
                softening,
            ))
            .await?;
        ensure!(
            positions.plan.shape.len() == 2
                && positions.plan.shape[1] == 3
                && masses.plan.shape == vec![positions.plan.shape[0]]
                && positions.precision == masses.precision,
            "N-body shape/precision mismatch"
        );
        ensure!(
            g.is_finite() && g > 0.0 && softening.is_finite() && softening > 0.0,
            "N-body G/softening must be finite and positive"
        );
        let p = positions.precision;
        let n = positions.plan.shape[0];
        let pp = self.plan(vec![n, 3], 0, p)?;
        let mp = pp.block(vec![n], 0, p, self.capacities.clone())?;
        // Force matching row ownership even when mass rows fit different memory caps.
        let mp = mp.explicit(
            vec![n],
            pp.shards
                .iter()
                .map(|s| Shard {
                    owner: s.owner,
                    origin: vec![s.origin[0]],
                    shape: vec![s.shape[0]],
                })
                .collect(),
            "nbody-masses",
            p,
        )?;
        let positions = op.repartition(positions, pp.clone()).await?;
        let masses = op.repartition(masses, mp).await?;
        let local_positions = op.local_values(&positions).await?.remove(0).1;
        let local_mass = op.local_values(&masses).await?.remove(0).1;
        ensure!(local_mass.iter().all(|&m| m >= 0.0), "negative N-body mass");
        let targets = Arc::new(local_positions.clone());
        let start = pp.shards[self.rank()].origin[0];
        let mut acceleration = vec![0.0; local_positions.len()];
        let all: Vec<_> = (0..self.size()).collect();
        for source in 0..self.size() {
            let rows = pp.shards[source].shape[0];
            let source_start = pp.shards[source].origin[0];
            for first in (0..rows).step_by(self.tuning.chunk_elements.max(4) / 4) {
                let count = (rows - first).min(self.tuning.chunk_elements.max(4) / 4);
                let packed = if source == self.rank() {
                    let mut data = vec![];
                    for i in first..first + count {
                        data.extend_from_slice(&local_positions[i * 3..i * 3 + 3]);
                        data.push(local_mass[i]);
                    }
                    Some(data)
                } else {
                    None
                };
                let sources = op
                    .broadcast(source, &all, count * 4, packed.as_deref(), p)
                    .await?
                    .unwrap();
                let targets = targets.clone();
                acceleration = op
                    .compute(move |stop| {
                        kernels::nbody(
                            &targets,
                            &sources,
                            acceleration,
                            kernels::NBodyParameters {
                                target_start: start,
                                source_start: source_start + first,
                                g,
                                epsilon: softening,
                            },
                            p,
                            stop,
                        )
                    })
                    .await?;
            }
        }
        let result = op.array(pp, p, vec![(self.rank(), acceleration)]).await?;
        op.finish(result).await
    }
    pub async fn rebalance(
        &self,
        array: &mut DistributedArray,
        observations: &[Option<f64>],
        policy: &RebalancePolicy,
    ) -> Result<RebalanceReport> {
        let op = self
            .begin(&(
                "rebalance",
                &array.plan,
                array.precision,
                observations,
                policy,
            ))
            .await?;
        self.validate(array)?;
        ensure!(
            observations.len() == self.size()
                && policy.smoothing.is_finite()
                && (0.0..=1.0).contains(&policy.smoothing)
                && policy.min_improvement.is_finite()
                && (0.0..1.0).contains(&policy.min_improvement)
                && policy.max_migration_fraction.is_finite()
                && (0.0..=1.0).contains(&policy.max_migration_fraction),
            "invalid adaptive policy"
        );
        let mut capacities = array.plan.capacities.clone();
        for (c, observation) in capacities.iter_mut().zip(observations) {
            if let Some(rate) = observation {
                ensure!(
                    rate.is_finite() && *rate > 0.0,
                    "invalid observed compute rate"
                );
                c.weight = (1.0 - policy.smoothing) * c.weight + policy.smoothing * rate;
                c.basis = "smoothed measured throughput".into();
            }
        }
        let axis = match array.plan.layout {
            crate::Layout::Block { axis } => axis,
            _ => anyhow::bail!("adaptive repartitioning currently requires a block layout"),
        };
        let proposed = array.plan.block(
            array.plan.shape.clone(),
            axis,
            array.precision,
            capacities.clone(),
        )?;
        let old: Vec<_> = (0..self.size())
            .map(|r| array.plan.local_elements(r))
            .collect();
        let new: Vec<_> = (0..self.size())
            .map(|r| proposed.local_elements(r))
            .collect();
        let estimate = |counts: &[usize]| {
            counts
                .iter()
                .zip(&capacities)
                .filter(|(_, c)| c.weight > 0.0)
                .map(|(&n, c)| n as f64 / c.weight)
                .fold(0.0, f64::max)
        };
        let old_time = estimate(&old);
        let new_time = estimate(&new);
        let mut moved = 0usize;
        for a in &array.plan.shards {
            for b in &proposed.shards {
                if a.owner != b.owner {
                    if let Some(overlap) = intersection(a, b) {
                        moved += overlap.elements()?;
                    }
                }
            }
        }
        let total = crate::elements(&array.plan.shape)?;
        let fraction = if total == 0 {
            0.0
        } else {
            moved as f64 / total as f64
        };
        let applied = old_time > 0.0
            && new_time < old_time * (1.0 - policy.min_improvement)
            && fraction <= policy.max_migration_fraction;
        if applied {
            *array = op.repartition(array, proposed).await?;
        }
        op.finish(RebalanceReport {
            applied,
            old_predicted_time: old_time,
            new_predicted_time: new_time,
            migration_fraction: fraction,
            old_local_elements: old,
            new_local_elements: new,
        })
        .await
    }
}
fn panel_owner(
    candidates: &[usize],
    count: usize,
    loads: &mut [usize],
    capacities: &[Capacity],
    precision: Precision,
) -> Result<usize> {
    if count == 0 {
        return Ok(candidates[0]);
    }
    let rank = candidates
        .iter()
        .copied()
        .filter(|&r| {
            capacities[r].weight > 0.0
                && ((loads[r] + count) * precision.width()) as u64 <= capacities[r].memory_bytes
        })
        .min_by(|&a, &b| {
            (((loads[a] + count) as f64) / capacities[a].weight)
                .total_cmp(&(((loads[b] + count) as f64) / capacities[b].weight))
                .then_with(|| a.cmp(&b))
        })
        .ok_or_else(|| anyhow::anyhow!("SUMMA panel exceeds row/column admission"))?;
    loads[rank] += count;
    Ok(rank)
}
fn aggregate_capacity(capacities: &[Capacity]) -> Capacity {
    Capacity {
        weight: capacities.iter().map(|c| c.weight).sum(),
        memory_bytes: capacities.iter().map(|c| c.memory_bytes).sum(),
        basis: "Cartesian aggregate of admitted compute rates".into(),
    }
}
fn cuts(counts: Vec<usize>) -> Vec<usize> {
    let mut out = vec![0];
    for count in counts {
        out.push(out.last().unwrap() + count);
    }
    out
}
struct LinearSystem {
    matrix: Vec<f64>,
    plan: PartitionPlan,
    values: Vec<f64>,
    x: Vec<f64>,
    start: usize,
}
impl Op<'_> {
    async fn panels(
        &self,
        a: &PartitionPlan,
        b: &PartitionPlan,
        av: &BTreeMap<usize, Vec<f64>>,
        bv: &BTreeMap<usize, Vec<f64>>,
        grid: [usize; 4],
        p: Precision,
    ) -> Result<(Vec<f64>, Vec<f64>)> {
        let [rows, cols, panels, panel] = grid;
        let mut left = vec![];
        let mut right = vec![];
        for i in 0..rows {
            let id = i * panels + panel;
            let shard = &a.shards[id];
            let members: Vec<_> = (i * cols..(i + 1) * cols).collect();
            if let Some(v) = self
                .broadcast(
                    shard.owner,
                    &members,
                    shard.elements()?,
                    av.get(&id).map(Vec::as_slice),
                    p,
                )
                .await?
            {
                left = v;
            }
        }
        for j in 0..cols {
            let id = panel * cols + j;
            let shard = &b.shards[id];
            let members: Vec<_> = (0..rows).map(|i| i * cols + j).collect();
            if let Some(v) = self
                .broadcast(
                    shard.owner,
                    &members,
                    shard.elements()?,
                    bv.get(&id).map(Vec::as_slice),
                    p,
                )
                .await?
            {
                right = v;
            }
        }
        Ok((left, right))
    }
    async fn system(
        &self,
        a: &DistributedArray,
        b: &DistributedArray,
        x0: Option<&DistributedArray>,
    ) -> Result<LinearSystem> {
        ensure!(
            a.plan.shape.len() == 2
                && a.plan.shape[0] == a.plan.shape[1]
                && b.plan.shape == vec![a.plan.shape[0]]
                && a.precision == b.precision,
            "solver shape/precision mismatch"
        );
        let p = a.precision;
        let n = a.plan.shape[0];
        let ap = self.ctx.plan(vec![n, n], 0, p)?;
        let a = self.repartition(a, ap.clone()).await?;
        let plan = ap.explicit(
            vec![n],
            ap.shards
                .iter()
                .map(|s| Shard {
                    owner: s.owner,
                    origin: vec![s.origin[0]],
                    shape: vec![s.shape[0]],
                })
                .collect(),
            "solver-rows",
            p,
        )?;
        let b = self.repartition(b, plan.clone()).await?;
        let x = if let Some(x) = x0 {
            ensure!(x.precision == p, "initial guess precision differs");
            self.local_values(&self.repartition(x, plan.clone()).await?)
                .await?
                .remove(0)
                .1
        } else {
            vec![0.0; plan.shards[self.ctx.rank()].shape[0]]
        };
        let matrix = self.local_values(&a).await?.remove(0).1;
        let values = self.local_values(&b).await?.remove(0).1;
        let start = plan.shards[self.ctx.rank()].origin[0];
        Ok(LinearSystem {
            matrix,
            plan,
            values,
            x,
            start,
        })
    }
    async fn vector_global(
        &self,
        plan: &PartitionPlan,
        values: &[f64],
        p: Precision,
    ) -> Result<Vec<f64>> {
        let all: Vec<_> = (0..self.ctx.size()).collect();
        let mut out = vec![0.0; plan.shape[0]];
        for shard in &plan.shards {
            let data = self
                .broadcast(
                    shard.owner,
                    &all,
                    shard.elements()?,
                    if shard.owner == self.ctx.rank() {
                        Some(values)
                    } else {
                        None
                    },
                    p,
                )
                .await?
                .unwrap();
            out[shard.origin[0]..shard.origin[0] + data.len()].copy_from_slice(&data);
        }
        Ok(out)
    }
    async fn true_residual(
        &self,
        matrix: &[f64],
        plan: &PartitionPlan,
        local_x: &[f64],
        rhs: &[f64],
        storage: Precision,
    ) -> Result<(Vec<f64>, f64)> {
        let x = self.vector_global(plan, local_x, storage).await?;
        let a = matrix.to_vec();
        let b = rhs.to_vec();
        let rows = b.len();
        let residual = self
            .compute(move |stop| {
                let ax = kernels::matvec(&a, &x, rows, Precision::F64, stop)?;
                Ok(b.into_iter()
                    .zip(ax)
                    .map(|(b, a)| b - a)
                    .collect::<Vec<_>>())
            })
            .await?;
        let norm = self
            .reduce(
                &[kernels::dot(&residual, &residual, Precision::F64)],
                Precision::F64,
                Reduction::Sum,
            )
            .await?[0]
            .sqrt();
        Ok((residual, norm))
    }
    async fn row_matvec(
        &self,
        matrix: &[f64],
        plan: &PartitionPlan,
        local_x: &[f64],
        p: Precision,
    ) -> Result<Vec<f64>> {
        let x = self.vector_global(plan, local_x, p).await?;
        let matrix = matrix.to_vec();
        let rows = plan.shards[self.ctx.rank()].shape[0];
        self.compute(move |stop| kernels::matvec(&matrix, &x, rows, p, stop))
            .await
    }
}
