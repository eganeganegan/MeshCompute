//! Reproducible workloads used by the native numerical entry point and validators.
use crate::*;
use anyhow::{Result, ensure};
use mesh_collective::Reduction;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Workload {
    Matmul,
    Matvec,
    Dot,
    Reduce,
    Transpose,
    Norm,
    Axpby,
    AxpbyUnfused,
    Cg,
    Jacobi,
    MonteCarlo,
    Nbody,
    Histogram,
    Repartition,
    Adaptive,
    TensorPermute,
}
fn iterations() -> usize {
    5
}
fn warmup() -> usize {
    2
}
fn seed() -> u64 {
    7
}
fn precision() -> Precision {
    Precision::F64
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub operation: Workload,
    pub size: usize,
    #[serde(default = "precision")]
    pub precision: Precision,
    #[serde(default = "iterations")]
    pub iterations: usize,
    #[serde(default = "warmup")]
    pub warmup: usize,
    #[serde(default = "seed")]
    pub seed: u64,
    #[serde(default)]
    pub tuning: Tuning,
    #[serde(default)]
    pub solver: SolverConfig,
    #[serde(default)]
    pub weights: Option<Vec<f64>>,
    #[serde(default)]
    pub tiled: bool,
    #[serde(default)]
    pub emit_values: bool,
}
impl Case {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.iterations > 0
                && self.iterations <= 20
                && self.warmup <= 100
                && self.size <= 8 * 1024 * 1024,
            "invalid workload/sample bounds"
        );
        self.solver.validate()?;
        let count = match self.operation {
            Workload::Matmul
            | Workload::Matvec
            | Workload::Transpose
            | Workload::Cg
            | Workload::Jacobi => self.size.checked_mul(self.size),
            Workload::Nbody => self.size.checked_mul(3),
            Workload::TensorPermute => self.size.checked_mul(6),
            _ => Some(self.size),
        };
        ensure!(
            count.is_some_and(|n| n <= 8 * 1024 * 1024),
            "workload exceeds global numerical allocation bound"
        );
        if self.operation == Workload::MonteCarlo {
            ensure!(self.size > 0, "Monte Carlo needs samples");
        }
        Ok(())
    }
}
pub fn matrix_a(index: usize, n: usize) -> f64 {
    let (i, j) = (index / n, index % n);
    ((i * 17 + j * 13 + 7) % 31) as f64 / 31.0 - 0.5
}
pub fn matrix_b(index: usize, n: usize) -> f64 {
    let (i, j) = (index / n, index % n);
    ((i * 11 + j * 19 + 3) % 29) as f64 / 29.0 - 0.5
}
pub fn vector_a(i: usize) -> f64 {
    ((i * 17 + 7) % 101) as f64 / 101.0 - 0.5
}
pub fn vector_b(i: usize) -> f64 {
    ((i * 11 + 3) % 97) as f64 / 97.0 - 0.5
}
pub fn spd(index: usize, n: usize) -> f64 {
    let (i, j) = (index / n, index % n);
    if i == j {
        4.0 + (i % 7) as f64 * 0.01
    } else if i.abs_diff(j) == 1 {
        -1.0
    } else {
        0.0
    }
}
pub fn position(index: usize, seed: u64) -> f64 {
    serial::counter_unit(seed, index as u64) - 0.5
}
pub fn mass(i: usize) -> f64 {
    1.0 + (i % 5) as f64 * 0.1
}

pub struct Prepared {
    a: Option<DistributedArray>,
    b: Option<DistributedArray>,
    two: Option<DistributedArray>,
    three: Option<DistributedArray>,
}
pub struct Outcome {
    pub array: Option<DistributedArray>,
    pub values: Vec<f64>,
    pub details: Value,
    pub metrics: Metrics,
}
fn outcome(
    ctx: &NumericalContext,
    array: Option<DistributedArray>,
    values: Vec<f64>,
    details: Value,
) -> Outcome {
    Outcome {
        array,
        values,
        details,
        metrics: ctx.metrics(),
    }
}
pub async fn prepare(ctx: &NumericalContext, case: &Case) -> Result<Prepared> {
    let n = case.size;
    let p = case.precision;
    let mut prepared = Prepared {
        a: None,
        b: None,
        two: None,
        three: None,
    };
    if case.operation == Workload::MonteCarlo {
        return Ok(prepared);
    }
    let shape = match case.operation {
        Workload::Matmul
        | Workload::Matvec
        | Workload::Transpose
        | Workload::Cg
        | Workload::Jacobi => vec![n, n],
        Workload::Nbody => vec![n, 3],
        Workload::TensorPermute => vec![n, 2, 3],
        _ => vec![n],
    };
    let plan = if case.tiled {
        ctx.tiled_plan(
            shape.clone(),
            shape.iter().map(|&d| d.clamp(1, 16)).collect(),
            p,
        )?
    } else {
        ctx.plan(shape, 0, p)?
    };
    let operation = case.operation;
    let seed = case.seed;
    prepared.a = Some(
        ctx.from_function(plan, p, move |i| match operation {
            Workload::Cg | Workload::Jacobi => spd(i, n),
            Workload::Matmul | Workload::Matvec | Workload::Transpose => matrix_a(i, n),
            Workload::Nbody => position(i, seed),
            _ => vector_a(i),
        })
        .await?,
    );
    let bshape = if case.operation == Workload::Matmul {
        vec![n, n]
    } else {
        vec![n]
    };
    if matches!(
        case.operation,
        Workload::Matmul
            | Workload::Matvec
            | Workload::Dot
            | Workload::Axpby
            | Workload::AxpbyUnfused
            | Workload::Cg
            | Workload::Jacobi
            | Workload::Nbody
    ) {
        prepared.b = Some(
            ctx.from_function(ctx.plan(bshape, 0, p)?, p, move |i| match operation {
                Workload::Matmul => matrix_b(i, n),
                Workload::Nbody => mass(i),
                _ => vector_b(i),
            })
            .await?,
        );
    }
    if case.operation == Workload::AxpbyUnfused {
        prepared.two = Some(
            ctx.from_function(ctx.plan(vec![n], 0, p)?, p, |_| 2.0)
                .await?,
        );
        prepared.three = Some(
            ctx.from_function(ctx.plan(vec![n], 0, p)?, p, |_| 3.0)
                .await?,
        );
    }
    Ok(prepared)
}
pub async fn run(ctx: &NumericalContext, case: &Case, prepared: &mut Prepared) -> Result<Outcome> {
    let a = prepared.a.as_ref();
    let b = prepared.b.as_ref();
    match case.operation {
        Workload::Matmul => {
            let array = ctx.matmul(a.unwrap(), b.unwrap()).await?;
            Ok(outcome(
                ctx,
                Some(array),
                vec![],
                json!({"algorithm":"summa"}),
            ))
        }
        Workload::Matvec => {
            let array = ctx.matvec(a.unwrap(), b.unwrap()).await?;
            Ok(outcome(ctx, Some(array), vec![], json!({})))
        }
        Workload::Transpose => {
            let array = ctx.transpose(a.unwrap()).await?;
            Ok(outcome(ctx, Some(array), vec![], json!({})))
        }
        Workload::TensorPermute => {
            let array = ctx.permute_axes(a.unwrap(), &[2, 0, 1]).await?;
            Ok(outcome(ctx, Some(array), vec![], json!({})))
        }
        Workload::Dot => {
            let value = ctx.dot(a.unwrap(), b.unwrap()).await?;
            Ok(outcome(ctx, None, vec![value], json!({})))
        }
        Workload::Reduce => {
            let value = ctx.reduce(a.unwrap(), Reduction::Sum).await?.unwrap();
            Ok(outcome(ctx, None, vec![value], json!({})))
        }
        Workload::Norm => {
            let value = ctx.norm(a.unwrap(), Norm::L2).await?;
            Ok(outcome(ctx, None, vec![value], json!({})))
        }
        Workload::Axpby => {
            let array = ctx.axpby(2.0, a.unwrap(), 3.0, b.unwrap()).await?;
            Ok(outcome(ctx, Some(array), vec![], json!({"fused":true})))
        }
        Workload::AxpbyUnfused => {
            let left = ctx
                .elementwise(a.unwrap(), prepared.two.as_ref().unwrap(), Binary::Multiply)
                .await?;
            let mut stats = ctx.metrics();
            let right = ctx
                .elementwise(
                    b.unwrap(),
                    prepared.three.as_ref().unwrap(),
                    Binary::Multiply,
                )
                .await?;
            merge_metrics(&mut stats, &ctx.metrics());
            let array = ctx.elementwise(&left, &right, Binary::Add).await?;
            merge_metrics(&mut stats, &ctx.metrics());
            let mut out = outcome(ctx, Some(array), vec![], json!({"fused":false}));
            out.metrics = stats;
            Ok(out)
        }
        Workload::Cg | Workload::Jacobi => {
            let result = if case.operation == Workload::Cg {
                ctx.conjugate_gradient(a.unwrap(), b.unwrap(), None, &case.solver)
                    .await?
            } else {
                ctx.jacobi(a.unwrap(), b.unwrap(), None, &case.solver)
                    .await?
            };
            Ok(outcome(
                ctx,
                Some(result.solution),
                vec![],
                json!({"status":result.status,"iterations":result.iterations,"residual_norms":result.residual_norms,"tolerance":result.tolerance}),
            ))
        }
        Workload::MonteCarlo => {
            let result = ctx.monte_carlo(case.size, case.seed).await?;
            Ok(outcome(
                ctx,
                None,
                vec![result.hits as f64, result.estimate, result.standard_error],
                serde_json::to_value(result)?,
            ))
        }
        Workload::Nbody => {
            let array = ctx.nbody(a.unwrap(), b.unwrap(), 1.0, 0.01).await?;
            Ok(outcome(
                ctx,
                Some(array),
                vec![],
                json!({"g":1.0,"softening":0.01}),
            ))
        }
        Workload::Histogram => {
            let result = ctx
                .histogram(a.unwrap(), &[-0.5, -0.25, 0.0, 0.25, 0.5])
                .await?;
            Ok(outcome(
                ctx,
                None,
                result.counts.iter().map(|&n| n as f64).collect(),
                serde_json::to_value(result)?,
            ))
        }
        Workload::Repartition => {
            let input = a.unwrap();
            let mut caps = ctx.capacities().to_vec();
            caps.reverse();
            let plan =
                input
                    .plan()
                    .block(input.plan().shape.clone(), 0, input.precision(), caps)?;
            let array = ctx.repartition(input, plan).await?;
            Ok(outcome(ctx, Some(array), vec![], json!({})))
        }
        Workload::Adaptive => {
            let input = prepared.a.as_mut().unwrap();
            let observations: Vec<_> = (0..ctx.size())
                .map(|r| {
                    Some(if r == 0 {
                        ctx.capacities()[0].weight * 10.0
                    } else {
                        ctx.capacities()[r].weight * 0.1
                    })
                })
                .collect();
            let result = ctx
                .rebalance(
                    input,
                    &observations,
                    &RebalancePolicy {
                        smoothing: 1.0,
                        min_improvement: 0.0,
                        max_migration_fraction: 1.0,
                    },
                )
                .await?;
            let metrics = ctx.metrics();
            let array = prepared.a.take();
            Ok(Outcome {
                array,
                values: vec![],
                details: json!({"policy":result,"observation_source":"declared synthetic throughput perturbation"}),
                metrics,
            })
        }
    }
}
pub fn merge_metrics(a: &mut Metrics, b: &Metrics) {
    a.elapsed_ns += b.elapsed_ns;
    a.communication_ns += b.communication_ns;
    a.compute_ns += b.compute_ns;
    a.staging_ns += b.staging_ns;
    a.buffer_ns += b.buffer_ns;
    a.sent_frame_bytes += b.sent_frame_bytes;
    a.received_frame_bytes += b.received_frame_bytes;
    a.sent_frames += b.sent_frames;
    a.received_frames += b.received_frames;
}
pub struct DenseInput {
    pub a: Vec<f64>,
    pub b: Vec<f64>,
}
impl DenseInput {
    pub fn prepare(case: &Case) -> Self {
        let n = case.size;
        let p = case.precision;
        let (alen, blen) = match case.operation {
            Workload::Matmul => (n * n, n * n),
            Workload::Matvec | Workload::Cg | Workload::Jacobi => (n * n, n),
            Workload::Transpose => (n * n, 0),
            Workload::Nbody => (n * 3, n),
            Workload::TensorPermute => (n * 6, 0),
            Workload::MonteCarlo => (0, 0),
            _ => (n, n),
        };
        Self {
            a: (0..alen)
                .map(|i| {
                    p.store(match case.operation {
                        Workload::Matmul | Workload::Matvec | Workload::Transpose => matrix_a(i, n),
                        Workload::Cg | Workload::Jacobi => spd(i, n),
                        Workload::Nbody => position(i, case.seed),
                        _ => vector_a(i),
                    })
                })
                .collect(),
            b: (0..blen)
                .map(|i| {
                    p.store(match case.operation {
                        Workload::Matmul => matrix_b(i, n),
                        Workload::Nbody => mass(i),
                        _ => vector_b(i),
                    })
                })
                .collect(),
        }
    }
    pub fn run(&self, case: &Case) -> Result<(Vec<f64>, Value)> {
        let n = case.size;
        let p = case.precision;
        let mut details = json!({});
        let out = match case.operation {
            Workload::Matmul => serial::matmul(&self.a, &self.b, [n, n, n], p)?,
            Workload::Matvec => serial::matvec(&self.a, &self.b, n, p)?,
            Workload::Dot => vec![serial::dot(&self.a, &self.b, p)?],
            Workload::Reduce => vec![crate::precision::sum(self.a.iter().copied(), p)],
            Workload::Norm => {
                let scale = self.a.iter().map(|x| x.abs()).fold(0.0, f64::max);
                vec![if scale == 0.0 {
                    0.0
                } else {
                    p.accumulator().store(
                        scale
                            * crate::precision::sum(
                                self.a.iter().map(|&x| {
                                    let z = p.div(x, scale);
                                    p.mul(z, z)
                                }),
                                p,
                            )
                            .sqrt(),
                    )
                }]
            }
            Workload::Axpby | Workload::AxpbyUnfused => self
                .a
                .iter()
                .zip(&self.b)
                .map(|(&a, &b)| p.store(p.add(p.mul(2.0, a), p.mul(3.0, b))))
                .collect(),
            Workload::Transpose => {
                let mut out = vec![0.0; n * n];
                for i in 0..n {
                    for j in 0..n {
                        out[j * n + i] = self.a[i * n + j];
                    }
                }
                out
            }
            Workload::TensorPermute => {
                let mut out = vec![0.0; n * 6];
                for i in 0..n {
                    for j in 0..2 {
                        for k in 0..3 {
                            out[(k * n + i) * 2 + j] = self.a[(i * 2 + j) * 3 + k];
                        }
                    }
                }
                out
            }
            Workload::MonteCarlo => {
                let hits = serial::monte_carlo(n, case.seed)?;
                let probability = hits as f64 / n as f64;
                vec![
                    hits as f64,
                    4.0 * probability,
                    4.0 * (probability * (1.0 - probability) / n as f64).sqrt(),
                ]
            }
            Workload::Nbody => serial::nbody(&self.a, &self.b, 1.0, 0.01, p)?,
            Workload::Histogram => {
                let mut out = vec![0.0; 4];
                for &x in &self.a {
                    let i = if x == 0.5 {
                        3
                    } else {
                        ((x + 0.5) * 4.0).floor() as usize
                    };
                    if i < 4 {
                        out[i] += 1.0;
                    }
                }
                out
            }
            Workload::Repartition | Workload::Adaptive => self.a.clone(),
            Workload::Cg | Workload::Jacobi => {
                let (x, trace, status) = serial_solver(
                    &self.a,
                    &self.b,
                    p,
                    &case.solver,
                    case.operation == Workload::Cg,
                )?;
                details =
                    json!({"iterations":trace.len()-1,"residual_norms":trace,"status":status});
                x
            }
        };
        ensure!(out.iter().all(|x| x.is_finite()), "nonfinite serial result");
        Ok((out, details))
    }
}
fn serial_solver(
    a: &[f64],
    b: &[f64],
    p: Precision,
    config: &SolverConfig,
    cg: bool,
) -> Result<(Vec<f64>, Vec<f64>, SolverStatus)> {
    let n = b.len();
    let mut x = vec![0.0; n];
    let normb = serial::dot(b, b, Precision::F64)?.sqrt();
    let tolerance = config.atol.max(config.rtol * normb);
    let mut r = b.to_vec();
    let mut direction = r.clone();
    let mut rr = serial::dot(&r, &r, p)?;
    let mut trace = vec![normb];
    let mut status = SolverStatus::IterationLimit;
    for iteration in 0..config.max_iterations {
        if *trace.last().unwrap() <= tolerance {
            status = SolverStatus::Converged;
            break;
        }
        if cg {
            let ad = serial::matvec(a, &direction, n, p)?;
            let pap = serial::dot(&direction, &ad, p)?;
            if pap <= 0.0 {
                status = SolverStatus::NonPositiveCurvature;
                break;
            }
            let alpha = p.div(rr, pap);
            for i in 0..n {
                x[i] = p.store(p.add(x[i], p.mul(alpha, direction[i])));
                r[i] = p.store(p.add(r[i], -p.mul(alpha, ad[i])));
            }
            let ax = serial::matvec(a, &x, n, Precision::F64)?;
            let true_r: Vec<_> = b.iter().zip(ax).map(|(&b, a)| b - a).collect();
            let true_norm = serial::dot(&true_r, &true_r, Precision::F64)?.sqrt();
            trace.push(true_norm);
            if true_norm <= tolerance {
                status = SolverStatus::Converged;
                break;
            }
            let replacement = config.residual_replacement > 0
                && (iteration + 1) % config.residual_replacement == 0;
            if replacement {
                r = true_r.into_iter().map(|v| p.store(v)).collect();
            }
            let next = serial::dot(&r, &r, p)?;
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
        } else {
            for _ in 0..config.local_sweeps {
                let mut next = vec![0.0; n];
                for i in 0..n {
                    let off = crate::precision::sum(
                        (0..n)
                            .filter(|&j| j != i)
                            .map(|j| p.mul(a[i * n + j], x[j])),
                        p,
                    );
                    next[i] = p.store(p.div(p.add(b[i], -off), a[i * n + i]));
                }
                x = next;
            }
            let ax = serial::matvec(a, &x, n, Precision::F64)?;
            let r: Vec<_> = b.iter().zip(ax).map(|(&b, a)| b - a).collect();
            trace.push(serial::dot(&r, &r, Precision::F64)?.sqrt());
        }
    }
    if *trace.last().unwrap() <= tolerance {
        status = SolverStatus::Converged;
    }
    Ok((x, trace, status))
}
