use crate::{
    DistributedArray, NumericalContext, PartitionPlan, Precision, Shard,
    context::{Op, check_stop},
    coordinates,
    precision::sum,
};
use anyhow::{Result, ensure};
use mesh_collective::Reduction;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Binary {
    Add,
    Subtract,
    Multiply,
    Divide,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Unary {
    Negate,
    Abs,
    Sqrt,
    Exp,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Norm {
    L1,
    L2,
    LInf,
}
impl NumericalContext {
    pub fn tiled_plan(
        &self,
        shape: Vec<usize>,
        tile: Vec<usize>,
        precision: Precision,
    ) -> Result<PartitionPlan> {
        self.plan(vec![0], 0, precision)?
            .tiled(shape, tile, precision)
    }
    pub async fn from_function<F>(
        &self,
        plan: PartitionPlan,
        precision: Precision,
        function: F,
    ) -> Result<DistributedArray>
    where
        F: Fn(usize) -> f64 + Send + Sync + 'static,
    {
        let op = self.begin(&("from-function", &plan, precision)).await?;
        self.validate_plan(&plan, precision)?;
        let function = Arc::new(function);
        let mut values = vec![];
        for (id, shard) in plan
            .shards
            .iter()
            .enumerate()
            .filter(|(_, s)| s.owner == self.rank())
        {
            let shard = shard.clone();
            let shape = plan.shape.clone();
            let f = function.clone();
            let data = op
                .compute(move |stop| {
                    let mut data = Vec::with_capacity(shard.elements()?);
                    for i in 0..shard.elements()? {
                        if i % 4096 == 0 {
                            check_stop(stop)?;
                        }
                        data.push(f(shard.global_index(i, &shape)));
                    }
                    Ok(data)
                })
                .await?;
            values.push((id, data));
        }
        let array = op.array(plan, precision, values).await?;
        op.finish(array).await
    }
    /// Values follow local shard IDs, each shard in dense row-major order.
    pub async fn from_local(
        &self,
        plan: PartitionPlan,
        precision: Precision,
        values: Vec<f64>,
    ) -> Result<DistributedArray> {
        let op = self.begin(&("from-local", &plan, precision)).await?;
        self.validate_plan(&plan, precision)?;
        ensure!(
            values.len() == plan.local_elements(self.rank()),
            "local value count differs from ownership"
        );
        let mut offset = 0;
        let mut parts = vec![];
        for (id, s) in plan
            .shards
            .iter()
            .enumerate()
            .filter(|(_, s)| s.owner == self.rank())
        {
            let n = s.elements()?;
            parts.push((id, values[offset..offset + n].to_vec()));
            offset += n;
        }
        let out = op.array(plan, precision, parts).await?;
        op.finish(out).await
    }
    pub async fn materialize(&self, array: &DistributedArray) -> Result<Vec<f64>> {
        let op = self
            .begin(&("materialize", &array.plan, array.precision))
            .await?;
        let out = op.global(array).await?;
        op.finish(out).await
    }
    pub async fn repartition(
        &self,
        array: &DistributedArray,
        plan: PartitionPlan,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("repartition", &array.plan, &plan, array.precision))
            .await?;
        let result = op.repartition(array, plan).await?;
        op.finish(result).await
    }
    pub async fn cast(
        &self,
        array: &DistributedArray,
        precision: Precision,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("cast", &array.plan, array.precision, precision))
            .await?;
        self.validate_plan(&array.plan, precision)?;
        let values = op.local_values(array).await?;
        let out = op.array(array.plan.clone(), precision, values).await?;
        op.finish(out).await
    }
    pub async fn map(
        &self,
        array: &DistributedArray,
        operations: &[Unary],
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("map-chain", &array.plan, array.precision, operations))
            .await?;
        let p = array.precision;
        let mut output = vec![];
        for (id, data) in op.local_values(array).await? {
            let operations = operations.to_vec();
            let out = op
                .compute(move |stop| {
                    let mut out = data;
                    for (i, x) in out.iter_mut().enumerate() {
                        if i % 4096 == 0 {
                            check_stop(stop)?;
                        }
                        for operation in &operations {
                            *x = p.store(match operation {
                                Unary::Negate => -*x,
                                Unary::Abs => x.abs(),
                                Unary::Sqrt => {
                                    if p == Precision::F32 {
                                        (*x as f32).sqrt() as f64
                                    } else {
                                        x.sqrt()
                                    }
                                }
                                Unary::Exp => {
                                    if p == Precision::F32 {
                                        (*x as f32).exp() as f64
                                    } else {
                                        x.exp()
                                    }
                                }
                            });
                        }
                    }
                    Ok(out)
                })
                .await?;
            output.push((id, out));
        }
        let result = op.array(array.plan.clone(), p, output).await?;
        op.finish(result).await
    }
    pub async fn elementwise(
        &self,
        a: &DistributedArray,
        b: &DistributedArray,
        operation: Binary,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&(
                "elementwise",
                &a.plan,
                &b.plan,
                a.precision,
                b.precision,
                operation,
            ))
            .await?;
        ensure!(
            a.plan.shape == b.plan.shape && a.precision == b.precision,
            "elementwise shape/precision mismatch"
        );
        let right = op.aligned_values(b, &a.plan).await?;
        let mut out = vec![];
        let p = a.precision;
        for (id, left) in op.local_values(a).await? {
            let right = right[&id].clone();
            let values = op
                .compute(move |stop| {
                    let mut values = Vec::with_capacity(left.len());
                    for (i, (x, y)) in left.into_iter().zip(right).enumerate() {
                        if i % 4096 == 0 {
                            check_stop(stop)?;
                        }
                        values.push(p.store(match operation {
                            Binary::Add => p.add(x, y),
                            Binary::Subtract => p.add(x, -y),
                            Binary::Multiply => p.mul(x, y),
                            Binary::Divide => p.div(x, y),
                        }));
                    }
                    Ok(values)
                })
                .await?;
            out.push((id, values));
        }
        let result = op.array(a.plan.clone(), p, out).await?;
        op.finish(result).await
    }
    pub async fn axpby(
        &self,
        alpha: f64,
        a: &DistributedArray,
        beta: f64,
        b: &DistributedArray,
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&(
                "fused-axpby",
                alpha,
                beta,
                &a.plan,
                &b.plan,
                a.precision,
                b.precision,
            ))
            .await?;
        ensure!(
            alpha.is_finite() && beta.is_finite(),
            "nonfinite coefficient"
        );
        ensure!(
            a.plan.shape == b.plan.shape && a.precision == b.precision,
            "AXPBY shape/precision mismatch"
        );
        let right = op.aligned_values(b, &a.plan).await?;
        let mut out = vec![];
        let p = a.precision;
        for (id, left) in op.local_values(a).await? {
            let right = right[&id].clone();
            let values = op
                .compute(move |stop| {
                    let mut values = vec![];
                    for (i, (x, y)) in left.into_iter().zip(right).enumerate() {
                        if i % 4096 == 0 {
                            check_stop(stop)?;
                        }
                        values.push(p.store(p.add(p.mul(alpha, x), p.mul(beta, y))));
                    }
                    Ok(values)
                })
                .await?;
            out.push((id, values));
        }
        let result = op.array(a.plan.clone(), p, out).await?;
        op.finish(result).await
    }
    pub async fn reduce(
        &self,
        array: &DistributedArray,
        reduction: Reduction,
    ) -> Result<Option<f64>> {
        let op = self
            .begin(&("reduce", &array.plan, array.precision, reduction))
            .await?;
        let data = op.local_values(array).await?;
        if crate::elements(&array.plan.shape)? == 0 {
            return op
                .finish(match reduction {
                    Reduction::Sum => Some(0.0),
                    Reduction::Product => Some(1.0),
                    _ => None,
                })
                .await;
        }
        let p = array.precision;
        let max = if p == Precision::F32 {
            f32::MAX as f64
        } else {
            f64::MAX
        };
        let value = op
            .compute(move |stop| {
                check_stop(stop)?;
                let values = data.into_iter().flat_map(|(_, v)| v);
                Ok(match reduction {
                    Reduction::Sum => sum(values, p),
                    Reduction::Product => values.fold(1.0, |x, y| p.mul(x, y)),
                    Reduction::Min => values.fold(max, f64::min),
                    Reduction::Max => values.fold(-max, f64::max),
                })
            })
            .await?;
        let out = op.reduce(&[value], p, reduction).await?[0];
        op.finish(Some(out)).await
    }
    pub async fn dot(&self, a: &DistributedArray, b: &DistributedArray) -> Result<f64> {
        let op = self
            .begin(&("dot", &a.plan, &b.plan, a.precision, b.precision))
            .await?;
        ensure!(
            a.plan.shape.len() == 1 && a.plan.shape == b.plan.shape && a.precision == b.precision,
            "dot requires matching vector shape and precision"
        );
        let right = op.aligned_values(b, &a.plan).await?;
        let left = op.local_values(a).await?;
        let p = a.precision;
        let value = op
            .compute(move |stop| {
                check_stop(stop)?;
                Ok(sum(
                    left.iter()
                        .map(|(id, values)| crate::kernels::dot(values, &right[id], p)),
                    p,
                ))
            })
            .await?;
        let total = op.reduce(&[value], p, Reduction::Sum).await?[0];
        op.finish(total).await
    }
    pub async fn norm(&self, array: &DistributedArray, norm: Norm) -> Result<f64> {
        let op = self
            .begin(&("norm", &array.plan, array.precision, norm))
            .await?;
        let result = op.norm(array, norm).await?;
        op.finish(result).await
    }
    pub async fn permute_axes(
        &self,
        array: &DistributedArray,
        axes: &[usize],
    ) -> Result<DistributedArray> {
        let op = self
            .begin(&("permute", &array.plan, array.precision, axes))
            .await?;
        let plan = array.plan.permutation(axes, array.precision)?;
        let mut out = vec![];
        for (id, data) in op.local_values(array).await? {
            let old = array.plan.shards[id].clone();
            let new = plan.shards[id].clone();
            let axes = axes.to_vec();
            let values = op
                .compute(move |stop| {
                    let mut values = vec![0.0; data.len()];
                    for (i, value) in values.iter_mut().enumerate() {
                        if i % 4096 == 0 {
                            check_stop(stop)?;
                        }
                        let c = coordinates(i, &new.shape);
                        let mut original = vec![0; old.shape.len()];
                        for (d, &axis) in axes.iter().enumerate() {
                            original[axis] = c[d] + old.origin[axis];
                        }
                        *value = data[old.offset(&original).unwrap()];
                    }
                    Ok(values)
                })
                .await?;
            out.push((id, values));
        }
        let result = op.array(plan, array.precision, out).await?;
        op.finish(result).await
    }
    pub async fn transpose(&self, array: &DistributedArray) -> Result<DistributedArray> {
        self.permute_axes(array, &[1, 0]).await
    }
}
impl Op<'_> {
    pub async fn aligned_values(
        &self,
        array: &DistributedArray,
        plan: &PartitionPlan,
    ) -> Result<BTreeMap<usize, Vec<f64>>> {
        if array.plan.shards == plan.shards
            && array.plan.shape == plan.shape
            && array.plan.group_digest == plan.group_digest
        {
            Ok(self.local_values(array).await?.into_iter().collect())
        } else {
            let aligned = self.repartition(array, plan.clone()).await?;
            Ok(self.local_values(&aligned).await?.into_iter().collect())
        }
    }

    pub async fn global(&self, array: &DistributedArray) -> Result<Vec<f64>> {
        ensure!(
            crate::elements(&array.plan.shape)? as u64 * 8
                <= self.ctx.capacities()[self.ctx.rank()].memory_bytes,
            "global materialization exceeds admitted host memory"
        );
        let local: BTreeMap<_, _> = self.local_values(array).await?.into_iter().collect();
        let mut values = vec![0.0; crate::elements(&array.plan.shape)?];
        let members: Vec<_> = (0..self.ctx.size()).collect();
        for (id, s) in array.plan.shards.iter().enumerate() {
            let data = self
                .broadcast(
                    s.owner,
                    &members,
                    s.elements()?,
                    local.get(&id).map(Vec::as_slice),
                    array.precision,
                )
                .await?
                .unwrap();
            for (i, value) in data.into_iter().enumerate() {
                values[s.global_index(i, &array.plan.shape)] = value;
            }
        }
        Ok(values)
    }
    pub async fn repartition(
        &self,
        array: &DistributedArray,
        plan: PartitionPlan,
    ) -> Result<DistributedArray> {
        self.ctx.validate(array)?;
        self.ctx.validate_plan(&plan, array.precision)?;
        ensure!(
            array.plan.shape == plan.shape
                && array.plan.group_digest == plan.group_digest
                && array.plan.owners == plan.owners,
            "incompatible repartition group or shape"
        );
        let local: BTreeMap<_, _> = self
            .local_values(array)
            .await?
            .into_iter()
            .map(|(id, v)| (id, Arc::new(v)))
            .collect();
        let mut output: BTreeMap<usize, Vec<f64>> = plan
            .shards
            .iter()
            .enumerate()
            .filter(|(_, s)| s.owner == self.ctx.rank())
            .map(|(id, s)| Ok((id, vec![0.0; s.elements()?])))
            .collect::<Result<_>>()?;
        for (source_id, source) in array.plan.shards.iter().enumerate() {
            for (dest_id, destination) in plan.shards.iter().enumerate() {
                let Some(region) = intersection(source, destination) else {
                    continue;
                };
                let len = region.elements()?;
                let data = if source.owner == self.ctx.rank() {
                    let data = local[&source_id].clone();
                    let source = source.clone();
                    let region = region.clone();
                    Some(
                        self.compute(move |stop| {
                            let mut out = vec![];
                            for i in 0..len {
                                if i % 4096 == 0 {
                                    check_stop(stop)?;
                                }
                                let c: Vec<_> = coordinates(i, &region.shape)
                                    .iter()
                                    .zip(&region.origin)
                                    .map(|(c, o)| c + o)
                                    .collect();
                                out.push(data[source.offset(&c).unwrap()]);
                            }
                            Ok(out)
                        })
                        .await?,
                    )
                } else {
                    None
                };
                let received = self
                    .transfer(
                        source.owner,
                        destination.owner,
                        len,
                        data.as_deref(),
                        array.precision,
                    )
                    .await?;
                if let Some(received) = received {
                    let mut target = output.remove(&dest_id).unwrap();
                    let destination = destination.clone();
                    let updated = self
                        .compute(move |stop| {
                            for (i, value) in received.into_iter().enumerate() {
                                if i % 4096 == 0 {
                                    check_stop(stop)?;
                                }
                                let c: Vec<_> = coordinates(i, &region.shape)
                                    .iter()
                                    .zip(&region.origin)
                                    .map(|(c, o)| c + o)
                                    .collect();
                                target[destination.offset(&c).unwrap()] = value;
                            }
                            Ok(target)
                        })
                        .await?;
                    output.insert(dest_id, updated);
                }
            }
        }
        self.array(plan, array.precision, output.into_iter().collect())
            .await
    }
    pub async fn norm(&self, array: &DistributedArray, norm: Norm) -> Result<f64> {
        let values: Vec<_> = self
            .local_values(array)
            .await?
            .into_iter()
            .flat_map(|(_, v)| v)
            .collect();
        let p = array.precision;
        let local_max = values.iter().map(|x| x.abs()).fold(0.0, f64::max);
        let scale = self
            .reduce(&[local_max], Precision::F64, Reduction::Max)
            .await?[0];
        if matches!(norm, Norm::LInf) || scale == 0.0 {
            return Ok(scale);
        }
        let value = self
            .compute(move |stop| {
                check_stop(stop)?;
                Ok(match norm {
                    Norm::L1 => sum(values.iter().map(|x| x.abs()), p),
                    _ => sum(
                        values.iter().map(|&x| {
                            let x = p.div(x, scale);
                            p.mul(x, x)
                        }),
                        p,
                    ),
                })
            })
            .await?;
        let value = self.reduce(&[value], p, Reduction::Sum).await?[0];
        let result = if matches!(norm, Norm::L1) {
            value
        } else {
            p.accumulator().store(scale * value.sqrt())
        };
        ensure!(result.is_finite(), "norm overflow");
        Ok(result)
    }
}
pub(crate) fn intersection(a: &Shard, b: &Shard) -> Option<Shard> {
    let origin: Vec<_> = a
        .origin
        .iter()
        .zip(&b.origin)
        .map(|(a, b)| (*a).max(*b))
        .collect();
    let shape: Vec<_> = a
        .origin
        .iter()
        .zip(&a.shape)
        .zip(b.origin.iter().zip(&b.shape))
        .zip(&origin)
        .map(|(((a, n), (b, m)), o)| (a + n).min(b + m).saturating_sub(*o))
        .collect();
    if shape.contains(&0) {
        None
    } else {
        Some(Shard {
            owner: b.owner,
            origin,
            shape,
        })
    }
}
