use crate::Precision;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_ELEMENTS: usize = 8 * 1024 * 1024;
pub const MAX_SHARDS: usize = 4096;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub weight: f64,
    pub memory_bytes: u64,
    pub basis: String,
}
impl Capacity {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.weight.is_finite()
                && self.weight >= 0.0
                && self.memory_bytes > 0
                && !self.basis.is_empty()
                && self.basis.len() <= 256,
            "invalid worker capacity"
        );
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    pub worker_id: String,
    pub session: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Shard {
    pub owner: usize,
    pub origin: Vec<usize>,
    pub shape: Vec<usize>,
}
impl Shard {
    pub fn elements(&self) -> Result<usize> {
        elements(&self.shape)
    }
    pub fn global_index(&self, local: usize, global_shape: &[usize]) -> usize {
        let mut offset = local;
        let mut index = 0;
        let mut stride = 1;
        for d in (0..self.shape.len()).rev() {
            let coordinate = if self.shape[d] == 0 {
                0
            } else {
                offset % self.shape[d]
            };
            offset = offset.checked_div(self.shape[d]).unwrap_or(0);
            index += (self.origin[d] + coordinate) * stride;
            stride *= global_shape[d];
        }
        index
    }
    pub fn offset(&self, coordinates: &[usize]) -> Option<usize> {
        let mut offset = 0;
        for (d, &c) in coordinates.iter().enumerate() {
            if c < self.origin[d] || c - self.origin[d] >= self.shape[d] {
                return None;
            }
            offset = offset * self.shape[d] + c - self.origin[d];
        }
        Some(offset)
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Layout {
    Block { axis: usize },
    Tiled { tile_shape: Vec<usize> },
    Explicit { label: String },
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PartitionPlan {
    pub version: u32,
    pub group_digest: String,
    pub owners: Vec<Owner>,
    pub shape: Vec<usize>,
    pub layout: Layout,
    pub capacities: Vec<Capacity>,
    pub shards: Vec<Shard>,
}
pub fn elements(shape: &[usize]) -> Result<usize> {
    ensure!(shape.len() <= 16, "tensor rank exceeds 16");
    let mut count = 1usize;
    for &dim in shape {
        ensure!(dim <= MAX_ELEMENTS, "numerical axis exceeds 8M elements");
        count = count
            .checked_mul(dim)
            .ok_or_else(|| anyhow::anyhow!("shape product overflow"))?;
    }
    ensure!(count <= MAX_ELEMENTS, "numerical array exceeds 8M elements");
    Ok(count)
}
pub fn coordinates(mut index: usize, shape: &[usize]) -> Vec<usize> {
    let mut result = vec![0; shape.len()];
    for d in (0..shape.len()).rev() {
        if shape[d] > 0 {
            result[d] = index % shape[d];
            index /= shape[d];
        }
    }
    result
}
/// Memory-capped weighted apportionment, deterministic ties by rank.
pub fn weighted_counts(
    total: usize,
    capacities: &[Capacity],
    bytes_per_unit: usize,
) -> Result<Vec<usize>> {
    ensure!(
        !capacities.is_empty() && capacities.len() <= 64,
        "invalid capacity count"
    );
    for c in capacities {
        c.validate()?;
    }
    let caps: Vec<_> = capacities
        .iter()
        .map(|c| {
            if c.weight == 0.0 {
                0
            } else if bytes_per_unit == 0 {
                total
            } else {
                (c.memory_bytes / (bytes_per_unit as u64)).min(total as u64) as usize
            }
        })
        .collect();
    ensure!(
        caps.iter().sum::<usize>() >= total,
        "insufficient positive-weight memory capacity"
    );
    let mut counts = vec![0; capacities.len()];
    let mut remaining = total;
    while remaining > 0 {
        let weight: f64 = capacities
            .iter()
            .zip(&counts)
            .zip(&caps)
            .filter(|((_, n), cap)| n < cap)
            .map(|((c, _), _)| c.weight)
            .sum();
        ensure!(
            weight.is_finite() && weight > 0.0,
            "capacity weights cannot be normalized"
        );
        let before = remaining;
        let mut fractions = vec![];
        for (rank, c) in capacities.iter().enumerate() {
            if counts[rank] >= caps[rank] {
                continue;
            }
            let target = before as f64 * (c.weight / weight);
            let add = (target.floor() as usize)
                .min(caps[rank] - counts[rank])
                .min(remaining);
            counts[rank] += add;
            remaining -= add;
            fractions.push((rank, target - target.floor()));
        }
        fractions.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for (rank, _) in fractions {
            if remaining > 0 && counts[rank] < caps[rank] {
                counts[rank] += 1;
                remaining -= 1;
            }
        }
        ensure!(remaining < before, "weighted partition made no progress");
    }
    Ok(counts)
}
impl PartitionPlan {
    pub fn validate(&self, precision: Precision) -> Result<()> {
        ensure!(
            self.version == 1 && !self.group_digest.is_empty(),
            "unsupported/unbound partition plan"
        );
        ensure!(
            !self.owners.is_empty()
                && self.owners.len() <= 64
                && self.capacities.len() == self.owners.len(),
            "invalid ownership metadata"
        );
        let identities: std::collections::BTreeSet<_> = self
            .owners
            .iter()
            .map(|o| (&o.worker_id, &o.session))
            .collect();
        ensure!(
            identities.len() == self.owners.len(),
            "duplicate partition owner"
        );
        for c in &self.capacities {
            c.validate()?;
        }
        let total = elements(&self.shape)?;
        ensure!(self.shards.len() <= MAX_SHARDS, "too many local partitions");
        let mut covered = 0;
        let mut local = vec![0usize; self.owners.len()];
        for (i, s) in self.shards.iter().enumerate() {
            ensure!(
                s.owner < self.owners.len()
                    && s.origin.len() == self.shape.len()
                    && s.shape.len() == self.shape.len(),
                "invalid shard rank/owner"
            );
            for d in 0..self.shape.len() {
                ensure!(
                    s.origin[d] <= self.shape[d] && s.shape[d] <= self.shape[d] - s.origin[d],
                    "shard is outside the global tensor"
                );
            }
            let n = s.elements()?;
            covered += n;
            local[s.owner] += n;
            if n > 0 {
                for other in &self.shards[..i] {
                    if other.elements()? > 0 {
                        ensure!(
                            !(0..self.shape.len())
                                .all(|d| s.origin[d] < other.origin[d] + other.shape[d]
                                    && other.origin[d] < s.origin[d] + s.shape[d]),
                            "overlapping partitions"
                        );
                    }
                }
            }
        }
        ensure!(
            covered == total,
            "partitions do not cover the global tensor"
        );
        for (rank, count) in local.iter().enumerate() {
            ensure!(
                (*count as u64) * precision.width() as u64 <= self.capacities[rank].memory_bytes,
                "partition exceeds worker memory admission"
            );
            ensure!(
                *count == 0 || self.capacities[rank].weight > 0.0,
                "zero-capacity worker owns data"
            );
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }
    pub fn local_elements(&self, rank: usize) -> usize {
        self.shards
            .iter()
            .filter(|s| s.owner == rank)
            .map(|s| s.shape.iter().product::<usize>())
            .sum()
    }
    pub fn block(
        &self,
        shape: Vec<usize>,
        axis: usize,
        precision: Precision,
        capacities: Vec<Capacity>,
    ) -> Result<Self> {
        elements(&shape)?;
        ensure!(axis < shape.len(), "block axis outside tensor rank");
        let plane: usize = shape
            .iter()
            .enumerate()
            .filter(|(d, _)| *d != axis)
            .map(|(_, n)| n)
            .product();
        let counts = weighted_counts(shape[axis], &capacities, plane * precision.width())?;
        let mut origin = 0;
        let mut shards = vec![];
        for (rank, count) in counts.into_iter().enumerate() {
            let mut start = vec![0; shape.len()];
            let mut extent = shape.clone();
            start[axis] = origin;
            extent[axis] = count;
            shards.push(Shard {
                owner: rank,
                origin: start,
                shape: extent,
            });
            origin += count;
        }
        let plan = Self {
            shape,
            layout: Layout::Block { axis },
            capacities,
            shards,
            ..self.clone()
        };
        plan.validate(precision)?;
        Ok(plan)
    }
    pub fn tiled(
        &self,
        shape: Vec<usize>,
        tile_shape: Vec<usize>,
        precision: Precision,
    ) -> Result<Self> {
        elements(&shape)?;
        ensure!(
            tile_shape.len() == shape.len() && tile_shape.iter().all(|&n| n > 0),
            "invalid tile shape"
        );
        let grid: Vec<_> = shape
            .iter()
            .zip(&tile_shape)
            .map(|(n, t)| n.div_ceil(*t))
            .collect();
        let tiles = elements(&grid)?;
        ensure!(tiles <= MAX_SHARDS, "too many tiles");
        let mut loads = vec![0usize; self.owners.len()];
        let mut shards = vec![];
        for tile in 0..tiles {
            let position = coordinates(tile, &grid);
            let origin: Vec<_> = position
                .iter()
                .zip(&tile_shape)
                .map(|(i, t)| i * t)
                .collect();
            let extent: Vec<_> = shape
                .iter()
                .zip(&origin)
                .zip(&tile_shape)
                .map(|((n, o), t)| t.min(&(n - o)).to_owned())
                .collect();
            let n = elements(&extent)?;
            let owner = (0..self.owners.len())
                .filter(|&rank| {
                    self.capacities[rank].weight > 0.0
                        && ((loads[rank] + n) * precision.width()) as u64
                            <= self.capacities[rank].memory_bytes
                })
                .min_by(|&a, &b| {
                    (((loads[a] + n) as f64) / self.capacities[a].weight)
                        .total_cmp(&(((loads[b] + n) as f64) / self.capacities[b].weight))
                        .then_with(|| a.cmp(&b))
                })
                .ok_or_else(|| anyhow::anyhow!("tile cannot fit an admitted worker"))?;
            loads[owner] += n;
            shards.push(Shard {
                owner,
                origin,
                shape: extent,
            });
        }
        let plan = Self {
            shape,
            layout: Layout::Tiled { tile_shape },
            shards,
            ..self.clone()
        };
        plan.validate(precision)?;
        Ok(plan)
    }
    pub fn explicit(
        &self,
        shape: Vec<usize>,
        shards: Vec<Shard>,
        label: &str,
        precision: Precision,
    ) -> Result<Self> {
        let p = Self {
            shape,
            shards,
            layout: Layout::Explicit {
                label: label.into(),
            },
            ..self.clone()
        };
        p.validate(precision)?;
        Ok(p)
    }
    pub fn permutation(&self, axes: &[usize], precision: Precision) -> Result<Self> {
        ensure!(
            axes.len() == self.shape.len()
                && axes
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    == (0..axes.len()).collect(),
            "invalid axis permutation"
        );
        self.explicit(
            axes.iter().map(|&d| self.shape[d]).collect(),
            self.shards
                .iter()
                .map(|s| Shard {
                    owner: s.owner,
                    origin: axes.iter().map(|&d| s.origin[d]).collect(),
                    shape: axes.iter().map(|&d| s.shape[d]).collect(),
                })
                .collect(),
            "axis-permutation",
            precision,
        )
    }
}
