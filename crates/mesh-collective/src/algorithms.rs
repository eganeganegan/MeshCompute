use crate::{Communicator, Endian, Layout, Reduction, Tensor};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Algorithm {
    Linear,
    Tree,
    Ring,
    RecursiveDoubling,
    Hierarchical,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Operation {
    Broadcast {
        root: usize,
        algorithm: Algorithm,
    },
    Scatter {
        root: usize,
    },
    Gather {
        root: usize,
    },
    AllGather {
        algorithm: Algorithm,
    },
    Reduce {
        root: usize,
        reduction: Reduction,
        algorithm: Algorithm,
    },
    AllReduce {
        reduction: Reduction,
        algorithm: Algorithm,
    },
    Barrier,
    AllToAll,
}
impl Operation {
    pub(crate) fn validate(
        &self,
        rank: usize,
        size: usize,
        inputs: &[Tensor],
    ) -> Result<Option<Layout>> {
        let (root, algorithm) = match self {
            Self::Broadcast { root, algorithm }
            | Self::Reduce {
                root, algorithm, ..
            } => (Some(*root), Some(*algorithm)),
            Self::Scatter { root } | Self::Gather { root } => (Some(*root), None),
            Self::AllGather { algorithm } | Self::AllReduce { algorithm, .. } => {
                (None, Some(*algorithm))
            }
            _ => (None, None),
        };
        if let Some(root) = root {
            ensure!(root < size, "collective root outside group");
        }
        if let Some(algorithm) = algorithm {
            match self {
                Self::Broadcast { .. } | Self::Reduce { .. } => ensure!(
                    matches!(
                        algorithm,
                        Algorithm::Linear | Algorithm::Tree | Algorithm::Hierarchical
                    ),
                    "algorithm is unsupported for operation"
                ),
                Self::AllGather { .. } => ensure!(
                    matches!(
                        algorithm,
                        Algorithm::Linear | Algorithm::Ring | Algorithm::RecursiveDoubling
                    ),
                    "algorithm is unsupported for all-gather"
                ),
                _ => {}
            }
            if algorithm == Algorithm::RecursiveDoubling {
                ensure!(
                    size.is_power_of_two(),
                    "recursive doubling requires a power-of-two group"
                );
            }
        }
        let count = match self {
            Self::Barrier => 0,
            Self::AllToAll => size,
            Self::Scatter { root } if *root == rank => size,
            _ => 1,
        };
        ensure!(
            inputs.len() == count,
            "operation requires {count} input tensors on rank {rank}"
        );
        let Some(first) = inputs.first() else {
            return Ok(None);
        };
        for tensor in inputs {
            ensure!(
                tensor.layout() == first.layout(),
                "collective input layouts differ"
            );
        }
        if !matches!(self, Self::Barrier | Self::Broadcast { .. }) {
            ensure!(
                first
                    .bytes()
                    .len()
                    .checked_mul(size)
                    .is_some_and(|n| n <= crate::buffer::MAX_TENSOR_BYTES),
                "aggregate operation exceeds 64 MiB across group contributions"
            );
        }
        Ok(Some(first.layout().clone()))
    }
}
impl Communicator {
    async fn put(
        &self,
        destination: usize,
        sequence: u64,
        phase: u64,
        tensor: &Tensor,
    ) -> Result<()> {
        self.transmit(destination, 1, sequence, phase, tensor).await
    }
    async fn get(&self, source: usize, sequence: u64, phase: u64) -> Result<Tensor> {
        self.accept(source, 1, sequence, phase).await
    }
    async fn exchange_tensor(
        &self,
        destination: usize,
        source: usize,
        sequence: u64,
        phase: u64,
        tensor: &Tensor,
    ) -> Result<Tensor> {
        let (_, received) = tokio::try_join!(
            self.put(destination, sequence, phase, tensor),
            self.get(source, sequence, phase)
        )?;
        Ok(received)
    }
    async fn broadcast_members(
        &self,
        sequence: u64,
        phase: u64,
        root: usize,
        members: &[usize],
        mut value: Option<Tensor>,
        tree: bool,
    ) -> Result<Option<Tensor>> {
        let Some(index) = members.iter().position(|&r| r == self.rank()) else {
            return Ok(None);
        };
        let root_index = members.iter().position(|&r| r == root).unwrap();
        let n = members.len();
        let relative = (index + n - root_index) % n;
        let actual = |r: usize| members[(r + root_index) % n];
        if tree {
            let mut mask = 1;
            while mask < n {
                if relative < mask {
                    if relative + mask < n {
                        self.put(
                            actual(relative + mask),
                            sequence,
                            phase + mask as u64,
                            value.as_ref().unwrap(),
                        )
                        .await?;
                    }
                } else if relative < 2 * mask {
                    value = Some(
                        self.get(actual(relative - mask), sequence, phase + mask as u64)
                            .await?,
                    );
                }
                mask *= 2;
            }
        } else if self.rank() == root {
            for &rank in members {
                if rank != root {
                    self.put(rank, sequence, phase, value.as_ref().unwrap())
                        .await?;
                }
            }
        } else {
            value = Some(self.get(root, sequence, phase).await?);
        }
        Ok(value)
    }
    async fn reduce_members(
        &self,
        round: (u64, u64),
        root: usize,
        members: &[usize],
        mut value: Tensor,
        reduction: Reduction,
        tree: bool,
    ) -> Result<Option<Tensor>> {
        let (sequence, phase) = round;
        let index = members.iter().position(|&r| r == self.rank()).unwrap();
        if !tree {
            if self.rank() != root {
                self.put(root, sequence, phase, &value).await?;
                return Ok(None);
            }
            let mut result = None;
            // Reference order follows the supplied membership order, regardless of root.
            for &rank in members {
                let next = if rank == root {
                    value.clone()
                } else {
                    self.get(rank, sequence, phase).await?
                };
                if let Some(result) = &mut result {
                    Tensor::combine(result, &next, reduction)?;
                } else {
                    result = Some(next);
                }
            }
            return Ok(result);
        }
        let root_index = members.iter().position(|&r| r == root).unwrap();
        let n = members.len();
        let relative = (index + n - root_index) % n;
        let actual = |r: usize| members[(r + root_index) % n];
        let mut mask = 1;
        while mask < n {
            if relative.is_multiple_of(2 * mask) {
                if relative + mask < n {
                    let rhs = self
                        .get(actual(relative + mask), sequence, phase + mask as u64)
                        .await?;
                    value.combine(&rhs, reduction)?;
                }
            } else {
                self.put(
                    actual(relative - mask),
                    sequence,
                    phase + mask as u64,
                    &value,
                )
                .await?;
                return Ok(None);
            }
            mask *= 2;
        }
        Ok(Some(value))
    }
    async fn hierarchical_broadcast(
        &self,
        sequence: u64,
        root: usize,
        value: Option<Tensor>,
    ) -> Result<Tensor> {
        let domains = self.group.manifest().domains();
        let leaders: Vec<_> = domains.iter().map(|d| d[0]).collect();
        let domain = domains.iter().find(|d| d.contains(&self.rank())).unwrap();
        let root_leader = domains.iter().find(|d| d.contains(&root)).unwrap()[0];
        let mut leader_value = if self.rank() == root { value } else { None };
        if root != root_leader {
            if self.rank() == root {
                self.put(root_leader, sequence, 10, leader_value.as_ref().unwrap())
                    .await?;
            }
            if self.rank() == root_leader {
                leader_value = Some(self.get(root, sequence, 10).await?);
            }
        }
        let across = self
            .broadcast_members(sequence, 100, root_leader, &leaders, leader_value, true)
            .await?;
        Ok(self
            .broadcast_members(sequence, 200, domain[0], domain, across, true)
            .await?
            .unwrap())
    }
    async fn hierarchical_reduce(
        &self,
        sequence: u64,
        root: usize,
        value: Tensor,
        reduction: Reduction,
    ) -> Result<Option<Tensor>> {
        let domains = self.group.manifest().domains();
        let leaders: Vec<_> = domains.iter().map(|d| d[0]).collect();
        let domain = domains.iter().find(|d| d.contains(&self.rank())).unwrap();
        let root_leader = domains.iter().find(|d| d.contains(&root)).unwrap()[0];
        let local = self
            .reduce_members((sequence, 300), domain[0], domain, value, reduction, true)
            .await?;
        let mut result = if let Some(local) = local {
            self.reduce_members(
                (sequence, 400),
                root_leader,
                &leaders,
                local,
                reduction,
                true,
            )
            .await?
        } else {
            None
        };
        if root != root_leader {
            if self.rank() == root_leader {
                self.put(root, sequence, 500, result.as_ref().unwrap())
                    .await?;
                result = None;
            }
            if self.rank() == root {
                result = Some(self.get(root_leader, sequence, 500).await?);
            }
        }
        Ok(result)
    }
    async fn ring_reduce(
        &self,
        sequence: u64,
        value: Tensor,
        reduction: Reduction,
    ) -> Result<Tensor> {
        let n = self.size();
        let rank = self.rank();
        let next = (rank + 1) % n;
        let previous = (rank + n - 1) % n;
        if n == 1 {
            return Ok(value);
        }
        let elements = value.bytes().len() / value.layout().dtype.width();
        let boundaries: Vec<_> = (0..=n)
            .map(|i| elements / n * i + (elements % n).min(i))
            .collect();
        let mut chunks = (0..n)
            .map(|i| value.flat_slice(boundaries[i], boundaries[i + 1]))
            .collect::<Result<Vec<_>>>()?;
        for step in 0..n - 1 {
            let send = (rank + n - step) % n;
            let receive = (rank + n - step - 1) % n;
            let received = self
                .exchange_tensor(next, previous, sequence, 1000 + step as u64, &chunks[send])
                .await?;
            chunks[receive].combine(&received, reduction)?;
        }
        for step in 0..n - 1 {
            let send = (rank + 1 + n - step) % n;
            let receive = (rank + n - step) % n;
            chunks[receive] = self
                .exchange_tensor(next, previous, sequence, 2000 + step as u64, &chunks[send])
                .await?;
        }
        Tensor::concatenate(&chunks, value.layout())
    }
    async fn recursive_reduce(
        &self,
        sequence: u64,
        mut value: Tensor,
        reduction: Reduction,
    ) -> Result<Tensor> {
        let mut mask = 1;
        while mask < self.size() {
            let partner = self.rank() ^ mask;
            let mut received = self
                .exchange_tensor(partner, partner, sequence, 3000 + mask as u64, &value)
                .await?;
            if partner < self.rank() {
                received.combine(&value, reduction)?;
                value = received;
            } else {
                value.combine(&received, reduction)?;
            }
            mask *= 2;
        }
        Ok(value)
    }
    pub(crate) async fn run(
        &self,
        sequence: u64,
        operation: &Operation,
        mut inputs: Vec<Tensor>,
    ) -> Result<Vec<Tensor>> {
        let all: Vec<_> = (0..self.size()).collect();
        match *operation {
            Operation::Barrier => {
                // The control-plane Begin/Finish agreement is itself a barrier.
                Ok(vec![])
            }
            Operation::Broadcast { root, algorithm } => {
                let value = (self.rank() == root).then(|| inputs.remove(0));
                let result = if algorithm == Algorithm::Hierarchical {
                    self.hierarchical_broadcast(sequence, root, value).await?
                } else {
                    self.broadcast_members(
                        sequence,
                        0,
                        root,
                        &all,
                        value,
                        algorithm == Algorithm::Tree,
                    )
                    .await?
                    .unwrap()
                };
                Ok(vec![result])
            }
            Operation::Scatter { root } => {
                if self.rank() == root {
                    for (rank, tensor) in inputs.iter().enumerate() {
                        if rank != root {
                            self.put(rank, sequence, 0, tensor).await?;
                        }
                    }
                    Ok(vec![inputs.remove(root)])
                } else {
                    Ok(vec![self.get(root, sequence, 0).await?])
                }
            }
            Operation::Gather { root } => {
                let value = inputs.remove(0);
                if self.rank() == root {
                    let mut result = vec![];
                    for rank in all {
                        result.push(if rank == root {
                            value.clone()
                        } else {
                            self.get(rank, sequence, 0).await?
                        });
                    }
                    Ok(result)
                } else {
                    self.put(root, sequence, 0, &value).await?;
                    Ok(vec![])
                }
            }
            Operation::Reduce {
                root,
                reduction,
                algorithm,
            } => {
                let value = inputs.remove(0);
                let result = if algorithm == Algorithm::Hierarchical {
                    self.hierarchical_reduce(sequence, root, value, reduction)
                        .await?
                } else {
                    self.reduce_members(
                        (sequence, 0),
                        root,
                        &all,
                        value,
                        reduction,
                        algorithm == Algorithm::Tree,
                    )
                    .await?
                };
                Ok(result.into_iter().collect())
            }
            Operation::AllReduce {
                reduction,
                algorithm,
            } => {
                let value = inputs.remove(0);
                let result = match algorithm {
                    Algorithm::Ring => self.ring_reduce(sequence, value, reduction).await?,
                    Algorithm::RecursiveDoubling => {
                        self.recursive_reduce(sequence, value, reduction).await?
                    }
                    Algorithm::Hierarchical => {
                        let reduced = self
                            .hierarchical_reduce(sequence, 0, value, reduction)
                            .await?;
                        self.hierarchical_broadcast(sequence, 0, reduced).await?
                    }
                    _ => {
                        let reduced = self
                            .reduce_members(
                                (sequence, 0),
                                0,
                                &all,
                                value,
                                reduction,
                                algorithm == Algorithm::Tree,
                            )
                            .await?;
                        self.broadcast_members(
                            sequence,
                            100,
                            0,
                            &all,
                            reduced,
                            algorithm == Algorithm::Tree,
                        )
                        .await?
                        .unwrap()
                    }
                };
                Ok(vec![result])
            }
            Operation::AllGather { algorithm } => {
                let value = inputs.remove(0);
                let mut result = vec![None; self.size()];
                result[self.rank()] = Some(value.clone());
                match algorithm {
                    Algorithm::Ring => {
                        let mut forwarded = value;
                        for step in 0..self.size() - 1 {
                            forwarded = self
                                .exchange_tensor(
                                    (self.rank() + 1) % self.size(),
                                    (self.rank() + self.size() - 1) % self.size(),
                                    sequence,
                                    step as u64,
                                    &forwarded,
                                )
                                .await?;
                            result[(self.rank() + self.size() - step - 1) % self.size()] =
                                Some(forwarded.clone());
                        }
                    }
                    Algorithm::RecursiveDoubling => {
                        let mut mask = 1;
                        while mask < self.size() {
                            let partner = self.rank() ^ mask;
                            let base = self.rank() / mask * mask;
                            let remote = partner / mask * mask;
                            let parts: Vec<_> = (base..base + mask)
                                .map(|i| result[i].as_ref().unwrap().clone())
                                .collect();
                            let elements = value.bytes().len() / value.layout().dtype.width();
                            let packed = Tensor::concatenate(
                                &parts,
                                &Layout {
                                    dtype: value.layout().dtype,
                                    shape: vec![(elements * mask) as u64],
                                },
                            )?;
                            let received = self
                                .exchange_tensor(partner, partner, sequence, mask as u64, &packed)
                                .await?;
                            ensure!(
                                received.bytes().len() == packed.bytes().len(),
                                "recursive all-gather size mismatch"
                            );
                            for i in 0..mask {
                                let slice =
                                    received.flat_slice(i * elements, (i + 1) * elements)?;
                                result[remote + i] = Some(Tensor::new(
                                    value.layout().dtype,
                                    value.layout().shape.clone(),
                                    slice.bytes().to_vec(),
                                    Endian::Little,
                                )?);
                            }
                            mask *= 2;
                        }
                    }
                    _ => {
                        if self.rank() == 0 {
                            for (rank, slot) in result.iter_mut().enumerate().skip(1) {
                                *slot = Some(self.get(rank, sequence, 0).await?);
                            }
                        } else {
                            self.put(0, sequence, 0, &value).await?;
                        }
                        for (rank, slot) in result.iter_mut().enumerate() {
                            *slot = self
                                .broadcast_members(
                                    sequence,
                                    100 + rank as u64 * 100,
                                    0,
                                    &all,
                                    slot.take(),
                                    false,
                                )
                                .await?;
                        }
                    }
                }
                Ok(result.into_iter().map(Option::unwrap).collect())
            }
            Operation::AllToAll => {
                let mut result = vec![None; self.size()];
                result[self.rank()] = Some(inputs[self.rank()].clone());
                for step in 1..self.size() {
                    let destination = (self.rank() + step) % self.size();
                    let source = (self.rank() + self.size() - step) % self.size();
                    result[source] = Some(
                        self.exchange_tensor(
                            destination,
                            source,
                            sequence,
                            step as u64,
                            &inputs[destination],
                        )
                        .await?,
                    );
                }
                Ok(result.into_iter().map(Option::unwrap).collect())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reductions_reject_aggregate_buffers_that_can_starve_receive_admission() {
        let input = Tensor::new(
            crate::DType::U8,
            vec![17 * 1024 * 1024],
            vec![0; 17 * 1024 * 1024],
            Endian::Little,
        )
        .unwrap();
        for algorithm in [
            Algorithm::Linear,
            Algorithm::Tree,
            Algorithm::Ring,
            Algorithm::RecursiveDoubling,
            Algorithm::Hierarchical,
        ] {
            assert!(
                Operation::AllReduce {
                    reduction: Reduction::Sum,
                    algorithm
                }
                .validate(0, 4, std::slice::from_ref(&input))
                .is_err()
            );
        }
        assert!(
            Operation::Broadcast {
                root: 0,
                algorithm: Algorithm::Tree
            }
            .validate(0, 4, &[input])
            .is_ok()
        );
    }
}
