use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, net::SocketAddr};

pub const WIRE_VERSION: u32 = 1;
pub const MAX_RANKS: usize = 64;
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub worker_id: String,
    /// Running worker session/attempt identity, supplied by the group launcher.
    pub session: String,
    pub data_address: SocketAddr,
    /// Operator supplied locality domain, e.g. physical host ID. Never inferred from architecture.
    pub domain: String,
    pub architecture: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub version: u32,
    pub id: String,
    /// A fresh unique attempt ID is required after every abort/restart.
    pub epoch: String,
    pub control_address: SocketAddr,
    /// Position in this immutable list assigns rank. All participants agree on its digest.
    pub members: Vec<Member>,
}
impl Group {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == WIRE_VERSION,
            "unsupported group wire version"
        );
        ensure!(
            !self.members.is_empty() && self.members.len() <= MAX_RANKS,
            "group must contain 1..=64 ranks"
        );
        for value in [&self.id, &self.epoch] {
            ensure!(
                !value.is_empty() && value.len() <= 128,
                "invalid group identity"
            );
        }
        let mut ids = BTreeSet::new();
        let mut endpoints = BTreeSet::from([self.control_address]);
        ensure!(
            self.control_address.port() != 0 && !self.control_address.ip().is_unspecified(),
            "control endpoint must be reachable"
        );
        for member in &self.members {
            for value in [
                &member.worker_id,
                &member.session,
                &member.domain,
                &member.architecture,
            ] {
                ensure!(
                    !value.is_empty() && value.len() <= 128,
                    "invalid member metadata"
                );
            }
            ensure!(
                ids.insert(&member.worker_id),
                "duplicate group worker identity"
            );
            ensure!(
                member.data_address.port() != 0
                    && !member.data_address.ip().is_unspecified()
                    && endpoints.insert(member.data_address),
                "invalid or duplicate peer endpoint"
            );
        }
        Ok(())
    }
    pub fn rank(&self, worker_id: &str, session: &str) -> Result<usize> {
        self.members
            .iter()
            .position(|m| m.worker_id == worker_id && m.session == session)
            .ok_or_else(|| anyhow::anyhow!("worker session is not admitted to group"))
    }
    pub fn digest(&self) -> Result<String> {
        self.validate()?;
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }
    pub fn domains(&self) -> Vec<Vec<usize>> {
        let mut domains: Vec<Vec<usize>> = vec![];
        for (rank, member) in self.members.iter().enumerate() {
            if let Some(domain) = domains
                .iter_mut()
                .find(|ranks| self.members[ranks[0]].domain == member.domain)
            {
                domain.push(rank);
            } else {
                domains.push(vec![rank]);
            }
        }
        domains
    }
}
