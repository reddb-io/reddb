//! Operator-supplied multi-level failure domains for live cluster placement.
//! Supports both structured (`region=...,zone=...,rack=...,host=...,disk=...`)
//! and legacy shorthand (`host` or `host/disk`) specs via [`FailureDomainMap`].
//! Peers without any entry share one unknown domain when a map is non-empty.

use std::collections::BTreeMap;

use super::*;
use crate::cluster::failure_domain::FailureDomainMap;

#[derive(Default, Debug, Clone)]
pub(super) struct FailureDomains(BTreeMap<String, FailureDomainMap>);

impl FailureDomains {
    pub(super) fn from_map(map: BTreeMap<String, FailureDomainMap>) -> Self {
        Self(map)
    }

    /// Parse `REDDB_CLUSTER_FAILURE_DOMAINS` fail-closed.
    /// Returns an empty map when the env var is unset or whitespace-only.
    pub(super) fn from_env() -> Result<Self, String> {
        let Ok(raw) = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS") else {
            return Ok(Self::default());
        };
        Self::parse_strict(&raw)
    }

    /// Parse a cluster failure-domain env string fail-closed.
    pub(super) fn parse_strict(raw: &str) -> Result<Self, String> {
        FailureDomainMap::parse_cluster_env(raw)
            .map(Self)
            .map_err(|err| format!("invalid REDDB_CLUSTER_FAILURE_DOMAINS: {err}"))
    }

    /// Compatibility parser returning `None` on empty or malformed specs.
    #[cfg(test)]
    pub(super) fn parse(raw: &str) -> Option<Self> {
        if raw.trim().is_empty() {
            return None;
        }
        Self::parse_strict(raw).ok()
    }

    fn normalize_id(id: &str) -> &str {
        id.strip_prefix("CN=").unwrap_or(id)
    }

    pub(super) fn get(&self, id: &str) -> Option<&FailureDomainMap> {
        self.0.get(Self::normalize_id(id))
    }

    pub(super) fn labels_for(&self, id: &str) -> BTreeMap<String, String> {
        self.get(id)
            .map(|fd| fd.as_map().clone())
            .unwrap_or_default()
    }

    pub(super) fn upsert_labels(&mut self, id: &str, labels: &BTreeMap<String, String>) {
        if labels.is_empty() {
            return;
        }
        if let Ok(fd) = FailureDomainMap::from_map(labels.clone()) {
            self.0.insert(Self::normalize_id(id).to_owned(), fd);
        }
    }

    pub(super) fn host(&self, id: &str) -> Option<&str> {
        self.get(id)?.host()
    }

    pub(super) fn disk(&self, id: &str) -> Option<&str> {
        self.get(id)?.disk()
    }

    pub(super) fn domain_value(&self, id: &str, key: &str) -> Option<&str> {
        self.get(id)?.domain_value(key)
    }

    pub(super) fn shares_spread_domain(&self, left: &str, right: &str, spread_key: &str) -> bool {
        match (self.get(left), self.get(right)) {
            (Some(left_fd), Some(right_fd)) => left_fd.shares_domain(right_fd, spread_key),
            _ => false,
        }
    }

    pub(super) fn occupied<'a>(
        &self,
        id: &str,
        mut holders: impl Iterator<Item = &'a str>,
    ) -> bool {
        if self.0.is_empty() {
            return false;
        }
        let target = self.get(id);
        holders.any(|holder| match (self.get(holder), target) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                right.host().is_some_and(|host| left.host() == Some(host))
                    || right.disk().is_some_and(|disk| left.disk() == Some(disk))
            }
            _ => false,
        })
    }

    /// Preserve the candidate order as the tie breaker. Retain RF when there
    /// are fewer hosts than copies, without repeating a member.
    pub(super) fn mirrors<'a>(
        &self,
        owner: &str,
        candidates: impl Iterator<Item = &'a str>,
        count: usize,
    ) -> Vec<String> {
        let mut chosen = Vec::with_capacity(count);
        if count == 0 {
            return chosen;
        }
        let mut fallback = Vec::new();
        for id in candidates {
            let holders = std::iter::once(owner).chain(chosen.iter().map(String::as_str));
            if self.occupied(id, holders) {
                fallback.push(id);
            } else {
                chosen.push(id.to_owned());
                if chosen.len() == count {
                    return chosen;
                }
            }
        }
        chosen.extend(
            fallback
                .into_iter()
                .take(count - chosen.len())
                .map(str::to_owned),
        );
        chosen
    }

    /// Compare physical spread before considering logical load. When
    /// `spread_key` is set, never allow a move that co-locates copies in the
    /// same `spread_key` domain (or onto a member missing the `spread_key`
    /// label). An absent map leaves the original node-only balancing order
    /// unchanged.
    pub(super) fn move_score_with_spread(
        &self,
        range: &RangeOwnership,
        from: &NodeIdentity,
        to: &NodeIdentity,
        spread_key: Option<&str>,
    ) -> Option<bool> {
        if let Some(key) = spread_key {
            let retained = std::iter::once(range.owner())
                .chain(range.hot_mirror_replicas())
                .filter(|id| *id != from)
                .map(NodeIdentity::as_str);
            if self.domain_value(to.as_str(), key).is_none()
                || retained
                    .clone()
                    .any(|holder| self.shares_spread_domain(holder, to.as_str(), key))
            {
                return None;
            }
            let from_collides = self.domain_value(from.as_str(), key).is_none()
                || retained
                    .clone()
                    .any(|holder| self.shares_spread_domain(holder, from.as_str(), key));
            if from_collides {
                return Some(true);
            }
        }
        self.move_score(range, from, to)
    }

    /// Compare physical spread before considering logical load. An absent
    /// map leaves the original node-only balancing order unchanged.
    pub(super) fn move_score(
        &self,
        range: &RangeOwnership,
        from: &NodeIdentity,
        to: &NodeIdentity,
    ) -> Option<bool> {
        if self.0.is_empty() {
            return Some(false);
        }
        let retained = std::iter::once(range.owner())
            .chain(range.hot_mirror_replicas())
            .filter(|id| *id != from)
            .map(NodeIdentity::as_str);
        let duplicate = self.occupied(from.as_str(), retained.clone());
        let collision = self.occupied(to.as_str(), retained);
        match (duplicate, collision) {
            (false, true) => None,
            (true, false) => Some(true),
            _ => Some(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spread_over_hosts_before_reusing_a_host() {
        let hosts = FailureDomains::parse("a=1,b=1,c=2,d=2,e=3").unwrap();
        let peers = ["b", "c", "d", "e"];
        assert_eq!(hosts.mirrors("a", peers.into_iter(), 2), ["c", "e"]);
        assert_eq!(hosts.mirrors("a", peers.into_iter(), 3), ["c", "e", "b"]);
        assert!(hosts.mirrors("a", peers.into_iter(), 0).is_empty());
        assert_eq!(
            FailureDomains::default().mirrors("a", peers.into_iter(), 2),
            ["b", "c"]
        );
        assert!(FailureDomains::parse("a=1,a=2").is_none());
        assert!(FailureDomains::parse("a=1,b=").is_none());
    }
}
