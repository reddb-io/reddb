//! Operator-supplied physical hosts for live cluster placement. Peers without
//! a label share one unknown domain, including members added after startup.
use super::*;

#[derive(Default, Debug)]
pub(super) struct FailureDomains(BTreeMap<String, String>);

impl FailureDomains {
    pub(super) fn from_env() -> Self {
        let Ok(raw) = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS") else {
            return Self::default();
        };
        Self::parse(&raw).unwrap_or_else(|| {
            tracing::warn!("invalid REDDB_CLUSTER_FAILURE_DOMAINS; using node placement");
            Self::default()
        })
    }

    pub(super) fn parse(raw: &str) -> Option<Self> {
        let mut map = BTreeMap::new();
        for entry in raw.split(',') {
            let (node, domain) = entry.rsplit_once('=')?;
            let node = node.trim().strip_prefix("CN=").unwrap_or(node.trim());
            let domain = domain.trim();
            if node.is_empty() || domain.is_empty() || map.contains_key(node) {
                return None;
            }
            map.insert(node.to_owned(), domain.to_owned());
        }
        Some(Self(map))
    }

    pub(super) fn location(&self, id: &str) -> Option<&str> {
        self.0
            .get(id.strip_prefix("CN=").unwrap_or(id))
            .map(String::as_str)
    }

    pub(super) fn host(&self, id: &str) -> Option<&str> {
        self.location(id)?.split('/').next()
    }

    pub(super) fn disk(&self, id: &str) -> Option<&str> {
        self.location(id)?.split_once('/').map(|(_, disk)| disk)
    }

    pub(super) fn occupied<'a>(
        &self,
        id: &str,
        mut holders: impl Iterator<Item = &'a str>,
    ) -> bool {
        !self.0.is_empty()
            && holders.any(|h| {
                self.host(h) == self.host(id)
                    || self.disk(id).is_some_and(|disk| self.disk(h) == Some(disk))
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
            .map(|id| id.as_str());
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
