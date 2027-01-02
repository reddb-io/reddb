use reddb_wire::edge_sync::EDGE_ID_LEN_MAX;

use super::{relay::MAX_RELAY_HOPS, valid_segment};

pub const ROUTE_TTL_MS: u64 = 15_000;
const MAX_ROUTES: usize = 16;
const FAILURE_BACKOFF_MS: u64 = 5_000;
const LOAD_HYSTERESIS: u8 = 5;

pub struct Routes {
    local_device: String,
    candidates: Vec<Candidate>,
}

struct Candidate {
    path: Vec<String>,
    load: u8,
    observed_ms: u64,
    failed_ms: Option<u64>,
}

impl Candidate {
    fn live(&self, now_ms: u64) -> bool {
        self.load < 100 && now_ms.saturating_sub(self.observed_ms) < ROUTE_TTL_MS
    }

    fn suppressed(&self, now_ms: u64) -> bool {
        self.failed_ms
            .is_some_and(|at| now_ms.saturating_sub(at) < FAILURE_BACKOFF_MS)
    }
}

impl Routes {
    pub fn new(local_device: String) -> Self {
        Self {
            local_device,
            candidates: Vec::new(),
        }
    }

    pub fn observe(&mut self, now_ms: u64, peer: &str, path: &[String], load: u8) -> bool {
        let invalid =
            |id: &str| id.len() > EDGE_ID_LEN_MAX || id == self.local_device || !valid_segment(id);
        if load > 100
            || invalid(peer)
            || path.len() > usize::from(MAX_RELAY_HOPS)
            || path.first().is_some_and(|first| first != peer)
            || path
                .iter()
                .enumerate()
                .any(|(i, id)| invalid(id) || path[..i].contains(id))
        {
            return false;
        }

        let withdraw = load == 100 || path.is_empty();
        if let Some(route) = self.candidates.iter_mut().find(|r| r.path[0] == peer) {
            if withdraw {
                route.load = 100;
                return true;
            }
            let changed = route.path.as_slice() != path;
            if changed || !route.live(now_ms) || route.load.abs_diff(load) >= LOAD_HYSTERESIS {
                route.load = load;
            }
            if changed {
                path.clone_into(&mut route.path);
            }
            route.observed_ms = now_ms;
            return true;
        }
        if withdraw {
            return true;
        }
        if self.candidates.len() == MAX_ROUTES {
            self.candidates
                .retain(|r| r.live(now_ms) || r.suppressed(now_ms));
            if self.candidates.len() == MAX_ROUTES {
                return false;
            }
        }
        self.candidates.push(Candidate {
            path: path.to_vec(),
            load,
            observed_ms: now_ms,
            failed_ms: None,
        });
        true
    }

    pub fn best(&self, now_ms: u64, exclude: &str) -> Option<&[String]> {
        self.best_avoiding(now_ms, &[exclude], MAX_RELAY_HOPS)
    }

    pub fn best_avoiding(
        &self,
        now_ms: u64,
        excluded: &[&str],
        remaining: u8,
    ) -> Option<&[String]> {
        self.candidates
            .iter()
            .filter(|r| {
                r.live(now_ms)
                    && !r.suppressed(now_ms)
                    && r.path.len() <= usize::from(remaining)
                    && !r.path.iter().any(|id| excluded.contains(&id.as_str()))
            })
            .min_by_key(|&r| (r.path.len(), r.load, &r.path[0]))
            .map(|r| r.path.as_slice())
    }

    pub fn failed(&mut self, now_ms: u64, peer: &str) {
        if let Some(route) = self.candidates.iter_mut().find(|r| r.path[0] == peer) {
            route.failed_ms = Some(now_ms);
        }
    }
}
