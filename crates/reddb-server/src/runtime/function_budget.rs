//! Cooperative CALL budget. Only synchronous execution on the calling thread is covered.
use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::storage::unified::entity::UnifiedEntity;
use crate::{RedDBError, RedDBResult};

#[derive(Clone, Copy)]
struct Budget {
    started: Instant,
    timeout: Duration,
    work_max: u64,
    remaining: u64,
    failure: Option<&'static str>,
}

thread_local! {
    static CURRENT: Cell<Option<Budget>> = const { Cell::new(None) };
}

/// Cannot move across threads: the synchronous runtime's scope and its cleanup
/// belong to the thread that installed it. Drop before transaction cleanup.
pub(super) struct Scope(PhantomData<Rc<()>>);

impl Scope {
    pub(super) fn enter(work_max: u64, timeout_ms: u64) -> RedDBResult<Self> {
        if work_max == 0 || timeout_ms == 0 {
            return Err(super::function_validation::error(
                "execution work_max and timeout_ms must be positive",
            ));
        }
        // A function can write to more than tables.
        super::row_reservation::statement_has_changed();
        CURRENT.with(|slot| {
            assert!(
                slot.get().is_none(),
                "nested function budget is unsupported"
            );
            slot.set(Some(Budget {
                started: Instant::now(),
                timeout: Duration::from_millis(timeout_ms),
                work_max,
                remaining: work_max,
                failure: None,
            }));
        });
        Ok(Self(PhantomData))
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.with(|slot| slot.set(None));
    }
}

pub(crate) fn active() -> bool {
    CURRENT.with(|slot| slot.get().is_some()) || super::query_budget::active()
}

/// Stored-function work limits cannot be charged a second time for a retry.
pub(crate) fn stored_function_active() -> bool {
    CURRENT.with(|slot| slot.get().is_some())
}

/// Charge work before doing it. Zero forces a deadline check at a statement or
/// phase boundary. Row loops sample the clock every 256 units; no timer thread,
/// allocation, lock, or atomic operation is needed per unit.
pub(crate) fn charge(work: u64) -> RedDBResult<()> {
    super::query_budget::charge(work)?;
    CURRENT.with(|slot| {
        let Some(mut budget) = slot.get() else {
            return Ok(());
        };
        if budget.failure.is_none() {
            if work > budget.remaining {
                budget.failure = Some("work_max");
            } else {
                let consumed = budget.work_max - budget.remaining;
                if (work == 0 || work >= 256 || consumed % 256 + work >= 256)
                    && budget.started.elapsed() >= budget.timeout
                {
                    budget.failure = Some("timeout_ms");
                } else {
                    budget.remaining -= work;
                }
            }
        }
        slot.set(Some(budget));
        match budget.failure {
            Some(resource) => Err(RedDBError::Query(format!(
                "stored function: execution {resource} exceeded (work_max={}, timeout_ms={})",
                budget.work_max,
                budget.timeout.as_millis(),
            ))),
            None => Ok(()),
        }
    })
}

pub(crate) fn graph_work_check(
) -> Option<fn(u64) -> Result<(), crate::storage::query::unified::ExecutionError>> {
    active().then_some(|work| {
        charge(work)
            .map_err(|cause| crate::storage::query::unified::ExecutionError::new(cause.to_string()))
    })
}

/// Adapt the storage visitor's stop flag to a query error. The caller receives
/// Err immediately after the scan stops, never a successful truncated result.
/// Ordinary queries take the original visitor without per-row budget checks.
pub(crate) fn scan<T>(
    visit: impl FnOnce(&mut dyn FnMut(&UnifiedEntity) -> bool) -> T,
    mut consume: impl FnMut(&UnifiedEntity) -> bool,
) -> RedDBResult<T> {
    if !active() {
        return Ok(visit(&mut consume));
    }
    charge(0)?;
    let mut failure = None;
    let result = visit(&mut |entity| {
        if let Err(cause) = charge(1) {
            failure = Some(cause);
            return false;
        }
        consume(entity)
    });
    if let Some(cause) = failure {
        return Err(cause);
    }
    charge(0)?;
    Ok(result)
}

/// Preserve storage failures as query errors, including without a CALL budget.
/// A failed disk scan must never become a successful truncated result.
pub(crate) fn try_scan<T>(
    visit: impl FnOnce(&mut dyn FnMut(&UnifiedEntity) -> bool) -> Result<T, crate::storage::StoreError>,
    consume: impl FnMut(&UnifiedEntity) -> bool,
) -> RedDBResult<T> {
    scan(visit, consume)?.map_err(RedDBError::from)
}

/// Preserve the first consumer failure across a storage visitor's stop flag,
/// including outside CALL. No later row may run after a rejected read.
pub(crate) fn try_scan_result<T>(
    visit: impl FnOnce(&mut dyn FnMut(&UnifiedEntity) -> bool) -> Result<T, crate::storage::StoreError>,
    consume: impl FnMut(&UnifiedEntity) -> RedDBResult<bool>,
) -> RedDBResult<T> {
    visit_result(|consume| try_scan(visit, consume), consume)
}

/// The indexed caller can retain its existing up-front work charge while
/// carrying operating failures through the same visitor stop boundary.
pub(crate) fn visit_result<T>(
    visit: impl FnOnce(&mut dyn FnMut(&UnifiedEntity) -> bool) -> RedDBResult<T>,
    mut consume: impl FnMut(&UnifiedEntity) -> RedDBResult<bool>,
) -> RedDBResult<T> {
    let mut failure = None;
    let result = visit(&mut |entity| {
        if failure.is_some() {
            return false;
        }
        match consume(entity) {
            Ok(keep_scanning) => keep_scanning,
            Err(error) => {
                failure = Some(error);
                false
            }
        }
    });
    match failure {
        Some(error) => Err(error),
        None => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_fixture() -> UnifiedEntity {
        UnifiedEntity::table_row(
            crate::storage::unified::entity::EntityId::new(1),
            "t",
            1,
            vec![],
        )
    }

    #[test]
    fn consumer_failure_rejects_partial_scan_without_a_call_budget() {
        assert!(!active());
        let entity = scan_fixture();
        let mut consumed = 0;
        let result = try_scan_result(
            |visit| {
                // Even a visitor that ignores the stop flag cannot consume
                // later rows or replace the first rejected read with success.
                assert!(visit(&entity));
                assert!(!visit(&entity));
                assert!(!visit(&entity));
                Ok(99)
            },
            |_| {
                consumed += 1;
                if consumed == 2 {
                    Err(RedDBError::Query("read memory limit fixture".into()))
                } else {
                    Ok(true)
                }
            },
        );
        assert!(result
            .expect_err("partial scan must fail")
            .to_string()
            .contains("read memory limit fixture"));
        assert_eq!(consumed, 2);
    }

    #[test]
    fn first_consumer_failure_survives_a_later_visitor_failure() {
        let entity = scan_fixture();
        let result: RedDBResult<()> = visit_result(
            |visit| {
                assert!(!visit(&entity));
                Err(RedDBError::Query("later visitor failure".into()))
            },
            |_| Err(RedDBError::Query("first consumer failure".into())),
        );
        let error = result
            .expect_err("consumer failure must survive")
            .to_string();
        assert!(error.contains("first consumer failure"), "{error}");
    }

    #[test]
    fn fallible_scan_charges_once_per_row_and_preserves_budget_exhaustion() {
        let _scope = Scope::enter(3, 60_000).expect("budget");
        let entity = scan_fixture();
        let mut consumed = 0;
        let result = try_scan_result(
            |visit| {
                for _ in 0..4 {
                    if !visit(&entity) {
                        break;
                    }
                }
                Ok(())
            },
            |_| {
                consumed += 1;
                Ok(true)
            },
        );
        let error = result.expect_err("fourth row exceeds budget").to_string();
        assert!(error.contains("work_max"), "{error}");
        assert_eq!(consumed, 3, "exact work boundary must remain usable");
    }

    #[test]
    fn fallible_index_visit_preserves_prepaid_work_and_successful_stop() {
        let _scope = Scope::enter(3, 60_000).expect("budget");
        charge(3).expect("index candidates charged before visitation");
        let entity = scan_fixture();
        let mut consumed = 0;
        let result = visit_result(
            |visit| {
                for _ in 0..3 {
                    if !visit(&entity) {
                        break;
                    }
                }
                Ok(17)
            },
            |_| {
                consumed += 1;
                Ok(consumed < 2)
            },
        );
        assert_eq!(result.expect("visitor must not double charge rows"), 17);
        assert_eq!(consumed, 2, "normal stop remains successful");
        charge(0).expect("exact prepaid boundary");
        assert!(charge(1).is_err(), "prepaid work must not be reset");
    }

    #[test]
    fn graph_pattern_expansion_consumes_the_call_budget() {
        use crate::storage::engine::GraphStore;
        use crate::storage::query::unified::UnifiedExecutor;
        let graph = GraphStore::new();
        for name in ["a", "b", "c", "d"] {
            graph.add_node_with_label(name, name, "node").expect("node");
        }
        for source in ["a", "b", "c", "d"] {
            for target in ["a", "b", "c", "d"] {
                graph
                    .add_edge_with_label(source, target, "step", 1.0)
                    .expect("edge");
            }
        }
        let query =
            reddb_rql::modes::parse_multi("MATCH (a)-[:step]->(b)-[:step]->(c) RETURN a.id AS id")
                .expect("pattern");
        let scope = Scope::enter(10, 60_000).expect("budget");
        let result = UnifiedExecutor::execute_on_with_graph_properties_checked(
            &graph,
            &query,
            Default::default(),
            Default::default(),
            graph_work_check(),
        );
        assert!(result
            .expect_err("expansion exceeds budget")
            .to_string()
            .contains("work_max"));
        drop(scope);
        let result = UnifiedExecutor::execute_on(&graph, &query).expect("unbudgeted graph");
        assert_eq!(result.records.len(), 64);
    }

    #[test]
    fn exact_work_boundary_is_sticky_and_scope_does_not_leak() {
        let scope = Scope::enter(3, 60_000).expect("budget");
        charge(1).expect("first statement");
        charge(2).expect("second statement consumes remaining work");
        charge(0).expect("exact boundary");
        assert!(charge(1)
            .expect_err("exhausted")
            .to_string()
            .contains("work_max"));
        assert!(
            charge(0).is_err(),
            "exhaustion cannot be reset by a later phase"
        );
        drop(scope);
        charge(u64::MAX).expect("cleanup is unbudgeted");
        let _next = Scope::enter(1, 60_000).expect("new call");
        charge(1).expect("fresh budget");
    }

    #[test]
    fn deadline_is_observed_and_scope_is_thread_local() {
        let _scope = Scope::enter(1_000, 1).expect("budget");
        CURRENT.with(|slot| {
            let mut budget = slot.get().expect("active budget");
            budget.started = Instant::now() - Duration::from_secs(1);
            slot.set(Some(budget));
        });
        assert!(charge(0)
            .expect_err("deadline")
            .to_string()
            .contains("timeout_ms"));
        std::thread::spawn(|| {
            assert!(!active());
            charge(u64::MAX).expect("other connection thread");
        })
        .join()
        .expect("worker");
    }

    #[test]
    fn charged_loop_observes_deadline_without_a_statement_boundary() {
        let _scope = Scope::enter(1_000, 1).expect("budget");
        CURRENT.with(|slot| {
            let mut budget = slot.get().expect("active budget");
            budget.started = Instant::now() - Duration::from_secs(1);
            slot.set(Some(budget));
        });
        for _ in 0..255 {
            charge(1).expect("clock sample is deferred");
        }
        assert!(charge(1)
            .expect_err("periodic check")
            .to_string()
            .contains("timeout_ms"));
    }

    #[test]
    fn scan_stops_before_consuming_over_budget_entity() {
        let _scope = Scope::enter(3, 60_000).expect("budget");
        let entity = UnifiedEntity::table_row(
            crate::storage::unified::entity::EntityId::new(1),
            "t",
            1,
            vec![],
        );
        let mut consumed = 0;
        let result = scan(
            |visit| {
                for _ in 0..100 {
                    if !visit(&entity) {
                        break;
                    }
                }
            },
            |_| {
                consumed += 1;
                true
            },
        );
        assert!(result.is_err());
        assert_eq!(consumed, 3);
    }
}
