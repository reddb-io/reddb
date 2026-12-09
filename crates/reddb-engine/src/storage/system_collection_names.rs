//! Legacy and canonical names of runtime-owned collections.
//!
//! These names are persisted. This table alone does not migrate a store: a
//! caller must reconcile its catalogue, WAL and manifest before publishing it.
//!
//! The retired `red_config` spelling of `red.config` is intentionally absent.
//! Stores last opened by 1.48.5+ already use `red.config`; a store that still
//! carries `red_config` must first be opened (and, when both spellings hold
//! rows, offline-reconciled) by 1.51.5, the last release that migrates it.

pub const LEGACY_NAMES: &[(&str, &str)] = &[
    ("red_stats", "red.query.stats_catalog"),
    ("red_index_registry", "red.index.registry"),
    ("red_queue_meta", "red.queue.meta"),
    ("red_timeseries_meta", "red.timeseries.meta"),
    ("red_timeseries_series", "red.timeseries.series"),
    ("red_timeseries_tag_index", "red.timeseries.tag_index"),
    (
        "red_materialized_view_defs",
        "red.materialized_view.definitions",
    ),
    ("red_ask_audit", "red.ask.audit"),
    ("red_internal_result_cache", "red.query.result_cache"),
    ("red_topology_meta", "red.topology.meta"),
    ("red_migrations", "red.migration.definitions"),
    ("red_migration_deps", "red.migration.dependencies"),
    ("red_commits", "red.vcs.commits"),
    ("red_refs", "red.vcs.refs"),
    ("red_worksets", "red.vcs.worksets"),
    ("red_closure", "red.vcs.closure"),
    ("red_conflicts", "red.vcs.conflicts"),
    ("red_merge_state", "red.vcs.merge_state"),
    ("red_remotes", "red.vcs.remotes"),
    ("red_vcs_settings", "red.vcs.settings"),
];

/// Spellings that are no longer migrated: `(retired, canonical, last release
/// that migrates it)`. A store that still carries one boots without touching
/// it, and the server reports it loudly so an operator can upgrade through the
/// named release.
pub const RETIRED_NAMES: &[(&str, &str, &str)] = &[("red_config", "red.config", "1.51.5")];

/// Find the canonical identity of an exact legacy collection name.
pub fn canonical_name(name: &str) -> Option<&'static str> {
    if !name.starts_with("red_") {
        return None;
    }
    LEGACY_NAMES
        .iter()
        .find_map(|(legacy, canonical)| (*legacy == name).then_some(*canonical))
}

/// Return the durable identity for a collection name. Exact legacy system
/// names remain accepted at API and WAL boundaries, but are never published
/// into a new catalog or snapshot.
pub fn canonical_or_self(name: &str) -> &str {
    canonical_name(name).unwrap_or(name)
}

pub fn canonical_owned(name: String) -> String {
    canonical_name(&name).map_or(name, str::to_owned)
}

/// Plan migrations without changing the store. A destination already present
/// alongside its legacy name is ambiguous and must never be merged implicitly.
pub fn migration_plan<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<(&'static str, &'static str)>, (&'static str, &'static str)> {
    let existing: std::collections::HashSet<&str> = names.into_iter().collect();
    let mut plan = Vec::new();
    for &(legacy, canonical) in LEGACY_NAMES {
        if existing.contains(legacy) {
            if existing.contains(canonical) {
                return Err((legacy, canonical));
            }
            plan.push((legacy, canonical));
        }
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn mappings_are_unique_and_do_not_match_other_names() {
        let mut legacy_names = HashSet::new();
        let mut canonical_names = HashSet::new();
        for &(legacy, canonical) in LEGACY_NAMES {
            assert!(legacy_names.insert(legacy));
            assert!(canonical_names.insert(canonical));
            assert!(legacy.starts_with("red_"));
            assert!(canonical.starts_with("red."));
            assert_eq!(canonical_name(legacy), Some(canonical));
            assert_eq!(canonical_name(canonical), None);
        }
        assert_eq!(canonical_name("red_queue_meta_user"), None);
        assert_eq!(canonical_name("users"), None);
    }

    #[test]
    fn migration_plan_rejects_collisions_and_is_idempotent() {
        let plan = migration_plan(["users", "red_stats", "red_queue_meta"])
            .expect("distinct destinations");
        assert_eq!(
            plan,
            vec![
                ("red_stats", "red.query.stats_catalog"),
                ("red_queue_meta", "red.queue.meta")
            ]
        );
        assert_eq!(
            migration_plan(["red.query.stats_catalog", "red.queue.meta"]),
            Ok(Vec::new())
        );
        assert_eq!(
            migration_plan(["red_queue_meta", "red.queue.meta", "red_stats"]),
            Err(("red_queue_meta", "red.queue.meta")),
        );
    }

    #[test]
    fn retired_names_are_never_mapped() {
        for &(retired, canonical, _) in RETIRED_NAMES {
            assert_eq!(canonical_name(retired), None);
            assert!(LEGACY_NAMES.iter().all(|&(legacy, _)| legacy != retired));
            assert!(canonical.starts_with("red."));
        }
    }

    #[test]
    fn retired_config_spelling_is_not_mapped() {
        assert_eq!(canonical_name("red_config"), None);
        assert_eq!(canonical_or_self("red_config"), "red_config");
        assert_eq!(migration_plan(["red_config", "red.config"]), Ok(Vec::new()));
    }
}
