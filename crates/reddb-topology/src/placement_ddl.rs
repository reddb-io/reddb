use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use reddb_rql::ast::{PartitionKind, PartitionSpec as AstPartitionSpec, PlacementOptionsSpec};
use serde::{Deserialize, Serialize};

use crate::failure_domain::{SpreadLevel, FAILURE_DOMAIN_KEY_REGION, FAILURE_DOMAIN_KEY_ZONE};
use crate::partitioning::{
    CompositePartitionScheme, PartitionLevel, PartitionSchemeError, PartitionSpec,
    DEFAULT_LIST_GROUP,
};
use crate::placement_policy::{
    resolve_effective_policy, DurabilityFloor, EffectivePlacementPolicy, PlacementPolicyLayer,
    PlacementPolicyStore, PolicyViolation,
};
use crate::slot::PRODUCTION_HASH_SLOT_COUNT;

pub const DEFAULT_HASH_PARTITION_BUCKETS: u16 = 1;
pub const DEFAULT_RANGE_WINDOW_NS: i64 = 3_600_000_000_000;

const MIN_SURVIVE_ZONE_REPLICAS: usize = 2;
const DEFAULT_SURVIVE_ZONE_REPLICAS: usize = 3;
const MIN_SURVIVE_REGION_REGIONS: usize = 2;
const MIN_SURVIVE_REGION_REPLICAS: usize = 2;

const _: () = assert!(DEFAULT_HASH_PARTITION_BUCKETS >= 1);
const _: () = assert!(DEFAULT_HASH_PARTITION_BUCKETS <= PRODUCTION_HASH_SLOT_COUNT);
const _: () = assert!(DEFAULT_RANGE_WINDOW_NS > 0);
const _: () = assert!(MIN_SURVIVE_ZONE_REPLICAS == 2);
const _: () = assert!(DEFAULT_SURVIVE_ZONE_REPLICAS == 3);
const _: () = assert!(MIN_SURVIVE_REGION_REGIONS == 2);
const _: () = assert!(MIN_SURVIVE_REGION_REPLICAS == 2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SurviveGoal {
    Zone,
    Region,
}

impl SurviveGoal {
    pub fn parse(raw: &str) -> Result<Self, PlacementDdlError> {
        let normalized = raw.trim();
        if normalized.eq_ignore_ascii_case("zone") {
            Ok(Self::Zone)
        } else if normalized.eq_ignore_ascii_case("region") {
            Ok(Self::Region)
        } else {
            Err(PlacementDdlError::InvalidSurviveGoal(raw.to_owned()))
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Zone => "zone",
            Self::Region => "region",
        }
    }
}

impl fmt::Display for SurviveGoal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableLocality {
    RegionalByTable,
    RegionalByRow,
    Global,
}

impl TableLocality {
    pub fn parse(raw: &str) -> Result<Self, PlacementDdlError> {
        let normalized: String = raw
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase();
        match normalized.as_str() {
            "REGIONAL BY TABLE" | "REGIONAL_BY_TABLE" => Ok(Self::RegionalByTable),
            "REGIONAL BY ROW" | "REGIONAL_BY_ROW" => Ok(Self::RegionalByRow),
            "GLOBAL" => Ok(Self::Global),
            _ => Err(PlacementDdlError::InvalidLocality(raw.to_owned())),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RegionalByTable => "REGIONAL BY TABLE",
            Self::RegionalByRow => "REGIONAL BY ROW",
            Self::Global => "GLOBAL",
        }
    }
}

impl fmt::Display for TableLocality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlacementDdlError {
    EmptyPlacementSpec,
    InvalidRegion {
        field: &'static str,
        value: String,
    },
    EmptyRegionList {
        field: &'static str,
    },
    InvalidSurviveGoal(String),
    InvalidLocality(String),
    InvalidSpreadKey(String),
    InvalidColocateTarget(String),
    ColocateOnPartitionNotAllowed,
    ConflictingOptions(String),
    InvalidPartitionName(String),
    DuplicatePartitionName(String),
    DuplicateDefaultPartition {
        first: String,
        second: String,
    },
    DuplicateListValue {
        value: String,
        first_partition: String,
        second_partition: String,
    },
    EmptyPartitionValues(String),
    InvalidHashPartitionCount(u16),
    PolicyViolation(PolicyViolation),
    PartitionScheme(PartitionSchemeError),
}

impl fmt::Display for PlacementDdlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPlacementSpec => {
                write!(f, "placement options clause must specify at least one option")
            }
            Self::InvalidRegion { field, value } => write!(
                f,
                "invalid region {value:?} in {field}: expected non-empty [A-Za-z0-9._-]"
            ),
            Self::EmptyRegionList { field } => {
                write!(f, "{field} must specify at least one region")
            }
            Self::InvalidSurviveGoal(raw) => write!(
                f,
                "invalid SURVIVE goal {raw:?}: expected 'zone' or 'region'"
            ),
            Self::InvalidLocality(raw) => write!(
                f,
                "invalid LOCALITY {raw:?}: expected 'REGIONAL BY TABLE', 'REGIONAL BY ROW', or 'GLOBAL'"
            ),
            Self::InvalidSpreadKey(raw) => write!(
                f,
                "invalid SPREAD_KEY {raw:?}: expected 'zone', 'region', 'rack', 'host', or 'disk'"
            ),
            Self::InvalidColocateTarget(raw) => {
                write!(f, "invalid COLOCATE_WITH target {raw:?}: must not be empty")
            }
            Self::ColocateOnPartitionNotAllowed => {
                write!(
                    f,
                    "COLOCATE_WITH cannot be specified on a partition-level placement clause"
                )
            }
            Self::ConflictingOptions(reason) => {
                write!(f, "conflicting placement options: {reason}")
            }
            Self::InvalidPartitionName(name) => {
                write!(f, "invalid partition name {name:?}")
            }
            Self::DuplicatePartitionName(name) => {
                write!(f, "duplicate partition name {name:?}")
            }
            Self::DuplicateDefaultPartition { first, second } => write!(
                f,
                "duplicate DEFAULT partition: {first:?} and {second:?} are both DEFAULT"
            ),
            Self::DuplicateListValue {
                value,
                first_partition,
                second_partition,
            } => write!(
                f,
                "duplicate list partition value {value:?} in partitions {first_partition:?} and {second_partition:?}"
            ),
            Self::EmptyPartitionValues(name) => {
                write!(f, "list partition {name:?} must specify at least one value")
            }
            Self::InvalidHashPartitionCount(count) => write!(
                f,
                "hash PARTITIONS count {count} out of range (expected 1..={PRODUCTION_HASH_SLOT_COUNT})"
            ),
            Self::PolicyViolation(err) => write!(f, "{err}"),
            Self::PartitionScheme(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for PlacementDdlError {}

impl From<PolicyViolation> for PlacementDdlError {
    fn from(value: PolicyViolation) -> Self {
        Self::PolicyViolation(value)
    }
}

impl From<PartitionSchemeError> for PlacementDdlError {
    fn from(value: PartitionSchemeError) -> Self {
        Self::PartitionScheme(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledPlacementSpec {
    pub layer: PlacementPolicyLayer,
    pub effective: EffectivePlacementPolicy,
    pub survive: Option<SurviveGoal>,
    pub locality: Option<TableLocality>,
    pub colocate_with: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledTablePartitioning {
    pub spec: PartitionSpec,
    pub scheme: CompositePartitionScheme,
    pub default_partition_name: Option<String>,
    pub partition_layers: BTreeMap<String, PlacementPolicyLayer>,
    pub partition_policies: BTreeMap<String, EffectivePlacementPolicy>,
}

pub fn compile_placement_spec(
    spec: &PlacementOptionsSpec,
) -> Result<CompiledPlacementSpec, PlacementDdlError> {
    compile_placement_spec_inner(spec, true)
}

pub fn compile_table_placement_policy(
    spec: &PlacementOptionsSpec,
) -> Result<EffectivePlacementPolicy, PlacementDdlError> {
    compile_placement_spec(spec).map(|compiled| compiled.effective)
}

pub fn compile_partition_definitions(
    partition_by: &AstPartitionSpec,
) -> Result<CompiledTablePartitioning, PlacementDdlError> {
    compile_partition_definitions_with_defaults(partition_by, DEFAULT_HASH_PARTITION_BUCKETS)
}

pub fn compile_partition_definitions_with_defaults(
    partition_by: &AstPartitionSpec,
    default_hash_buckets: u16,
) -> Result<CompiledTablePartitioning, PlacementDdlError> {
    let column = partition_by.column.trim();
    if column.is_empty() {
        return Err(PlacementDdlError::PartitionScheme(
            PartitionSchemeError::InvalidLevelConfig("partition column must not be empty".into()),
        ));
    }
    match partition_by.kind {
        PartitionKind::List => compile_list_partition_definitions(column, partition_by),
        PartitionKind::Hash => {
            if !partition_by.list_partitions.is_empty() {
                return Err(PlacementDdlError::ConflictingOptions(
                    "HASH partitioning does not accept inline LIST partition definitions".into(),
                ));
            }
            let bucket_count = partition_by.hash_partitions.unwrap_or(default_hash_buckets);
            if bucket_count == 0 || bucket_count > PRODUCTION_HASH_SLOT_COUNT {
                return Err(PlacementDdlError::InvalidHashPartitionCount(bucket_count));
            }
            let spec = PartitionSpec::Hash {
                column: column.to_owned(),
                bucket_count,
            };
            spec.validate()?;
            let scheme = CompositePartitionScheme::new(vec![PartitionLevel::Hash {
                column: column.to_owned(),
                bucket_count,
            }])?;
            Ok(CompiledTablePartitioning {
                spec,
                scheme,
                default_partition_name: None,
                partition_layers: BTreeMap::new(),
                partition_policies: BTreeMap::new(),
            })
        }
        PartitionKind::Range => {
            if !partition_by.list_partitions.is_empty() || partition_by.hash_partitions.is_some() {
                return Err(PlacementDdlError::ConflictingOptions(
                    "RANGE partitioning does not accept LIST definitions or hash PARTITIONS count"
                        .into(),
                ));
            }
            let spec = PartitionSpec::Range {
                column: column.to_owned(),
                window_ns: Some(DEFAULT_RANGE_WINDOW_NS),
                retention_cutoff_ns: None,
                has_null_partition: false,
            };
            spec.validate()?;
            let scheme = CompositePartitionScheme::new(vec![PartitionLevel::TimeRange {
                column: column.to_owned(),
                window_ns: DEFAULT_RANGE_WINDOW_NS,
                retention_cutoff_ns: None,
            }])?;
            Ok(CompiledTablePartitioning {
                spec,
                scheme,
                default_partition_name: None,
                partition_layers: BTreeMap::new(),
                partition_policies: BTreeMap::new(),
            })
        }
    }
}

pub fn apply_set_placement_to_store(
    store: &mut PlacementPolicyStore,
    database: &str,
    collection: &str,
    partition: Option<&str>,
    spec: &PlacementOptionsSpec,
) -> Result<EffectivePlacementPolicy, PlacementDdlError> {
    if spec.is_empty() {
        return Err(PlacementDdlError::EmptyPlacementSpec);
    }
    if partition.is_some() && spec.colocate_with.is_some() {
        return Err(PlacementDdlError::ColocateOnPartitionNotAllowed);
    }
    let validated = compile_placement_spec_inner(spec, true)?;
    let mut candidate = store.clone();
    if let Some(part_name) = partition {
        let parent_min_replicas = candidate
            .resolve_effective_policy(database, collection, None)
            .map(|p| p.min_replicas)
            .unwrap_or(1);
        let apply_zone_default =
            spec.min_replicas.is_none() && parent_min_replicas < DEFAULT_SURVIVE_ZONE_REPLICAS;
        let layer = compile_placement_spec_inner(spec, apply_zone_default)?.layer;
        let effective = candidate.set_partition_policy(database, collection, part_name, layer)?;
        *store = candidate;
        return Ok(effective);
    }
    if spec_has_only_colocate(spec) {
        let target = validated
            .colocate_with
            .as_deref()
            .expect("invariant: colocate_with-only spec contains a validated target");
        let inherited_layer = candidate
            .collection_policy(database, collection)
            .is_none()
            .then(|| candidate.collection_policy(database, target).cloned())
            .flatten();
        if let Some(target_layer) = inherited_layer {
            candidate.set_collection_policy(database, collection, target_layer)?;
        }
        candidate.set_colocate_with(database, collection, target)?;
        let effective = candidate.resolve_effective_policy(database, collection, None)?;
        *store = candidate;
        return Ok(effective);
    }
    let db_min_replicas = candidate
        .database_policy(database)
        .and_then(|db_layer| resolve_effective_policy(db_layer, None, None).ok())
        .map(|p| p.min_replicas)
        .unwrap_or(1);
    let apply_zone_default =
        spec.min_replicas.is_none() && db_min_replicas < DEFAULT_SURVIVE_ZONE_REPLICAS;
    let layer = compile_placement_spec_inner(spec, apply_zone_default)?.layer;
    let effective = candidate.set_collection_policy(database, collection, layer)?;
    if let Some(target) = validated.colocate_with.as_deref() {
        candidate.set_colocate_with(database, collection, target)?;
    }
    *store = candidate;
    Ok(effective)
}

fn compile_placement_spec_inner(
    spec: &PlacementOptionsSpec,
    apply_zone_default_replicas: bool,
) -> Result<CompiledPlacementSpec, PlacementDdlError> {
    if spec.is_empty() {
        return Err(PlacementDdlError::EmptyPlacementSpec);
    }
    let primary_region = spec
        .primary_region
        .as_deref()
        .map(|raw| validate_region("PRIMARY_REGION", raw))
        .transpose()?;
    let regions = spec
        .regions
        .as_deref()
        .map(|list| validate_region_list("REGIONS", list))
        .transpose()?;
    let explicit_owner_regions = spec
        .owner_regions
        .as_deref()
        .map(|list| validate_region_list("OWNER_REGIONS", list))
        .transpose()?;
    let explicit_replica_regions = spec
        .replica_regions
        .as_deref()
        .map(|list| validate_region_list("REPLICA_REGIONS", list))
        .transpose()?;
    let survive = spec
        .survive
        .as_deref()
        .map(SurviveGoal::parse)
        .transpose()?;
    let locality = spec
        .locality
        .as_deref()
        .map(TableLocality::parse)
        .transpose()?;
    let explicit_spread = spec
        .spread_key
        .as_deref()
        .map(validate_spread_key)
        .transpose()?;
    let colocate_with = spec
        .colocate_with
        .as_deref()
        .map(validate_colocate_target)
        .transpose()?;

    let (replica_regions, preferred_regions) =
        merge_replica_and_regions(regions.as_ref(), explicit_replica_regions.as_ref())?;
    let mut owner_regions = explicit_owner_regions.map(|(_, set)| set);
    let mut preferred_home = primary_region;
    let mut required_regions: Option<BTreeSet<String>> = None;
    let mut min_durability: Option<DurabilityFloor> = None;
    let mut min_replicas = spec.min_replicas;
    let min_regions = spec.min_regions;
    let mut spread_key = explicit_spread;

    if let Some(loc) = locality {
        apply_locality_semantics(
            loc,
            replica_regions.as_ref(),
            &mut owner_regions,
            &mut preferred_home,
            &mut required_regions,
            &mut min_durability,
            &mut spread_key,
        )?;
    }

    if let Some(goal) = survive {
        apply_survive_semantics(
            goal,
            apply_zone_default_replicas,
            &mut min_durability,
            &mut min_replicas,
            min_regions,
            &mut spread_key,
        )?;
    }

    let layer = PlacementPolicyLayer {
        owner_regions,
        replica_regions,
        required_regions,
        preferred_regions,
        preferred_home,
        min_durability,
        min_replicas,
        min_regions,
        spread_key,
        ..PlacementPolicyLayer::default()
    };
    let effective = resolve_effective_policy(&layer, None, None)?;
    if survive == Some(SurviveGoal::Region) {
        assert!(
            effective.min_regions >= MIN_SURVIVE_REGION_REGIONS,
            "invariant: SURVIVE = 'region' enforces min_regions >= 2"
        );
        assert!(
            effective.min_durability >= DurabilityFloor::GlobalStrict,
            "invariant: SURVIVE = 'region' enforces GlobalStrict durability"
        );
    }
    Ok(CompiledPlacementSpec {
        layer,
        effective,
        survive,
        locality,
        colocate_with,
    })
}

fn compile_list_partition_definitions(
    column: &str,
    partition_by: &AstPartitionSpec,
) -> Result<CompiledTablePartitioning, PlacementDdlError> {
    if partition_by.hash_partitions.is_some() {
        return Err(PlacementDdlError::ConflictingOptions(
            "LIST partitioning does not accept a hash PARTITIONS count".into(),
        ));
    }
    if partition_by.list_partitions.is_empty() {
        let spec = PartitionSpec::List {
            column: column.to_owned(),
            groups: BTreeMap::new(),
            allow_default: true,
            has_null_partition: false,
        };
        spec.validate()?;
        let scheme = CompositePartitionScheme::new(vec![PartitionLevel::List {
            column: column.to_owned(),
            groups: BTreeMap::new(),
            allow_default: true,
        }])?;
        return Ok(CompiledTablePartitioning {
            spec,
            scheme,
            default_partition_name: None,
            partition_layers: BTreeMap::new(),
            partition_policies: BTreeMap::new(),
        });
    }
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut seen_names_ci: BTreeSet<String> = BTreeSet::new();
    let mut seen_values: BTreeMap<String, String> = BTreeMap::new();
    let mut default_partition_name: Option<String> = None;
    let mut partition_layers: BTreeMap<String, PlacementPolicyLayer> = BTreeMap::new();
    let mut partition_policies: BTreeMap<String, EffectivePlacementPolicy> = BTreeMap::new();

    for def in &partition_by.list_partitions {
        let name = def.name.trim();
        if name.is_empty() || name == DEFAULT_LIST_GROUP {
            return Err(PlacementDdlError::InvalidPartitionName(def.name.clone()));
        }
        if !seen_names_ci.insert(name.to_ascii_lowercase()) {
            return Err(PlacementDdlError::DuplicatePartitionName(name.to_owned()));
        }
        if def.is_default {
            if let Some(first) = default_partition_name.as_ref() {
                return Err(PlacementDdlError::DuplicateDefaultPartition {
                    first: first.clone(),
                    second: name.to_owned(),
                });
            }
            if !def.values.is_empty() {
                return Err(PlacementDdlError::ConflictingOptions(format!(
                    "DEFAULT partition {name:?} must not declare explicit VALUES"
                )));
            }
            default_partition_name = Some(name.to_owned());
        } else {
            if def.values.is_empty() {
                return Err(PlacementDdlError::EmptyPartitionValues(name.to_owned()));
            }
            for value in &def.values {
                if let Some(first_partition) = seen_values.insert(value.clone(), name.to_owned()) {
                    return Err(PlacementDdlError::DuplicateListValue {
                        value: value.clone(),
                        first_partition,
                        second_partition: name.to_owned(),
                    });
                }
            }
            groups.insert(name.to_owned(), def.values.clone());
        }
        if let Some(part_placement) = def.placement.as_ref() {
            if part_placement.colocate_with.is_some() {
                return Err(PlacementDdlError::ColocateOnPartitionNotAllowed);
            }
            let compiled = compile_placement_spec(part_placement)?;
            partition_layers.insert(name.to_owned(), compiled.layer);
            partition_policies.insert(name.to_owned(), compiled.effective);
        }
    }

    let allow_default = default_partition_name.is_some();
    let spec = PartitionSpec::List {
        column: column.to_owned(),
        groups: groups.clone(),
        allow_default,
        has_null_partition: false,
    };
    spec.validate()?;
    let scheme = CompositePartitionScheme::new(vec![PartitionLevel::List {
        column: column.to_owned(),
        groups,
        allow_default,
    }])?;
    assert_eq!(
        partition_layers.len(),
        partition_policies.len(),
        "invariant: compiled partition layers and policies stay 1-to-1"
    );
    Ok(CompiledTablePartitioning {
        spec,
        scheme,
        default_partition_name,
        partition_layers,
        partition_policies,
    })
}

fn apply_locality_semantics(
    locality: TableLocality,
    replica_regions: Option<&BTreeSet<String>>,
    owner_regions: &mut Option<BTreeSet<String>>,
    preferred_home: &mut Option<String>,
    required_regions: &mut Option<BTreeSet<String>>,
    min_durability: &mut Option<DurabilityFloor>,
    spread_key: &mut Option<String>,
) -> Result<(), PlacementDdlError> {
    match locality {
        TableLocality::RegionalByTable => {
            if preferred_home.is_none() {
                if let Some(owners) = owner_regions.as_ref().filter(|s| s.len() == 1) {
                    *preferred_home = owners.iter().next().cloned();
                } else if let Some(replicas) = replica_regions.filter(|s| s.len() == 1) {
                    *preferred_home = replicas.iter().next().cloned();
                } else {
                    return Err(PlacementDdlError::ConflictingOptions(
                        "LOCALITY = 'REGIONAL BY TABLE' requires PRIMARY_REGION or a single region"
                            .into(),
                    ));
                }
            }
            if owner_regions.is_none() {
                *owner_regions = preferred_home
                    .as_ref()
                    .map(|home| BTreeSet::from([home.clone()]));
            }
            raise_durability(min_durability, DurabilityFloor::RegionalQuorum);
            if spread_key.is_none() {
                *spread_key = Some(FAILURE_DOMAIN_KEY_ZONE.to_owned());
            }
        }
        TableLocality::RegionalByRow => {
            raise_durability(min_durability, DurabilityFloor::RegionalQuorum);
            if spread_key.is_none() {
                *spread_key = Some(FAILURE_DOMAIN_KEY_ZONE.to_owned());
            }
        }
        TableLocality::Global => {
            if let Some(replicas) = replica_regions {
                *required_regions = Some(replicas.clone());
            }
            raise_durability(min_durability, DurabilityFloor::GlobalStrict);
            if spread_key.is_none() {
                *spread_key = Some(FAILURE_DOMAIN_KEY_REGION.to_owned());
            }
        }
    }
    Ok(())
}

fn apply_survive_semantics(
    goal: SurviveGoal,
    apply_zone_default_replicas: bool,
    min_durability: &mut Option<DurabilityFloor>,
    min_replicas: &mut Option<usize>,
    min_regions: Option<usize>,
    spread_key: &mut Option<String>,
) -> Result<(), PlacementDdlError> {
    match goal {
        SurviveGoal::Zone => {
            match *min_replicas {
                Some(count) if count < MIN_SURVIVE_ZONE_REPLICAS => {
                    return Err(PlacementDdlError::ConflictingOptions(format!(
                        "SURVIVE = 'zone' requires MIN_REPLICAS >= {MIN_SURVIVE_ZONE_REPLICAS}, got {count}"
                    )));
                }
                Some(_) => {}
                None if apply_zone_default_replicas => {
                    *min_replicas = Some(DEFAULT_SURVIVE_ZONE_REPLICAS);
                }
                None => {}
            }
            raise_durability(min_durability, DurabilityFloor::RegionalQuorum);
            match spread_key.as_deref() {
                None => *spread_key = Some(FAILURE_DOMAIN_KEY_ZONE.to_owned()),
                Some(FAILURE_DOMAIN_KEY_ZONE | FAILURE_DOMAIN_KEY_REGION) => {}
                Some(other) => {
                    return Err(PlacementDdlError::ConflictingOptions(format!(
                        "SURVIVE = 'zone' is incompatible with SPREAD_KEY = {other:?}; use 'zone' or 'region'"
                    )));
                }
            }
        }
        SurviveGoal::Region => {
            if let Some(count) = min_regions.filter(|&c| c < MIN_SURVIVE_REGION_REGIONS) {
                return Err(PlacementDdlError::ConflictingOptions(format!(
                    "SURVIVE = 'region' requires MIN_REGIONS >= {MIN_SURVIVE_REGION_REGIONS}, got {count}"
                )));
            }
            if let Some(count) = (*min_replicas).filter(|&c| c < MIN_SURVIVE_REGION_REPLICAS) {
                return Err(PlacementDdlError::ConflictingOptions(format!(
                    "SURVIVE = 'region' requires MIN_REPLICAS >= {MIN_SURVIVE_REGION_REPLICAS}, got {count}"
                )));
            }
            raise_durability(min_durability, DurabilityFloor::GlobalStrict);
            match spread_key.as_deref() {
                None => *spread_key = Some(FAILURE_DOMAIN_KEY_REGION.to_owned()),
                Some(FAILURE_DOMAIN_KEY_REGION | FAILURE_DOMAIN_KEY_ZONE) => {}
                Some(other) => {
                    return Err(PlacementDdlError::ConflictingOptions(format!(
                        "SURVIVE = 'region' is incompatible with SPREAD_KEY = {other:?}; use 'region' or 'zone'"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn raise_durability(slot: &mut Option<DurabilityFloor>, floor: DurabilityFloor) {
    *slot = Some(match *slot {
        Some(existing) => existing.max(floor),
        None => floor,
    });
}

fn merge_replica_and_regions(
    regions: Option<&(Vec<String>, BTreeSet<String>)>,
    explicit_replicas: Option<&(Vec<String>, BTreeSet<String>)>,
) -> Result<(Option<BTreeSet<String>>, Option<Vec<String>>), PlacementDdlError> {
    match (regions, explicit_replicas) {
        (Some((_, region_set)), Some((replica_order, replica_set))) => {
            if !replica_set.is_subset(region_set) {
                return Err(PlacementDdlError::ConflictingOptions(
                    "REPLICA_REGIONS must be a subset of REGIONS".into(),
                ));
            }
            Ok((Some(replica_set.clone()), Some(replica_order.clone())))
        }
        (Some((region_order, region_set)), None) => {
            Ok((Some(region_set.clone()), Some(region_order.clone())))
        }
        (None, Some((replica_order, replica_set))) => {
            Ok((Some(replica_set.clone()), Some(replica_order.clone())))
        }
        (None, None) => Ok((None, None)),
    }
}

fn validate_region(field: &'static str, raw: &str) -> Result<String, PlacementDdlError> {
    let trimmed = raw.trim();
    let valid = !trimmed.is_empty()
        && trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    if !valid {
        return Err(PlacementDdlError::InvalidRegion {
            field,
            value: raw.to_owned(),
        });
    }
    Ok(trimmed.to_owned())
}

fn validate_region_list(
    field: &'static str,
    raw_regions: &[String],
) -> Result<(Vec<String>, BTreeSet<String>), PlacementDdlError> {
    if raw_regions.is_empty() {
        return Err(PlacementDdlError::EmptyRegionList { field });
    }
    let mut ordered = Vec::with_capacity(raw_regions.len());
    let mut set = BTreeSet::new();
    for raw in raw_regions {
        let region = validate_region(field, raw)?;
        if set.insert(region.clone()) {
            ordered.push(region);
        }
    }
    Ok((ordered, set))
}

fn validate_spread_key(raw: &str) -> Result<String, PlacementDdlError> {
    let lower = raw.trim().to_ascii_lowercase();
    let parsed =
        SpreadLevel::parse(&lower).map_err(|_| PlacementDdlError::InvalidSpreadKey(raw.into()))?;
    Ok(parsed.as_key().to_owned())
}

fn validate_colocate_target(raw: &str) -> Result<String, PlacementDdlError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PlacementDdlError::InvalidColocateTarget(raw.to_owned()));
    }
    Ok(trimmed.to_owned())
}

fn spec_has_only_colocate(spec: &PlacementOptionsSpec) -> bool {
    spec.colocate_with.is_some()
        && spec.primary_region.is_none()
        && spec.regions.is_none()
        && spec.owner_regions.is_none()
        && spec.replica_regions.is_none()
        && spec.survive.is_none()
        && spec.min_replicas.is_none()
        && spec.min_regions.is_none()
        && spec.locality.is_none()
        && spec.spread_key.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::{ListPartitionDef, QueryExpr};

    fn parse_create(sql: &str) -> reddb_rql::ast::CreateTableQuery {
        match reddb_rql::parser::parse(sql).expect(sql).query {
            QueryExpr::CreateTable(q) => q,
            other => panic!("expected CreateTable for {sql}, got {other:?}"),
        }
    }

    fn region_set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn compile_survive_region_and_zone_policies() {
        let region_sql = parse_create(
            "CREATE TABLE orders (id INT PRIMARY KEY) \
             WITH (PRIMARY_REGION = 'us-east', REGIONS = ('us-east', 'eu-west', 'ap-south'), \
                   SURVIVE = 'region', MIN_REPLICAS = 3)",
        );
        let effective = compile_table_placement_policy(
            region_sql.placement.as_ref().expect("placement parsed"),
        )
        .expect("region survival policy compiles");
        assert_eq!(effective.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(effective.min_regions, 2);
        assert_eq!(effective.min_replicas, 3);
        assert_eq!(effective.spread_key.as_deref(), Some("region"));
        assert_eq!(effective.preferred_home.as_deref(), Some("us-east"));
        assert_eq!(
            effective.replica_regions,
            Some(region_set(&["us-east", "eu-west", "ap-south"]))
        );

        let zone_sql = parse_create(
            "CREATE TABLE sessions (id INT PRIMARY KEY) \
             WITH (PRIMARY_REGION = 'us-east', REGIONS = ('us-east'), SURVIVE = 'zone')",
        );
        let zone_effective =
            compile_table_placement_policy(zone_sql.placement.as_ref().expect("placement parsed"))
                .expect("zone survival policy compiles");
        assert_eq!(
            zone_effective.min_durability,
            DurabilityFloor::RegionalQuorum
        );
        assert_eq!(zone_effective.min_regions, 1);
        assert_eq!(zone_effective.min_replicas, 3);
        assert_eq!(zone_effective.spread_key.as_deref(), Some("zone"));
    }

    #[test]
    fn compile_locality_modes_global_regional_by_table_and_regional_by_row() {
        let global_table = parse_create(
            "CREATE TABLE currencies (code TEXT PRIMARY KEY) \
             WITH (LOCALITY = 'GLOBAL', REGIONS = ('us-east', 'eu-west', 'ap-south'))",
        );
        let global_policy = compile_table_placement_policy(
            global_table.placement.as_ref().expect("global placement"),
        )
        .expect("global policy compiles");
        assert_eq!(global_policy.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(
            global_policy.required_regions,
            Some(region_set(&["us-east", "eu-west", "ap-south"]))
        );
        assert_eq!(global_policy.min_regions, 3);
        assert_eq!(global_policy.min_replicas, 3);
        assert_eq!(global_policy.spread_key.as_deref(), Some("region"));

        let by_table = parse_create(
            "CREATE TABLE billing (id INT PRIMARY KEY) \
             WITH (LOCALITY = 'REGIONAL BY TABLE', PRIMARY_REGION = 'us-east', REGIONS = ('us-east', 'eu-west'))",
        );
        let by_table_policy = compile_table_placement_policy(
            by_table.placement.as_ref().expect("by-table placement"),
        )
        .expect("regional by table compiles");
        assert_eq!(
            by_table_policy.owner_regions,
            Some(region_set(&["us-east"]))
        );
        assert_eq!(
            by_table_policy.replica_regions,
            Some(region_set(&["us-east", "eu-west"]))
        );
        assert_eq!(by_table_policy.preferred_home.as_deref(), Some("us-east"));
        assert_eq!(
            by_table_policy.min_durability,
            DurabilityFloor::RegionalQuorum
        );

        let by_row = parse_create(
            "CREATE TABLE users (id INT PRIMARY KEY, region TEXT) \
             WITH (LOCALITY = 'REGIONAL BY ROW', REGIONS = ('us-east', 'eu-west'), PRIMARY_REGION = 'us-east')",
        );
        let by_row_policy =
            compile_table_placement_policy(by_row.placement.as_ref().expect("by-row placement"))
                .expect("regional by row compiles");
        assert_eq!(by_row_policy.owner_regions, None);
        assert_eq!(
            by_row_policy.replica_regions,
            Some(region_set(&["us-east", "eu-west"]))
        );
        assert_eq!(
            by_row_policy.min_durability,
            DurabilityFloor::RegionalQuorum
        );
        assert!(by_row_policy.is_owner_region_permitted("us-east"));
        assert!(by_row_policy.is_owner_region_permitted("eu-west"));
        assert!(!by_row_policy.is_owner_region_permitted("ap-south"));
    }

    #[test]
    fn compile_inline_list_and_hash_partition_definitions() {
        let orders = parse_create(
            "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east', 'us-west') WITH (PRIMARY_REGION = 'us-east'), \
               PARTITION eu VALUES ('eu-west', 'eu-central') WITH (PRIMARY_REGION = 'eu-west'), \
               PARTITION rest DEFAULT \
             )",
        );
        let compiled = compile_partition_definitions(
            orders.partition_by.as_ref().expect("partition_by parsed"),
        )
        .expect("inline list partitions compile");
        assert_eq!(compiled.default_partition_name.as_deref(), Some("rest"));
        match &compiled.spec {
            PartitionSpec::List {
                column,
                groups,
                allow_default,
                ..
            } => {
                assert_eq!(column, "region");
                assert!(*allow_default);
                assert_eq!(groups.len(), 2);
                assert_eq!(
                    groups.get("us").map(Vec::as_slice),
                    Some(&["us-east".to_owned(), "us-west".to_owned()][..])
                );
                assert_eq!(
                    groups.get("eu").map(Vec::as_slice),
                    Some(&["eu-west".to_owned(), "eu-central".to_owned()][..])
                );
            }
            other => panic!("expected PartitionSpec::List, got {other:?}"),
        }
        assert_eq!(
            compiled
                .partition_policies
                .get("us")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("us-east")
        );
        assert_eq!(
            compiled
                .partition_policies
                .get("eu")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("eu-west")
        );

        let hashed = parse_create(
            "CREATE TABLE shards (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 8",
        );
        let compiled_hash =
            compile_partition_definitions(hashed.partition_by.as_ref().expect("hash partition_by"))
                .expect("hash partition compiles");
        assert_eq!(
            compiled_hash.spec,
            PartitionSpec::Hash {
                column: "id".to_owned(),
                bucket_count: 8,
            }
        );
    }

    #[test]
    fn reject_duplicate_list_values_and_invalid_partition_definitions() {
        let dup_value_sql = parse_create(
            "CREATE TABLE bad_orders (id INT, region TEXT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east', 'us-west'), \
               PARTITION overlap VALUES ('us-west', 'eu-west') \
             )",
        );
        assert!(matches!(
            compile_partition_definitions(
                dup_value_sql.partition_by.as_ref().expect("partition_by")
            ),
            Err(PlacementDdlError::DuplicateListValue { value, first_partition, second_partition })
                if value == "us-west" && first_partition == "us" && second_partition == "overlap"
        ));

        let dup_name_sql = parse_create(
            "CREATE TABLE bad_names (id INT, region TEXT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east'), \
               PARTITION US VALUES ('us-west') \
             )",
        );
        assert!(matches!(
            compile_partition_definitions(
                dup_name_sql.partition_by.as_ref().expect("partition_by")
            ),
            Err(PlacementDdlError::DuplicatePartitionName(_))
        ));

        let dup_default_sql = parse_create(
            "CREATE TABLE bad_default (id INT, region TEXT) \
             PARTITION BY LIST (region) ( \
               PARTITION d1 DEFAULT, \
               PARTITION d2 DEFAULT \
             )",
        );
        assert!(matches!(
            compile_partition_definitions(
                dup_default_sql.partition_by.as_ref().expect("partition_by")
            ),
            Err(PlacementDdlError::DuplicateDefaultPartition { .. })
        ));

        let bad_hash = AstPartitionSpec {
            kind: PartitionKind::Hash,
            column: "id".to_owned(),
            list_partitions: Vec::new(),
            hash_partitions: Some(PRODUCTION_HASH_SLOT_COUNT + 1),
        };
        assert!(matches!(
            compile_partition_definitions(&bad_hash),
            Err(PlacementDdlError::InvalidHashPartitionCount(_))
        ));

        let bad_colocate_on_part = AstPartitionSpec {
            kind: PartitionKind::List,
            column: "region".to_owned(),
            list_partitions: vec![ListPartitionDef {
                name: "us".to_owned(),
                values: vec!["us-east".to_owned()],
                is_default: false,
                placement: Some(PlacementOptionsSpec {
                    colocate_with: Some("parent".to_owned()),
                    ..Default::default()
                }),
            }],
            hash_partitions: None,
        };
        assert_eq!(
            compile_partition_definitions(&bad_colocate_on_part),
            Err(PlacementDdlError::ColocateOnPartitionNotAllowed)
        );
    }

    #[test]
    fn apply_set_placement_enforces_monotonic_inheritance_and_colocation() {
        let mut store = PlacementPolicyStore::new();
        store
            .set_database_policy(
                "prod",
                PlacementPolicyLayer {
                    replica_regions: Some(region_set(&["us-east", "eu-west", "ap-south"])),
                    min_durability: Some(DurabilityFloor::RegionalQuorum),
                    min_replicas: Some(3),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("db policy set");

        let table_spec = PlacementOptionsSpec {
            primary_region: Some("us-east".to_owned()),
            regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
            survive: Some("region".to_owned()),
            min_replicas: Some(5),
            ..Default::default()
        };
        let table_eff =
            apply_set_placement_to_store(&mut store, "prod", "orders", None, &table_spec)
                .expect("narrowing collection policy succeeds");
        assert_eq!(table_eff.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(table_eff.min_replicas, 5);
        assert_eq!(table_eff.min_regions, 2);

        let part_spec = PlacementOptionsSpec {
            primary_region: Some("eu-west".to_owned()),
            owner_regions: Some(vec!["eu-west".to_owned()]),
            ..Default::default()
        };
        let part_eff =
            apply_set_placement_to_store(&mut store, "prod", "orders", Some("eu"), &part_spec)
                .expect("partition narrows owner_regions and inherits parent durability/replicas");
        assert_eq!(part_eff.owner_regions, Some(region_set(&["eu-west"])));
        assert_eq!(part_eff.preferred_home.as_deref(), Some("eu-west"));
        assert_eq!(part_eff.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(part_eff.min_replicas, 5);
        assert_eq!(part_eff.min_regions, 2);

        let downgrade_part = PlacementOptionsSpec {
            primary_region: Some("eu-west".to_owned()),
            survive: Some("zone".to_owned()),
            ..Default::default()
        };
        assert!(matches!(
            apply_set_placement_to_store(
                &mut store,
                "prod",
                "orders",
                Some("eu_downgrade"),
                &downgrade_part,
            ),
            Err(PlacementDdlError::PolicyViolation(
                PolicyViolation::DurabilityWeakening { .. }
            ))
        ));

        let regional_table = PlacementOptionsSpec {
            regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
            survive: Some("zone".to_owned()),
            min_replicas: Some(5),
            ..Default::default()
        };
        apply_set_placement_to_store(&mut store, "prod", "regional_logs", None, &regional_table)
            .expect("regional zone-surviving table succeeds");
        let zone_part = PlacementOptionsSpec {
            primary_region: Some("us-east".to_owned()),
            survive: Some("zone".to_owned()),
            ..Default::default()
        };
        let zone_part_eff = apply_set_placement_to_store(
            &mut store,
            "prod",
            "regional_logs",
            Some("hot"),
            &zone_part,
        )
        .expect("zone partition inherits parent min_replicas without false weakening");
        assert_eq!(zone_part_eff.min_replicas, 5);
        assert_eq!(
            zone_part_eff.min_durability,
            DurabilityFloor::RegionalQuorum
        );

        let colocate_spec = PlacementOptionsSpec {
            colocate_with: Some("orders".to_owned()),
            ..Default::default()
        };
        let child_eff =
            apply_set_placement_to_store(&mut store, "prod", "order_items", None, &colocate_spec)
                .expect("colocate_with inherits parent layer and registers colocation");
        assert_eq!(child_eff.min_replicas, 5);
        assert_eq!(store.colocate_with("prod", "order_items"), Some("orders"));

        let incompatible_colocate = PlacementOptionsSpec {
            colocate_with: Some("orders".to_owned()),
            min_replicas: Some(3),
            ..Default::default()
        };
        assert!(matches!(
            apply_set_placement_to_store(
                &mut store,
                "prod",
                "mismatched_items",
                None,
                &incompatible_colocate,
            ),
            Err(PlacementDdlError::PolicyViolation(
                PolicyViolation::IncompatibleColocationPolicy { .. }
            ))
        ));
        assert!(store
            .collection_policy("prod", "mismatched_items")
            .is_none());
    }

    #[test]
    fn placement_ddl_crash_invalid_spec_fails_closed() {
        let mut store = PlacementPolicyStore::new();
        let initial_spec = PlacementOptionsSpec {
            primary_region: Some("us-east".to_owned()),
            regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
            survive: Some("region".to_owned()),
            min_replicas: Some(3),
            ..Default::default()
        };
        apply_set_placement_to_store(&mut store, "prod", "orders", None, &initial_spec)
            .expect("initial policy applied");
        let snapshot_before = store.encode_json_bytes().expect("store encodes");

        let invalid_specs: Vec<(Option<&str>, PlacementOptionsSpec)> = vec![
            (None, PlacementOptionsSpec::default()),
            (
                None,
                PlacementOptionsSpec {
                    survive: Some("planet".to_owned()),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    locality: Some("MOON".to_owned()),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    primary_region: Some("   ".to_owned()),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    regions: Some(vec!["us-east".to_owned()]),
                    survive: Some("region".to_owned()),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    survive: Some("region".to_owned()),
                    min_regions: Some(1),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    survive: Some("zone".to_owned()),
                    min_replicas: Some(1),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    locality: Some("REGIONAL BY TABLE".to_owned()),
                    regions: Some(vec!["us-east".to_owned(), "eu-west".to_owned()]),
                    ..Default::default()
                },
            ),
            (
                Some("eu"),
                PlacementOptionsSpec {
                    regions: Some(vec!["us-east".to_owned(), "ap-south".to_owned()]),
                    ..Default::default()
                },
            ),
            (
                Some("eu"),
                PlacementOptionsSpec {
                    min_replicas: Some(2),
                    ..Default::default()
                },
            ),
            (
                Some("eu"),
                PlacementOptionsSpec {
                    colocate_with: Some("orders".to_owned()),
                    ..Default::default()
                },
            ),
            (
                None,
                PlacementOptionsSpec {
                    colocate_with: Some("orders".to_owned()),
                    ..Default::default()
                },
            ),
        ];

        for (partition, bad_spec) in &invalid_specs {
            assert!(
                apply_set_placement_to_store(&mut store, "prod", "orders", *partition, bad_spec)
                    .is_err(),
                "expected fail-closed rejection for partition={partition:?}, spec={bad_spec:?}"
            );
        }

        let snapshot_after = store.encode_json_bytes().expect("store still encodes");
        assert_eq!(snapshot_before, snapshot_after);
        let recovered =
            PlacementPolicyStore::decode_json_bytes(&snapshot_after).expect("crash recovery ok");
        let recovered_eff = recovered
            .resolve_effective_policy("prod", "orders", None)
            .expect("recovered policy resolves");
        assert_eq!(recovered_eff.min_durability, DurabilityFloor::GlobalStrict);
        assert_eq!(recovered_eff.min_replicas, 3);
        assert_eq!(recovered_eff.min_regions, 2);
    }
}
