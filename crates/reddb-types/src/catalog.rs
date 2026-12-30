//! Catalog AST-leaf descriptors (ADR 0053, RQL Phase 2 S4b).
//!
//! These descriptor types are referenced directly by the canonical SQL AST
//! (`CreateTableQuery.{subscriptions, analytics_config}` and the `ALTER TABLE`
//! event/analytics operations). Re-homing them into the neutral keystone crate
//! removes a `QueryExpr -> reddb-server` leaf edge so the AST can later move to
//! `reddb-io-rql` with no server dependency.
//!
//! The server's `crate::catalog` module keeps a re-export shim so existing
//! call-sites stay untouched (byte-faithful move, same pattern as #1061/#1062).

/// Profile specializing a `Table` collection (ADR 0087).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TableProfile {
    #[default]
    Standard,
    Ledger,
}

impl TableProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Ledger => "ledger",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "ledger" | "blockchain" | "chain" => Some(Self::Ledger),
            _ => None,
        }
    }
}

/// Profile specializing a `Kv` collection (ADR 0087).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum KvProfile {
    #[default]
    Standard,
    Config,
    Vault,
}

impl KvProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Config => "config",
            Self::Vault => "vault",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "config" => Some(Self::Config),
            "vault" => Some(Self::Vault),
            _ => None,
        }
    }
}

/// Profile specializing a `Graph` collection (ADR 0087).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum GraphProfile {
    #[default]
    Standard,
    Tree,
}

impl GraphProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Tree => "tree",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "tree" => Some(Self::Tree),
            _ => None,
        }
    }
}

/// Profile specializing a `TimeSeries` collection (ADR 0087).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TimeSeriesProfile {
    #[default]
    Standard,
    Metrics,
}

impl TimeSeriesProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Metrics => "metrics",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "metrics" => Some(Self::Metrics),
            _ => None,
        }
    }
}

/// Index/storage strategy for a `Vector` collection (ADR 0087).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum VectorIndexStrategy {
    #[default]
    Standard,
    Turbo,
}

impl VectorIndexStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Turbo => "turbo",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "turbo" | "vector.turbo" => Some(Self::Turbo),
            _ => None,
        }
    }
}

/// The canonical 8-model multi-structure taxonomy (ADR 0087).
///
/// Specialized storage/access profiles (`Ledger`, `Config`, `Vault`, `Tree`,
/// `Metrics`) are represented as model-scoped ADTs rather than flat top-level
/// models so every core model carries a single compile-time routing, schema,
/// and replication contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CollectionModel {
    Table(TableProfile),
    Document,
    Kv(KvProfile),
    Graph(GraphProfile),
    Vector,
    TimeSeries(TimeSeriesProfile),
    Queue,
    Stream,
}

impl CollectionModel {
    pub const TABLE: Self = Self::Table(TableProfile::Standard);
    pub const LEDGER: Self = Self::Table(TableProfile::Ledger);
    pub const KV: Self = Self::Kv(KvProfile::Standard);
    pub const CONFIG: Self = Self::Kv(KvProfile::Config);
    pub const VAULT: Self = Self::Kv(KvProfile::Vault);
    pub const GRAPH: Self = Self::Graph(GraphProfile::Standard);
    pub const TREE: Self = Self::Graph(GraphProfile::Tree);
    pub const TIME_SERIES: Self = Self::TimeSeries(TimeSeriesProfile::Standard);
    pub const METRICS: Self = Self::TimeSeries(TimeSeriesProfile::Metrics);

    pub const fn is_table(self) -> bool {
        matches!(self, Self::Table(_))
    }

    pub const fn is_ledger(self) -> bool {
        matches!(self, Self::Table(TableProfile::Ledger))
    }

    pub const fn is_kv(self) -> bool {
        matches!(self, Self::Kv(_))
    }

    pub const fn is_graph(self) -> bool {
        matches!(self, Self::Graph(_))
    }

    pub const fn is_timeseries(self) -> bool {
        matches!(self, Self::TimeSeries(_))
    }

    /// Canonical core model name under ADR 0087.
    pub const fn core_name(self) -> &'static str {
        match self {
            Self::Table(_) => "table",
            Self::Document => "document",
            Self::Graph(_) => "graph",
            Self::Vector => "vector",
            Self::Kv(_) => "kv",
            Self::TimeSeries(_) => "timeseries",
            Self::Queue => "queue",
            Self::Stream => "stream",
        }
    }

    /// Model-scoped profile name under ADR 0087.
    pub const fn profile_name(self) -> &'static str {
        match self {
            Self::Table(profile) => profile.as_str(),
            Self::Kv(profile) => profile.as_str(),
            Self::Graph(profile) => profile.as_str(),
            Self::TimeSeries(profile) => profile.as_str(),
            Self::Document | Self::Vector | Self::Queue | Self::Stream => "standard",
        }
    }
}

/// Schema enforcement mode for a collection contract.
///
/// - `Strict`: only declared columns are accepted on write and index creation;
///   unknown columns fail loudly.
/// - `SemiStructured` (`FLEXIBLE`): declared columns enforce full SQL types,
///   nullability, defaults, `CHECK`, `GENERATED`, `UNIQUE`, and `PRIMARY KEY`
///   constraints while permitting arbitrary extra typed custom fields per row.
/// - `Dynamic`: schemaless / open fields; absent fields evaluate to `NULL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaMode {
    Strict,
    SemiStructured,
    Dynamic,
}

impl SchemaMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::SemiStructured => "semi_structured",
            Self::Dynamic => "dynamic",
        }
    }

    /// Parse SQL DDL schema-mode spelling (`strict`, `flexible`,
    /// `semi_structured`, `semistructured`, `dynamic`, case-insensitive).
    pub fn from_sql_name(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Some(Self::Strict),
            "flexible" | "semi_structured" | "semistructured" => Some(Self::SemiStructured),
            "dynamic" => Some(Self::Dynamic),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionOperation {
    Insert,
    Update,
    Delete,
}

impl SubscriptionOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }

    // `from_str` returns `Option`, not `Result` — different semantics from the
    // `std::str::FromStr` trait method, so the trait is intentionally not used.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.to_ascii_uppercase().as_str() {
            "INSERT" => Some(Self::Insert),
            "UPDATE" => Some(Self::Update),
            "DELETE" => Some(Self::Delete),
            _ => None,
        }
    }
}

/// Default partition count for a new durable stream (ADR 0090).
pub const STREAM_PARTITIONS_DEFAULT: u32 = 1;

/// Maximum partition count allowed on a single durable stream (ADR 0090).
pub const STREAM_PARTITIONS_MAX: u32 = 1024;

/// Retention / compaction cleanup strategy for a durable stream (ADR 0090).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum StreamCleanupPolicy {
    /// Drop oldest records once time, event-count, or byte-size retention limits are exceeded.
    #[default]
    Delete,
    /// Retain the latest record per non-null key while discarding superseded records.
    Compact,
    /// Apply both retention trimming and key compaction.
    CompactDelete,
}

impl StreamCleanupPolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Delete => "delete",
            Self::Compact => "compact",
            Self::CompactDelete => "compact_delete",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "delete" => Some(Self::Delete),
            "compact" => Some(Self::Compact),
            "compact_delete" | "compact,delete" | "delete,compact" | "compact+delete" => {
                Some(Self::CompactDelete)
            }
            _ => None,
        }
    }
}

/// Durable configuration for a `CollectionModel::Stream` collection (ADR 0090).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    /// Number of ordered partitions (`1..=STREAM_PARTITIONS_MAX`).
    pub partitions: u32,
    /// Optional per-partition maximum retained event count.
    pub max_events: Option<u64>,
    /// Optional per-partition maximum retained byte budget.
    pub max_bytes: Option<u64>,
    /// Retention / log-compaction policy.
    pub cleanup_policy: StreamCleanupPolicy,
    /// Optional producer idempotency deduplication window in milliseconds.
    pub dedup_window_ms: Option<u64>,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            partitions: STREAM_PARTITIONS_DEFAULT,
            max_events: None,
            max_bytes: None,
            cleanup_policy: StreamCleanupPolicy::Delete,
            dedup_window_ms: None,
        }
    }
}

/// Destination collection model for a `WITH EVENTS` CDC subscription (ADR 0015 / ADR 0090).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SubscriptionTargetKind {
    #[default]
    Queue,
    Stream,
}

impl SubscriptionTargetKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Stream => "stream",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "queue" => Some(Self::Queue),
            "stream" => Some(Self::Stream),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionDescriptor {
    /// Logical name for this subscription. Empty string for legacy unnamed subscriptions.
    pub name: String,
    pub source: String,
    pub target_queue: String,
    /// Whether `target_queue` names a queue (default) or a durable stream (ADR 0090).
    pub target_kind: SubscriptionTargetKind,
    pub ops_filter: Vec<SubscriptionOperation>,
    pub where_filter: Option<String>,
    pub redact_fields: Vec<String>,
    pub enabled: bool,
    /// When true, events are routed to the bare `target_queue` regardless of
    /// the current tenant — a cluster-wide subscription. When false (default),
    /// events are namespaced as `{tenant}/{target_queue}` whenever a tenant
    /// context is active, enforcing per-tenant isolation.
    pub all_tenants: bool,
}

/// A graph-analytics output declared by `CREATE GRAPH ... WITH ANALYTICS (...)`.
///
/// Each variant maps to a family of pure graph algorithms (issues #795-#797)
/// and resolves as a virtual `<graph>.<output>` view returning that family's
/// native row shape. The `using` option selects the concrete algorithm inside
/// the family (e.g. `centrality (using = pagerank)`); the remaining options are
/// algorithm parameters carried verbatim into the executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AnalyticsOutput {
    Communities,
    Components,
    Centrality,
}

impl AnalyticsOutput {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Communities => "communities",
            Self::Components => "components",
            Self::Centrality => "centrality",
        }
    }

    // `from_str` returns `Option`, not `Result` — different semantics from the
    // `std::str::FromStr` trait method, so the trait is intentionally not used.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "communities" => Some(Self::Communities),
            "components" => Some(Self::Components),
            "centrality" => Some(Self::Centrality),
            _ => None,
        }
    }
}

/// One enabled analytics output plus its declared options. Persisted in the
/// parent graph's `CollectionContract` (WAL-backed) and surfaced on the
/// `CollectionDescriptor` so the resolver can recognise `<graph>.<output>`.
///
/// `SHOW COLLECTIONS` behaviour (issue #800 HITL decision): analytics outputs
/// resolve as virtual `<graph>.<output>` views and are deliberately **not**
/// registered as top-level collections. They therefore never appear in
/// `SHOW COLLECTIONS` — not by default and not under `SHOW COLLECTIONS
/// INCLUDING INTERNAL` — keeping the parent graph's listing clean. Only the
/// parent graph collection is listed; its enabled outputs are introspectable
/// through this `analytics_config` on the parent's descriptor.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsViewDescriptor {
    pub output: AnalyticsOutput,
    /// `using = <algorithm>` — concrete algorithm within the output family.
    /// `None` resolves to the family default (louvain / connected-components /
    /// pagerank).
    pub algorithm: Option<String>,
    /// `resolution = <f64>` — Louvain resolution (γ) for `communities`.
    pub resolution: Option<f64>,
    /// `max_iterations = <i64>` — iteration cap for iterative centralities.
    pub max_iterations: Option<i64>,
    /// `tolerance = <f64>` — convergence tolerance for iterative centralities.
    pub tolerance: Option<f64>,
}

/// Per-collection AI policy declared via DDL `WITH (...)` (PRD #1267,
/// issue #1271). Each modality block is optional; an absent block means
/// the collection opts out of that modality. Persisted in the
/// `CollectionContract` (versioned/migrated with the schema) and surfaced
/// via introspection.
///
/// This slice carries the *declaration* only — no enrichment/gating
/// behaviour. Provider/model capability validation against the matrix
/// (#1269) happens at DDL execution time in the server, where the
/// capability registry lives.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AiPolicy {
    /// `EMBED (...)` — which fields embed into which provider/model.
    pub embed: Option<EmbedPolicy>,
    /// `MODERATE (...)` — content moderation gate.
    pub moderate: Option<ModeratePolicy>,
    /// `VISION (...)` — image-reference understanding.
    pub vision: Option<VisionPolicy>,
}

impl AiPolicy {
    /// True when no modality block is declared. Callers treat an empty
    /// policy the same as an absent one (`None`).
    pub fn is_empty(&self) -> bool {
        self.embed.is_none() && self.moderate.is_none() && self.vision.is_none()
    }
}

/// `EMBED (fields = (...), provider = '..', model = '..')`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbedPolicy {
    /// Source fields whose text is embedded.
    pub fields: Vec<String>,
    /// Provider token (e.g. `openai`).
    pub provider: String,
    /// Model name as written in the policy.
    pub model: String,
}

/// `MODERATE (fields = (...), provider, model, sync, degraded, on_reject,
/// hard_delete)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeratePolicy {
    /// Source fields screened by the moderation provider.
    pub fields: Vec<String>,
    pub provider: String,
    pub model: String,
    /// When true the moderation check is a synchronous gate on the write
    /// (`sync = true`); when false it runs out-of-band.
    pub sync_gate: bool,
    /// Behaviour when the moderation provider is unavailable.
    pub degraded_mode: ModerateDegradedMode,
    /// What happens to content that fails moderation.
    pub reject_action: ModerateRejectAction,
    /// When true (`hard_delete = true`), a quarantined row that
    /// re-moderates to a reject is hard-deleted instead of being
    /// tombstoned-and-retained for audit/appeal (the default). Opt-in
    /// per-collection because hard-delete forfeits the audit trail.
    pub hard_delete_on_reject: bool,
}

/// Behaviour when the moderation provider can't be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ModerateDegradedMode {
    /// Fail open — let the write through unmoderated (default).
    #[default]
    Open,
    /// Fail closed — reject the write when moderation can't run.
    Closed,
}

impl ModerateDegradedMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
        }
    }

    // `from_str` returns `Option`, not `Result` — different semantics from the
    // `std::str::FromStr` trait method, so the trait is intentionally not used.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "open" => Some(Self::Open),
            "closed" => Some(Self::Closed),
            _ => None,
        }
    }
}

/// Disposition applied to content that fails moderation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ModerateRejectAction {
    /// Reject the write outright (default).
    #[default]
    Reject,
    /// Accept the write but mark it as flagged.
    Flag,
    /// Accept the write with the offending content redacted.
    Redact,
}

impl ModerateRejectAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reject => "reject",
            Self::Flag => "flag",
            Self::Redact => "redact",
        }
    }

    // `from_str` returns `Option`, not `Result` — different semantics from the
    // `std::str::FromStr` trait method, so the trait is intentionally not used.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "reject" => Some(Self::Reject),
            "flag" => Some(Self::Flag),
            "redact" => Some(Self::Redact),
            _ => None,
        }
    }
}

/// `VISION (image_field = '..', outputs = (...), provider, model)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisionPolicy {
    /// Field holding the image reference (URL / blob id).
    pub image_field: String,
    /// Output kinds requested (e.g. `caption`, `tags`, `objects`).
    pub output_kinds: Vec<String>,
    pub provider: String,
    pub model: String,
}

/// First-class dynamic PII masking function declared on a table column (`M-05`).
///
/// Stored values remain intact on disk for privileged readers, updates, and
/// constraint/index enforcement; unprivileged readers without `UNMASK` observe
/// masked values dynamically at query read time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ColumnMaskingFunction {
    /// Type-appropriate default redaction (`"****"`, `0`, `0.0`, `false`, empty blob).
    Default,
    /// Email masking: preserves first local-part character and domain (`a***@example.com`).
    Email,
    /// Phone masking: preserves the last 4 digits (`+*-***-***-5309` / `******5309`).
    Phone,
    /// Partial string masking: keeps `prefix` leading and `suffix` trailing UTF-8
    /// characters around `padding`. Short strings (`len <= prefix + suffix`) return
    /// `padding` alone so secrets never leak verbatim.
    Partial {
        prefix: u16,
        padding: String,
        suffix: u16,
    },
    /// Keeps the last `n` characters prefixed with asterisks (`*******6789`).
    /// Short strings (`len <= n`) return `"****"`.
    Last(u16),
    /// Deterministic non-reversible SHA-256 pseudonym (`sha256:<16-hex>`).
    Hash,
    /// Replaces any non-null value with `NULL`.
    Nullify,
    /// Replaces text values with `"REDACTED"` and non-text values with type defaults.
    Redact,
}

impl ColumnMaskingFunction {
    /// Canonical persisted representation (also accepted by [`Self::from_spec`]).
    pub fn to_spec(&self) -> String {
        match self {
            Self::Default => "default()".to_string(),
            Self::Email => "email()".to_string(),
            Self::Phone => "phone()".to_string(),
            Self::Partial {
                prefix,
                padding,
                suffix,
            } => {
                let escaped = padding.replace('\\', "\\\\").replace('"', "\\\"");
                format!("partial({prefix},\"{escaped}\",{suffix})")
            }
            Self::Last(n) => format!("last({n})"),
            Self::Hash => "hash()".to_string(),
            Self::Nullify => "null()".to_string(),
            Self::Redact => "redact()".to_string(),
        }
    }

    /// Parse a masking function spec from DDL `MASKED WITH (FUNCTION = '...')`
    /// or persisted catalog metadata.
    pub fn from_spec(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("MASKED WITH function cannot be empty".to_string());
        }
        let lower = trimmed.to_ascii_lowercase();
        match lower.as_str() {
            "default" | "default()" => return Ok(Self::Default),
            "email" | "email()" => return Ok(Self::Email),
            "phone" | "phone()" => return Ok(Self::Phone),
            "hash" | "hash()" => return Ok(Self::Hash),
            "null" | "null()" | "nullify" | "nullify()" => return Ok(Self::Nullify),
            "redact" | "redact()" => return Ok(Self::Redact),
            _ => {}
        }
        if let Some(rest) = strip_ascii_prefix_ci(trimmed, "last") {
            let args = strip_outer_parens(rest)
                .ok_or_else(|| format!("expected parenthesized length in `{trimmed}`"))?;
            let n: u16 = args
                .trim()
                .parse()
                .map_err(|_| format!("invalid LAST(n) length in `{trimmed}`"))?;
            if n == 0 || n > 64 {
                return Err(format!("LAST(n) length must be in 1..=64, got {n}"));
            }
            return Ok(Self::Last(n));
        }
        if let Some(rest) = strip_ascii_prefix_ci(trimmed, "partial") {
            let args = strip_outer_parens(rest)
                .ok_or_else(|| format!("expected parenthesized arguments in `{trimmed}`"))?;
            let (prefix, padding, suffix) = parse_partial_args(args)?;
            return Ok(Self::Partial {
                prefix,
                padding,
                suffix,
            });
        }
        Err(format!(
            "unsupported MASKED WITH function `{trimmed}`; expected one of: \
             default(), email(), phone(), partial(prefix, \"padding\", suffix), \
             last(n), hash(), null(), redact()"
        ))
    }

    /// Dynamically mask a single runtime [`crate::Value`]. `Value::Null` is
    /// always preserved as `Value::Null`.
    pub fn mask_value(&self, value: &crate::Value) -> crate::Value {
        use crate::Value;
        if matches!(value, Value::Null) {
            return Value::Null;
        }
        match self {
            Self::Nullify => Value::Null,
            Self::Default => mask_default_value(value),
            Self::Redact => match value {
                Value::Text(_)
                | Value::Email(_)
                | Value::Url(_)
                | Value::Phone(_)
                | Value::Uuid(_)
                | Value::Json(_)
                | Value::DecimalText(_)
                | Value::AssetCode(_)
                | Value::Password(_)
                | Value::Secret(_) => Value::text("REDACTED"),
                other => mask_default_value(other),
            },
            Self::Email => {
                let text = value_to_mask_text(value);
                Value::text(mask_email_str(&text))
            }
            Self::Phone => {
                let text = value_to_mask_text(value);
                Value::text(mask_phone_str(&text))
            }
            Self::Partial {
                prefix,
                padding,
                suffix,
            } => {
                let text = value_to_mask_text(value);
                Value::text(mask_partial_str(
                    &text,
                    usize::from(*prefix),
                    padding,
                    usize::from(*suffix),
                ))
            }
            Self::Last(n) => {
                let text = value_to_mask_text(value);
                Value::text(mask_last_str(&text, usize::from(*n)))
            }
            Self::Hash => {
                let text = value_to_mask_text(value);
                Value::text(format!("sha256:{}", sha256_hex_16(text.as_bytes())))
            }
        }
    }
}

fn strip_ascii_prefix_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    let bytes = input.as_bytes();
    let pbytes = prefix.as_bytes();
    if bytes.len() < pbytes.len() {
        return None;
    }
    if bytes[..pbytes.len()].eq_ignore_ascii_case(pbytes) {
        Some(&input[pbytes.len()..])
    } else {
        None
    }
}

fn strip_outer_parens(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    trimmed.strip_prefix('(')?.strip_suffix(')')
}

fn parse_partial_args(args: &str) -> Result<(u16, String, u16), String> {
    let first_comma = args
        .find(',')
        .ok_or_else(|| "partial() requires 3 arguments: (prefix, padding, suffix)".to_string())?;
    let prefix_str = args[..first_comma].trim();
    let prefix: u16 = prefix_str
        .parse()
        .map_err(|_| format!("invalid partial() prefix length `{prefix_str}`"))?;
    let rest = args[first_comma + 1..].trim_start();
    let quote = rest
        .chars()
        .next()
        .filter(|&c| c == '"' || c == '\'')
        .ok_or_else(|| "partial() padding must be a quoted string literal".to_string())?;
    let mut padding = String::new();
    let mut chars = rest[quote.len_utf8()..].char_indices();
    let mut escaped = false;
    let mut closing_end = None;
    for (idx, ch) in chars.by_ref() {
        if escaped {
            match ch {
                'n' => padding.push('\n'),
                't' => padding.push('\t'),
                'r' => padding.push('\r'),
                other => padding.push(other),
            }
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == quote {
            closing_end = Some(quote.len_utf8() + idx + ch.len_utf8());
            break;
        } else {
            padding.push(ch);
        }
    }
    let Some(after_quote_idx) = closing_end else {
        return Err("unterminated string literal in partial() padding".to_string());
    };
    if padding.len() > 128 {
        return Err("partial() padding cannot exceed 128 bytes".to_string());
    }
    let after_padding = rest[after_quote_idx..].trim_start();
    let suffix_str = after_padding
        .strip_prefix(',')
        .ok_or_else(|| "expected comma after partial() padding".to_string())?
        .trim();
    let suffix: u16 = suffix_str
        .parse()
        .map_err(|_| format!("invalid partial() suffix length `{suffix_str}`"))?;
    if prefix > 64 || suffix > 64 {
        return Err("partial() prefix and suffix lengths must be <= 64".to_string());
    }
    Ok((prefix, padding, suffix))
}

fn value_to_mask_text(value: &crate::Value) -> String {
    use crate::Value;
    match value {
        Value::Text(s) => s.as_ref().to_string(),
        Value::Email(s)
        | Value::Url(s)
        | Value::DecimalText(s)
        | Value::AssetCode(s)
        | Value::Password(s) => s.clone(),
        Value::Phone(digits) => digits.to_string(),
        other => other.to_string(),
    }
}

fn mask_default_value(value: &crate::Value) -> crate::Value {
    use crate::Value;
    match value {
        Value::Null => Value::Null,
        Value::Integer(_) => Value::Integer(0),
        Value::UnsignedInteger(_) => Value::UnsignedInteger(0),
        Value::BigInt(_) => Value::BigInt(0),
        Value::Float(_) => Value::Float(0.0),
        Value::Decimal(_) => Value::Decimal(0),
        Value::DecimalText(_) => Value::DecimalText("0".to_string()),
        Value::Boolean(_) => Value::Boolean(false),
        Value::Blob(_) | Value::Secret(_) => Value::Blob(Vec::new()),
        Value::Timestamp(_) => Value::Timestamp(0),
        Value::TimestampMs(_) => Value::TimestampMs(0),
        Value::Duration(_) => Value::Duration(0),
        Value::Date(_) => Value::Date(0),
        Value::Time(_) => Value::Time(0),
        Value::Ipv4(_) => Value::Ipv4(0),
        Value::Ipv6(_) => Value::Ipv6([0; 16]),
        Value::IpAddr(_) => Value::IpAddr(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)),
        Value::MacAddr(_) => Value::MacAddr([0; 6]),
        Value::Cidr(_, _) => Value::Cidr(0, 0),
        Value::Subnet(_, _) => Value::Subnet(0, 0),
        Value::Port(_) => Value::Port(0),
        Value::Latitude(_) => Value::Latitude(0),
        Value::Longitude(_) => Value::Longitude(0),
        Value::GeoPoint(_, _) => Value::GeoPoint(0, 0),
        Value::Uuid(_) => Value::Uuid([0; 16]),
        Value::Color(_) => Value::Color([0; 3]),
        Value::ColorAlpha(_) => Value::ColorAlpha([0; 4]),
        Value::Country2(_) => Value::Country2(*b"XX"),
        Value::Country3(_) => Value::Country3(*b"XXX"),
        Value::Lang2(_) => Value::Lang2(*b"xx"),
        Value::Lang5(_) => Value::Lang5(*b"xx-XX"),
        Value::Currency(_) => Value::Currency(*b"XXX"),
        Value::Money(money) => Value::Money(Box::new(crate::MoneyValue {
            minor_units: 0,
            scale: money.scale,
            asset_code: money.asset_code.clone(),
        })),
        Value::Array(_) => Value::Array(Vec::new()),
        Value::Vector(_) => Value::Vector(Vec::new()),
        Value::Json(_) => Value::Json(b"null".to_vec()),
        _ => Value::text("****"),
    }
}

fn mask_email_str(input: &str) -> String {
    let Some((local, domain)) = input.split_once('@') else {
        return "***@***.***".to_string();
    };
    if local.is_empty() || domain.is_empty() {
        return "***@***.***".to_string();
    }
    let first = local.chars().next().unwrap_or('*');
    format!("{first}***@{domain}")
}

fn mask_phone_str(input: &str) -> String {
    let digit_count = input.chars().filter(|c| c.is_ascii_digit()).count();
    if digit_count <= 4 {
        return "****".to_string();
    }
    let to_mask = digit_count - 4;
    let mut masked_so_far = 0usize;
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if ch.is_ascii_digit() && masked_so_far < to_mask {
            out.push('*');
            masked_so_far += 1;
        } else {
            out.push(ch);
        }
    }
    out
}

fn mask_partial_str(input: &str, prefix: usize, padding: &str, suffix: usize) -> String {
    let chars: Vec<char> = input.chars().collect();
    if chars.len() <= prefix.saturating_add(suffix) {
        return padding.to_string();
    }
    let mut out = String::with_capacity(padding.len() + prefix + suffix);
    for &ch in &chars[..prefix] {
        out.push(ch);
    }
    out.push_str(padding);
    for &ch in &chars[chars.len() - suffix..] {
        out.push(ch);
    }
    out
}

fn mask_last_str(input: &str, keep: usize) -> String {
    let chars: Vec<char> = input.chars().collect();
    if chars.len() <= keep {
        return "****".to_string();
    }
    let stars = (chars.len() - keep).max(4);
    let mut out = String::with_capacity(stars + keep);
    for _ in 0..stars {
        out.push('*');
    }
    for &ch in &chars[chars.len() - keep..] {
        out.push(ch);
    }
    out
}

/// Minimal FIPS 180-4 SHA-256 returning the first 16 lowercase hex characters
/// (64-bit collision-resistant deterministic pseudonym, zero dependencies).
fn sha256_hex_16(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    format!("{:08x}{:08x}", h[0], h[1])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moderate_degraded_mode_round_trips() {
        for (mode, name) in [
            (ModerateDegradedMode::Open, "open"),
            (ModerateDegradedMode::Closed, "closed"),
        ] {
            assert_eq!(mode.as_str(), name);
            assert_eq!(
                ModerateDegradedMode::from_str(&name.to_ascii_uppercase()),
                Some(mode)
            );
        }
        assert_eq!(ModerateDegradedMode::from_str("ajar"), None);
        assert_eq!(ModerateDegradedMode::default(), ModerateDegradedMode::Open);
    }

    #[test]
    fn moderate_reject_action_round_trips() {
        for (action, name) in [
            (ModerateRejectAction::Reject, "reject"),
            (ModerateRejectAction::Flag, "flag"),
            (ModerateRejectAction::Redact, "redact"),
        ] {
            assert_eq!(action.as_str(), name);
            assert_eq!(
                ModerateRejectAction::from_str(&name.to_ascii_uppercase()),
                Some(action)
            );
        }
        assert_eq!(ModerateRejectAction::from_str("ban"), None);
        assert_eq!(
            ModerateRejectAction::default(),
            ModerateRejectAction::Reject
        );
    }

    #[test]
    fn ai_policy_empty_detection() {
        assert!(AiPolicy::default().is_empty());
        let with_embed = AiPolicy {
            embed: Some(EmbedPolicy {
                fields: vec!["body".to_string()],
                provider: "openai".to_string(),
                model: "text-embedding-3-small".to_string(),
            }),
            ..AiPolicy::default()
        };
        assert!(!with_embed.is_empty());
    }

    #[test]
    fn subscription_operations_round_trip_canonical_names() {
        for (op, name) in [
            (SubscriptionOperation::Insert, "INSERT"),
            (SubscriptionOperation::Update, "UPDATE"),
            (SubscriptionOperation::Delete, "DELETE"),
        ] {
            assert_eq!(op.as_str(), name);
            assert_eq!(
                SubscriptionOperation::from_str(&name.to_ascii_lowercase()),
                Some(op)
            );
        }
        assert_eq!(SubscriptionOperation::from_str("UPSERT"), None);
    }

    #[test]
    fn analytics_outputs_round_trip_lowercase_names() {
        for (output, name) in [
            (AnalyticsOutput::Communities, "communities"),
            (AnalyticsOutput::Components, "components"),
            (AnalyticsOutput::Centrality, "centrality"),
        ] {
            assert_eq!(output.as_str(), name);
            assert_eq!(
                AnalyticsOutput::from_str(&name.to_ascii_uppercase()),
                Some(output)
            );
        }
        assert_eq!(AnalyticsOutput::from_str("pagerank"), None);
    }

    #[test]
    fn descriptors_are_plain_data_carriers() {
        let subscription = SubscriptionDescriptor {
            name: "audit".to_string(),
            source: "orders".to_string(),
            target_queue: "events".to_string(),
            target_kind: SubscriptionTargetKind::Queue,
            ops_filter: vec![SubscriptionOperation::Insert, SubscriptionOperation::Delete],
            where_filter: Some("amount > 0".to_string()),
            redact_fields: vec!["secret".to_string()],
            enabled: true,
            all_tenants: false,
        };
        assert_eq!(subscription.ops_filter[1].as_str(), "DELETE");

        let view = AnalyticsViewDescriptor {
            output: AnalyticsOutput::Centrality,
            algorithm: Some("pagerank".to_string()),
            resolution: Some(1.0),
            max_iterations: Some(20),
            tolerance: Some(0.001),
        };
        assert_eq!(view.output.as_str(), "centrality");
        assert_eq!(view.algorithm.as_deref(), Some("pagerank"));
    }

    #[test]
    fn column_masking_function_spec_round_trip_and_evaluation() {
        use crate::Value;
        let specs = [
            (ColumnMaskingFunction::Default, "default()"),
            (ColumnMaskingFunction::Email, "email()"),
            (ColumnMaskingFunction::Phone, "phone()"),
            (
                ColumnMaskingFunction::Partial {
                    prefix: 0,
                    padding: "***-**-".to_string(),
                    suffix: 4,
                },
                "partial(0,\"***-**-\",4)",
            ),
            (ColumnMaskingFunction::Last(4), "last(4)"),
            (ColumnMaskingFunction::Hash, "hash()"),
            (ColumnMaskingFunction::Nullify, "null()"),
            (ColumnMaskingFunction::Redact, "redact()"),
        ];
        for (func, canonical) in &specs {
            assert_eq!(func.to_spec(), *canonical);
            assert_eq!(ColumnMaskingFunction::from_spec(canonical).unwrap(), *func);
            assert_eq!(func.mask_value(&Value::Null), Value::Null);
        }
        // Single-quoted SQL Server style and shorthand spellings also parse.
        assert_eq!(
            ColumnMaskingFunction::from_spec("partial(2, '****', 2)").unwrap(),
            ColumnMaskingFunction::Partial {
                prefix: 2,
                padding: "****".to_string(),
                suffix: 2,
            }
        );
        assert_eq!(
            ColumnMaskingFunction::from_spec("EMAIL").unwrap(),
            ColumnMaskingFunction::Email
        );
        assert!(ColumnMaskingFunction::from_spec("unknown()").is_err());

        // Email masking
        assert_eq!(
            ColumnMaskingFunction::Email.mask_value(&Value::text("alice@example.com")),
            Value::text("a***@example.com")
        );
        assert_eq!(
            ColumnMaskingFunction::Email.mask_value(&Value::text("not-an-email")),
            Value::text("***@***.***")
        );
        // Phone masking
        assert_eq!(
            ColumnMaskingFunction::Phone.mask_value(&Value::text("+1-555-867-5309")),
            Value::text("+*-***-***-5309")
        );
        assert_eq!(
            ColumnMaskingFunction::Phone.mask_value(&Value::Phone(5511987654321)),
            Value::text("*********4321")
        );
        assert_eq!(
            ColumnMaskingFunction::Phone.mask_value(&Value::text("1234")),
            Value::text("****")
        );
        // Partial & Last anti-leak for short secrets
        let ssn_mask = ColumnMaskingFunction::Partial {
            prefix: 0,
            padding: "***-**-".to_string(),
            suffix: 4,
        };
        assert_eq!(
            ssn_mask.mask_value(&Value::text("123-45-6789")),
            Value::text("***-**-6789")
        );
        assert_eq!(
            ssn_mask.mask_value(&Value::text("1234")),
            Value::text("***-**-")
        );
        assert_eq!(
            ColumnMaskingFunction::Last(4).mask_value(&Value::text("4111-1111-1111-4242")),
            Value::text("***************4242")
        );
        assert_eq!(
            ColumnMaskingFunction::Last(4).mask_value(&Value::text("4242")),
            Value::text("****")
        );
        // Deterministic SHA-256 hash matches FIPS 180-4 test vector for "abc"
        // (ba7816bf8f01cfea414140de5dae2223...)
        assert_eq!(
            ColumnMaskingFunction::Hash.mask_value(&Value::text("abc")),
            Value::text("sha256:ba7816bf8f01cfea")
        );
        // Default & Nullify & Redact
        assert_eq!(
            ColumnMaskingFunction::Default.mask_value(&Value::BigInt(125_000)),
            Value::BigInt(0)
        );
        assert_eq!(
            ColumnMaskingFunction::Default.mask_value(&Value::text("secret")),
            Value::text("****")
        );
        assert_eq!(
            ColumnMaskingFunction::Nullify.mask_value(&Value::text("secret")),
            Value::Null
        );
        assert_eq!(
            ColumnMaskingFunction::Redact.mask_value(&Value::text("secret")),
            Value::text("REDACTED")
        );
    }
}
