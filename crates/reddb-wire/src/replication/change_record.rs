use serde_json::Value as JsonValue;

use super::util::{hex_decode, hex_encode};

pub const DEFAULT_REPLICATION_TERM: u64 = 1;
pub type ChangeRecordJsonValue = JsonValue;

pub fn parse_change_record_json_value(text: &str) -> Result<ChangeRecordJsonValue, String> {
    serde_json::from_str(text).map_err(|err| err.to_string())
}

pub fn change_record_json_value_to_string(value: &ChangeRecordJsonValue) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChangeOperation {
    #[default]
    Insert,
    Update,
    Delete,
    Refresh,
    Transaction,
    CreateKv,
    CreateTenantTable,
    CreateTable,
    CreateIndex,
    AccessRules,
}

impl ChangeOperation {
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        Self::from_wire_str(value)
    }
    pub fn from_wire_str(value: &str) -> Option<Self> {
        match value {
            "insert" => Some(Self::Insert),
            "update" => Some(Self::Update),
            "delete" => Some(Self::Delete),
            "refresh" => Some(Self::Refresh),
            "transaction" => Some(Self::Transaction),
            "create_kv" => Some(Self::CreateKv),
            "create_tenant_table" => Some(Self::CreateTenantTable),
            "create_table" => Some(Self::CreateTable),
            "create_index" => Some(Self::CreateIndex),
            "access_rules" => Some(Self::AccessRules),
            _ => None,
        }
    }
    pub fn as_wire_str(&self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::Refresh => "refresh",
            Self::Transaction => "transaction",
            Self::CreateKv => "create_kv",
            Self::CreateTenantTable => "create_tenant_table",
            Self::CreateTable => "create_table",
            Self::CreateIndex => "create_index",
            Self::AccessRules => "access_rules",
        }
    }
    pub fn as_str(&self) -> &'static str {
        self.as_wire_str()
    }
    pub fn is_catalog_create(self) -> bool {
        matches!(
            self,
            Self::CreateKv
                | Self::CreateTenantTable
                | Self::CreateTable
                | Self::CreateIndex
                | Self::AccessRules
        )
    }
    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::Insert => 1,
            Self::Update => 2,
            Self::Delete => 3,
            Self::Refresh => 4,
            Self::Transaction => 5,
            Self::CreateKv => 6,
            Self::CreateTenantTable => 7,
            Self::CreateTable => 8,
            Self::CreateIndex => 9,
            Self::AccessRules => 10,
        }
    }
    pub fn from_wire_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Insert),
            2 => Some(Self::Update),
            3 => Some(Self::Delete),
            4 => Some(Self::Refresh),
            5 => Some(Self::Transaction),
            6 => Some(Self::CreateKv),
            7 => Some(Self::CreateTenantTable),
            8 => Some(Self::CreateTable),
            9 => Some(Self::CreateIndex),
            10 => Some(Self::AccessRules),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PublishedRelation {
    pub names: Vec<String>,
    pub columns: Vec<(String, u32, bool)>,
}

#[derive(Debug, Clone, Default)]
pub struct ChangeRecord {
    pub term: u64,
    pub lsn: u64,
    pub timestamp: u64,
    pub operation: ChangeOperation,
    pub collection: String,
    pub entity_id: u64,
    pub entity_kind: String,
    pub entity_bytes: Option<Vec<u8>>,
    pub metadata: Option<JsonValue>,
    pub old_key: Option<Vec<(String, String)>>,
    pub publication: Option<PublishedRelation>,
    pub refresh_records: Option<Vec<Vec<u8>>>,
    pub range_id: Option<u64>,
    pub ownership_epoch: Option<u64>,
}

pub const RANGE_METRICS_KIND: &str = "timeseries:v14";
pub const OP_DEDUP_SYSTEM_COLLECTION: &str = "red.cluster.op_dedup";
pub const OP_DEDUP_ENTITY_KIND: &str = "op_dedup";
pub const DIST_TXN_RECORD_SYSTEM_COLLECTION: &str = "red.cluster.dist_txn_records";
pub const DIST_TXN_RECORD_ENTITY_KIND: &str = "dist_txn_record";
pub const DIST_TXN_INTENT_SYSTEM_COLLECTION: &str = "red.cluster.dist_txn_intents";
pub const DIST_TXN_INTENT_ENTITY_KIND: &str = "write_intent";
const MAX_OP_DEDUP_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_DIST_TXN_RECORD_PAYLOAD_BYTES: usize = 256 * 1024;
const MAX_WRITE_INTENT_PAYLOAD_BYTES: usize = 16 * 1024 * 1024 + 64 * 1024;

impl ChangeRecord {
    fn wire_kind(&self) -> &str {
        match self.operation {
            ChangeOperation::AccessRules => &self.entity_kind,
            ChangeOperation::Insert
            | ChangeOperation::Update
            | ChangeOperation::Delete
            | ChangeOperation::Refresh
            | ChangeOperation::Transaction
            | ChangeOperation::CreateKv
            | ChangeOperation::CreateTenantTable
            | ChangeOperation::CreateTable
            | ChangeOperation::CreateIndex => {
                if self.range_id.is_some() && self.entity_kind == RANGE_METRICS_KIND {
                    RANGE_METRICS_KIND
                } else if self.collection == OP_DEDUP_SYSTEM_COLLECTION
                    && self.entity_kind == OP_DEDUP_ENTITY_KIND
                {
                    OP_DEDUP_ENTITY_KIND
                } else if self.collection == DIST_TXN_RECORD_SYSTEM_COLLECTION
                    && self.entity_kind == DIST_TXN_RECORD_ENTITY_KIND
                {
                    DIST_TXN_RECORD_ENTITY_KIND
                } else if self.collection == DIST_TXN_INTENT_SYSTEM_COLLECTION
                    && self.entity_kind == DIST_TXN_INTENT_ENTITY_KIND
                {
                    DIST_TXN_INTENT_ENTITY_KIND
                } else {
                    public_item_kind(&self.entity_kind)
                }
            }
        }
    }
    pub fn for_transaction(lsn: u64, timestamp: u64, records: Vec<ChangeRecord>) -> Self {
        let encode = |record: &Self| match &record.entity_bytes {
            Some(bytes) if bytes.len() > 1024 * 1024 => record.encode_compact(),
            _ => record.encode(),
        };
        let members = records.iter().map(encode).collect();
        let mut record = Self::for_refresh(lsn, timestamp, "", members);
        record.operation = ChangeOperation::Transaction;
        record.entity_kind = "transaction".into();
        record
    }
    pub fn for_refresh(
        lsn: u64,
        timestamp: u64,
        collection: impl Into<String>,
        records: Vec<Vec<u8>>,
    ) -> Self {
        Self {
            term: DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp,
            operation: ChangeOperation::Refresh,
            collection: collection.into(),
            entity_kind: "refresh".into(),
            refresh_records: Some(records),
            ..Default::default()
        }
    }
    pub fn with_range_authority(mut self, range_id: u64, ownership_epoch: u64) -> Self {
        self.range_id = Some(range_id);
        self.ownership_epoch = Some(ownership_epoch);
        self
    }
    pub fn for_op_dedup(
        lsn: u64,
        timestamp_ms: u64,
        target_collection: impl Into<String>,
        range_id: u64,
        client_op_id: &str,
        encoded_record: Vec<u8>,
    ) -> Self {
        let target_collection = target_collection.into();
        let key = format!("{range_id}/{target_collection}/op/{client_op_id}");
        Self {
            term: DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp: timestamp_ms,
            operation: ChangeOperation::Insert,
            collection: OP_DEDUP_SYSTEM_COLLECTION.to_string(),
            entity_id: 0,
            entity_kind: OP_DEDUP_ENTITY_KIND.to_string(),
            entity_bytes: Some(encoded_record),
            metadata: Some(JsonValue::String(key)),
            old_key: None,
            publication: None,
            refresh_records: None,
            range_id: Some(range_id),
            ownership_epoch: None,
        }
    }
    pub fn is_op_dedup(&self) -> bool {
        self.collection == OP_DEDUP_SYSTEM_COLLECTION && self.entity_kind == OP_DEDUP_ENTITY_KIND
    }
    pub fn op_dedup_payload(&self) -> Option<(&str, u64, &[u8])> {
        if !self.is_op_dedup() || self.operation != ChangeOperation::Insert {
            return None;
        }
        let key = self.metadata.as_ref()?.as_str()?;
        let (range_str, rest) = key.split_once('/')?;
        if range_str.is_empty()
            || !range_str.bytes().all(|byte| byte.is_ascii_digit())
            || (range_str.len() > 1 && range_str.starts_with('0'))
        {
            return None;
        }
        let parsed_range_id = range_str.parse::<u64>().ok()?;
        if self.range_id != Some(parsed_range_id) {
            return None;
        }
        let (target_collection, client_op_id) = rest.split_once("/op/")?;
        if target_collection.is_empty()
            || target_collection.contains('/')
            || target_collection == OP_DEDUP_SYSTEM_COLLECTION
            || target_collection.chars().any(char::is_control)
            || client_op_id.is_empty()
            || client_op_id.chars().any(char::is_control)
        {
            return None;
        }
        let bytes = self.entity_bytes.as_deref()?;
        if bytes.is_empty() || bytes.len() > MAX_OP_DEDUP_PAYLOAD_BYTES {
            return None;
        }
        Some((target_collection, parsed_range_id, bytes))
    }
    pub fn for_dist_txn_record(txn_key: impl Into<String>, payload: Vec<u8>, lsn: u64) -> Self {
        Self {
            term: DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp: 0,
            operation: ChangeOperation::Insert,
            collection: DIST_TXN_RECORD_SYSTEM_COLLECTION.to_string(),
            entity_id: 0,
            entity_kind: DIST_TXN_RECORD_ENTITY_KIND.to_string(),
            entity_bytes: Some(payload),
            metadata: Some(JsonValue::String(txn_key.into())),
            old_key: None,
            publication: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        }
    }
    pub fn is_dist_txn_record(&self) -> bool {
        self.collection == DIST_TXN_RECORD_SYSTEM_COLLECTION
            && self.entity_kind == DIST_TXN_RECORD_ENTITY_KIND
    }
    pub fn dist_txn_record_payload(&self) -> Option<(&str, &[u8])> {
        if !self.is_dist_txn_record() || self.operation != ChangeOperation::Insert {
            return None;
        }
        let key = self.metadata.as_ref()?.as_str()?;
        if key.is_empty() || key.chars().any(char::is_control) {
            return None;
        }
        let bytes = self.entity_bytes.as_deref()?;
        if bytes.is_empty() || bytes.len() > MAX_DIST_TXN_RECORD_PAYLOAD_BYTES {
            return None;
        }
        Some((key, bytes))
    }
    pub fn for_write_intent(intent_key: impl Into<String>, payload: Vec<u8>, lsn: u64) -> Self {
        Self {
            term: DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp: 0,
            operation: ChangeOperation::Insert,
            collection: DIST_TXN_INTENT_SYSTEM_COLLECTION.to_string(),
            entity_id: 0,
            entity_kind: DIST_TXN_INTENT_ENTITY_KIND.to_string(),
            entity_bytes: Some(payload),
            metadata: Some(JsonValue::String(intent_key.into())),
            old_key: None,
            publication: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        }
    }
    pub fn is_write_intent(&self) -> bool {
        self.collection == DIST_TXN_INTENT_SYSTEM_COLLECTION
            && self.entity_kind == DIST_TXN_INTENT_ENTITY_KIND
    }
    pub fn write_intent_payload(&self) -> Option<(&str, &[u8])> {
        if !self.is_write_intent() || self.operation != ChangeOperation::Insert {
            return None;
        }
        let key = self.metadata.as_ref()?.as_str()?;
        if key.is_empty() || key.chars().any(char::is_control) {
            return None;
        }
        let bytes = self.entity_bytes.as_deref()?;
        if bytes.is_empty() || bytes.len() > MAX_WRITE_INTENT_PAYLOAD_BYTES {
            return None;
        }
        Some((key, bytes))
    }
    pub fn to_json_value(&self) -> JsonValue {
        let mut object = serde_json::Map::new();
        object.insert("term".to_string(), JsonValue::Number(self.term.into()));
        object.insert("lsn".to_string(), JsonValue::Number(self.lsn.into()));
        object.insert(
            "timestamp".to_string(),
            JsonValue::Number(self.timestamp.into()),
        );
        object.insert(
            "operation".to_string(),
            JsonValue::String(self.operation.as_wire_str().to_string()),
        );
        object.insert(
            "collection".to_string(),
            JsonValue::String(self.collection.clone()),
        );
        object.insert("rid".to_string(), JsonValue::Number(self.entity_id.into()));
        object.insert(
            "kind".to_string(),
            JsonValue::String(self.wire_kind().to_string()),
        );
        if let Some(bytes) = &self.entity_bytes {
            object.insert(
                "entity_bytes_hex".to_string(),
                JsonValue::String(hex_encode(bytes)),
            );
        }
        if let Some(metadata) = &self.metadata {
            object.insert("metadata".to_string(), metadata.clone());
        }
        if let Some(relation) = &self.publication {
            object.insert(
                "publication".into(),
                serde_json::json!({"names": relation.names, "columns": relation.columns}),
            );
        }
        if let Some(key) = &self.old_key {
            object.insert("old_key".into(), serde_json::json!(key));
        }
        if let Some(records) = &self.refresh_records {
            let arr = records
                .iter()
                .map(|bytes| JsonValue::String(hex_encode(bytes)))
                .collect();
            object.insert("refresh_records_hex".to_string(), JsonValue::Array(arr));
        }
        if let Some(range_id) = self.range_id {
            object.insert("range_id".to_string(), JsonValue::Number(range_id.into()));
        }
        if let Some(epoch) = self.ownership_epoch {
            object.insert(
                "ownership_epoch".to_string(),
                JsonValue::Number(epoch.into()),
            );
        }
        JsonValue::Object(object)
    }
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_string(&self.to_json_value())
            .unwrap_or_else(|_| "{}".to_string())
            .into_bytes()
    }
    pub fn encode_compact(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            CHANGE_RECORD_BINARY_MAGIC.len()
                + 64
                + self.collection.len()
                + self.entity_bytes.as_ref().map_or(0, Vec::len),
        );
        buf.extend_from_slice(&CHANGE_RECORD_BINARY_MAGIC);
        self.encode_binary_into(&mut buf);
        buf
    }
    pub const BINARY_TERM_OFFSET: usize = 4 + 2 + 1;
    pub const BINARY_LSN_OFFSET: usize = Self::BINARY_TERM_OFFSET + 8;
    pub fn encode_compact_row_insert_into(
        out: &mut Vec<u8>,
        term: u64,
        lsn: u64,
        timestamp: u64,
        entity_id: u64,
        collection: &str,
        write_entity: impl FnOnce(&mut Vec<u8>),
    ) -> usize {
        debug_assert!(
            collection != OP_DEDUP_SYSTEM_COLLECTION
                && collection != DIST_TXN_RECORD_SYSTEM_COLLECTION
                && collection != DIST_TXN_INTENT_SYSTEM_COLLECTION
        );
        let start = out.len();
        out.extend_from_slice(&CHANGE_RECORD_BINARY_MAGIC);
        out.extend_from_slice(&BIN_FLAG_ENTITY_BYTES.to_le_bytes());
        out.push(ChangeOperation::Insert.to_wire_byte());
        debug_assert_eq!(out.len() - start, Self::BINARY_TERM_OFFSET);
        out.extend_from_slice(&term.to_le_bytes());
        debug_assert_eq!(out.len() - start, Self::BINARY_LSN_OFFSET);
        out.extend_from_slice(&lsn.to_le_bytes());
        out.extend_from_slice(&timestamp.to_le_bytes());
        out.extend_from_slice(&entity_id.to_le_bytes());
        put_len_bytes(out, collection.as_bytes());
        let len_pos = out.len();
        out.extend_from_slice(&0u32.to_le_bytes());
        let entity_start = out.len();
        write_entity(out);
        let entity_len = u32::try_from(out.len() - entity_start)
            .expect("encoded replicated entity length fits in u32");
        out[len_pos..len_pos + 4].copy_from_slice(&entity_len.to_le_bytes());
        entity_start
    }
    #[inline]
    pub fn patch_binary_lsn(buf: &mut [u8], lsn: u64) {
        debug_assert!(buf.starts_with(&CHANGE_RECORD_BINARY_MAGIC));
        debug_assert!(buf.len() >= Self::BINARY_LSN_OFFSET + 8);
        buf[Self::BINARY_LSN_OFFSET..Self::BINARY_LSN_OFFSET + 8]
            .copy_from_slice(&lsn.to_le_bytes());
    }
    #[inline]
    pub fn patch_binary_term_and_lsn(buf: &mut [u8], term: u64, lsn: u64) {
        debug_assert!(buf.starts_with(&CHANGE_RECORD_BINARY_MAGIC));
        debug_assert!(buf.len() >= Self::BINARY_LSN_OFFSET + 8);
        buf[Self::BINARY_TERM_OFFSET..Self::BINARY_TERM_OFFSET + 8]
            .copy_from_slice(&term.to_le_bytes());
        buf[Self::BINARY_LSN_OFFSET..Self::BINARY_LSN_OFFSET + 8]
            .copy_from_slice(&lsn.to_le_bytes());
    }
    /// Reads `(term, ownership_epoch)` from the binary `RCB1` header prefix without decoding
    /// trailing fields or validating UTF-8; intended for CRC-verified internal replication frames.
    pub fn peek_binary_authority(bytes: &[u8]) -> Option<(u64, Option<u64>)> {
        let rest = bytes.strip_prefix(&CHANGE_RECORD_BINARY_MAGIC)?;
        if rest.len() < 39 {
            return None;
        }
        let flags = u16::from_le_bytes([rest[0], rest[1]]);
        if (flags & !BIN_FLAG_KNOWN_MASK) != 0 {
            return None;
        }
        ChangeOperation::from_wire_byte(rest[2])?;
        let term = u64::from_le_bytes(rest[3..11].try_into().ok()?);
        let coll_len = u32::from_le_bytes(rest[35..39].try_into().ok()?) as usize;
        let mut cursor = 39usize.checked_add(coll_len)?;
        if cursor > rest.len() {
            return None;
        }
        if (flags & BIN_FLAG_OWNERSHIP_EPOCH) == 0 {
            return Some((term, None));
        }
        if (flags & BIN_FLAG_CUSTOM_KIND) != 0 {
            let kind_len =
                u32::from_le_bytes(rest.get(cursor..cursor + 4)?.try_into().ok()?) as usize;
            cursor = cursor.checked_add(4)?.checked_add(kind_len)?;
            if cursor > rest.len() {
                return None;
            }
        }
        if (flags & BIN_FLAG_RANGE_ID) != 0 {
            cursor = cursor.checked_add(8)?;
            if cursor > rest.len() {
                return None;
            }
        }
        let epoch = u64::from_le_bytes(rest.get(cursor..cursor + 8)?.try_into().ok()?);
        Some((term, Some(epoch)))
    }
    pub fn lacks_row(bytes: &[u8]) -> bool {
        const KEY: &[u8] = b"\"entity_bytes_hex\"";
        if let Some(rest) = bytes.strip_prefix(&CHANGE_RECORD_BINARY_MAGIC) {
            let [low, high, operation, ..] = rest else {
                return false;
            };
            let flags = u16::from_le_bytes([*low, *high]);
            return flags & (BIN_FLAG_ENTITY_BYTES | BIN_FLAG_RANGE_ID) == 0
                && ChangeOperation::from_wire_byte(*operation).is_some_and(Self::writes_row);
        }
        bytes.first() == Some(&b'{')
            && !bytes.windows(KEY.len()).any(|part| part == KEY)
            && Self::decode(bytes).is_ok_and(|record| record.is_without_row())
    }
    pub fn is_without_row(&self) -> bool {
        Self::writes_row(self.operation) && self.entity_bytes.is_none() && self.range_id.is_none()
    }
    fn writes_row(operation: ChangeOperation) -> bool {
        matches!(operation, ChangeOperation::Insert | ChangeOperation::Update)
    }
    pub fn with_term(mut self, term: u64) -> Self {
        self.term = term;
        self
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if let Some(rest) = bytes.strip_prefix(&CHANGE_RECORD_BINARY_MAGIC) {
            return Self::decode_binary(rest);
        }
        let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
        let value = serde_json::from_str::<JsonValue>(text).map_err(|err| err.to_string())?;
        let operation = value
            .get("operation")
            .and_then(JsonValue::as_str)
            .and_then(ChangeOperation::from_wire_str)
            .ok_or_else(|| "invalid replication operation".to_string())?;
        let entity_bytes = value
            .get("entity_bytes_hex")
            .and_then(JsonValue::as_str)
            .map(|value| hex_decode_string("entity_bytes_hex", value))
            .transpose()?;
        Ok(Self {
            term: value
                .get("term")
                .and_then(JsonValue::as_u64)
                .unwrap_or(DEFAULT_REPLICATION_TERM),
            lsn: value.get("lsn").and_then(JsonValue::as_u64).unwrap_or(0),
            timestamp: value
                .get("timestamp")
                .and_then(JsonValue::as_u64)
                .unwrap_or(0),
            operation,
            collection: value
                .get("collection")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            entity_id: value
                .get("rid")
                .or_else(|| value.get("entity_id"))
                .and_then(JsonValue::as_u64)
                .unwrap_or(0),
            entity_kind: value
                .get("kind")
                .or_else(|| value.get("entity_kind"))
                .and_then(JsonValue::as_str)
                .unwrap_or("entity")
                .to_string(),
            entity_bytes,
            metadata: value.get("metadata").cloned(),
            publication: value
                .get("publication")
                .map(|relation| -> Result<PublishedRelation, String> {
                    Ok(PublishedRelation {
                        names: serde_json::from_value(relation["names"].clone())
                            .map_err(|e| e.to_string())?,
                        columns: serde_json::from_value(relation["columns"].clone())
                            .map_err(|e| e.to_string())?,
                    })
                })
                .transpose()?,
            old_key: value
                .get("old_key")
                .map(|key| {
                    serde_json::from_value(key.clone())
                        .map_err(|err| format!("invalid old_key: {err}"))
                })
                .transpose()?,
            refresh_records: match value.get("refresh_records_hex") {
                Some(JsonValue::Array(items)) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let hex_str = item
                            .as_str()
                            .ok_or_else(|| "refresh_records_hex entry not a string".to_string())?;
                        out.push(hex_decode_string("refresh_records_hex", hex_str)?);
                    }
                    Some(out)
                }
                None | Some(JsonValue::Null) => None,
                _ => return Err("refresh_records_hex is not an array".to_string()),
            },
            range_id: value.get("range_id").and_then(JsonValue::as_u64),
            ownership_epoch: value.get("ownership_epoch").and_then(JsonValue::as_u64),
        })
    }
    pub fn encode_binary_into(&self, out: &mut Vec<u8>) {
        let mut flags: u16 = 0;
        if self.entity_bytes.is_some() {
            flags |= BIN_FLAG_ENTITY_BYTES;
        }
        if self.metadata.is_some() {
            flags |= BIN_FLAG_METADATA;
        }
        if self.publication.is_some() {
            flags |= BIN_FLAG_PUBLICATION;
        }
        if self.old_key.is_some() {
            flags |= BIN_FLAG_OLD_KEY;
        }
        if self.refresh_records.is_some() {
            flags |= BIN_FLAG_REFRESH_RECORDS;
        }
        if self.range_id.is_some() {
            flags |= BIN_FLAG_RANGE_ID;
        }
        if self.ownership_epoch.is_some() {
            flags |= BIN_FLAG_OWNERSHIP_EPOCH;
        }
        let kind_norm = self.wire_kind();
        if kind_norm != "row" {
            flags |= BIN_FLAG_CUSTOM_KIND;
        }
        out.extend_from_slice(&flags.to_le_bytes());
        out.push(self.operation.to_wire_byte());
        out.extend_from_slice(&self.term.to_le_bytes());
        out.extend_from_slice(&self.lsn.to_le_bytes());
        out.extend_from_slice(&self.timestamp.to_le_bytes());
        out.extend_from_slice(&self.entity_id.to_le_bytes());
        put_len_bytes(out, self.collection.as_bytes());
        if (flags & BIN_FLAG_CUSTOM_KIND) != 0 {
            put_len_bytes(out, kind_norm.as_bytes());
        }
        if let Some(range_id) = self.range_id {
            out.extend_from_slice(&range_id.to_le_bytes());
        }
        if let Some(epoch) = self.ownership_epoch {
            out.extend_from_slice(&epoch.to_le_bytes());
        }
        if let Some(bytes) = &self.entity_bytes {
            put_len_bytes(out, bytes);
        }
        if let Some(metadata) = &self.metadata {
            let meta_bytes = serde_json::to_vec(metadata).unwrap_or_else(|_| b"null".to_vec());
            put_len_bytes(out, &meta_bytes);
        }
        if let Some(rel) = &self.publication {
            out.extend_from_slice(&(rel.names.len() as u32).to_le_bytes());
            for name in &rel.names {
                put_len_bytes(out, name.as_bytes());
            }
            out.extend_from_slice(&(rel.columns.len() as u32).to_le_bytes());
            for (col_name, oid, in_replica_id) in &rel.columns {
                put_len_bytes(out, col_name.as_bytes());
                out.extend_from_slice(&oid.to_le_bytes());
                out.push(u8::from(*in_replica_id));
            }
        }
        if let Some(old_key) = &self.old_key {
            out.extend_from_slice(&(old_key.len() as u32).to_le_bytes());
            for (k, v) in old_key {
                put_len_bytes(out, k.as_bytes());
                put_len_bytes(out, v.as_bytes());
            }
        }
        if let Some(records) = &self.refresh_records {
            out.extend_from_slice(&(records.len() as u32).to_le_bytes());
            for rec in records {
                put_len_bytes(out, rec);
            }
        }
    }
    pub fn encode_binary(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            64 + self.collection.len() + self.entity_bytes.as_ref().map_or(0, Vec::len),
        );
        self.encode_binary_into(&mut buf);
        buf
    }
    pub fn decode_binary_from(cursor: &mut &[u8]) -> Result<Self, String> {
        let flags = take_u16(cursor)?;
        crate::bail_if!(
            (flags & !BIN_FLAG_KNOWN_MASK) != 0,
            format!("unknown ChangeRecord binary flags 0x{flags:04x}")
        );
        let op_byte = take_u8(cursor)?;
        let operation = ChangeOperation::from_wire_byte(op_byte)
            .ok_or_else(|| format!("invalid ChangeRecord binary operation byte {op_byte}"))?;
        let term = take_u64(cursor)?;
        let lsn = take_u64(cursor)?;
        let timestamp = take_u64(cursor)?;
        let entity_id = take_u64(cursor)?;
        let collection = take_string(cursor)?;
        let entity_kind = if (flags & BIN_FLAG_CUSTOM_KIND) != 0 {
            take_string(cursor)?
        } else {
            "row".to_string()
        };
        let range_id = if (flags & BIN_FLAG_RANGE_ID) != 0 {
            Some(take_u64(cursor)?)
        } else {
            None
        };
        let ownership_epoch = if (flags & BIN_FLAG_OWNERSHIP_EPOCH) != 0 {
            Some(take_u64(cursor)?)
        } else {
            None
        };
        let entity_bytes = if (flags & BIN_FLAG_ENTITY_BYTES) != 0 {
            Some(take_len_bytes(cursor)?.to_vec())
        } else {
            None
        };
        let metadata = if (flags & BIN_FLAG_METADATA) != 0 {
            let meta_raw = take_len_bytes(cursor)?;
            let parsed: JsonValue = serde_json::from_slice(meta_raw)
                .map_err(|err| format!("invalid binary ChangeRecord metadata JSON: {err}"))?;
            Some(parsed)
        } else {
            None
        };
        let publication = if (flags & BIN_FLAG_PUBLICATION) != 0 {
            let name_count = take_u32(cursor)? as usize;
            crate::bail_if!(
                name_count > MAX_BINARY_COLLECTION_ITEMS,
                format!("publication names count {name_count} exceeds limit")
            );
            let mut names = Vec::with_capacity(name_count);
            for _ in 0..name_count {
                names.push(take_string(cursor)?);
            }
            let col_count = take_u32(cursor)? as usize;
            crate::bail_if!(
                col_count > MAX_BINARY_COLLECTION_ITEMS,
                format!("publication columns count {col_count} exceeds limit")
            );
            let mut columns = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                let col_name = take_string(cursor)?;
                let oid = take_u32(cursor)?;
                let in_replica_id = take_u8(cursor)? != 0;
                columns.push((col_name, oid, in_replica_id));
            }
            Some(PublishedRelation { names, columns })
        } else {
            None
        };
        let old_key = if (flags & BIN_FLAG_OLD_KEY) != 0 {
            let key_count = take_u32(cursor)? as usize;
            crate::bail_if!(
                key_count > MAX_BINARY_COLLECTION_ITEMS,
                format!("old_key count {key_count} exceeds limit")
            );
            let mut pairs = Vec::with_capacity(key_count);
            for _ in 0..key_count {
                let k = take_string(cursor)?;
                let v = take_string(cursor)?;
                pairs.push((k, v));
            }
            Some(pairs)
        } else {
            None
        };
        let refresh_records = if (flags & BIN_FLAG_REFRESH_RECORDS) != 0 {
            let rec_count = take_u32(cursor)? as usize;
            crate::bail_if!(
                rec_count > MAX_BINARY_BATCH_RECORDS,
                format!("refresh_records count {rec_count} exceeds limit")
            );
            let mut recs = Vec::with_capacity(rec_count);
            for _ in 0..rec_count {
                recs.push(take_len_bytes(cursor)?.to_vec());
            }
            Some(recs)
        } else {
            None
        };
        Ok(Self {
            term,
            lsn,
            timestamp,
            operation,
            collection,
            entity_id,
            entity_kind,
            entity_bytes,
            metadata,
            old_key,
            publication,
            refresh_records,
            range_id,
            ownership_epoch,
        })
    }
    pub fn decode_binary(bytes: &[u8]) -> Result<Self, String> {
        let mut cursor = bytes;
        let rec = Self::decode_binary_from(&mut cursor)?;
        crate::bail_if!(
            !cursor.is_empty(),
            format!("trailing {} bytes after binary ChangeRecord", cursor.len())
        );
        Ok(rec)
    }
}

pub const CHANGE_RECORD_BINARY_MAGIC: [u8; 4] = *b"RCB1";
pub const CHANGE_BATCH_MAGIC: [u8; 4] = *b"RDCB";
pub const CHANGE_BATCH_VERSION: u8 = 1;
pub const CHANGE_BATCH_CODEC_RAW: u8 = 0;
pub const CHANGE_BATCH_CODEC_ZSTD: u8 = 1;
pub const DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD: usize = 4_096;

const MAX_BINARY_BATCH_RECORDS: usize = 1_000_000;
const MAX_BINARY_COLLECTION_ITEMS: usize = 65_536;
const MAX_BINARY_UNCOMPRESSED_BYTES: usize = 128 * 1024 * 1024;

const BIN_FLAG_ENTITY_BYTES: u16 = 1 << 0;
const BIN_FLAG_METADATA: u16 = 1 << 1;
const BIN_FLAG_PUBLICATION: u16 = 1 << 2;
const BIN_FLAG_OLD_KEY: u16 = 1 << 3;
const BIN_FLAG_REFRESH_RECORDS: u16 = 1 << 4;
const BIN_FLAG_RANGE_ID: u16 = 1 << 5;
const BIN_FLAG_OWNERSHIP_EPOCH: u16 = 1 << 6;
const BIN_FLAG_CUSTOM_KIND: u16 = 1 << 7;
const BIN_FLAG_KNOWN_MASK: u16 = 0x00ff;

fn put_len_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn take_u8(cursor: &mut &[u8]) -> Result<u8, String> {
    crate::bail_if!(cursor.is_empty(), "unexpected EOF reading u8".to_string());
    let val = cursor[0];
    *cursor = &cursor[1..];
    Ok(val)
}

fn take_u16(cursor: &mut &[u8]) -> Result<u16, String> {
    crate::bail_if!(cursor.len() < 2, "unexpected EOF reading u16".to_string());
    let val = u16::from_le_bytes([cursor[0], cursor[1]]);
    *cursor = &cursor[2..];
    Ok(val)
}

fn take_u32(cursor: &mut &[u8]) -> Result<u32, String> {
    crate::bail_if!(cursor.len() < 4, "unexpected EOF reading u32".to_string());
    let val = u32::from_le_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]);
    *cursor = &cursor[4..];
    Ok(val)
}

fn take_u64(cursor: &mut &[u8]) -> Result<u64, String> {
    crate::bail_if!(cursor.len() < 8, "unexpected EOF reading u64".to_string());
    let val = u64::from_le_bytes([
        cursor[0], cursor[1], cursor[2], cursor[3], cursor[4], cursor[5], cursor[6], cursor[7],
    ]);
    *cursor = &cursor[8..];
    Ok(val)
}

fn take_len_bytes<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let len = take_u32(cursor)? as usize;
    crate::bail_if!(
        len > cursor.len(),
        format!(
            "binary ChangeRecord length {len} exceeds remaining {} bytes",
            cursor.len()
        )
    );
    let (head, rest) = cursor.split_at(len);
    *cursor = rest;
    Ok(head)
}

fn take_string(cursor: &mut &[u8]) -> Result<String, String> {
    let raw = take_len_bytes(cursor)?;
    std::str::from_utf8(raw)
        .map(ToOwned::to_owned)
        .map_err(|err| format!("invalid UTF-8 in binary ChangeRecord: {err}"))
}

pub fn encode_change_record_fragments(records: &[ChangeRecord]) -> Vec<u8> {
    let est_bytes: usize = records
        .iter()
        .map(|r| 64 + r.collection.len() + r.entity_bytes.as_ref().map_or(0, Vec::len))
        .sum();
    let mut out = Vec::with_capacity(est_bytes);
    for rec in records {
        rec.encode_binary_into(&mut out);
    }
    out
}

pub fn frame_change_record_fragments(
    record_count: u32,
    raw_fragments: &[&[u8]],
    compress_threshold: usize,
) -> Vec<u8> {
    let raw_len: usize = raw_fragments.iter().map(|f| f.len()).sum();
    if raw_len >= compress_threshold && raw_len <= MAX_BINARY_UNCOMPRESSED_BYTES {
        let mut raw = Vec::with_capacity(raw_len);
        for frag in raw_fragments {
            raw.extend_from_slice(frag);
        }
        if let Ok(compressed) = zstd::bulk::compress(&raw, 1) {
            if compressed.len() + 4 < raw_len - (raw_len / 7) {
                let mut out = Vec::with_capacity(14 + compressed.len());
                out.extend_from_slice(&CHANGE_BATCH_MAGIC);
                out.push(CHANGE_BATCH_VERSION);
                out.push(CHANGE_BATCH_CODEC_ZSTD);
                out.extend_from_slice(&record_count.to_le_bytes());
                out.extend_from_slice(&(raw_len as u32).to_le_bytes());
                out.extend_from_slice(&compressed);
                return out;
            }
        }
        let mut out = Vec::with_capacity(10 + raw.len());
        out.extend_from_slice(&CHANGE_BATCH_MAGIC);
        out.push(CHANGE_BATCH_VERSION);
        out.push(CHANGE_BATCH_CODEC_RAW);
        out.extend_from_slice(&record_count.to_le_bytes());
        out.extend_from_slice(&raw);
        return out;
    }
    let mut out = Vec::with_capacity(10 + raw_len);
    out.extend_from_slice(&CHANGE_BATCH_MAGIC);
    out.push(CHANGE_BATCH_VERSION);
    out.push(CHANGE_BATCH_CODEC_RAW);
    out.extend_from_slice(&record_count.to_le_bytes());
    for frag in raw_fragments {
        out.extend_from_slice(frag);
    }
    out
}

pub fn encode_change_batch_binary(records: &[ChangeRecord]) -> Vec<u8> {
    let fragments = encode_change_record_fragments(records);
    frame_change_record_fragments(
        records.len() as u32,
        &[fragments.as_slice()],
        DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
    )
}

pub fn decode_change_batch_binary(bytes: &[u8]) -> Result<Vec<ChangeRecord>, String> {
    crate::bail_if!(
        bytes.len() < 10,
        "binary ChangeRecord batch shorter than 10-byte header".to_string()
    );
    crate::bail_if!(
        bytes[0..4] != CHANGE_BATCH_MAGIC,
        "invalid binary ChangeRecord batch magic".to_string()
    );
    let version = bytes[4];
    crate::bail_if!(
        version != CHANGE_BATCH_VERSION,
        format!("unsupported binary ChangeRecord batch version {version}")
    );
    let codec = bytes[5];
    let count = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
    crate::bail_if!(
        count > MAX_BINARY_BATCH_RECORDS,
        format!("binary ChangeRecord batch count {count} exceeds limit {MAX_BINARY_BATCH_RECORDS}")
    );
    let owned_uncompressed: Vec<u8>;
    let mut cursor: &[u8] = match codec {
        CHANGE_BATCH_CODEC_RAW => &bytes[10..],
        CHANGE_BATCH_CODEC_ZSTD => {
            crate::bail_if!(
                bytes.len() < 14,
                "compressed ChangeRecord batch missing uncompressed length".to_string()
            );
            let expected_len =
                u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]) as usize;
            crate::bail_if!(expected_len > MAX_BINARY_UNCOMPRESSED_BYTES, format!(
                    "compressed ChangeRecord batch claims {expected_len} bytes (> {MAX_BINARY_UNCOMPRESSED_BYTES})"
                ));
            owned_uncompressed = zstd::bulk::decompress(&bytes[14..], expected_len)
                .map_err(|err| format!("zstd decompress ChangeRecord batch: {err}"))?;
            owned_uncompressed.as_slice()
        }
        other => return Err(format!("unsupported ChangeRecord batch codec {other}")),
    };
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(ChangeRecord::decode_binary_from(&mut cursor)?);
    }
    crate::bail_if!(
        !cursor.is_empty(),
        format!(
            "trailing {} bytes after decoding {count} binary ChangeRecords",
            cursor.len()
        )
    );
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeAuthority {
    pub range_id: u64,
    pub min_term: u64,
    pub min_ownership_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeAdmitError {
    StaleTerm {
        record_term: u64,
        accepted_term: u64,
    },
    StaleOwnershipEpoch {
        record_epoch: u64,
        accepted_epoch: u64,
    },
}

impl RangeAuthority {
    pub fn admit(&self, record: &ChangeRecord) -> Result<(), RangeAdmitError> {
        if record.range_id != Some(self.range_id) {
            return Ok(());
        }
        crate::bail_if!(
            record.term < self.min_term,
            RangeAdmitError::StaleTerm {
                record_term: record.term,
                accepted_term: self.min_term,
            }
        );
        if let Some(epoch) = record.ownership_epoch {
            crate::bail_if!(
                epoch < self.min_ownership_epoch,
                RangeAdmitError::StaleOwnershipEpoch {
                    record_epoch: epoch,
                    accepted_epoch: self.min_ownership_epoch,
                }
            );
        }
        Ok(())
    }
}

pub fn public_item_kind(entity_kind: &str) -> &'static str {
    match entity_kind {
        "table" | "entity" | "row" => "row",
        "graph_node" | "node" => "node",
        "graph_edge" | "edge" => "edge",
        "kv" => "kv",
        "document" => "document",
        "vector" => "vector",
        other if other.contains("kv") => "kv",
        other if other.contains("document") => "document",
        other if other.contains("vector") => "vector",
        _ => "item",
    }
}

fn hex_decode_string(field: &'static str, value: &str) -> Result<Vec<u8>, String> {
    hex_decode(field, value).map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn peek_binary_authority_and_compact_row_insert_match_encode_compact() {
        let mut buf = Vec::new();
        let entity_start = ChangeRecord::encode_compact_row_insert_into(
            &mut buf,
            7,
            0,
            1_700_000_000_123,
            42,
            "orders",
            |out| out.extend_from_slice(b"entity-payload-bytes"),
        );
        assert_eq!(&buf[entity_start..], b"entity-payload-bytes");
        ChangeRecord::patch_binary_lsn(&mut buf, 999);
        let expected = ChangeRecord {
            term: 7,
            lsn: 999,
            timestamp: 1_700_000_000_123,
            operation: ChangeOperation::Insert,
            collection: "orders".into(),
            entity_id: 42,
            entity_kind: "row".into(),
            entity_bytes: Some(b"entity-payload-bytes".to_vec()),
            ..Default::default()
        }
        .encode_compact();
        assert_eq!(buf, expected);
        assert_eq!(ChangeRecord::peek_binary_authority(&buf), Some((7, None)));

        let with_auth = ChangeRecord {
            term: 11,
            lsn: 123,
            timestamp: 55,
            operation: ChangeOperation::Update,
            collection: "orders".into(),
            entity_id: 9,
            entity_kind: "custom_kind".into(),
            entity_bytes: Some(vec![1, 2, 3]),
            range_id: Some(77),
            ownership_epoch: Some(88),
            ..Default::default()
        }
        .encode_compact();
        assert_eq!(
            ChangeRecord::peek_binary_authority(&with_auth),
            Some((11, Some(88)))
        );
        assert_eq!(ChangeRecord::peek_binary_authority(b"{\"term\":3}"), None);
        assert_eq!(ChangeRecord::peek_binary_authority(&with_auth[..10]), None);
    }
    #[test]
    fn change_record_round_trips_json_wire_payload() {
        let record = ChangeRecord {
            term: 3,
            lsn: 7,
            timestamp: 1234,
            operation: ChangeOperation::Update,
            collection: "users".into(),
            entity_id: 42,
            entity_kind: "row".into(),
            entity_bytes: Some(vec![1, 2, 3]),
            metadata: Some(serde_json::json!({"role": "admin"})),
            ..Default::default()
        };
        let decoded = ChangeRecord::decode(&record.encode()).expect("");
        assert_eq!(decoded.term, record.term);
        assert_eq!(decoded.lsn, record.lsn);
        assert_eq!(decoded.collection, record.collection);
        assert_eq!(decoded.entity_id, record.entity_id);
        assert_eq!(decoded.entity_bytes, record.entity_bytes);
        assert_eq!(decoded.metadata, record.metadata);
    }
    #[test]
    fn a_large_transaction_member_does_not_double_in_size() {
        let mut member = ChangeRecord::for_refresh(7, 1234, "files", Vec::new());
        member.operation = ChangeOperation::Insert;
        member.refresh_records = None;
        member.entity_bytes = Some(vec![7; 2 * 1024 * 1024]);
        let transaction = ChangeRecord::for_transaction(7, 1234, vec![member.clone()]);
        let members = transaction.refresh_records.expect("");
        assert!(members[0].len() < 2 * 1024 * 1024 + 1024);
        let decoded = ChangeRecord::decode(&members[0]).expect("");
        assert_eq!(decoded.entity_bytes, member.entity_bytes);
        assert_eq!(decoded.collection, member.collection);
    }
    #[test]
    fn range_authority_round_trips_on_the_json_wire() {
        let record = ChangeRecord {
            term: 5,
            lsn: 12,
            timestamp: 999,
            operation: ChangeOperation::Insert,
            collection: "orders".into(),
            entity_id: 8,
            entity_kind: "row".into(),
            entity_bytes: Some(vec![9, 9]),
            ..Default::default()
        }
        .with_range_authority(7, 3);
        let decoded = ChangeRecord::decode(&record.encode()).expect("");
        assert_eq!(decoded.range_id, Some(7));
        assert_eq!(decoded.ownership_epoch, Some(3));
        assert_eq!(decoded.term, 5);
    }
    #[test]
    fn range_metrics_preserve_their_codec_in_both_transports() {
        let mut record = stamped(5, 7, 3);
        record.entity_kind = RANGE_METRICS_KIND.to_owned();
        let json = ChangeRecord::decode(&record.encode()).unwrap();
        let binary = ChangeRecord::decode_binary(&record.encode_binary()).unwrap();
        assert_eq!(json.entity_kind, RANGE_METRICS_KIND);
        assert_eq!(binary.entity_kind, RANGE_METRICS_KIND);
        assert_eq!(public_item_kind(&record.entity_kind), "item");
    }
    #[test]
    fn access_rules_keep_the_exact_kind_in_every_format() {
        for operation in (0..=u8::MAX).filter_map(ChangeOperation::from_wire_byte) {
            for kind in ["access_rules", "setting", "a_later_kind", "row", "kv_rules"] {
                let mut record = ChangeRecord::for_refresh(7, 1234, "notes", Vec::new());
                record.operation = operation;
                record.entity_kind = kind.into();
                let expected = match operation {
                    ChangeOperation::AccessRules => kind,
                    _ => public_item_kind(kind),
                };
                let batch = encode_change_batch_binary(std::slice::from_ref(&record));
                let batch = decode_change_batch_binary(&batch).expect("").remove(0);
                let transaction = ChangeRecord::for_transaction(7, 1234, vec![record.clone()]);
                let member = &transaction.refresh_records.expect("")[0];
                for received in [
                    batch,
                    ChangeRecord::decode(member).expect(""),
                    ChangeRecord::decode(&record.encode()).expect(""),
                    ChangeRecord::decode(&record.encode_compact()).expect(""),
                ] {
                    assert_eq!(received.operation, operation);
                    assert_eq!(received.entity_kind, expected);
                }
            }
        }
    }
    #[test]
    fn an_unknown_operation_is_an_error() {
        let record = ChangeRecord::for_refresh(7, 1234, "notes", Vec::new());
        let json = String::from_utf8(record.encode()).expect("");
        let json = json.replace(r#""operation":"refresh""#, r#""operation":"a_later_one""#);
        assert!(json.contains("a_later_one"));
        assert!(ChangeRecord::decode(json.as_bytes()).is_err());
        let mut binary = record.encode_compact();
        let operation = CHANGE_RECORD_BINARY_MAGIC.len() + 2;
        assert_eq!(binary[operation], ChangeOperation::Refresh.to_wire_byte());
        binary[operation] = u8::MAX;
        assert!(ChangeRecord::decode(&binary).is_err());
    }
    #[test]
    fn legacy_record_without_range_authority_decodes_to_none() {
        let legacy =
            br#"{"term":2,"lsn":4,"timestamp":1,"operation":"insert","collection":"users","rid":1,"kind":"row"}"#;
        let decoded = ChangeRecord::decode(legacy).expect("");
        assert_eq!(decoded.range_id, None);
        assert_eq!(decoded.ownership_epoch, None);
    }
    #[test]
    fn unstamped_record_omits_range_keys_from_the_wire() {
        let record = ChangeRecord::for_refresh(1, 1, "mv", Vec::new());
        let text = String::from_utf8(record.encode()).expect("");
        assert!(!text.contains("range_id"));
        assert!(!text.contains("ownership_epoch"));
    }
    #[test]
    fn old_key_roundtrips_in_a_transaction_without_changing_legacy_records() {
        let legacy = br#"{"collection":"items","operation":"delete","rid":5}"#;
        let mut deletion = ChangeRecord::decode(legacy).unwrap();
        assert!(deletion.old_key.is_none());
        assert!(deletion.to_json_value().get("old_key").is_none());
        deletion.old_key = Some(vec![
            ("tenant".into(), "α".into()),
            ("id".into(), "41".into()),
        ]);
        let txn = ChangeRecord::for_transaction(8, 100, vec![deletion.clone()]);
        let members = ChangeRecord::decode(&txn.encode())
            .unwrap()
            .refresh_records
            .unwrap();
        let restored = ChangeRecord::decode(&members[0]).unwrap();
        assert_eq!(restored.old_key, deletion.old_key);
        assert!(restored.entity_bytes.is_none());
        assert!(ChangeRecord::decode(br#"{"operation":"delete","old_key":[42]}"#).is_err());
    }
    fn stamped(term: u64, range_id: u64, epoch: u64) -> ChangeRecord {
        ChangeRecord {
            term,
            lsn: 1,
            timestamp: 1,
            operation: ChangeOperation::Insert,
            collection: "c".into(),
            entity_id: 1,
            entity_kind: "row".into(),
            entity_bytes: Some(vec![1]),
            ..Default::default()
        }
        .with_range_authority(range_id, epoch)
    }
    #[test]
    fn range_authority_admits_current_term_and_epoch() {
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 3,
            min_ownership_epoch: 4,
        };
        assert_eq!(fence.admit(&stamped(3, 7, 4)), Ok(()));
        assert_eq!(fence.admit(&stamped(9, 7, 9)), Ok(()));
    }
    #[test]
    fn range_authority_rejects_stale_epoch_and_term() {
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 3,
            min_ownership_epoch: 4,
        };
        assert_eq!(
            fence.admit(&stamped(3, 7, 2)),
            Err(RangeAdmitError::StaleOwnershipEpoch {
                record_epoch: 2,
                accepted_epoch: 4,
            })
        );
        assert_eq!(
            fence.admit(&stamped(1, 7, 1)),
            Err(RangeAdmitError::StaleTerm {
                record_term: 1,
                accepted_term: 3,
            })
        );
    }
    #[test]
    fn range_authority_ignores_other_ranges_and_unstamped_records() {
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 5,
            min_ownership_epoch: 5,
        };
        assert_eq!(fence.admit(&stamped(1, 99, 1)), Ok(()));
        let mut legacy = stamped(1, 7, 1);
        legacy.range_id = None;
        legacy.ownership_epoch = None;
        assert_eq!(fence.admit(&legacy), Ok(()));
    }
    #[test]
    fn refresh_records_round_trip_without_reordering() {
        let records = vec![vec![0x10, 0x20, 0x30], vec![0xAA, 0xBB], Vec::new()];
        let record =
            ChangeRecord::for_refresh(11, 99, "mv_orders_summary", records.clone()).with_term(4);
        let decoded = ChangeRecord::decode(&record.encode()).expect("");
        assert_eq!(decoded.term, 4);
        assert_eq!(decoded.operation, ChangeOperation::Refresh);
        assert_eq!(decoded.collection, "mv_orders_summary");
        assert_eq!(decoded.refresh_records.as_deref(), Some(&records[..]));
    }
    #[test]
    fn legacy_change_record_defaults_term() {
        let legacy =
            br#"{"lsn":9,"timestamp":1,"operation":"delete","collection":"users","rid":5,"kind":"row"}"#;
        let decoded = ChangeRecord::decode(legacy).expect("");
        assert_eq!(decoded.term, DEFAULT_REPLICATION_TERM);
        assert_eq!(decoded.lsn, 9);
    }
    #[test]
    fn binary_codec_round_trips_all_fields_and_compressed_batches() {
        let full = ChangeRecord {
            term: 7,
            lsn: 42,
            timestamp: 1_700_000_000_000,
            operation: ChangeOperation::Update,
            collection: "metrics_prod".into(),
            entity_id: 0x0002_0000_0000_0099,
            entity_kind: "document".into(),
            entity_bytes: Some(vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02]),
            metadata: Some(serde_json::json!({"tenant": "acme", "ttl": 3600})),
            publication: Some(PublishedRelation {
                names: vec!["pub_a".to_string()],
                columns: vec![
                    ("id".to_string(), 23, true),
                    ("cpu".to_string(), 701, false),
                ],
            }),
            old_key: Some(vec![("id".to_string(), "42".to_string())]),
            refresh_records: Some(vec![vec![1, 2, 3], vec![4, 5]]),
            range_id: Some(9),
            ownership_epoch: Some(3),
        };
        let single_raw = full.encode_binary();
        let single_dec = ChangeRecord::decode_binary(&single_raw).expect("");
        assert_eq!(single_dec.term, full.term);
        assert_eq!(single_dec.lsn, full.lsn);
        assert_eq!(single_dec.timestamp, full.timestamp);
        assert_eq!(single_dec.operation, full.operation);
        assert_eq!(single_dec.collection, full.collection);
        assert_eq!(single_dec.entity_id, full.entity_id);
        assert_eq!(single_dec.entity_kind, full.entity_kind);
        assert_eq!(single_dec.entity_bytes, full.entity_bytes);
        assert_eq!(single_dec.metadata, full.metadata);
        assert_eq!(single_dec.old_key, full.old_key);
        assert_eq!(single_dec.refresh_records, full.refresh_records);
        assert_eq!(single_dec.range_id, full.range_id);
        assert_eq!(single_dec.ownership_epoch, full.ownership_epoch);
        let pub_dec = single_dec.publication.expect("");
        assert_eq!(pub_dec.names, vec!["pub_a".to_string()]);
        assert_eq!(pub_dec.columns.len(), 2);
        let mut batch_a = Vec::new();
        let mut batch_b = Vec::new();
        for i in 0..100u64 {
            let rec = ChangeRecord {
                term: 2,
                lsn: i + 1,
                timestamp: 1_700_000_000_000 + i,
                operation: ChangeOperation::Insert,
                collection: "cluster_metrics".into(),
                entity_id: 1000 + i,
                entity_kind: "row".into(),
                entity_bytes: Some(vec![b'x'; 96]),
                range_id: Some(4),
                ownership_epoch: Some(1),
                ..Default::default()
            };
            if i < 50 {
                batch_a.push(rec);
            } else {
                batch_b.push(rec);
            }
        }
        let frag_a = encode_change_record_fragments(&batch_a);
        let frag_b = encode_change_record_fragments(&batch_b);
        let framed = frame_change_record_fragments(
            100,
            &[frag_a.as_slice(), frag_b.as_slice()],
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        );
        assert_eq!(framed[5], CHANGE_BATCH_CODEC_ZSTD);
        let json_size: usize = batch_a
            .iter()
            .chain(batch_b.iter())
            .map(|r| r.encode().len())
            .sum();
        assert!(framed.len() * 4 < json_size);
        let decoded = decode_change_batch_binary(&framed).expect("");
        assert_eq!(decoded.len(), 100);
        assert_eq!(decoded[0].lsn, 1);
        assert_eq!(decoded[99].lsn, 100);
        assert_eq!(decoded[99].entity_kind, "row");
        assert_eq!(decoded[99].entity_bytes.as_deref(), Some(&[b'x'; 96][..]));
    }
    #[test]
    fn binary_codec_rejects_corrupt_and_truncated_frames() {
        assert!(decode_change_batch_binary(b"short").is_err());
        assert!(decode_change_batch_binary(b"BADM\x01\x00\x00\x00\x00\x00").is_err());
        assert!(decode_change_batch_binary(b"RDCB\x99\x00\x00\x00\x00\x00").is_err());
        assert!(decode_change_batch_binary(b"RDCB\x01\x09\x00\x00\x00\x00").is_err());
        assert!(decode_change_batch_binary(b"RDCB\x01\x00\x01\x00\x00\x00").is_err());
        assert!(decode_change_batch_binary(b"RDCB\x01\x00\x00\x00\x00\x00\xff").is_err());
    }
    #[test]
    fn a_record_without_its_row_is_found_in_both_forms() {
        let record = |operation| ChangeRecord {
            term: 1,
            lsn: 1,
            timestamp: 1,
            operation,
            collection: "jobs".into(),
            entity_id: 9,
            entity_kind: "queue_message".into(),
            ..Default::default()
        };
        let lacks_row = |record: &ChangeRecord| {
            let found = ChangeRecord::lacks_row(&record.encode_compact());
            assert_eq!(found, ChangeRecord::lacks_row(&record.encode()));
            assert_eq!(found, record.is_without_row());
            found
        };
        for operation in [ChangeOperation::Insert, ChangeOperation::Update] {
            let mut record = record(operation);
            assert!(lacks_row(&record));
            record.range_id = Some(3);
            assert!(!lacks_row(&record));
            record.range_id = None;
            record.entity_bytes = Some(vec![1]);
            assert!(!lacks_row(&record));
        }
        assert!(!lacks_row(&record(ChangeOperation::Delete)));
        for other in [&b""[..], b"RCB1", b"RCB1\0", b"{", b"\x42"] {
            assert!(!ChangeRecord::lacks_row(other));
        }
    }
    #[test]
    fn encode_compact_round_trips_through_decode_and_beats_json_size() {
        let rec = ChangeRecord {
            term: 3,
            lsn: 42,
            timestamp: 1_700_000_000_000,
            operation: ChangeOperation::Insert,
            collection: "accounts".into(),
            entity_id: 999,
            entity_kind: "row".into(),
            entity_bytes: Some(vec![0xab; 320]),
            metadata: Some(serde_json::json!({"origin": "primary"})),
            old_key: Some(vec![("id".into(), "999".into())]),
            publication: Some(PublishedRelation {
                names: vec!["pub_main".into()],
                columns: vec![("id".into(), 20, true), ("payload".into(), 25, false)],
            }),
            refresh_records: None,
            range_id: Some(7),
            ownership_epoch: Some(2),
        };
        let compact = rec.encode_compact();
        let json = rec.encode();
        assert!(compact.starts_with(&CHANGE_RECORD_BINARY_MAGIC));
        assert!(compact.len() * 3 < json.len() * 2);
        let plain = ChangeRecord {
            metadata: None,
            old_key: None,
            publication: None,
            range_id: None,
            ownership_epoch: None,
            ..rec.clone()
        };
        assert!(plain.encode_compact().len() * 2 < plain.encode().len());
        let decoded_compact = ChangeRecord::decode(&compact).expect("");
        let decoded_json = ChangeRecord::decode(&json).expect("");
        assert_eq!(decoded_compact.term, decoded_json.term);
        assert_eq!(decoded_compact.lsn, decoded_json.lsn);
        assert_eq!(decoded_compact.timestamp, decoded_json.timestamp);
        assert_eq!(decoded_compact.operation, decoded_json.operation);
        assert_eq!(decoded_compact.collection, decoded_json.collection);
        assert_eq!(decoded_compact.entity_id, decoded_json.entity_id);
        assert_eq!(decoded_compact.entity_kind, decoded_json.entity_kind);
        assert_eq!(decoded_compact.entity_bytes, decoded_json.entity_bytes);
        assert_eq!(decoded_compact.metadata, decoded_json.metadata);
        assert_eq!(decoded_compact.old_key, decoded_json.old_key);
        let pub_c = decoded_compact.publication.as_ref().expect("");
        let pub_j = decoded_json.publication.as_ref().expect("");
        assert_eq!(pub_c.names, pub_j.names);
        assert_eq!(pub_c.columns, pub_j.columns);
        assert_eq!(decoded_compact.range_id, decoded_json.range_id);
        assert_eq!(
            decoded_compact.ownership_epoch,
            decoded_json.ownership_epoch
        );
    }
    #[test]
    fn op_dedup_record_round_trips_json_compact_and_binary_batch() {
        let payload = vec![b'R', b'D', b'O', b'P', 1, 0xAA, 0xBB, 0xCC];
        let record = ChangeRecord::for_op_dedup(
            12,
            1_700_000_000,
            "orders",
            7,
            "op-sao-paulo/42",
            payload.clone(),
        )
        .with_range_authority(7, 3)
        .with_term(4);
        assert!(record.is_op_dedup());
        assert_eq!(
            record.op_dedup_payload(),
            Some(("orders", 7, payload.as_slice()))
        );
        assert!(!ChangeRecord::lacks_row(&record.encode()));
        assert!(!ChangeRecord::lacks_row(&record.encode_compact()));
        let json_decoded = ChangeRecord::decode(&record.encode()).expect("");
        let compact_decoded = ChangeRecord::decode(&record.encode_compact()).expect("");
        let binary_decoded = ChangeRecord::decode_binary(&record.encode_binary()).expect("");
        let batch_bytes = encode_change_batch_binary(std::slice::from_ref(&record));
        let batch_decoded = decode_change_batch_binary(&batch_bytes)
            .expect("")
            .remove(0);
        let tx = ChangeRecord::for_transaction(12, 1_700_000_000, vec![record.clone()]);
        let tx_member_bytes = &tx.refresh_records.expect("")[0];
        let tx_decoded = ChangeRecord::decode(tx_member_bytes).expect("");
        for decoded in [
            json_decoded,
            compact_decoded,
            binary_decoded,
            batch_decoded,
            tx_decoded,
        ] {
            assert!(decoded.is_op_dedup());
            assert_eq!(
                decoded.op_dedup_payload(),
                Some(("orders", 7, payload.as_slice()))
            );
            assert_eq!(decoded.collection, OP_DEDUP_SYSTEM_COLLECTION);
            assert_eq!(decoded.entity_kind, OP_DEDUP_ENTITY_KIND);
            assert_eq!(decoded.term, 4);
            assert_eq!(decoded.lsn, 12);
            assert_eq!(decoded.range_id, Some(7));
            assert_eq!(decoded.ownership_epoch, Some(3));
        }
    }
    #[test]
    fn op_dedup_payload_rejects_malformed_keys_mismatched_range_and_missing_bytes() {
        let valid = ChangeRecord::for_op_dedup(5, 1_000, "orders", 7, "op-1", vec![1, 2, 3]);
        assert!(valid.is_op_dedup());
        assert_eq!(
            valid.op_dedup_payload(),
            Some(("orders", 7, &[1, 2, 3][..]))
        );
        let mut wrong_collection = valid.clone();
        wrong_collection.collection = "orders".to_string();
        assert!(!wrong_collection.is_op_dedup());
        assert_eq!(wrong_collection.op_dedup_payload(), None);
        let mut wrong_kind = valid.clone();
        wrong_kind.entity_kind = "row".to_string();
        assert!(!wrong_kind.is_op_dedup());
        assert_eq!(wrong_kind.op_dedup_payload(), None);
        let mut wrong_op = valid.clone();
        wrong_op.operation = ChangeOperation::Delete;
        assert_eq!(wrong_op.op_dedup_payload(), None);
        let mut no_metadata = valid.clone();
        no_metadata.metadata = None;
        assert_eq!(no_metadata.op_dedup_payload(), None);
        let mut non_string_metadata = valid.clone();
        non_string_metadata.metadata = Some(serde_json::json!({"key": "7/orders/op/op-1"}));
        assert_eq!(non_string_metadata.op_dedup_payload(), None);
        for bad_key in [
            "",
            "abc/orders/op/op-1",
            "07/orders/op/op-1",
            "+7/orders/op/op-1",
            "7//op/op-1",
            "7/a/b/op/op-1",
            "7/orders/op-1",
            "7/orders/op/",
            "7/red.cluster.op_dedup/op/op-1",
            "7/orders/op/bad\nop",
            "7/ord\ners/op/op-1",
        ] {
            let mut bad = valid.clone();
            bad.metadata = Some(JsonValue::String(bad_key.to_string()));
            assert_eq!(bad.op_dedup_payload(), None);
        }
        let mut mismatched_range = valid.clone();
        mismatched_range.range_id = Some(8);
        assert_eq!(mismatched_range.op_dedup_payload(), None);
        let mut missing_range = valid.clone();
        missing_range.range_id = None;
        assert_eq!(missing_range.op_dedup_payload(), None);
        let mut missing_bytes = valid.clone();
        missing_bytes.entity_bytes = None;
        assert_eq!(missing_bytes.op_dedup_payload(), None);
        let mut empty_bytes = valid.clone();
        empty_bytes.entity_bytes = Some(Vec::new());
        assert_eq!(empty_bytes.op_dedup_payload(), None);
        let mut oversized_bytes = valid;
        oversized_bytes.entity_bytes = Some(vec![0xAB; MAX_OP_DEDUP_PAYLOAD_BYTES + 1]);
        assert_eq!(oversized_bytes.op_dedup_payload(), None);
    }
    #[test]
    fn dist_txn_record_and_write_intent_round_trip_all_wire_codecs() {
        let txn_payload = vec![b'R', b'D', b'T', b'X', 1, 0x10, 0x20, 0x30];
        let txn_record = ChangeRecord::for_dist_txn_record(
            "7/orders/txn/00112233445566778899aabbccddeeff",
            txn_payload.clone(),
            55,
        )
        .with_range_authority(7, 4)
        .with_term(3);
        assert!(txn_record.is_dist_txn_record());
        assert!(!txn_record.is_write_intent());
        assert!(!txn_record.is_op_dedup());
        assert_eq!(
            txn_record.dist_txn_record_payload(),
            Some((
                "7/orders/txn/00112233445566778899aabbccddeeff",
                txn_payload.as_slice(),
            ))
        );
        assert!(!ChangeRecord::lacks_row(&txn_record.encode()));
        assert!(!ChangeRecord::lacks_row(&txn_record.encode_compact()));

        let intent_payload = vec![b'R', b'D', b'W', b'I', 1, 0xAA, 0xBB, 0xCC];
        let intent_record = ChangeRecord::for_write_intent(
            "9/accounts/intent/acct-42/00112233445566778899aabbccddeeff",
            intent_payload.clone(),
            56,
        )
        .with_range_authority(9, 2)
        .with_term(3);
        assert!(intent_record.is_write_intent());
        assert!(!intent_record.is_dist_txn_record());
        assert!(!intent_record.is_op_dedup());
        assert_eq!(
            intent_record.write_intent_payload(),
            Some((
                "9/accounts/intent/acct-42/00112233445566778899aabbccddeeff",
                intent_payload.as_slice(),
            ))
        );
        assert!(!ChangeRecord::lacks_row(&intent_record.encode()));
        assert!(!ChangeRecord::lacks_row(&intent_record.encode_compact()));

        let batch = encode_change_batch_binary(&[txn_record.clone(), intent_record.clone()]);
        let decoded_batch = decode_change_batch_binary(&batch).expect("decode batch");
        assert_eq!(decoded_batch.len(), 2);

        let tx = ChangeRecord::for_transaction(
            56,
            1_700_000_000,
            vec![txn_record.clone(), intent_record.clone()],
        );
        let tx_members = tx.refresh_records.expect("transaction members");

        for decoded in [
            ChangeRecord::decode(&txn_record.encode()).expect("txn json"),
            ChangeRecord::decode(&txn_record.encode_compact()).expect("txn compact"),
            ChangeRecord::decode_binary(&txn_record.encode_binary()).expect("txn binary"),
            decoded_batch[0].clone(),
            ChangeRecord::decode(&tx_members[0]).expect("txn tx-member"),
        ] {
            assert!(decoded.is_dist_txn_record());
            assert_eq!(
                decoded.dist_txn_record_payload(),
                Some((
                    "7/orders/txn/00112233445566778899aabbccddeeff",
                    txn_payload.as_slice(),
                ))
            );
            assert_eq!(decoded.collection, DIST_TXN_RECORD_SYSTEM_COLLECTION);
            assert_eq!(decoded.entity_kind, DIST_TXN_RECORD_ENTITY_KIND);
            assert_eq!(decoded.lsn, 55);
            assert_eq!(decoded.term, 3);
            assert_eq!(decoded.range_id, Some(7));
            assert_eq!(decoded.ownership_epoch, Some(4));
        }

        for decoded in [
            ChangeRecord::decode(&intent_record.encode()).expect("intent json"),
            ChangeRecord::decode(&intent_record.encode_compact()).expect("intent compact"),
            ChangeRecord::decode_binary(&intent_record.encode_binary()).expect("intent binary"),
            decoded_batch[1].clone(),
            ChangeRecord::decode(&tx_members[1]).expect("intent tx-member"),
        ] {
            assert!(decoded.is_write_intent());
            assert_eq!(
                decoded.write_intent_payload(),
                Some((
                    "9/accounts/intent/acct-42/00112233445566778899aabbccddeeff",
                    intent_payload.as_slice(),
                ))
            );
            assert_eq!(decoded.collection, DIST_TXN_INTENT_SYSTEM_COLLECTION);
            assert_eq!(decoded.entity_kind, DIST_TXN_INTENT_ENTITY_KIND);
            assert_eq!(decoded.lsn, 56);
            assert_eq!(decoded.term, 3);
            assert_eq!(decoded.range_id, Some(9));
            assert_eq!(decoded.ownership_epoch, Some(2));
        }
    }
    #[test]
    fn dist_txn_and_write_intent_payload_helpers_reject_malformed_records() {
        let valid_txn = ChangeRecord::for_dist_txn_record("txn-key-1", vec![1, 2, 3], 10);
        assert_eq!(
            valid_txn.dist_txn_record_payload(),
            Some(("txn-key-1", &[1, 2, 3][..]))
        );
        assert_eq!(valid_txn.write_intent_payload(), None);

        let mut wrong_op = valid_txn.clone();
        wrong_op.operation = ChangeOperation::Delete;
        assert_eq!(wrong_op.dist_txn_record_payload(), None);

        let mut empty_key = valid_txn.clone();
        empty_key.metadata = Some(JsonValue::String(String::new()));
        assert_eq!(empty_key.dist_txn_record_payload(), None);

        let mut control_key = valid_txn.clone();
        control_key.metadata = Some(JsonValue::String("bad\nkey".to_string()));
        assert_eq!(control_key.dist_txn_record_payload(), None);

        let mut empty_payload = valid_txn.clone();
        empty_payload.entity_bytes = Some(Vec::new());
        assert_eq!(empty_payload.dist_txn_record_payload(), None);

        let mut oversized_txn = valid_txn;
        oversized_txn.entity_bytes = Some(vec![0x55; MAX_DIST_TXN_RECORD_PAYLOAD_BYTES + 1]);
        assert_eq!(oversized_txn.dist_txn_record_payload(), None);

        let valid_intent = ChangeRecord::for_write_intent("intent-key-1", vec![4, 5], 11);
        assert_eq!(
            valid_intent.write_intent_payload(),
            Some(("intent-key-1", &[4, 5][..]))
        );
        assert_eq!(valid_intent.dist_txn_record_payload(), None);

        let mut wrong_kind = valid_intent.clone();
        wrong_kind.entity_kind = "row".to_string();
        assert!(!wrong_kind.is_write_intent());
        assert_eq!(wrong_kind.write_intent_payload(), None);

        let mut missing_bytes = valid_intent.clone();
        missing_bytes.entity_bytes = None;
        assert_eq!(missing_bytes.write_intent_payload(), None);

        let mut control_intent_key = valid_intent;
        control_intent_key.metadata = Some(JsonValue::String("intent\0key".to_string()));
        assert_eq!(control_intent_key.write_intent_payload(), None);
    }
}
