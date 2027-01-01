use std::any::Any;
use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::ffi::{c_void, CStr, CString};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use napi::bindgen_prelude::{Error, JsValue, Result, Status, Unknown};
use napi::{check_status, sys, ValueType};
use parking_lot::RwLock;
use reddb_server::api::RedDBError;
use reddb_server::json::{self, Map as JsonMap, Value as JsonValue};
use reddb_server::runtime::query_request::{ParamValue, PreparedId, PreparedRegistry};
use reddb_server::runtime::{RedDBRuntime, RuntimeQueryResult};
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_types::document_body_codec;
use reddb_types::encoding::{base64::Base64, hex};
use reddb_types::Value;

const PLAN_CACHE_CAPACITY: usize = 256;

const HANDLE_SCOPE_BATCH_SIZE: usize = 256;

const BATCH_ROWS_MAX: usize = 65_536;
const BATCH_PARAMS_MAX: usize = 1_048_576;
const BATCH_PAYLOAD_BYTES_MAX: usize = 64 * 1024 * 1024;

const JSON_BRIDGE_MAX_DEPTH: usize = 128;

const MAX_JS_SAFE_INTEGER_I64: i64 = 9_007_199_254_740_991;
const MAX_JS_SAFE_INTEGER_U64: u64 = 9_007_199_254_740_991;

const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;
const I64_UPPER_EXCLUSIVE_F64: f64 = 9_223_372_036_854_775_808.0;

const KEY_STATEMENT: &CStr = c"statement";
const KEY_AFFECTED: &CStr = c"affected";
const KEY_CHANGES: &CStr = c"changes";
const KEY_COLUMNS: &CStr = c"columns";
const KEY_ROWS: &CStr = c"rows";
const KEY_CODE: &CStr = c"code";
const KEY_HEX: &CStr = c"hex";
const KEY_OBJECT: &CStr = c"Object";
const KEY_PROTOTYPE: &CStr = c"prototype";
const KEY_META: &CStr = c"meta";
const KEY_TAGS: &CStr = c"tags";
const KEY_NUMS: &CStr = c"nums";
const KEY_STR_OFFS: &CStr = c"strOffs";

const PACKED_MAX_CELLS: usize = 2048;
const PACKED_MAX_TEXT_BYTES: usize = 65_536;

const PACKED_TAG_NULL: u8 = 0;
const PACKED_TAG_FALSE: u8 = 1;
const PACKED_TAG_TRUE: u8 = 2;
const PACKED_TAG_NUMBER: u8 = 3;
const PACKED_TAG_ASCII_STR: u8 = 4;

static NEXT_SCHEMA_VER: AtomicU32 = AtomicU32::new(1);

fn next_schema_ver() -> u32 {
    loop {
        let ver = NEXT_SCHEMA_VER.fetch_add(1, Ordering::Relaxed);
        if ver != 0 {
            return ver;
        }
    }
}

const PACKED_META_LEN: usize = 8;

pub(crate) struct PackedScratch {
    in_use: AtomicBool,
    meta: *mut i32,
    tags: *mut u8,
    nums: *mut f64,
    str_offs: *mut i32,
    text_buf: UnsafeCell<Vec<u8>>,
}

impl Drop for PackedScratch {
    fn drop(&mut self) {
        // SAFETY: Each pointer was allocated via `Box::into_raw(Box::new([_; N]))` in `new`,
        // and `Drop` only runs after `OpenEngine` and all external ArrayBuffer finalizers have
        // dropped their `Arc<PackedScratch>` handles.
        unsafe {
            drop(Box::from_raw(self.meta as *mut [i32; PACKED_META_LEN]));
            drop(Box::from_raw(self.tags as *mut [u8; PACKED_MAX_CELLS]));
            drop(Box::from_raw(self.nums as *mut [f64; PACKED_MAX_CELLS]));
            drop(Box::from_raw(
                self.str_offs as *mut [i32; PACKED_MAX_CELLS * 2],
            ));
        }
    }
}

// SAFETY: Shared array pointers are immutable raw allocations owned by `Arc<PackedScratch>` and
// written exclusively through raw pointer stores while holding `in_use` during synchronous
// main-thread N-API calls; no `&mut` references to those shared allocations are ever formed.
unsafe impl Send for PackedScratch {}
unsafe impl Sync for PackedScratch {}

struct PackedScratchGuard<'a> {
    scratch: &'a PackedScratch,
}

impl Drop for PackedScratchGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.scratch.in_use.store(false, Ordering::Release);
    }
}

unsafe extern "C" fn finalize_packed_scratch(
    _env: sys::napi_env,
    _finalize_data: *mut c_void,
    finalize_hint: *mut c_void,
) {
    if !finalize_hint.is_null() {
        unsafe { drop(Arc::from_raw(finalize_hint as *const PackedScratch)) };
    }
}

impl PackedScratch {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            in_use: AtomicBool::new(false),
            meta: Box::into_raw(Box::new([0i32; PACKED_META_LEN])).cast::<i32>(),
            tags: Box::into_raw(Box::new([0u8; PACKED_MAX_CELLS])).cast::<u8>(),
            nums: Box::into_raw(Box::new([0.0f64; PACKED_MAX_CELLS])).cast::<f64>(),
            str_offs: Box::into_raw(Box::new([0i32; PACKED_MAX_CELLS * 2])).cast::<i32>(),
            text_buf: UnsafeCell::new(Vec::with_capacity(4096)),
        })
    }
    #[inline]
    fn try_acquire(&self) -> Option<PackedScratchGuard<'_>> {
        self.in_use
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| PackedScratchGuard { scratch: self })
    }
    #[inline]
    unsafe fn write_meta(&self, rows: i32, width: i32, schema_ver: i32) {
        self.meta.add(0).write(rows);
        self.meta.add(1).write(width);
        self.meta.add(2).write(schema_ver);
    }
    pub(crate) fn create_js_views<'env>(
        self: &Arc<Self>,
        env: sys::napi_env,
    ) -> Result<Unknown<'env>> {
        let make_typed = |data: *mut c_void,
                          byte_len: usize,
                          elem_len: usize,
                          ty: sys::napi_typedarray_type|
         -> Result<sys::napi_value> {
            let hint = Arc::into_raw(Arc::clone(self)) as *mut c_void;
            let mut ab = ptr::null_mut();
            let status = unsafe {
                sys::napi_create_external_arraybuffer(
                    env,
                    data,
                    byte_len,
                    Some(finalize_packed_scratch),
                    hint,
                    &mut ab,
                )
            };
            if status != sys::Status::napi_ok {
                unsafe { drop(Arc::from_raw(hint as *const PackedScratch)) };
                check_status!(status)?;
            }
            let mut ta = ptr::null_mut();
            check_status!(unsafe {
                sys::napi_create_typedarray(env, ty, elem_len, ab, 0, &mut ta)
            })?;
            Ok(ta)
        };
        let js_meta = make_typed(
            self.meta.cast::<c_void>(),
            PACKED_META_LEN * std::mem::size_of::<i32>(),
            PACKED_META_LEN,
            sys::TypedarrayType::int32_array,
        )?;
        let js_tags = make_typed(
            self.tags.cast::<c_void>(),
            PACKED_MAX_CELLS,
            PACKED_MAX_CELLS,
            sys::TypedarrayType::uint8_array,
        )?;
        let js_nums = make_typed(
            self.nums.cast::<c_void>(),
            PACKED_MAX_CELLS * std::mem::size_of::<f64>(),
            PACKED_MAX_CELLS,
            sys::TypedarrayType::float64_array,
        )?;
        let js_offs = make_typed(
            self.str_offs.cast::<c_void>(),
            PACKED_MAX_CELLS * 2 * std::mem::size_of::<i32>(),
            PACKED_MAX_CELLS * 2,
            sys::TypedarrayType::int32_array,
        )?;
        let obj = create_object(env)?;
        set_c_named_property(env, obj, KEY_META, js_meta)?;
        set_c_named_property(env, obj, KEY_TAGS, js_tags)?;
        set_c_named_property(env, obj, KEY_NUMS, js_nums)?;
        set_c_named_property(env, obj, KEY_STR_OFFS, js_offs)?;
        Ok(unsafe { Unknown::from_raw_unchecked(env, obj) })
    }
    #[inline]
    unsafe fn pack_row(
        &self,
        slot: usize,
        width: usize,
        values: &[&Value],
    ) -> std::result::Result<(), ()> {
        let base = slot.checked_mul(width).ok_or(())?;
        if base.checked_add(width).ok_or(())? > PACKED_MAX_CELLS || values.len() != width {
            return Err(());
        }
        let tags = self.tags;
        let nums = self.nums;
        let offs = self.str_offs;
        let text = &mut *self.text_buf.get();
        for (col, value) in values.iter().enumerate() {
            let cell = base + col;
            match value {
                Value::Null => {
                    tags.add(cell).write(PACKED_TAG_NULL);
                }
                Value::Boolean(b) => {
                    tags.add(cell).write(if *b {
                        PACKED_TAG_TRUE
                    } else {
                        PACKED_TAG_FALSE
                    });
                }
                Value::Integer(n)
                | Value::BigInt(n)
                | Value::TimestampMs(n)
                | Value::Duration(n) => {
                    if !(-MAX_JS_SAFE_INTEGER_I64..=MAX_JS_SAFE_INTEGER_I64).contains(n) {
                        return Err(());
                    }
                    tags.add(cell).write(PACKED_TAG_NUMBER);
                    #[allow(clippy::cast_precision_loss)]
                    nums.add(cell).write(*n as f64);
                }
                Value::UnsignedInteger(n) => {
                    if *n > MAX_JS_SAFE_INTEGER_U64 {
                        return Err(());
                    }
                    tags.add(cell).write(PACKED_TAG_NUMBER);
                    #[allow(clippy::cast_precision_loss)]
                    nums.add(cell).write(*n as f64);
                }
                Value::Float(f) => {
                    tags.add(cell).write(PACKED_TAG_NUMBER);
                    nums.add(cell).write(*f);
                }
                Value::Text(s) => {
                    let s: &str = s.as_ref();
                    if !s.is_ascii() {
                        return Err(());
                    }
                    let start = text.len();
                    let end = start.checked_add(s.len()).ok_or(())?;
                    if end > PACKED_MAX_TEXT_BYTES {
                        return Err(());
                    }
                    text.extend_from_slice(s.as_bytes());
                    tags.add(cell).write(PACKED_TAG_ASCII_STR);
                    offs.add(cell * 2).write(start as i32);
                    offs.add(cell * 2 + 1).write(end as i32);
                }
                Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => {
                    if !s.is_ascii() {
                        return Err(());
                    }
                    let start = text.len();
                    let end = start.checked_add(s.len()).ok_or(())?;
                    if end > PACKED_MAX_TEXT_BYTES {
                        return Err(());
                    }
                    text.extend_from_slice(s.as_bytes());
                    tags.add(cell).write(PACKED_TAG_ASCII_STR);
                    offs.add(cell * 2).write(start as i32);
                    offs.add(cell * 2 + 1).write(end as i32);
                }
                _ => return Err(()),
            }
        }
        Ok(())
    }
}

pub(crate) fn reddb_error(code: &str, message: impl std::fmt::Display) -> Error {
    Error::new(
        Status::GenericFailure,
        format!("REDDB_ERR:{code}:{message}"),
    )
}

pub(crate) fn map_runtime_error(error: RedDBError) -> Error {
    let code = if matches!(error, RedDBError::Validation { .. }) {
        "INVALID_PARAMS"
    } else {
        "QUERY_ERROR"
    };
    reddb_error(code, error)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SqlFlags {
    pub(crate) uses_user_placeholders: bool,
    pub(crate) session_scoped: bool,
    pub(crate) is_select: bool,
    pub(crate) is_insert: bool,
    pub(crate) is_update: bool,
    pub(crate) has_star: bool,
}

pub(crate) fn analyze_sql(sql: &str) -> SqlFlags {
    let (keyword_buf, keyword_len) = leading_sql_keyword(sql);
    let keyword = &keyword_buf[..keyword_len];
    let (uses_user_placeholders, has_multi_statement, has_star) = scan_sql_tokens(sql);
    let leading_session_scoped = matches!(
        keyword,
        b"BEGIN"
            | b"START"
            | b"COMMIT"
            | b"END"
            | b"ROLLBACK"
            | b"ABORT"
            | b"SAVEPOINT"
            | b"RELEASE"
            | b"SET"
            | b"USE"
            | b"RESET"
    );
    SqlFlags {
        uses_user_placeholders,
        session_scoped: leading_session_scoped || has_multi_statement,
        is_select: !has_multi_statement && keyword == b"SELECT",
        is_insert: !has_multi_statement && keyword == b"INSERT",
        is_update: !has_multi_statement && keyword == b"UPDATE",
        has_star,
    }
}

fn leading_sql_keyword(sql: &str) -> ([u8; 16], usize) {
    let bytes = sql.as_bytes();
    let mut index = 0;
    loop {
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if index + 1 < bytes.len() && bytes[index] == b'-' && bytes[index + 1] == b'-' {
            index += 2;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if index + 1 < bytes.len() && bytes[index] == b'/' && bytes[index + 1] == b'*' {
            index += 2;
            while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                index += 1;
            }
            index = (index + 2).min(bytes.len());
            continue;
        }
        break;
    }
    let mut buffer = [0u8; 16];
    let mut count = 0;
    while index < bytes.len() && (bytes[index].is_ascii_alphabetic() || bytes[index] == b'_') {
        if count < buffer.len() {
            buffer[count] = bytes[index].to_ascii_uppercase();
            count += 1;
        }
        index += 1;
    }
    (buffer, count)
}

fn scan_sql_tokens(sql: &str) -> (bool, bool, bool) {
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut has_placeholder = false;
    let mut seen_semicolon = false;
    let mut has_multi_statement = false;
    let mut has_star = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if byte == b'-' && index + 1 < bytes.len() && bytes[index + 1] == b'-' {
            index += 2;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if byte == b'/' && index + 1 < bytes.len() && bytes[index + 1] == b'*' {
            index += 2;
            while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                index += 1;
            }
            index = (index + 2).min(bytes.len());
            continue;
        }
        if seen_semicolon && byte != b';' {
            has_multi_statement = true;
        }
        match byte {
            b'\'' => {
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'\'' {
                        if index + 1 < bytes.len() && bytes[index + 1] == b'\'' {
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    index += 1;
                }
            }
            b'"' => {
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'"' {
                        if index + 1 < bytes.len() && bytes[index + 1] == b'"' {
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    index += 1;
                }
            }
            b';' => {
                seen_semicolon = true;
                index += 1;
            }
            b'*' => {
                has_star = true;
                index += 1;
            }
            b'?' => {
                has_placeholder = true;
                index += 1;
            }
            b'$' if index + 1 < bytes.len() && bytes[index + 1].is_ascii_digit() => {
                has_placeholder = true;
                index += 1;
            }
            _ => {
                index += 1;
            }
        }
    }
    (has_placeholder, has_multi_statement, has_star)
}

#[doc(hidden)]
pub enum DirectQueryOutcome {
    FastSelect {
        columns: Arc<[Arc<str>]>,
        rows: Vec<Vec<Value>>,
    },
    FastDml {
        statement: &'static str,
        affected_rows: u64,
    },
    Direct(Box<RuntimeQueryResult>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResultShape {
    Envelope,
    AllObjects,
    AllRaw,
    GetObject,
    GetRaw,
    RunSummary,
}

type PointKeys = OnceLock<Box<[Option<CString>]>>;

#[derive(Clone)]
pub(crate) enum FastSelectSlot {
    NotSelect,
    Unresolved,
    Ineligible,
    Page(Arc<dyn Any + Send + Sync>),
    Compiled {
        epoch: u64,
        token: Arc<dyn Any + Send + Sync>,
        keys: PointKeys,
    },
}

#[derive(Clone)]
pub(crate) enum FastInsertSlot {
    NotInsert,
    Unresolved,
    Ineligible,
    Compiled {
        epoch: u64,
        token: Arc<dyn Any + Send + Sync>,
    },
}

#[derive(Clone)]
pub(crate) enum FastUpdateSlot {
    NotUpdate,
    Unresolved,
    Ineligible,
    Compiled {
        epoch: u64,
        token: Arc<dyn Any + Send + Sync>,
    },
}

pub(crate) fn resolve_fast_select_slot(
    runtime: &RedDBRuntime,
    sql: &str,
    flags: SqlFlags,
    ddl_epoch: u64,
) -> FastSelectSlot {
    if !flags.uses_user_placeholders
        || !flags.is_select
        || flags.has_star
        || sql.trim_start().len() < 16
    {
        return FastSelectSlot::NotSelect;
    }
    match runtime.resolve_prepared_fast_select_token(sql) {
        Ok(Some((plan_epoch, token))) if plan_epoch == ddl_epoch => FastSelectSlot::Compiled {
            epoch: plan_epoch,
            token,
            keys: OnceLock::new(),
        },
        Ok(Some(_)) | Err(()) => FastSelectSlot::Unresolved,
        Ok(None) => {
            if runtime.ddl_epoch() == ddl_epoch {
                FastSelectSlot::Ineligible
            } else {
                FastSelectSlot::Unresolved
            }
        }
    }
}

fn resolve_prepared_select_slot(
    runtime: &RedDBRuntime,
    sql: &str,
    flags: SqlFlags,
    epoch: u64,
) -> FastSelectSlot {
    match resolve_fast_select_slot(runtime, sql, flags, epoch) {
        FastSelectSlot::Ineligible => runtime
            .resolve_prepared_fast_page_token(sql, epoch)
            .map_or(FastSelectSlot::Ineligible, FastSelectSlot::Page),
        other => other,
    }
}

pub(crate) fn resolve_fast_insert_slot(
    runtime: &RedDBRuntime,
    sql: &str,
    flags: SqlFlags,
    ddl_epoch: u64,
) -> FastInsertSlot {
    if !flags.uses_user_placeholders || !flags.is_insert || sql.trim_start().len() < 12 {
        return FastInsertSlot::NotInsert;
    }
    match runtime.resolve_prepared_fast_insert_token(sql) {
        Some((plan_epoch, token)) if plan_epoch == ddl_epoch => FastInsertSlot::Compiled {
            epoch: plan_epoch,
            token,
        },
        Some(_) => FastInsertSlot::Unresolved,
        None => {
            if runtime.ddl_epoch() == ddl_epoch {
                FastInsertSlot::Ineligible
            } else {
                FastInsertSlot::Unresolved
            }
        }
    }
}

pub(crate) fn resolve_fast_update_slot(
    runtime: &RedDBRuntime,
    sql: &str,
    flags: SqlFlags,
    ddl_epoch: u64,
) -> FastUpdateSlot {
    if !flags.uses_user_placeholders || !flags.is_update || sql.trim_start().len() < 16 {
        return FastUpdateSlot::NotUpdate;
    }
    match runtime.resolve_prepared_fast_update_token(sql) {
        Ok(Some((plan_epoch, token))) if plan_epoch == ddl_epoch => FastUpdateSlot::Compiled {
            epoch: plan_epoch,
            token,
        },
        Ok(Some(_)) | Err(()) => FastUpdateSlot::Unresolved,
        Ok(None) => {
            if runtime.ddl_epoch() == ddl_epoch {
                FastUpdateSlot::Ineligible
            } else {
                FastUpdateSlot::Unresolved
            }
        }
    }
}

pub(crate) struct CachedPlanEntry {
    pub(crate) flags: SqlFlags,
    pub(crate) ddl_epoch: u64,
    pub(crate) fast_select: FastSelectSlot,
    pub(crate) fast_insert: FastInsertSlot,
    pub(crate) fast_update: FastUpdateSlot,
    last_used: AtomicU64,
}

impl CachedPlanEntry {
    fn needs_refresh(&self, current_epoch: u64) -> bool {
        self.ddl_epoch != current_epoch
            || matches!(self.fast_select, FastSelectSlot::Unresolved)
            || matches!(self.fast_insert, FastInsertSlot::Unresolved)
            || matches!(self.fast_update, FastUpdateSlot::Unresolved)
    }
    pub(crate) fn fast_select_token(&self) -> Option<&(dyn Any + Send + Sync)> {
        match &self.fast_select {
            FastSelectSlot::Compiled { epoch, token, .. } if *epoch == self.ddl_epoch => {
                Some(token.as_ref())
            }
            _ => None,
        }
    }
    pub(crate) fn fast_insert_token(&self) -> Option<&(dyn Any + Send + Sync)> {
        match &self.fast_insert {
            FastInsertSlot::Compiled { epoch, token } if *epoch == self.ddl_epoch => {
                Some(token.as_ref())
            }
            _ => None,
        }
    }
    pub(crate) fn fast_update_token(&self) -> Option<&(dyn Any + Send + Sync)> {
        match &self.fast_update {
            FastUpdateSlot::Compiled { epoch, token } if *epoch == self.ddl_epoch => {
                Some(token.as_ref())
            }
            _ => None,
        }
    }
}

pub(crate) struct PlanCache {
    entries: RwLock<HashMap<Arc<str>, Arc<CachedPlanEntry>>>,
    access_tick: AtomicU64,
}

impl PlanCache {
    pub(crate) fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::with_capacity(PLAN_CACHE_CAPACITY)),
            access_tick: AtomicU64::new(1),
        }
    }
    pub(crate) fn get_or_resolve(&self, runtime: &RedDBRuntime, sql: &str) -> Arc<CachedPlanEntry> {
        let current_epoch = runtime.ddl_epoch();
        let tick = self.access_tick.fetch_add(1, Ordering::Relaxed);
        {
            let guard = self.entries.read();
            if let Some(entry) = guard.get(sql) {
                if !entry.needs_refresh(current_epoch) {
                    entry.last_used.store(tick, Ordering::Relaxed);
                    return Arc::clone(entry);
                }
            }
        }
        let flags = analyze_sql(sql);
        let fast_select = resolve_fast_select_slot(runtime, sql, flags, current_epoch);
        let fast_insert = resolve_fast_insert_slot(runtime, sql, flags, current_epoch);
        let fast_update = resolve_fast_update_slot(runtime, sql, flags, current_epoch);
        let entry = Arc::new(CachedPlanEntry {
            flags,
            ddl_epoch: current_epoch,
            fast_select,
            fast_insert,
            fast_update,
            last_used: AtomicU64::new(tick),
        });
        if sql.len() <= 2048 {
            let mut guard = self.entries.write();
            if !guard.contains_key(sql) && guard.len() >= PLAN_CACHE_CAPACITY {
                evict_lru_entry(&mut guard);
            }
            guard.insert(Arc::from(sql), Arc::clone(&entry));
        }
        entry
    }
    pub(crate) fn clear(&self) {
        self.entries.write().clear();
    }
}

fn evict_lru_entry(entries: &mut HashMap<Arc<str>, Arc<CachedPlanEntry>>) {
    let oldest_key = entries
        .iter()
        .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
        .map(|(key, _)| Arc::clone(key));
    if let Some(key) = oldest_key {
        entries.remove(&key);
    }
}

pub(crate) struct PreparedHandle {
    pub(crate) sql: String,
    pub(crate) flags: SqlFlags,
    pub(crate) is_batch_dml: bool,
    pub(crate) prepared_id: PreparedId,
    pub(crate) parameter_count: usize,
    pub(crate) ddl_epoch: u64,
    pub(crate) schema_ver: u32,
    pub(crate) packed_columns: OnceLock<Vec<String>>,
    pub(crate) fast_select: FastSelectSlot,
    pub(crate) fast_insert: FastInsertSlot,
    pub(crate) fast_update: FastUpdateSlot,
}

fn prepare_handle(
    runtime: &RedDBRuntime,
    registry: &PreparedRegistry,
    sql: &str,
) -> Result<Arc<PreparedHandle>> {
    let flags = analyze_sql(sql);
    let prepared = registry.prepare(runtime, sql).map_err(map_runtime_error)?;
    let is_batch_dml = !flags.session_scoped && registry.is_table_dml(prepared.id);
    let ddl_epoch = registry
        .ddl_epoch(prepared.id)
        .unwrap_or_else(|| runtime.ddl_epoch());
    let fast_select = resolve_prepared_select_slot(runtime, sql, flags, ddl_epoch);
    let fast_insert = resolve_fast_insert_slot(runtime, sql, flags, ddl_epoch);
    let fast_update = resolve_fast_update_slot(runtime, sql, flags, ddl_epoch);
    Ok(Arc::new(PreparedHandle {
        sql: sql.to_string(),
        flags,
        is_batch_dml,
        prepared_id: prepared.id,
        parameter_count: prepared.parameter_count,
        ddl_epoch,
        schema_ver: next_schema_ver(),
        packed_columns: OnceLock::new(),
        fast_select,
        fast_insert,
        fast_update,
    }))
}

fn refresh_prepared_handle(
    runtime: &RedDBRuntime,
    registry: &PreparedRegistry,
    existing: &PreparedHandle,
    needs_reprepare: bool,
) -> Result<Arc<PreparedHandle>> {
    let (new_prepared_id, new_param_count, new_epoch) = if needs_reprepare {
        let prepared = registry
            .prepare(runtime, &existing.sql)
            .map_err(map_runtime_error)?;
        let epoch = registry
            .ddl_epoch(prepared.id)
            .unwrap_or_else(|| runtime.ddl_epoch());
        (prepared.id, prepared.parameter_count, epoch)
    } else {
        (
            existing.prepared_id,
            existing.parameter_count,
            existing.ddl_epoch,
        )
    };
    let is_batch_dml = !existing.flags.session_scoped && registry.is_table_dml(new_prepared_id);
    let fast_select =
        resolve_prepared_select_slot(runtime, &existing.sql, existing.flags, new_epoch);
    let fast_insert = resolve_fast_insert_slot(runtime, &existing.sql, existing.flags, new_epoch);
    let fast_update = resolve_fast_update_slot(runtime, &existing.sql, existing.flags, new_epoch);
    Ok(Arc::new(PreparedHandle {
        sql: existing.sql.clone(),
        flags: existing.flags,
        is_batch_dml,
        prepared_id: new_prepared_id,
        parameter_count: new_param_count,
        ddl_epoch: new_epoch,
        schema_ver: next_schema_ver(),
        packed_columns: OnceLock::new(),
        fast_select,
        fast_insert,
        fast_update,
    }))
}

pub(crate) struct PreparedState {
    handle: RwLock<Option<Arc<PreparedHandle>>>,
    closed: AtomicBool,
    raw_mode: AtomicBool,
}

impl PreparedState {
    pub(crate) fn new(
        runtime: &RedDBRuntime,
        registry: &PreparedRegistry,
        sql: &str,
    ) -> Result<Self> {
        let handle = prepare_handle(runtime, registry, sql)?;
        Ok(Self {
            handle: RwLock::new(Some(handle)),
            closed: AtomicBool::new(false),
            raw_mode: AtomicBool::new(false),
        })
    }
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    #[inline]
    pub(crate) fn is_raw(&self) -> bool {
        self.raw_mode.load(Ordering::Acquire)
    }
    #[inline]
    pub(crate) fn set_raw(&self, enabled: bool) {
        self.raw_mode.store(enabled, Ordering::Release);
    }
    #[inline]
    pub(crate) fn with_fresh<R>(
        &self,
        runtime: &RedDBRuntime,
        registry: &PreparedRegistry,
        run: impl FnOnce(&PreparedHandle) -> Result<R>,
    ) -> Result<R> {
        if self.is_closed() {
            return Err(reddb_error(
                "INVALID_ARGUMENT",
                "prepared statement is closed",
            ));
        }
        let current_epoch = runtime.ddl_epoch();
        {
            let guard = self.handle.read();
            let existing = guard
                .as_deref()
                .ok_or_else(|| reddb_error("INVALID_ARGUMENT", "prepared statement is closed"))?;
            if existing.ddl_epoch == current_epoch
                && !matches!(existing.fast_select, FastSelectSlot::Unresolved)
                && !matches!(existing.fast_insert, FastInsertSlot::Unresolved)
                && !matches!(existing.fast_update, FastUpdateSlot::Unresolved)
            {
                return run(existing);
            }
        }
        let fresh = self.get_fresh(runtime, registry)?;
        run(&fresh)
    }
    pub(crate) fn packed_columns_js<'env>(&self, env: sys::napi_env) -> Result<Unknown<'env>> {
        let guard = self.handle.read();
        let handle = guard
            .as_deref()
            .ok_or_else(|| reddb_error("INVALID_ARGUMENT", "prepared statement is closed"))?;
        let Some(cols) = handle.packed_columns.get() else {
            return Ok(unsafe { Unknown::from_raw_unchecked(env, create_array(env, 0)?) });
        };
        let arr = create_array(env, cols.len())?;
        for (idx, col) in cols.iter().enumerate() {
            set_element(env, arr, idx, create_string(env, col)?)?;
        }
        Ok(unsafe { Unknown::from_raw_unchecked(env, arr) })
    }
    pub(crate) fn get_fresh(
        &self,
        runtime: &RedDBRuntime,
        registry: &PreparedRegistry,
    ) -> Result<Arc<PreparedHandle>> {
        if self.is_closed() {
            return Err(reddb_error(
                "INVALID_ARGUMENT",
                "prepared statement is closed",
            ));
        }
        let current_epoch = runtime.ddl_epoch();
        let existing = {
            let guard = self.handle.read();
            guard
                .as_ref()
                .cloned()
                .ok_or_else(|| reddb_error("INVALID_ARGUMENT", "prepared statement is closed"))?
        };
        let needs_reprepare = existing.ddl_epoch != current_epoch;
        let needs_fast_resolve = matches!(existing.fast_select, FastSelectSlot::Unresolved)
            || matches!(existing.fast_insert, FastInsertSlot::Unresolved)
            || matches!(existing.fast_update, FastUpdateSlot::Unresolved);
        if !needs_reprepare && !needs_fast_resolve {
            return Ok(existing);
        }
        let updated = refresh_prepared_handle(runtime, registry, &existing, needs_reprepare)?;
        let mut guard = self.handle.write();
        if self.is_closed() || guard.is_none() {
            if updated.prepared_id != existing.prepared_id {
                registry.release(updated.prepared_id);
            }
            return Err(reddb_error(
                "INVALID_ARGUMENT",
                "prepared statement is closed",
            ));
        }
        let old_id = guard
            .as_ref()
            .expect("invariant: checked guard.is_some() above")
            .prepared_id;
        *guard = Some(Arc::clone(&updated));
        if old_id != updated.prepared_id {
            registry.release(old_id);
        }
        Ok(updated)
    }
    pub(crate) fn release(&self, registry: Option<&PreparedRegistry>) -> Result<bool> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(false);
        }
        let mut guard = self.handle.write();
        if let Some(handle) = guard.take() {
            if let Some(registry) = registry {
                registry.release(handle.prepared_id);
            }
            return Ok(true);
        }
        Ok(false)
    }
}

pub(crate) struct PreparedTable {
    handles: RwLock<HashMap<u32, Arc<PreparedHandle>>>,
    next_id: AtomicU32,
}

impl PreparedTable {
    pub(crate) fn new() -> Self {
        Self {
            handles: RwLock::new(HashMap::new()),
            next_id: AtomicU32::new(1),
        }
    }
    pub(crate) fn prepare(
        &self,
        runtime: &RedDBRuntime,
        registry: &PreparedRegistry,
        sql: &str,
    ) -> Result<u32> {
        let handle = prepare_handle(runtime, registry, sql)?;
        let stmt_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.handles.write().insert(stmt_id, handle);
        Ok(stmt_id)
    }
    pub(crate) fn get_fresh(
        &self,
        runtime: &RedDBRuntime,
        registry: &PreparedRegistry,
        stmt_id: u32,
    ) -> Result<Arc<PreparedHandle>> {
        let current_epoch = runtime.ddl_epoch();
        let existing = {
            let guard = self.handles.read();
            guard.get(&stmt_id).cloned().ok_or_else(|| {
                reddb_error(
                    "INVALID_PARAMS",
                    format!("unknown prepared statement {stmt_id}"),
                )
            })?
        };
        let needs_reprepare = existing.ddl_epoch != current_epoch;
        let needs_fast_resolve = matches!(existing.fast_select, FastSelectSlot::Unresolved)
            || matches!(existing.fast_insert, FastInsertSlot::Unresolved)
            || matches!(existing.fast_update, FastUpdateSlot::Unresolved);
        if !needs_reprepare && !needs_fast_resolve {
            return Ok(existing);
        }
        let updated = refresh_prepared_handle(runtime, registry, &existing, needs_reprepare)?;
        let mut guard = self.handles.write();
        if let Some(slot) = guard.get_mut(&stmt_id) {
            let old_id = slot.prepared_id;
            *slot = Arc::clone(&updated);
            if old_id != updated.prepared_id {
                registry.release(old_id);
            }
            Ok(updated)
        } else {
            if updated.prepared_id != existing.prepared_id {
                registry.release(updated.prepared_id);
            }
            Err(reddb_error(
                "INVALID_PARAMS",
                format!("prepared statement {stmt_id} was released"),
            ))
        }
    }
    pub(crate) fn release(&self, registry: &PreparedRegistry, stmt_id: u32) -> Result<bool> {
        let mut guard = self.handles.write();
        match guard.remove(&stmt_id) {
            Some(handle) => {
                registry.release(handle.prepared_id);
                Ok(true)
            }
            None => Ok(false),
        }
    }
    pub(crate) fn clear(&self, registry: &PreparedRegistry) {
        let mut guard = self.handles.write();
        for (_, handle) in guard.drain() {
            registry.release(handle.prepared_id);
        }
    }
}

pub(crate) fn execute_with_cached_plan(
    runtime: &RedDBRuntime,
    entry: &CachedPlanEntry,
    sql: &str,
    params: &[Value],
    in_tx: bool,
) -> Result<DirectQueryOutcome> {
    if !params.is_empty() {
        if let Some(token) = entry.fast_insert_token() {
            if let Some(result) = runtime.try_execute_prepared_fast_insert_token(token, params) {
                let affected_rows = result.map_err(map_runtime_error)?;
                return Ok(DirectQueryOutcome::FastDml {
                    statement: "insert",
                    affected_rows,
                });
            }
        }
        if !in_tx {
            if let Some(token) = entry.fast_update_token() {
                if let Some(result) = runtime.try_execute_prepared_fast_update_token(token, params)
                {
                    let affected_rows = result.map_err(map_runtime_error)?;
                    return Ok(DirectQueryOutcome::FastDml {
                        statement: "update",
                        affected_rows,
                    });
                }
            }
        }
    }
    if !in_tx && params.len() == 1 {
        if let Some(token) = entry.fast_select_token() {
            if let Some(result) = runtime.try_execute_prepared_fast_select_token(token, params) {
                let (columns, rows, _is_document) = result.map_err(map_runtime_error)?;
                return Ok(DirectQueryOutcome::FastSelect { columns, rows });
            }
        }
    }
    let result = if params.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, params)
    }
    .map_err(map_runtime_error)?;
    Ok(DirectQueryOutcome::Direct(Box::new(result)))
}

#[derive(PartialEq, Eq)]
pub(crate) enum PreparedTransaction {
    Autocommit(ResultShape),
    Sql(ResultShape),
    Rpc,
}

pub(crate) fn try_sync_point_get_packed<'env>(
    env: sys::napi_env,
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
    scratch: &PackedScratch,
    param: &Value,
    in_sql_tx: bool,
) -> Result<Option<Unknown<'env>>> {
    if handle.parameter_count != 1 {
        return Ok(None);
    }
    match &handle.fast_select {
        FastSelectSlot::Compiled { epoch, token, .. } if *epoch == handle.ddl_epoch => {
            let Some(_guard) = scratch.try_acquire() else {
                return Ok(None);
            };
            unsafe { (*scratch.text_buf.get()).clear() };
            let mut width = 0usize;
            let Some(outcome) = runtime.try_visit_prepared_fast_get_token(
                token.as_ref(),
                param,
                &handle.sql,
                in_sql_tx,
                |columns, values| {
                    width = columns.len();
                    if handle.packed_columns.get().is_none() {
                        let _ = handle
                            .packed_columns
                            .set(columns.iter().map(|c| c.to_string()).collect());
                    }
                    unsafe { scratch.pack_row(0, width, values) }
                },
            ) else {
                return Ok(None);
            };
            let Ok(res) = outcome else {
                return Ok(None);
            };
            let found = res.map_err(map_runtime_error)?;
            if !found {
                return Ok(Some(unsafe {
                    Unknown::from_raw_unchecked(env, create_undefined(env)?)
                }));
            }
            unsafe {
                scratch.write_meta(1, width as i32, handle.schema_ver as i32);
                let text = &*scratch.text_buf.get();
                let js_str = create_latin1_string(env, text)?;
                Ok(Some(Unknown::from_raw_unchecked(env, js_str)))
            }
        }
        FastSelectSlot::Page(token) if !in_sql_tx => {
            let Some(_guard) = scratch.try_acquire() else {
                return Ok(None);
            };
            unsafe { (*scratch.text_buf.get()).clear() };
            let mut width = 0usize;
            let mut got_first = false;
            let Some(outcome) = runtime.try_visit_prepared_fast_page_token(
                token.as_ref(),
                param,
                |slot, columns, values| {
                    if slot != 0 {
                        return Ok(());
                    }
                    width = columns.len();
                    if handle.packed_columns.get().is_none() {
                        let _ = handle
                            .packed_columns
                            .set(columns.iter().map(|c| c.to_string()).collect());
                    }
                    got_first = true;
                    unsafe { scratch.pack_row(0, width, values) }
                },
            ) else {
                return Ok(None);
            };
            let Ok(res) = outcome else {
                return Ok(None);
            };
            let count = res.map_err(map_runtime_error)?;
            if count == 0 || !got_first {
                return Ok(Some(unsafe {
                    Unknown::from_raw_unchecked(env, create_undefined(env)?)
                }));
            }
            unsafe {
                scratch.write_meta(1, width as i32, handle.schema_ver as i32);
                let text = &*scratch.text_buf.get();
                let js_str = create_latin1_string(env, text)?;
                Ok(Some(Unknown::from_raw_unchecked(env, js_str)))
            }
        }
        _ => Ok(None),
    }
}

pub(crate) fn try_sync_ordered_page_packed<'env>(
    env: sys::napi_env,
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
    scratch: &PackedScratch,
    param: &Value,
) -> Result<Option<Unknown<'env>>> {
    let FastSelectSlot::Page(token) = &handle.fast_select else {
        return Ok(None);
    };
    if handle.parameter_count != 1 {
        return Ok(None);
    }
    let Some(_guard) = scratch.try_acquire() else {
        return Ok(None);
    };
    unsafe { (*scratch.text_buf.get()).clear() };
    let mut width = 0usize;
    let Some(outcome) = runtime.try_visit_prepared_fast_page_token(
        token.as_ref(),
        param,
        |slot, columns, values| {
            if width == 0 {
                width = columns.len();
                if handle.packed_columns.get().is_none() {
                    let _ = handle
                        .packed_columns
                        .set(columns.iter().map(|c| c.to_string()).collect());
                }
            } else if columns.len() != width {
                return Err(());
            }
            unsafe { scratch.pack_row(slot, width, values) }
        },
    ) else {
        return Ok(None);
    };
    let Ok(res) = outcome else {
        return Ok(None);
    };
    let count = res.map_err(map_runtime_error)?;
    unsafe {
        scratch.write_meta(count as i32, width as i32, handle.schema_ver as i32);
        let text = &*scratch.text_buf.get();
        let js_str = create_latin1_string(env, text)?;
        Ok(Some(Unknown::from_raw_unchecked(env, js_str)))
    }
}

pub(crate) fn create_null_unknown<'env>(env: sys::napi_env) -> Result<Unknown<'env>> {
    Ok(unsafe { Unknown::from_raw_unchecked(env, create_null(env)?) })
}

pub(crate) fn decode_single_js_value(env: sys::napi_env, val: Unknown<'_>) -> Result<Value> {
    decode_single_param(env, val.raw(), &mut None, &mut None)
}

pub(crate) fn decode_two_js_values(
    env: sys::napi_env,
    a: Unknown<'_>,
    b: Unknown<'_>,
) -> Result<Vec<Value>> {
    let mut object_proto_cache = None;
    let v0 = decode_single_param(env, a.raw(), &mut object_proto_cache, &mut None)?;
    let v1 = decode_single_param(env, b.raw(), &mut object_proto_cache, &mut None)?;
    Ok(vec![v0, v1])
}

pub(crate) fn decode_four_js_values(
    env: sys::napi_env,
    a: Unknown<'_>,
    b: Unknown<'_>,
    c: Unknown<'_>,
    d: Unknown<'_>,
) -> Result<Vec<Value>> {
    let mut object_proto_cache = None;
    let v0 = decode_single_param(env, a.raw(), &mut object_proto_cache, &mut None)?;
    let v1 = decode_single_param(env, b.raw(), &mut object_proto_cache, &mut None)?;
    let v2 = decode_single_param(env, c.raw(), &mut object_proto_cache, &mut None)?;
    let v3 = decode_single_param(env, d.raw(), &mut object_proto_cache, &mut None)?;
    Ok(vec![v0, v1, v2, v3])
}

pub(crate) fn execute_prepared_handle_owned(
    runtime: &RedDBRuntime,
    registry: &PreparedRegistry,
    handle: &PreparedHandle,
    mut params: Vec<Value>,
    tx: PreparedTransaction,
) -> Result<DirectQueryOutcome> {
    if !params.is_empty() {
        if let FastInsertSlot::Compiled { epoch, token } = &handle.fast_insert {
            if *epoch == handle.ddl_epoch {
                let mut cow = std::borrow::Cow::Owned(std::mem::take(&mut params));
                if let Some(result) =
                    runtime.try_execute_prepared_fast_insert_binds(token.as_ref(), &mut cow)
                {
                    let affected_rows = result.map_err(map_runtime_error)?;
                    return Ok(DirectQueryOutcome::FastDml {
                        statement: "insert",
                        affected_rows,
                    });
                }
                params = cow.into_owned();
            }
        }
        if matches!(tx, PreparedTransaction::Autocommit(_)) {
            if let FastUpdateSlot::Compiled { epoch, token } = &handle.fast_update {
                if *epoch == handle.ddl_epoch {
                    if let Some(result) =
                        runtime.try_execute_prepared_fast_update_token(token.as_ref(), &params)
                    {
                        let affected_rows = result.map_err(map_runtime_error)?;
                        return Ok(DirectQueryOutcome::FastDml {
                            statement: "update",
                            affected_rows,
                        });
                    }
                }
            }
        }
    }
    execute_prepared_handle(runtime, registry, handle, &params, tx)
}

pub(crate) fn count_to_js_unknown<'env>(env: sys::napi_env, count: u64) -> Result<Unknown<'env>> {
    Ok(unsafe { Unknown::from_raw_unchecked(env, count_to_js_number(env, count)?) })
}

pub(crate) fn try_sync_point_get<'env>(
    env: sys::napi_env,
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
    params: &[Value],
    raw: bool,
    in_sql_tx: bool,
) -> Result<Option<Unknown<'env>>> {
    let (FastSelectSlot::Compiled { epoch, token, keys }, [param]) = (&handle.fast_select, params)
    else {
        return Ok(None);
    };
    if *epoch != handle.ddl_epoch || handle.parameter_count != 1 {
        return Ok(None);
    }
    let mut built_row: Option<sys::napi_value> = None;
    if let Some(outcome) = runtime.try_visit_prepared_fast_get_token(
        token.as_ref(),
        param,
        &handle.sql,
        in_sql_tx,
        |columns, values| {
            built_row = Some(build_fast_select_borrowed_row(
                env,
                columns,
                values,
                raw,
                Some(keys),
            )?);
            Ok::<(), Error>(())
        },
    ) {
        let found = outcome?.map_err(map_runtime_error)?;
        let value = if found {
            built_row.expect("invariant: found row built a JS value")
        } else {
            create_undefined(env)?
        };
        return Ok(Some(unsafe { Unknown::from_raw_unchecked(env, value) }));
    }
    if in_sql_tx {
        return Ok(None);
    }
    let Some(result) = runtime.try_execute_prepared_fast_get_token(token.as_ref(), param) else {
        return Ok(None);
    };
    let (columns, row) = result.map_err(map_runtime_error)?;
    let value = build_fast_select_first_row(env, columns, row.as_deref(), raw, Some(keys))?;
    Ok(Some(unsafe { Unknown::from_raw_unchecked(env, value) }))
}

pub(crate) fn try_sync_ordered_page<'env>(
    env: sys::napi_env,
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
    params: &[Value],
    shape: ResultShape,
) -> Result<Option<Unknown<'env>>> {
    if !matches!(
        shape,
        ResultShape::AllObjects
            | ResultShape::AllRaw
            | ResultShape::GetObject
            | ResultShape::GetRaw
    ) {
        return Ok(None);
    }
    let (FastSelectSlot::Page(token), [param]) = (&handle.fast_select, params) else {
        return Ok(None);
    };
    if handle.parameter_count != 1 {
        return Ok(None);
    }
    let raw = matches!(shape, ResultShape::AllRaw | ResultShape::GetRaw);
    let first_only = matches!(shape, ResultShape::GetObject | ResultShape::GetRaw);
    let mut js_rows = [ptr::null_mut(); RedDBRuntime::PREPARED_PAGE_MAX_IDS];
    let mut hoisted_stack = [ptr::null_mut(); 16];
    let mut hoisted_stack_len = 0usize;
    let mut hoisted_spill: Option<Vec<sys::napi_value>> = None;
    let Some(outcome) = runtime.try_visit_prepared_fast_page_token(
        token.as_ref(),
        param,
        |slot, columns, values| {
            if slot >= js_rows.len() {
                return Err(Error::from_reason(
                    "REDDB_ERR:INTERNAL:prepared ordered page slot out of bounds",
                ));
            }
            if first_only && slot != 0 {
                return Ok::<(), Error>(());
            }
            let js_row = if raw {
                let row_arr = create_array(env, values.len())?;
                for (col_idx, value) in values.iter().enumerate() {
                    let js_val = value_to_napi(env, value)?;
                    set_element(env, row_arr, col_idx, js_val)?;
                }
                row_arr
            } else {
                let keys: &[sys::napi_value] = if columns.len() <= hoisted_stack.len() {
                    if hoisted_stack_len == 0 {
                        for (dst, name) in hoisted_stack.iter_mut().zip(columns.iter()) {
                            *dst = create_string(env, name.as_ref())?;
                        }
                        hoisted_stack_len = columns.len();
                    }
                    &hoisted_stack[..hoisted_stack_len]
                } else {
                    match &hoisted_spill {
                        Some(keys) => keys.as_slice(),
                        None => {
                            hoisted_spill =
                                Some(create_hoisted_keys(env, columns.iter().map(Arc::as_ref))?);
                            hoisted_spill.as_deref().expect("hoisted keys initialized")
                        }
                    }
                };
                let row_obj = create_object(env)?;
                for (&js_key, value) in keys.iter().zip(values.iter()) {
                    let js_val = value_to_napi(env, value)?;
                    set_property(env, row_obj, js_key, js_val)?;
                }
                row_obj
            };
            js_rows[slot] = js_row;
            Ok(())
        },
    ) else {
        return Ok(None);
    };
    let count = outcome?.map_err(map_runtime_error)?;
    if count > js_rows.len() {
        return Err(Error::from_reason(
            "REDDB_ERR:INTERNAL:prepared ordered page count out of bounds",
        ));
    }
    let value = if first_only {
        if count > 0 {
            let row = js_rows[0];
            if row.is_null() {
                return Err(Error::from_reason(
                    "REDDB_ERR:INTERNAL:prepared ordered page first row missing",
                ));
            }
            row
        } else {
            create_undefined(env)?
        }
    } else {
        let rows_array = create_array(env, count)?;
        for (idx, &js_row) in js_rows[..count].iter().enumerate() {
            if js_row.is_null() {
                return Err(Error::from_reason(
                    "REDDB_ERR:INTERNAL:prepared ordered page row missing",
                ));
            }
            set_element(env, rows_array, idx, js_row)?;
        }
        rows_array
    };
    Ok(Some(unsafe { Unknown::from_raw_unchecked(env, value) }))
}

pub(crate) fn execute_prepared_handle(
    runtime: &RedDBRuntime,
    registry: &PreparedRegistry,
    handle: &PreparedHandle,
    params: &[Value],
    tx: PreparedTransaction,
) -> Result<DirectQueryOutcome> {
    if !params.is_empty() {
        if let FastInsertSlot::Compiled { epoch, token } = &handle.fast_insert {
            if *epoch == handle.ddl_epoch {
                if let Some(result) =
                    runtime.try_execute_prepared_fast_insert_token(token.as_ref(), params)
                {
                    let affected_rows = result.map_err(map_runtime_error)?;
                    return Ok(DirectQueryOutcome::FastDml {
                        statement: "insert",
                        affected_rows,
                    });
                }
            }
        }
        if matches!(tx, PreparedTransaction::Autocommit(_)) {
            if let FastUpdateSlot::Compiled { epoch, token } = &handle.fast_update {
                if *epoch == handle.ddl_epoch {
                    if let Some(result) =
                        runtime.try_execute_prepared_fast_update_token(token.as_ref(), params)
                    {
                        let affected_rows = result.map_err(map_runtime_error)?;
                        return Ok(DirectQueryOutcome::FastDml {
                            statement: "update",
                            affected_rows,
                        });
                    }
                }
            }
        }
    }
    if let (
        PreparedTransaction::Autocommit(
            ResultShape::AllObjects
            | ResultShape::AllRaw
            | ResultShape::GetObject
            | ResultShape::GetRaw,
        ),
        FastSelectSlot::Page(token),
        [param],
    ) = (&tx, &handle.fast_select, params)
    {
        if let Some(result) = runtime.try_execute_prepared_fast_page_token(token.as_ref(), param) {
            let (columns, rows) = result.map_err(map_runtime_error)?;
            return Ok(DirectQueryOutcome::FastSelect { columns, rows });
        }
    }
    if params.len() == 1 {
        if let FastSelectSlot::Compiled { epoch, token, .. } = &handle.fast_select {
            if *epoch == handle.ddl_epoch {
                let result = match tx {
                    PreparedTransaction::Autocommit(_) => {
                        runtime.try_execute_prepared_fast_select_token(token.as_ref(), params)
                    }
                    PreparedTransaction::Sql(ResultShape::GetRaw | ResultShape::GetObject) => {
                        runtime.try_execute_prepared_tx_point(registry, handle.prepared_id, params)
                    }
                    _ => None,
                };
                if let Some(result) = result {
                    let (columns, rows, _is_document) = result.map_err(map_runtime_error)?;
                    return Ok(DirectQueryOutcome::FastSelect { columns, rows });
                }
            }
        }
    }
    if params.len() != handle.parameter_count {
        return Err(reddb_error(
            "INVALID_PARAMS",
            format!(
                "prepared statement expects {} parameter(s), got {}",
                handle.parameter_count,
                params.len()
            ),
        ));
    }
    let result = runtime
        .execute_prepared_direct(registry, handle.prepared_id, params)
        .map_err(map_runtime_error)?;
    Ok(DirectQueryOutcome::Direct(Box::new(result)))
}

pub(crate) fn try_execute_fast_insert_batch(
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
    rows: &mut Vec<Vec<Value>>,
) -> Option<Result<u64>> {
    let FastInsertSlot::Compiled { epoch, token } = &handle.fast_insert else {
        return None;
    };
    if *epoch != handle.ddl_epoch {
        return None;
    }
    runtime
        .try_execute_prepared_fast_insert_batch(token.as_ref(), rows)
        .map(|result| result.map_err(map_runtime_error))
}

pub(crate) fn execute_prepared_batch(
    runtime: &RedDBRuntime,
    registry: &PreparedRegistry,
    handle: &PreparedHandle,
    mut rows: Vec<Vec<Value>>,
) -> Result<u64> {
    if let Some(result) = try_execute_fast_insert_batch(runtime, handle, &mut rows) {
        return result;
    }
    let insert = match &handle.fast_insert {
        FastInsertSlot::Compiled { epoch, token } if *epoch == handle.ddl_epoch => {
            Some(token.as_ref())
        }
        _ => None,
    };
    let mut affected = 0u64;
    for row in rows {
        let mut params = std::borrow::Cow::Owned(row);
        let fast = insert
            .and_then(|token| runtime.try_execute_prepared_fast_insert_binds(token, &mut params));
        let count = match fast {
            Some(result) => result.map_err(map_runtime_error)?,
            None => {
                runtime
                    .execute_prepared_direct(registry, handle.prepared_id, &params)
                    .map_err(map_runtime_error)?
                    .affected_rows
            }
        };
        affected = affected
            .checked_add(count)
            .ok_or_else(|| reddb_error("QUERY_ERROR", "batch affected row count overflow"))?;
    }
    Ok(affected)
}

fn js_param_array(
    env: sys::napi_env,
    params: Option<Unknown<'_>>,
) -> Result<Option<(sys::napi_value, u32)>> {
    let Some(unknown) = params else {
        return Ok(None);
    };
    let raw = unknown.raw();
    let value_type = napi_typeof(env, raw)?;
    if matches!(value_type, ValueType::Undefined | ValueType::Null) {
        return Ok(None);
    }
    let count = param_array_len(env, raw)?;
    Ok((count != 0).then_some((raw, count)))
}

fn param_array_len(env: sys::napi_env, raw: sys::napi_value) -> Result<u32> {
    let mut is_array = false;
    check_status!(unsafe { sys::napi_is_array(env, raw, &mut is_array) })?;
    if !is_array {
        return Err(reddb_error("INVALID_PARAMS", "'params' must be an array"));
    }
    let mut count: u32 = 0;
    check_status!(unsafe { sys::napi_get_array_length(env, raw, &mut count) })?;
    Ok(count)
}

#[inline]
fn batch_payload_limit_error() -> Error {
    reddb_error("INVALID_PARAMS", "batch payload exceeds 64 MiB")
}

#[inline]
fn charge_batch_budget(budget: &mut Option<&mut usize>, bytes: usize) -> Result<()> {
    if let Some(remaining) = budget.as_deref_mut() {
        *remaining = remaining
            .checked_sub(bytes)
            .ok_or_else(batch_payload_limit_error)?;
    }
    Ok(())
}

fn value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::Text(s) => s.len(),
        Value::DecimalText(s) => s.len(),
        Value::Blob(b) | Value::Json(b) => b.len(),
        Value::Vector(v) => std::mem::size_of_val(v.as_slice()),
        _ => 0,
    }
}

pub(crate) fn decode_js_batch(
    env: sys::napi_env,
    rows: Unknown<'_>,
    runtime: &RedDBRuntime,
    handle: &PreparedHandle,
) -> Result<Vec<Vec<Value>>> {
    if !handle.is_batch_dml {
        return Err(reddb_error(
            "INVALID_ARGUMENT",
            "runManySync requires a single INSERT, UPDATE or DELETE",
        ));
    }
    let raw = rows.raw();
    let count = param_array_len(env, raw)?;
    let row_count = usize::try_from(count).expect("invariant: u32 fits in usize");
    if row_count > BATCH_ROWS_MAX
        || row_count.saturating_mul(handle.parameter_count) > BATCH_PARAMS_MAX
    {
        return Err(reddb_error(
            "INVALID_PARAMS",
            "batch exceeds row or parameter limit",
        ));
    }
    runtime
        .check_batch_size(row_count)
        .map_err(map_runtime_error)?;
    let mut decoded = Vec::with_capacity(row_count);
    let mut remaining = BATCH_PAYLOAD_BYTES_MAX;
    let scope_size = u32::try_from(HANDLE_SCOPE_BATCH_SIZE).expect("bounded handle scope size");
    for start in (0..count).step_by(HANDLE_SCOPE_BATCH_SIZE) {
        let _scope = HandleScopeGuard::open(env)?;
        let mut proto = None;
        for index in start..count.min(start + scope_size) {
            let mut row = ptr::null_mut();
            check_status!(unsafe { sys::napi_get_element(env, raw, index, &mut row) })?;
            let width = param_array_len(env, row)?;
            if usize::try_from(width).expect("invariant: u32 fits in usize")
                != handle.parameter_count
            {
                return Err(reddb_error(
                    "INVALID_PARAMS",
                    format!(
                        "batch row {index} expects {} parameter(s), got {width}",
                        handle.parameter_count
                    ),
                ));
            }
            let mut params = Vec::with_capacity(handle.parameter_count);
            for column in 0..width {
                let mut elem = ptr::null_mut();
                check_status!(unsafe { sys::napi_get_element(env, row, column, &mut elem) })?;
                let mut budget = Some(&mut remaining);
                let value = decode_single_param(env, elem, &mut proto, &mut budget)?;
                params.push(value);
            }
            decoded.push(params);
        }
    }
    Ok(decoded)
}

pub(crate) fn decode_js_params(
    env: sys::napi_env,
    params: Option<Unknown<'_>>,
) -> Result<Vec<Value>> {
    match js_param_array(env, params)? {
        Some((raw, count)) => decode_param_array(env, raw, count),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn with_sync_params<T>(
    env: sys::napi_env,
    params: Option<Unknown<'_>>,
    run: impl FnOnce(&[Value]) -> Result<T>,
) -> Result<T> {
    match js_param_array(env, params)? {
        None => run(&[]),
        Some((raw, 1)) => {
            let mut elem = ptr::null_mut();
            check_status!(unsafe { sys::napi_get_element(env, raw, 0, &mut elem) })?;
            run(&[decode_single_param(env, elem, &mut None, &mut None)?])
        }
        Some((raw, count)) => run(&decode_param_array(env, raw, count)?),
    }
}

fn decode_param_array(env: sys::napi_env, raw: sys::napi_value, count: u32) -> Result<Vec<Value>> {
    let count_usize = usize::try_from(count).expect("invariant: u32 fits in usize");
    let mut out = Vec::with_capacity(count_usize);
    let mut object_proto_cache: Option<sys::napi_value> = None;
    for index in 0..count {
        let mut elem = ptr::null_mut();
        check_status!(unsafe { sys::napi_get_element(env, raw, index, &mut elem) })?;
        out.push(decode_single_param(
            env,
            elem,
            &mut object_proto_cache,
            &mut None,
        )?);
    }
    Ok(out)
}

fn decode_single_param(
    env: sys::napi_env,
    val: sys::napi_value,
    object_proto_cache: &mut Option<sys::napi_value>,
    budget: &mut Option<&mut usize>,
) -> Result<Value> {
    match napi_typeof(env, val)? {
        ValueType::Undefined | ValueType::Null => Ok(Value::Null),
        ValueType::Boolean => Ok(Value::Boolean(napi_get_bool(env, val)?)),
        ValueType::Number => Ok(decode_js_number(napi_get_f64(env, val)?)),
        ValueType::BigInt => decode_js_bigint(env, val),
        ValueType::String => decode_text_param(env, val, budget),
        ValueType::Object => decode_js_object_param(env, val, object_proto_cache, budget),
        other => Err(reddb_error(
            "UNSUPPORTED_PARAM",
            format!(
                "cannot encode query parameter of type {}",
                js_typeof_name(other)
            ),
        )),
    }
}

fn decode_js_number(number: f64) -> Value {
    if number.is_finite()
        && number.fract() == 0.0
        && (I64_MIN_F64..I64_UPPER_EXCLUSIVE_F64).contains(&number)
    {
        #[allow(clippy::cast_possible_truncation)]
        let int_val = number as i64;
        Value::Integer(int_val)
    } else {
        Value::Float(number)
    }
}

fn decode_js_bigint(env: sys::napi_env, val: sys::napi_value) -> Result<Value> {
    let mut signed_val: i64 = 0;
    let mut lossless = false;
    check_status!(unsafe {
        sys::napi_get_value_bigint_int64(env, val, &mut signed_val, &mut lossless)
    })?;
    if lossless {
        return Ok(Value::Integer(signed_val));
    }
    let mut unsigned_val: u64 = 0;
    check_status!(unsafe {
        sys::napi_get_value_bigint_uint64(env, val, &mut unsigned_val, &mut lossless)
    })?;
    if lossless {
        return Ok(Value::UnsignedInteger(unsigned_val));
    }
    Err(reddb_error(
        "UNSUPPORTED_PARAM",
        "integer value is outside i64/u64 range",
    ))
}

fn decode_js_object_param(
    env: sys::napi_env,
    val: sys::napi_value,
    object_proto_cache: &mut Option<sys::napi_value>,
    budget: &mut Option<&mut usize>,
) -> Result<Value> {
    let mut is_typedarray = false;
    check_status!(unsafe { sys::napi_is_typedarray(env, val, &mut is_typedarray) })?;
    if is_typedarray {
        return decode_typedarray_param(env, val, budget);
    }
    let mut is_array = false;
    check_status!(unsafe { sys::napi_is_array(env, val, &mut is_array) })?;
    if is_array {
        return decode_number_array_param(env, val, budget);
    }
    let mut is_date = false;
    check_status!(unsafe { sys::napi_is_date(env, val, &mut is_date) })?;
    if is_date {
        let mut millis: f64 = 0.0;
        check_status!(unsafe { sys::napi_get_date_value(env, val, &mut millis) })?;
        if !millis.is_finite() {
            return Err(reddb_error(
                "UNSUPPORTED_PARAM",
                "cannot encode invalid Date query parameter",
            ));
        }
        #[allow(clippy::cast_possible_truncation)]
        let millis_i64 = millis.trunc() as i64;
        let nanos = millis_i64.checked_mul(1_000_000).ok_or_else(|| {
            reddb_error(
                "UNSUPPORTED_PARAM",
                "Date timestamp overflows i64 nanoseconds",
            )
        })?;
        return Ok(Value::Timestamp(nanos));
    }
    if !is_plain_js_object(env, val, object_proto_cache)? {
        return Err(reddb_error(
            "UNSUPPORTED_PARAM",
            "cannot encode query parameter of type object",
        ));
    }
    let mut scratch_limit = budget.as_deref().map(|remaining| (*remaining).max(128));
    let mut scratch_budget = scratch_limit.as_mut();
    let json_obj = js_plain_object_to_json(env, val, object_proto_cache, 0, &mut scratch_budget)?;
    let param = ParamValue::decode_json(&json_obj)
        .map_err(|message| reddb_error("INVALID_PARAMS", message))?;
    let value = Value::from(param);
    charge_batch_budget(budget, value_payload_bytes(&value))?;
    Ok(value)
}

fn decode_typedarray_param(
    env: sys::napi_env,
    val: sys::napi_value,
    budget: &mut Option<&mut usize>,
) -> Result<Value> {
    let mut array_type: sys::napi_typedarray_type = 0;
    let mut length: usize = 0;
    let mut data = ptr::null_mut();
    let mut arraybuffer = ptr::null_mut();
    let mut byte_offset: usize = 0;
    check_status!(unsafe {
        sys::napi_get_typedarray_info(
            env,
            val,
            &mut array_type,
            &mut length,
            &mut data,
            &mut arraybuffer,
            &mut byte_offset,
        )
    })?;
    match array_type {
        sys::TypedarrayType::uint8_array | sys::TypedarrayType::uint8_clamped_array => {
            if length == 0 {
                return Ok(Value::Blob(Vec::new()));
            }
            charge_batch_budget(budget, length)?;
            assert!(
                !data.is_null(),
                "invariant: non-empty Uint8Array has non-null backing pointer"
            );
            let slice = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), length) };
            Ok(Value::Blob(slice.to_vec()))
        }
        sys::TypedarrayType::float32_array => {
            if length == 0 {
                return Ok(Value::Vector(Vec::new()));
            }
            let byte_len = length
                .checked_mul(std::mem::size_of::<f32>())
                .ok_or_else(batch_payload_limit_error)?;
            charge_batch_budget(budget, byte_len)?;
            assert!(
                !data.is_null(),
                "invariant: non-empty Float32Array has non-null backing pointer"
            );
            let mut out = vec![0.0f32; length];
            unsafe {
                ptr::copy_nonoverlapping(
                    data.cast::<u8>(),
                    out.as_mut_ptr().cast::<u8>(),
                    byte_len,
                );
            }
            Ok(Value::Vector(out))
        }
        sys::TypedarrayType::float64_array => {
            if length == 0 {
                return Ok(Value::Vector(Vec::new()));
            }
            let byte_len = length
                .checked_mul(std::mem::size_of::<f32>())
                .ok_or_else(batch_payload_limit_error)?;
            charge_batch_budget(budget, byte_len)?;
            assert!(
                !data.is_null(),
                "invariant: non-empty Float64Array has non-null backing pointer"
            );
            let mut out = Vec::with_capacity(length);
            let raw_ptr = data.cast::<f64>();
            for index in 0..length {
                let coord = unsafe { ptr::read_unaligned(raw_ptr.add(index)) };
                #[allow(clippy::cast_possible_truncation)]
                out.push(coord as f32);
            }
            Ok(Value::Vector(out))
        }
        _ => Err(reddb_error(
            "UNSUPPORTED_PARAM",
            "cannot encode query parameter of type object",
        )),
    }
}

fn decode_number_array_param(
    env: sys::napi_env,
    val: sys::napi_value,
    budget: &mut Option<&mut usize>,
) -> Result<Value> {
    let mut len: u32 = 0;
    check_status!(unsafe { sys::napi_get_array_length(env, val, &mut len) })?;
    let len_usize = usize::try_from(len).expect("invariant: u32 fits in usize");
    let byte_len = len_usize
        .checked_mul(std::mem::size_of::<f32>())
        .ok_or_else(batch_payload_limit_error)?;
    charge_batch_budget(budget, byte_len)?;
    let mut out = Vec::with_capacity(len_usize);
    for index in 0..len {
        let mut elem = ptr::null_mut();
        check_status!(unsafe { sys::napi_get_element(env, val, index, &mut elem) })?;
        if napi_typeof(env, elem)? != ValueType::Number {
            return Err(reddb_error(
                "UNSUPPORTED_PARAM",
                "array query parameters must contain only numbers",
            ));
        }
        #[allow(clippy::cast_possible_truncation)]
        out.push(napi_get_f64(env, elem)? as f32);
    }
    Ok(Value::Vector(out))
}

fn is_plain_js_object(
    env: sys::napi_env,
    val: sys::napi_value,
    object_proto_cache: &mut Option<sys::napi_value>,
) -> Result<bool> {
    let object_proto = match *object_proto_cache {
        Some(proto) => proto,
        None => {
            let mut global = ptr::null_mut();
            check_status!(unsafe { sys::napi_get_global(env, &mut global) })?;
            let mut object_ctor = ptr::null_mut();
            check_status!(unsafe {
                sys::napi_get_named_property(env, global, KEY_OBJECT.as_ptr(), &mut object_ctor)
            })?;
            let mut proto = ptr::null_mut();
            check_status!(unsafe {
                sys::napi_get_named_property(env, object_ctor, KEY_PROTOTYPE.as_ptr(), &mut proto)
            })?;
            *object_proto_cache = Some(proto);
            proto
        }
    };
    let mut val_proto = ptr::null_mut();
    check_status!(unsafe { sys::napi_get_prototype(env, val, &mut val_proto) })?;
    let mut equal = false;
    check_status!(unsafe { sys::napi_strict_equals(env, val_proto, object_proto, &mut equal) })?;
    Ok(equal)
}

fn js_value_to_json(
    env: sys::napi_env,
    val: sys::napi_value,
    object_proto_cache: &mut Option<sys::napi_value>,
    depth: usize,
    budget: &mut Option<&mut usize>,
) -> Result<JsonValue> {
    if depth >= JSON_BRIDGE_MAX_DEPTH {
        return Err(reddb_error(
            "INVALID_PARAMS",
            format!("JSON parameter exceeds maximum nesting depth of {JSON_BRIDGE_MAX_DEPTH}"),
        ));
    }
    match napi_typeof(env, val)? {
        ValueType::Undefined | ValueType::Null => {
            charge_batch_budget(budget, 4)?;
            Ok(JsonValue::Null)
        }
        ValueType::Boolean => {
            charge_batch_budget(budget, 4)?;
            Ok(JsonValue::Bool(napi_get_bool(env, val)?))
        }
        ValueType::Number => {
            charge_batch_budget(budget, 1)?;
            let n = napi_get_f64(env, val)?;
            if !n.is_finite() {
                Ok(JsonValue::Null)
            } else if n.fract() == 0.0 && (I64_MIN_F64..I64_UPPER_EXCLUSIVE_F64).contains(&n) {
                #[allow(clippy::cast_possible_truncation)]
                Ok(JsonValue::Integer(n as i64))
            } else {
                Ok(JsonValue::Number(n))
            }
        }
        ValueType::BigInt => {
            charge_batch_budget(budget, 1)?;
            match decode_js_bigint(env, val)? {
                Value::Integer(n) => Ok(single_key_json("$int", JsonValue::String(n.to_string()))),
                Value::UnsignedInteger(n) => {
                    Ok(single_key_json("$uint", JsonValue::String(n.to_string())))
                }
                _ => unreachable!(
                    "invariant: decode_js_bigint only produces Integer/UnsignedInteger"
                ),
            }
        }
        ValueType::String => Ok(JsonValue::String(napi_get_string_bounded(
            env, val, budget,
        )?)),
        ValueType::Object => {
            let mut is_array = false;
            check_status!(unsafe { sys::napi_is_array(env, val, &mut is_array) })?;
            if is_array {
                let mut len: u32 = 0;
                check_status!(unsafe { sys::napi_get_array_length(env, val, &mut len) })?;
                let len_usize = usize::try_from(len).expect("invariant: u32 fits in usize");
                charge_batch_budget(budget, len_usize.saturating_add(2))?;
                let mut items = Vec::with_capacity(len_usize.min(4096));
                for index in 0..len {
                    let mut elem = ptr::null_mut();
                    check_status!(unsafe { sys::napi_get_element(env, val, index, &mut elem) })?;
                    items.push(js_value_to_json(
                        env,
                        elem,
                        object_proto_cache,
                        depth + 1,
                        budget,
                    )?);
                }
                return Ok(JsonValue::Array(items));
            }
            js_plain_object_to_json(env, val, object_proto_cache, depth + 1, budget)
        }
        other => Err(reddb_error(
            "UNSUPPORTED_PARAM",
            format!(
                "cannot encode JSON parameter property of type {}",
                js_typeof_name(other)
            ),
        )),
    }
}

fn js_plain_object_to_json(
    env: sys::napi_env,
    obj: sys::napi_value,
    object_proto_cache: &mut Option<sys::napi_value>,
    depth: usize,
    budget: &mut Option<&mut usize>,
) -> Result<JsonValue> {
    if depth >= JSON_BRIDGE_MAX_DEPTH {
        return Err(reddb_error(
            "INVALID_PARAMS",
            format!("JSON parameter exceeds maximum nesting depth of {JSON_BRIDGE_MAX_DEPTH}"),
        ));
    }
    let mut keys_array = ptr::null_mut();
    check_status!(unsafe {
        sys::napi_get_all_property_names(
            env,
            obj,
            sys::KeyCollectionMode::own_only,
            sys::KeyFilter::enumerable | sys::KeyFilter::skip_symbols,
            sys::KeyConversion::numbers_to_strings,
            &mut keys_array,
        )
    })?;
    let mut key_count: u32 = 0;
    check_status!(unsafe { sys::napi_get_array_length(env, keys_array, &mut key_count) })?;
    charge_batch_budget(budget, 2)?;
    let mut map = JsonMap::new();
    for index in 0..key_count {
        let mut js_key = ptr::null_mut();
        check_status!(unsafe { sys::napi_get_element(env, keys_array, index, &mut js_key) })?;
        let key_str = napi_get_string_bounded(env, js_key, budget)?;
        if key_str == "$number" || key_str == "$decimalText" {
            return Err(reddb_error(
                "UNSUPPORTED_EXACT_NUMBER",
                "superseded exact-number envelope",
            ));
        }
        let mut prop_val = ptr::null_mut();
        check_status!(unsafe { sys::napi_get_property(env, obj, js_key, &mut prop_val) })?;
        let prop_type = napi_typeof(env, prop_val)?;
        if matches!(
            prop_type,
            ValueType::Undefined | ValueType::Symbol | ValueType::Function
        ) {
            continue;
        }
        let converted = js_value_to_json(env, prop_val, object_proto_cache, depth + 1, budget)?;
        map.insert(key_str, converted);
    }
    Ok(JsonValue::Object(map))
}

fn single_key_json(key: &str, value: JsonValue) -> JsonValue {
    let mut map = JsonMap::new();
    map.insert(key.to_string(), value);
    JsonValue::Object(map)
}

struct HandleScopeGuard {
    env: sys::napi_env,
    scope: sys::napi_handle_scope,
}

impl HandleScopeGuard {
    #[inline]
    fn open(env: sys::napi_env) -> Result<Self> {
        let mut scope = ptr::null_mut();
        check_status!(unsafe { sys::napi_open_handle_scope(env, &mut scope) })?;
        Ok(Self { env, scope })
    }
}

impl Drop for HandleScopeGuard {
    #[inline]
    fn drop(&mut self) {
        unsafe {
            let _ = sys::napi_close_handle_scope(self.env, self.scope);
        }
    }
}

fn materialize_rows_batched<'a, T>(
    env: sys::napi_env,
    items: &'a [T],
    rows_array: sys::napi_value,
    mut build_row: impl FnMut(sys::napi_env, &'a T) -> Result<sys::napi_value>,
) -> Result<()> {
    if items.len() <= HANDLE_SCOPE_BATCH_SIZE {
        for (row_idx, item) in items.iter().enumerate() {
            let js_row = build_row(env, item)?;
            set_element(env, rows_array, row_idx, js_row)?;
        }
        return Ok(());
    }
    let mut base_idx = 0usize;
    for chunk in items.chunks(HANDLE_SCOPE_BATCH_SIZE) {
        let _scope = HandleScopeGuard::open(env)?;
        for (offset, item) in chunk.iter().enumerate() {
            let js_row = build_row(env, item)?;
            set_element(env, rows_array, base_idx + offset, js_row)?;
        }
        base_idx += chunk.len();
    }
    Ok(())
}

pub(crate) fn outcome_to_napi<'env>(
    env: sys::napi_env,
    outcome: DirectQueryOutcome,
) -> Result<Unknown<'env>> {
    outcome_to_napi_with_shape(env, outcome, ResultShape::Envelope)
}

pub(crate) fn outcome_to_napi_with_shape<'env>(
    env: sys::napi_env,
    outcome: DirectQueryOutcome,
    shape: ResultShape,
) -> Result<Unknown<'env>> {
    let raw = match shape {
        ResultShape::Envelope => match outcome {
            DirectQueryOutcome::FastSelect { columns, rows } => {
                build_fast_select_result(env, &columns, &rows)?
            }
            DirectQueryOutcome::FastDml {
                statement,
                affected_rows,
            } => build_empty_result(env, statement, affected_rows)?,
            DirectQueryOutcome::Direct(qr) => build_runtime_query_result(env, &qr)?,
        },
        ResultShape::RunSummary => {
            let affected_rows = match outcome {
                DirectQueryOutcome::FastDml { affected_rows, .. } => affected_rows,
                DirectQueryOutcome::Direct(qr) => qr.affected_rows,
                DirectQueryOutcome::FastSelect { .. } => 0,
            };
            return build_run_summary(env, affected_rows);
        }
        ResultShape::AllObjects => match outcome {
            DirectQueryOutcome::FastSelect { columns, rows } => {
                build_fast_select_rows(env, &columns, &rows, false)?
            }
            DirectQueryOutcome::FastDml { .. } => create_array(env, 0)?,
            DirectQueryOutcome::Direct(qr) => build_runtime_rows(env, &qr, false)?,
        },
        ResultShape::AllRaw => match outcome {
            DirectQueryOutcome::FastSelect { columns, rows } => {
                build_fast_select_rows(env, &columns, &rows, true)?
            }
            DirectQueryOutcome::FastDml { .. } => create_array(env, 0)?,
            DirectQueryOutcome::Direct(qr) => build_runtime_rows(env, &qr, true)?,
        },
        ResultShape::GetObject | ResultShape::GetRaw => {
            let raw = shape == ResultShape::GetRaw;
            match outcome {
                DirectQueryOutcome::FastSelect { columns, rows } => build_fast_select_first_row(
                    env,
                    &columns,
                    rows.first().map(Vec::as_slice),
                    raw,
                    None,
                )?,
                DirectQueryOutcome::FastDml { .. } => create_undefined(env)?,
                DirectQueryOutcome::Direct(qr) => build_runtime_first_row(env, &qr, raw)?,
            }
        }
    };
    Ok(unsafe { Unknown::from_raw_unchecked(env, raw) })
}

pub(crate) fn build_run_summary<'env>(
    env: sys::napi_env,
    affected_rows: u64,
) -> Result<Unknown<'env>> {
    let summary = create_object(env)?;
    let js_count = count_to_js_number(env, affected_rows)?;
    set_c_named_property(env, summary, KEY_CHANGES, js_count)?;
    set_c_named_property(env, summary, KEY_AFFECTED, js_count)?;
    Ok(unsafe { Unknown::from_raw_unchecked(env, summary) })
}

fn build_empty_result(
    env: sys::napi_env,
    statement: &str,
    affected_rows: u64,
) -> Result<sys::napi_value> {
    let columns = create_array(env, 0)?;
    let rows = create_array(env, 0)?;
    build_result_envelope(env, statement, affected_rows, columns, rows)
}

fn build_fast_select_result(
    env: sys::napi_env,
    columns: &[Arc<str>],
    rows: &[Vec<Value>],
) -> Result<sys::napi_value> {
    if rows.is_empty() {
        return build_empty_result(env, "select", 0);
    }
    let mut col_order: Vec<usize> = (0..columns.len()).collect();
    col_order.sort_by(|&a, &b| columns[a].as_ref().cmp(columns[b].as_ref()));
    let js_col_keys = create_hoisted_keys(env, col_order.iter().map(|&idx| columns[idx].as_ref()))?;
    let columns_array = create_array_from_values(env, &js_col_keys)?;
    let rows_array = create_array(env, rows.len())?;
    materialize_rows_batched(env, rows, rows_array, |env, row_values| {
        let row_obj = create_object(env)?;
        for (&js_key, &src_idx) in js_col_keys.iter().zip(col_order.iter()) {
            let value = row_values.get(src_idx).unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            set_property(env, row_obj, js_key, js_val)?;
        }
        Ok(row_obj)
    })?;
    build_result_envelope(env, "select", 0, columns_array, rows_array)
}

fn build_fast_select_rows(
    env: sys::napi_env,
    columns: &[Arc<str>],
    rows: &[Vec<Value>],
    raw: bool,
) -> Result<sys::napi_value> {
    if rows.is_empty() {
        return create_array(env, 0);
    }
    let rows_array = create_array(env, rows.len())?;
    if raw {
        let width = columns.len();
        materialize_rows_batched(env, rows, rows_array, |env, row_values| {
            let row_arr = create_array(env, width)?;
            for col_idx in 0..width {
                let value = row_values.get(col_idx).unwrap_or(&Value::Null);
                let js_val = value_to_napi(env, value)?;
                set_element(env, row_arr, col_idx, js_val)?;
            }
            Ok(row_arr)
        })?;
    } else {
        let js_col_keys = create_hoisted_keys(env, columns.iter().map(Arc::as_ref))?;
        materialize_rows_batched(env, rows, rows_array, |env, row_values| {
            let row_obj = create_object(env)?;
            for (col_idx, &js_key) in js_col_keys.iter().enumerate() {
                let value = row_values.get(col_idx).unwrap_or(&Value::Null);
                let js_val = value_to_napi(env, value)?;
                set_property(env, row_obj, js_key, js_val)?;
            }
            Ok(row_obj)
        })?;
    }
    Ok(rows_array)
}

fn build_fast_select_borrowed_row(
    env: sys::napi_env,
    columns: &[Arc<str>],
    row_values: &[&Value],
    raw: bool,
    keys: Option<&PointKeys>,
) -> Result<sys::napi_value> {
    if raw {
        let row_arr = create_array(env, columns.len())?;
        for col_idx in 0..columns.len() {
            let value = row_values.get(col_idx).copied().unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            set_element(env, row_arr, col_idx, js_val)?;
        }
        Ok(row_arr)
    } else {
        let row_obj = create_object(env)?;
        let keys = keys.map(|cache| {
            cache.get_or_init(|| {
                columns
                    .iter()
                    .map(|name| CString::new(name.as_bytes()).ok())
                    .collect()
            })
        });
        for (col_idx, col_name) in columns.iter().enumerate() {
            let value = row_values.get(col_idx).copied().unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            if let Some(name) = keys.and_then(|names| names[col_idx].as_deref()) {
                set_c_named_property(env, row_obj, name, js_val)?;
                continue;
            }
            let mut name = [0u8; 64];
            if col_name.len() < name.len() && !col_name.as_bytes().contains(&0) {
                name[..col_name.len()].copy_from_slice(col_name.as_bytes());
                check_status!(unsafe {
                    sys::napi_set_named_property(env, row_obj, name.as_ptr().cast(), js_val)
                })?;
            } else {
                set_property(env, row_obj, create_string(env, col_name)?, js_val)?;
            }
        }
        Ok(row_obj)
    }
}

fn build_fast_select_first_row(
    env: sys::napi_env,
    columns: &[Arc<str>],
    row: Option<&[Value]>,
    raw: bool,
    keys: Option<&PointKeys>,
) -> Result<sys::napi_value> {
    let Some(row_values) = row else {
        return create_undefined(env);
    };
    if raw {
        let row_arr = create_array(env, columns.len())?;
        for col_idx in 0..columns.len() {
            let value = row_values.get(col_idx).unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            set_element(env, row_arr, col_idx, js_val)?;
        }
        Ok(row_arr)
    } else {
        let row_obj = create_object(env)?;
        let keys = keys.map(|cache| {
            cache.get_or_init(|| {
                columns
                    .iter()
                    .map(|name| CString::new(name.as_bytes()).ok())
                    .collect()
            })
        });
        for (col_idx, col_name) in columns.iter().enumerate() {
            let value = row_values.get(col_idx).unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            if let Some(name) = keys.and_then(|names| names[col_idx].as_deref()) {
                set_c_named_property(env, row_obj, name, js_val)?;
                continue;
            }
            let mut name = [0u8; 64];
            if col_name.len() < name.len() && !col_name.as_bytes().contains(&0) {
                name[..col_name.len()].copy_from_slice(col_name.as_bytes());
                check_status!(unsafe {
                    sys::napi_set_named_property(env, row_obj, name.as_ptr().cast(), js_val)
                })?;
            } else {
                set_property(env, row_obj, create_string(env, col_name)?, js_val)?;
            }
        }
        Ok(row_obj)
    }
}

fn explicit_projected_columns(result: &RuntimeQueryResult) -> Option<&[String]> {
    let cols = &result.result.columns;
    if cols.is_empty() || cols.iter().any(|c| c == "*") {
        return None;
    }
    Some(cols.as_slice())
}

fn resolve_columnar_indices(schema: &[Arc<str>], projected: &[String]) -> Option<Vec<usize>> {
    let mut indices = Vec::with_capacity(projected.len());
    for col in projected {
        let pos = schema
            .iter()
            .rposition(|name| name.as_ref() == col.as_str())?;
        indices.push(pos);
    }
    Some(indices)
}

fn build_runtime_rows(
    env: sys::napi_env,
    result: &RuntimeQueryResult,
    raw: bool,
) -> Result<sys::napi_value> {
    let records = &result.result.records;
    if records.is_empty() {
        return create_array(env, 0);
    }
    let projected = explicit_projected_columns(result);
    if let Some(first_schema) = uniform_columnar_schema(records) {
        if let Some(cols) = projected {
            if let Some(col_indices) = resolve_columnar_indices(first_schema, cols) {
                return build_columnar_rows(env, records, cols, &col_indices, raw);
            }
        } else {
            let mut col_order: Vec<usize> = (0..first_schema.len()).collect();
            col_order.sort_by(|&a, &b| first_schema[a].as_ref().cmp(first_schema[b].as_ref()));
            let has_duplicate_col = col_order
                .windows(2)
                .any(|pair| first_schema[pair[0]].as_ref() == first_schema[pair[1]].as_ref());
            if !has_duplicate_col {
                let rows_array = create_array(env, records.len())?;
                if raw {
                    materialize_rows_batched(env, records, rows_array, |env, record| {
                        let values = record.schema_values();
                        let row_arr = create_array(env, col_order.len())?;
                        for (dst_idx, &src_idx) in col_order.iter().enumerate() {
                            let js_val = value_to_napi(env, &values[src_idx])?;
                            set_element(env, row_arr, dst_idx, js_val)?;
                        }
                        Ok(row_arr)
                    })?;
                } else {
                    let js_col_keys = create_hoisted_keys(
                        env,
                        col_order.iter().map(|&idx| first_schema[idx].as_ref()),
                    )?;
                    materialize_rows_batched(env, records, rows_array, |env, record| {
                        let values = record.schema_values();
                        let row_obj = create_object(env)?;
                        for (&js_key, &src_idx) in js_col_keys.iter().zip(col_order.iter()) {
                            let js_val = value_to_napi(env, &values[src_idx])?;
                            set_property(env, row_obj, js_key, js_val)?;
                        }
                        Ok(row_obj)
                    })?;
                }
                return Ok(rows_array);
            }
        }
    }
    let use_projected = projected.filter(|cols| {
        records
            .iter()
            .any(|record| cols.iter().any(|col| record.get(col).is_some()))
    });
    let fallback_names;
    let cols: &[String] = match use_projected {
        Some(cols) => cols,
        None => {
            fallback_names = UnifiedRecord::names_of_all(records);
            &fallback_names
        }
    };
    let rows_array = create_array(env, records.len())?;
    if raw {
        materialize_rows_batched(env, records, rows_array, |env, record| {
            let row_arr = create_array(env, cols.len())?;
            for (col_idx, col_name) in cols.iter().enumerate() {
                let value = record.get(col_name).unwrap_or(&Value::Null);
                let js_val = value_to_napi(env, value)?;
                set_element(env, row_arr, col_idx, js_val)?;
            }
            Ok(row_arr)
        })?;
    } else {
        let js_col_keys = create_hoisted_keys(env, cols.iter().map(String::as_str))?;
        materialize_rows_batched(env, records, rows_array, |env, record| {
            let row_obj = create_object(env)?;
            for (&js_key, col_name) in js_col_keys.iter().zip(cols.iter()) {
                let value = record.get(col_name).unwrap_or(&Value::Null);
                let js_val = value_to_napi(env, value)?;
                set_property(env, row_obj, js_key, js_val)?;
            }
            Ok(row_obj)
        })?;
    }
    Ok(rows_array)
}

fn build_columnar_rows(
    env: sys::napi_env,
    records: &[UnifiedRecord],
    cols: &[String],
    col_indices: &[usize],
    raw: bool,
) -> Result<sys::napi_value> {
    let rows_array = create_array(env, records.len())?;
    if raw {
        materialize_rows_batched(env, records, rows_array, |env, record| {
            let values = record.schema_values();
            let row_arr = create_array(env, col_indices.len())?;
            for (dst_idx, &src_idx) in col_indices.iter().enumerate() {
                let js_val = value_to_napi(env, &values[src_idx])?;
                set_element(env, row_arr, dst_idx, js_val)?;
            }
            Ok(row_arr)
        })?;
    } else {
        let js_col_keys = create_hoisted_keys(env, cols.iter().map(String::as_str))?;
        materialize_rows_batched(env, records, rows_array, |env, record| {
            let values = record.schema_values();
            let row_obj = create_object(env)?;
            for (&js_key, &src_idx) in js_col_keys.iter().zip(col_indices.iter()) {
                let js_val = value_to_napi(env, &values[src_idx])?;
                set_property(env, row_obj, js_key, js_val)?;
            }
            Ok(row_obj)
        })?;
    }
    Ok(rows_array)
}

fn build_runtime_first_row(
    env: sys::napi_env,
    result: &RuntimeQueryResult,
    raw: bool,
) -> Result<sys::napi_value> {
    let Some(record) = result.result.records.first() else {
        return create_undefined(env);
    };
    let projected = explicit_projected_columns(result);
    if record.overflow().is_none() {
        if let Some(schema) = record.columnar_schema() {
            let values = record.schema_values();
            if values.len() == schema.len() {
                if let Some(cols) = projected {
                    if let Some(col_indices) = resolve_columnar_indices(schema, cols) {
                        return if raw {
                            let row_arr = create_array(env, col_indices.len())?;
                            for (dst_idx, &src_idx) in col_indices.iter().enumerate() {
                                let js_val = value_to_napi(env, &values[src_idx])?;
                                set_element(env, row_arr, dst_idx, js_val)?;
                            }
                            Ok(row_arr)
                        } else {
                            let row_obj = create_object(env)?;
                            for (col_name, &src_idx) in cols.iter().zip(col_indices.iter()) {
                                let js_key = create_string(env, col_name)?;
                                let js_val = value_to_napi(env, &values[src_idx])?;
                                set_property(env, row_obj, js_key, js_val)?;
                            }
                            Ok(row_obj)
                        };
                    }
                } else {
                    let mut col_order: Vec<usize> = (0..schema.len()).collect();
                    col_order.sort_by(|&a, &b| schema[a].as_ref().cmp(schema[b].as_ref()));
                    let has_duplicate_col = col_order
                        .windows(2)
                        .any(|pair| schema[pair[0]].as_ref() == schema[pair[1]].as_ref());
                    if !has_duplicate_col {
                        return if raw {
                            let row_arr = create_array(env, col_order.len())?;
                            for (dst_idx, &src_idx) in col_order.iter().enumerate() {
                                let js_val = value_to_napi(env, &values[src_idx])?;
                                set_element(env, row_arr, dst_idx, js_val)?;
                            }
                            Ok(row_arr)
                        } else {
                            let row_obj = create_object(env)?;
                            for &src_idx in &col_order {
                                let js_key = create_string(env, schema[src_idx].as_ref())?;
                                let js_val = value_to_napi(env, &values[src_idx])?;
                                set_property(env, row_obj, js_key, js_val)?;
                            }
                            Ok(row_obj)
                        };
                    }
                }
            }
        }
    }
    let use_projected = projected.filter(|cols| cols.iter().any(|col| record.get(col).is_some()));
    let fallback_names;
    let cols: &[String] = match use_projected {
        Some(cols) => cols,
        None => {
            fallback_names = UnifiedRecord::names_of_all(std::slice::from_ref(record));
            &fallback_names
        }
    };
    if raw {
        let row_arr = create_array(env, cols.len())?;
        for (col_idx, col_name) in cols.iter().enumerate() {
            let value = record.get(col_name).unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            set_element(env, row_arr, col_idx, js_val)?;
        }
        Ok(row_arr)
    } else {
        let row_obj = create_object(env)?;
        for col_name in cols {
            let js_key = create_string(env, col_name)?;
            let value = record.get(col_name).unwrap_or(&Value::Null);
            let js_val = value_to_napi(env, value)?;
            set_property(env, row_obj, js_key, js_val)?;
        }
        Ok(row_obj)
    }
}

fn build_runtime_query_result(
    env: sys::napi_env,
    result: &RuntimeQueryResult,
) -> Result<sys::napi_value> {
    let records = &result.result.records;
    if records.is_empty() {
        return build_empty_result(env, result.statement_type, result.affected_rows);
    }
    if let Some(first_schema) = uniform_columnar_schema(records) {
        let mut col_order: Vec<usize> = (0..first_schema.len()).collect();
        col_order.sort_by(|&a, &b| first_schema[a].as_ref().cmp(first_schema[b].as_ref()));
        let has_duplicate_col = col_order
            .windows(2)
            .any(|pair| first_schema[pair[0]].as_ref() == first_schema[pair[1]].as_ref());
        if !has_duplicate_col {
            let js_col_keys =
                create_hoisted_keys(env, col_order.iter().map(|&idx| first_schema[idx].as_ref()))?;
            let columns_array = create_array_from_values(env, &js_col_keys)?;
            let rows_array = create_array(env, records.len())?;
            materialize_rows_batched(env, records, rows_array, |env, record| {
                let row_obj = create_object(env)?;
                let values = record.schema_values();
                for (&js_key, &src_idx) in js_col_keys.iter().zip(col_order.iter()) {
                    let js_val = value_to_napi(env, &values[src_idx])?;
                    set_property(env, row_obj, js_key, js_val)?;
                }
                Ok(row_obj)
            })?;
            return build_result_envelope(
                env,
                result.statement_type,
                result.affected_rows,
                columns_array,
                rows_array,
            );
        }
    }
    let col_names = UnifiedRecord::names_of_all(records);
    let mut key_map: HashMap<&str, sys::napi_value> = HashMap::with_capacity(col_names.len());
    let columns_array = create_array(env, col_names.len())?;
    for (idx, name) in col_names.iter().enumerate() {
        let js_key = create_string(env, name)?;
        set_element(env, columns_array, idx, js_key)?;
        key_map.insert(name.as_str(), js_key);
    }
    let rows_array = create_array(env, records.len())?;
    let mut fields: Vec<(&str, &Value)> = Vec::new();
    materialize_rows_batched(env, records, rows_array, |env, record| {
        fields.clear();
        fields.extend(record.iter_fields().map(|(k, v)| (k.as_ref(), v)));
        fields.sort_by(|a, b| a.0.cmp(b.0));
        let row_obj = create_object(env)?;
        for &(key, value) in &fields {
            let js_key = match key_map.get(key) {
                Some(&cached) => cached,
                None => create_string(env, key)?,
            };
            let js_val = value_to_napi(env, value)?;
            set_property(env, row_obj, js_key, js_val)?;
        }
        Ok(row_obj)
    })?;
    build_result_envelope(
        env,
        result.statement_type,
        result.affected_rows,
        columns_array,
        rows_array,
    )
}

fn uniform_columnar_schema(records: &[UnifiedRecord]) -> Option<&Arc<Vec<Arc<str>>>> {
    let first = records.first()?;
    let schema = first.columnar_schema()?;
    if first.overflow().is_some() || first.schema_values().len() != schema.len() {
        return None;
    }
    for record in &records[1..] {
        if record.overflow().is_some() {
            return None;
        }
        let rec_schema = record.columnar_schema()?;
        if !Arc::ptr_eq(rec_schema, schema) || record.schema_values().len() != schema.len() {
            return None;
        }
    }
    Some(schema)
}

fn build_result_envelope(
    env: sys::napi_env,
    statement: &str,
    affected_rows: u64,
    columns: sys::napi_value,
    rows: sys::napi_value,
) -> Result<sys::napi_value> {
    let envelope = create_object(env)?;
    let js_statement = create_string(env, statement)?;
    #[allow(clippy::cast_precision_loss)]
    let js_affected = create_f64(env, affected_rows as f64)?;
    set_c_named_property(env, envelope, KEY_STATEMENT, js_statement)?;
    set_c_named_property(env, envelope, KEY_AFFECTED, js_affected)?;
    set_c_named_property(env, envelope, KEY_COLUMNS, columns)?;
    set_c_named_property(env, envelope, KEY_ROWS, rows)?;
    Ok(envelope)
}

fn value_to_napi(env: sys::napi_env, value: &Value) -> Result<sys::napi_value> {
    match value {
        Value::Null => create_null(env),
        Value::Boolean(b) => create_bool(env, *b),
        Value::Integer(n) | Value::BigInt(n) | Value::TimestampMs(n) | Value::Duration(n) => {
            i64_to_napi(env, *n)
        }
        Value::UnsignedInteger(n) => u64_to_napi(env, *n),
        Value::Float(f) => create_f64(env, *f),
        Value::Decimal(n) => create_string(env, &Value::Decimal(*n).display_string()),
        Value::DecimalText(s) => create_string(env, s),
        Value::Timestamp(nanos) => {
            #[allow(clippy::cast_precision_loss)]
            let millis = (*nanos / 1_000_000) as f64;
            create_date(env, millis)
        }
        Value::Password(_) | Value::Secret(_) => create_string(env, "***"),
        Value::Text(s) => create_string(env, s),
        Value::Blob(bytes) => create_uint8_array(env, bytes),
        Value::Json(bytes) => json_bytes_to_napi(env, bytes),
        Value::Uuid(bytes) => {
            let formatted = format_uuid_stack(bytes);
            let text = std::str::from_utf8(&formatted)
                .expect("invariant: formatted UUID bytes are valid ASCII");
            create_string(env, text)
        }
        Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => {
            create_string(env, s)
        }
        other => create_string(env, &other.to_string()),
    }
}

#[inline]
fn i64_to_napi(env: sys::napi_env, value: i64) -> Result<sys::napi_value> {
    if let Ok(small) = i32::try_from(value) {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int32(env, small, &mut out) })?;
        Ok(out)
    } else if (-MAX_JS_SAFE_INTEGER_I64..=MAX_JS_SAFE_INTEGER_I64).contains(&value) {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int64(env, value, &mut out) })?;
        Ok(out)
    } else {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_bigint_int64(env, value, &mut out) })?;
        Ok(out)
    }
}

#[inline]
fn u64_to_napi(env: sys::napi_env, value: u64) -> Result<sys::napi_value> {
    if let Ok(small) = i32::try_from(value) {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int32(env, small, &mut out) })?;
        Ok(out)
    } else if value <= MAX_JS_SAFE_INTEGER_U64 {
        let signed = i64::try_from(value).expect("invariant: value <= MAX_JS_SAFE_INTEGER_U64");
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int64(env, signed, &mut out) })?;
        Ok(out)
    } else {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_bigint_uint64(env, value, &mut out) })?;
        Ok(out)
    }
}

fn json_bytes_to_napi(env: sys::napi_env, bytes: &[u8]) -> Result<sys::napi_value> {
    if let Some(body) = document_body_codec::decode_container_to_json(bytes) {
        return json_value_to_napi(env, &body, 0);
    }
    match json::from_slice::<JsonValue>(bytes) {
        Ok(parsed) => json_value_to_napi(env, &parsed, 0),
        Err(_) => {
            let obj = create_object(env)?;
            let code = create_string(env, "INVALID_JSON")?;
            let encoded = create_string(env, &hex::encode(bytes))?;
            set_c_named_property(env, obj, KEY_CODE, code)?;
            set_c_named_property(env, obj, KEY_HEX, encoded)?;
            Ok(obj)
        }
    }
}

fn json_value_to_napi(
    env: sys::napi_env,
    value: &JsonValue,
    depth: usize,
) -> Result<sys::napi_value> {
    if depth >= JSON_BRIDGE_MAX_DEPTH {
        return Err(reddb_error(
            "INTERNAL_ERROR",
            format!("JSON result exceeds maximum nesting depth of {JSON_BRIDGE_MAX_DEPTH}"),
        ));
    }
    match value {
        JsonValue::Null => create_null(env),
        JsonValue::Bool(b) => create_bool(env, *b),
        JsonValue::Integer(n) => i64_to_napi(env, *n),
        JsonValue::Number(n) => create_f64(env, *n),
        JsonValue::Decimal(s) => match s.parse::<f64>() {
            Ok(f) if f.is_finite() => create_f64(env, f),
            _ => create_string(env, s),
        },
        JsonValue::String(s) => create_string(env, s),
        JsonValue::Array(items) => {
            let arr = create_array(env, items.len())?;
            for (index, item) in items.iter().enumerate() {
                let js_item = json_value_to_napi(env, item, depth + 1)?;
                set_element(env, arr, index, js_item)?;
            }
            Ok(arr)
        }
        JsonValue::Object(map) => {
            if map.len() == 1 {
                if let Some(unwrapped) = try_unwrap_tagged_json_envelope(env, map)? {
                    return Ok(unwrapped);
                }
            }
            let obj = create_object(env)?;
            for (key, item) in map {
                let js_key = create_string(env, key)?;
                let js_val = json_value_to_napi(env, item, depth + 1)?;
                set_property(env, obj, js_key, js_val)?;
            }
            Ok(obj)
        }
    }
}

fn try_unwrap_tagged_json_envelope(
    env: sys::napi_env,
    map: &JsonMap<String, JsonValue>,
) -> Result<Option<sys::napi_value>> {
    if let Some(JsonValue::String(encoded)) = map.get("$bytes") {
        if let Some(decoded) = Base64::Standard.decode(encoded) {
            return create_uint8_array(env, &decoded).map(Some);
        }
    }
    if let Some(JsonValue::String(uuid)) = map.get("$uuid") {
        return create_string(env, uuid).map(Some);
    }
    if let Some(JsonValue::String(token)) = map.get("$float") {
        let parsed = match token.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" | "+Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        };
        if let Some(f) = parsed {
            return create_f64(env, f).map(Some);
        }
    }
    if let Some(JsonValue::String(text)) = map.get("$int") {
        if let Ok(n) = text.parse::<i64>() {
            let mut out = ptr::null_mut();
            check_status!(unsafe { sys::napi_create_bigint_int64(env, n, &mut out) })?;
            return Ok(Some(out));
        }
    }
    if let Some(JsonValue::String(text)) = map.get("$uint") {
        if let Ok(n) = text.parse::<u64>() {
            let mut out = ptr::null_mut();
            check_status!(unsafe { sys::napi_create_bigint_uint64(env, n, &mut out) })?;
            return Ok(Some(out));
        }
    }
    if let Some(JsonValue::String(text)) = map.get("$decimal") {
        return create_string(env, text).map(Some);
    }
    if map.contains_key("$number") || map.contains_key("$decimalText") {
        return Err(reddb_error(
            "UNSUPPORTED_EXACT_NUMBER",
            "superseded exact-number envelope",
        ));
    }
    if let Some(raw_ts) = map.get("$ts") {
        let nanos_opt = match raw_ts {
            JsonValue::String(s) => s.parse::<i64>().ok(),
            JsonValue::Integer(n) => Some(*n),
            JsonValue::Number(f) if f.is_finite() =>
            {
                #[allow(clippy::cast_possible_truncation)]
                Some(f.trunc() as i64)
            }
            _ => None,
        };
        if let Some(nanos) = nanos_opt {
            #[allow(clippy::cast_precision_loss)]
            let millis = (nanos / 1_000_000) as f64;
            return create_date(env, millis).map(Some);
        }
    }
    Ok(None)
}

fn format_uuid_stack(bytes: &[u8; 16]) -> [u8; 36] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [b'-'; 36];
    let mut dst = 0;
    for (idx, &byte) in bytes.iter().enumerate() {
        if idx == 4 || idx == 6 || idx == 8 || idx == 10 {
            dst += 1;
        }
        out[dst] = HEX[usize::from(byte >> 4)];
        out[dst + 1] = HEX[usize::from(byte & 0x0f)];
        dst += 2;
    }
    out
}

#[inline]
fn napi_typeof(env: sys::napi_env, val: sys::napi_value) -> Result<ValueType> {
    let mut raw_type = 0;
    check_status!(unsafe { sys::napi_typeof(env, val, &mut raw_type) })?;
    Ok(ValueType::from(raw_type))
}

#[inline]
fn napi_get_bool(env: sys::napi_env, val: sys::napi_value) -> Result<bool> {
    let mut out = false;
    check_status!(unsafe { sys::napi_get_value_bool(env, val, &mut out) })?;
    Ok(out)
}

#[inline]
fn napi_get_f64(env: sys::napi_env, val: sys::napi_value) -> Result<f64> {
    let mut out = 0.0;
    check_status!(unsafe { sys::napi_get_value_double(env, val, &mut out) })?;
    Ok(out)
}

fn decode_text_param(
    env: sys::napi_env,
    val: sys::napi_value,
    budget: &mut Option<&mut usize>,
) -> Result<Value> {
    let mut buf = [0u8; 64];
    let mut copied = 0;
    check_status!(unsafe {
        sys::napi_get_value_string_utf8(env, val, buf.as_mut_ptr().cast(), buf.len(), &mut copied)
    })?;
    if buf.len() - 1 - copied < char::MAX.len_utf8() {
        return Ok(Value::text(napi_get_string_bounded(env, val, budget)?));
    }
    charge_batch_budget(budget, copied)?;
    let text = std::str::from_utf8(&buf[..copied])
        .map_err(|err| reddb_error("INVALID_PARAMS", format!("invalid UTF-8 string: {err}")))?;
    Ok(Value::text_str(text))
}

fn napi_get_string_bounded(
    env: sys::napi_env,
    val: sys::napi_value,
    budget: &mut Option<&mut usize>,
) -> Result<String> {
    let mut byte_len: usize = 0;
    check_status!(unsafe {
        sys::napi_get_value_string_utf8(env, val, ptr::null_mut(), 0, &mut byte_len)
    })?;
    charge_batch_budget(budget, byte_len)?;
    if byte_len == 0 {
        return Ok(String::new());
    }
    let mut buf: Vec<u8> = Vec::with_capacity(byte_len + 1);
    let mut copied: usize = 0;
    check_status!(unsafe {
        sys::napi_get_value_string_utf8(
            env,
            val,
            buf.as_mut_ptr().cast(),
            byte_len + 1,
            &mut copied,
        )
    })?;
    unsafe { buf.set_len(copied) };
    String::from_utf8(buf)
        .map_err(|err| reddb_error("INVALID_PARAMS", format!("invalid UTF-8 string: {err}")))
}

#[inline]
fn create_undefined(env: sys::napi_env) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_get_undefined(env, &mut out) })?;
    Ok(out)
}

#[inline]
fn count_to_js_number(env: sys::napi_env, count: u64) -> Result<sys::napi_value> {
    if let Ok(small) = i32::try_from(count) {
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int32(env, small, &mut out) })?;
        Ok(out)
    } else if count <= MAX_JS_SAFE_INTEGER_U64 {
        let signed = i64::try_from(count).expect("invariant: count <= MAX_JS_SAFE_INTEGER_U64");
        let mut out = ptr::null_mut();
        check_status!(unsafe { sys::napi_create_int64(env, signed, &mut out) })?;
        Ok(out)
    } else {
        #[allow(clippy::cast_precision_loss)]
        create_f64(env, count as f64)
    }
}

#[inline]
fn create_null(env: sys::napi_env) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_get_null(env, &mut out) })?;
    Ok(out)
}

#[inline]
fn create_bool(env: sys::napi_env, value: bool) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_get_boolean(env, value, &mut out) })?;
    Ok(out)
}

#[inline]
fn create_f64(env: sys::napi_env, value: f64) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_create_double(env, value, &mut out) })?;
    Ok(out)
}

#[inline]
fn create_date(env: sys::napi_env, millis: f64) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_create_date(env, millis, &mut out) })?;
    Ok(out)
}

#[inline]
fn create_string(env: sys::napi_env, text: &str) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    let len = isize::try_from(text.len())
        .map_err(|_| reddb_error("INTERNAL_ERROR", "string exceeds N-API length limit"))?;
    check_status!(unsafe {
        sys::napi_create_string_utf8(env, text.as_ptr().cast(), len, &mut out)
    })?;
    Ok(out)
}

#[inline]
fn create_latin1_string(env: sys::napi_env, bytes: &[u8]) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    let len = isize::try_from(bytes.len())
        .map_err(|_| reddb_error("INTERNAL_ERROR", "string exceeds N-API length limit"))?;
    check_status!(unsafe {
        sys::napi_create_string_latin1(env, bytes.as_ptr().cast(), len, &mut out)
    })?;
    Ok(out)
}

#[inline]
fn create_object(env: sys::napi_env) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_create_object(env, &mut out) })?;
    Ok(out)
}

#[inline]
fn create_array(env: sys::napi_env, len: usize) -> Result<sys::napi_value> {
    let mut out = ptr::null_mut();
    check_status!(unsafe { sys::napi_create_array_with_length(env, len, &mut out) })?;
    Ok(out)
}

fn create_hoisted_keys<'a>(
    env: sys::napi_env,
    names: impl ExactSizeIterator<Item = &'a str>,
) -> Result<Vec<sys::napi_value>> {
    let mut keys = Vec::with_capacity(names.len());
    for name in names {
        keys.push(create_string(env, name)?);
    }
    Ok(keys)
}

fn create_array_from_values(
    env: sys::napi_env,
    values: &[sys::napi_value],
) -> Result<sys::napi_value> {
    let arr = create_array(env, values.len())?;
    for (idx, &val) in values.iter().enumerate() {
        set_element(env, arr, idx, val)?;
    }
    Ok(arr)
}

fn create_uint8_array(env: sys::napi_env, bytes: &[u8]) -> Result<sys::napi_value> {
    let mut arraybuffer = ptr::null_mut();
    let mut data = ptr::null_mut();
    check_status!(unsafe {
        sys::napi_create_arraybuffer(env, bytes.len(), &mut data, &mut arraybuffer)
    })?;
    if !bytes.is_empty() {
        assert!(
            !data.is_null(),
            "invariant: non-empty ArrayBuffer has non-null backing memory"
        );
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), data.cast::<u8>(), bytes.len());
        }
    }
    let mut typed_array = ptr::null_mut();
    check_status!(unsafe {
        sys::napi_create_typedarray(
            env,
            sys::TypedarrayType::uint8_array,
            bytes.len(),
            arraybuffer,
            0,
            &mut typed_array,
        )
    })?;
    Ok(typed_array)
}

#[inline]
fn set_element(
    env: sys::napi_env,
    array: sys::napi_value,
    index: usize,
    value: sys::napi_value,
) -> Result<()> {
    let idx = u32::try_from(index)
        .map_err(|_| reddb_error("INTERNAL_ERROR", "array index exceeds u32"))?;
    check_status!(unsafe { sys::napi_set_element(env, array, idx, value) })
}

#[inline]
fn set_property(
    env: sys::napi_env,
    object: sys::napi_value,
    key: sys::napi_value,
    value: sys::napi_value,
) -> Result<()> {
    check_status!(unsafe { sys::napi_set_property(env, object, key, value) })
}

#[inline]
fn set_c_named_property(
    env: sys::napi_env,
    object: sys::napi_value,
    key: &CStr,
    value: sys::napi_value,
) -> Result<()> {
    check_status!(unsafe { sys::napi_set_named_property(env, object, key.as_ptr(), value) })
}

fn js_typeof_name(value_type: ValueType) -> &'static str {
    match value_type {
        ValueType::Undefined => "undefined",
        ValueType::Null => "object",
        ValueType::Boolean => "boolean",
        ValueType::Number => "number",
        ValueType::String => "string",
        ValueType::Symbol => "symbol",
        ValueType::Object => "object",
        ValueType::Function => "function",
        ValueType::External => "object",
        ValueType::BigInt => "bigint",
        ValueType::Unknown => "unknown",
    }
}
