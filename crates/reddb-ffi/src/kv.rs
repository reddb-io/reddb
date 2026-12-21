//! Direct typed embedded KV binary C ABI (`reddb_kv_*`).
//!
//! Bypasses SQL string formatting, RQL parsing, JSON-RPC framing, and
//! `RuntimeQueryResult` boxing while routing directly through RedDB's
//! authoritative [`RedDBRuntime::execute_typed_kv_get`],
//! [`RedDBRuntime::execute_typed_kv_put`], and
//! [`RedDBRuntime::execute_typed_kv_delete`] paths:
//! - Strictly excludes `VAULT` and non-`KV` collections with explicit errors.
//! - Preserves full transaction (`BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT` /
//!   `BEGIN READ ONLY`), MVCC snapshot visibility, exact-ms TTL, versioned KV,
//!   and security/scope/audit invariants.
//! - Each [`ReddbKvSlot`] is owned by one caller thread at a time against a
//!   shared [`ReddbHandle`], enabling lock-free concurrent autocommit reads and
//!   group-commit writes across cores.

use std::ffi::{c_char, c_int, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::{Arc, Weak};

use reddb_types::Value;

use crate::prepared::{
    value_as_bool, value_as_double, value_as_int64, value_as_uint64, value_borrowed_bytes,
    value_borrowed_str, value_type_code, ReddbValueType, REDDB_DONE, REDDB_ROW,
};
use crate::{clear_output, ffi_status, write_error, OpenEngine, ReddbHandle, ReddbStatus};

/// Opaque reusable typed KV collection slot owned by one thread/caller at a
/// time. Multiple threads may hold distinct `ReddbKvSlot` handles against one
/// shared `ReddbHandle` and execute concurrently.
#[repr(C)]
pub struct ReddbKvSlot {
    engine: Weak<OpenEngine>,
    collection: String,
    ddl_epoch: u64,
    has_manager: bool,
    token: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Value produced by the most recent `reddb_kv_get` hit (`None` on miss or
    /// before the first `get`).
    current_value: Option<Value>,
}

impl ReddbKvSlot {
    fn open(engine: &Arc<OpenEngine>, collection: &str) -> Result<Self, (ReddbStatus, String)> {
        let (ddl_epoch, has_manager, token) = engine
            .runtime
            .resolve_typed_kv_collection(collection)
            .map_err(|err| (ReddbStatus::CallError, err.to_string()))?;
        Ok(Self {
            engine: Arc::downgrade(engine),
            collection: collection.to_string(),
            ddl_epoch,
            has_manager,
            token: Some(token),
            current_value: None,
        })
    }

    fn upgrade_engine(&self) -> Result<Arc<OpenEngine>, (ReddbStatus, String)> {
        let engine = self.engine.upgrade().ok_or_else(|| {
            (
                ReddbStatus::CallError,
                "embedded database is closed".to_string(),
            )
        })?;
        if engine.is_closed() {
            return Err((
                ReddbStatus::CallError,
                "embedded database is closed".to_string(),
            ));
        }
        Ok(engine)
    }

    fn refresh_token_if_needed(
        &mut self,
        engine: &OpenEngine,
    ) -> Result<(), (ReddbStatus, String)> {
        let current_epoch = engine.runtime.ddl_epoch();
        if self.ddl_epoch != current_epoch || self.token.is_none() || !self.has_manager {
            match engine.runtime.resolve_typed_kv_collection(&self.collection) {
                Ok((epoch, has_manager, token)) => {
                    self.ddl_epoch = epoch;
                    self.has_manager = has_manager;
                    self.token = Some(token);
                }
                Err(err) => {
                    self.token = None;
                    self.has_manager = false;
                    return Err((ReddbStatus::CallError, err.to_string()));
                }
            }
        }
        Ok(())
    }

    fn get(&mut self, key: &str) -> Result<c_int, (ReddbStatus, String)> {
        self.current_value = None;
        let engine = self.upgrade_engine()?;
        self.refresh_token_if_needed(&engine)?;
        let token = self.token.as_ref().map(Arc::clone);
        let collection = self.collection.as_str();

        let run_inline = || -> Result<Option<Value>, (ReddbStatus, String)> {
            let exec = || {
                engine
                    .runtime
                    .execute_typed_kv_get(collection, token.as_deref(), key)
                    .map_err(|err| (ReddbStatus::CallError, err.to_string()))
            };
            if engine.tx_active() {
                engine.with_sql_tx_connection(exec)
            } else {
                exec()
            }
        };

        #[cfg(not(target_family = "wasm"))]
        let found =
            if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
                let engine_cloned = Arc::clone(&engine);
                let col_owned = self.collection.clone();
                let key_owned = key.to_string();
                let token_cloned = token.clone();
                engine
                    .stack_pool
                    .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                        let exec = || {
                            engine_cloned
                                .runtime
                                .execute_typed_kv_get(
                                    &col_owned,
                                    token_cloned.as_deref(),
                                    &key_owned,
                                )
                                .map_err(|err| (ReddbStatus::CallError, err.to_string()))
                        };
                        if engine_cloned.tx_active() {
                            engine_cloned.with_sql_tx_connection(exec)
                        } else {
                            exec()
                        }
                    })
                    .map_err(|err| (ReddbStatus::InternalError, err))??
            } else {
                run_inline()?
            };

        #[cfg(target_family = "wasm")]
        let found = run_inline()?;

        match found {
            Some(val) => {
                self.current_value = Some(val);
                Ok(REDDB_ROW)
            }
            None => Ok(REDDB_DONE),
        }
    }

    fn put(
        &mut self,
        key: &str,
        value: Value,
        ttl_ms: Option<u64>,
    ) -> Result<(), (ReddbStatus, String)> {
        self.current_value = None;
        let engine = self.upgrade_engine()?;
        self.refresh_token_if_needed(&engine)?;
        let token = self.token.as_ref().map(Arc::clone);
        let collection = self.collection.as_str();

        let run_inline = |val: Value| -> Result<bool, (ReddbStatus, String)> {
            let exec = || {
                engine
                    .runtime
                    .execute_typed_kv_put(collection, token.as_deref(), key, val, ttl_ms, false)
                    .map_err(|err| (ReddbStatus::CallError, err.to_string()))
            };
            if engine.tx_active() {
                engine.with_sql_tx_connection(exec)
            } else {
                exec()
            }
        };

        #[cfg(not(target_family = "wasm"))]
        {
            if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
                let engine_cloned = Arc::clone(&engine);
                let col_owned = self.collection.clone();
                let key_owned = key.to_string();
                let token_cloned = token.clone();
                engine
                    .stack_pool
                    .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                        let exec = || {
                            engine_cloned
                                .runtime
                                .execute_typed_kv_put(
                                    &col_owned,
                                    token_cloned.as_deref(),
                                    &key_owned,
                                    value,
                                    ttl_ms,
                                    false,
                                )
                                .map_err(|err| (ReddbStatus::CallError, err.to_string()))
                        };
                        if engine_cloned.tx_active() {
                            engine_cloned.with_sql_tx_connection(exec)
                        } else {
                            exec()
                        }
                    })
                    .map_err(|err| (ReddbStatus::InternalError, err))??;
            } else {
                run_inline(value)?;
            }
        }

        #[cfg(target_family = "wasm")]
        {
            run_inline(value)?;
        }

        engine.mark_dirty();
        if !self.has_manager {
            // Pick up the newly created SegmentManager handle on the next step.
            self.token = None;
        }
        Ok(())
    }

    fn delete(&mut self, key: &str) -> Result<bool, (ReddbStatus, String)> {
        self.current_value = None;
        let engine = self.upgrade_engine()?;
        self.refresh_token_if_needed(&engine)?;
        let token = self.token.as_ref().map(Arc::clone);
        let collection = self.collection.as_str();

        let run_inline = || -> Result<bool, (ReddbStatus, String)> {
            let exec = || {
                engine
                    .runtime
                    .execute_typed_kv_delete(collection, token.as_deref(), key)
                    .map_err(|err| (ReddbStatus::CallError, err.to_string()))
            };
            if engine.tx_active() {
                engine.with_sql_tx_connection(exec)
            } else {
                exec()
            }
        };

        #[cfg(not(target_family = "wasm"))]
        let deleted =
            if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
                let engine_cloned = Arc::clone(&engine);
                let col_owned = self.collection.clone();
                let key_owned = key.to_string();
                let token_cloned = token.clone();
                engine
                    .stack_pool
                    .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                        let exec = || {
                            engine_cloned
                                .runtime
                                .execute_typed_kv_delete(
                                    &col_owned,
                                    token_cloned.as_deref(),
                                    &key_owned,
                                )
                                .map_err(|err| (ReddbStatus::CallError, err.to_string()))
                        };
                        if engine_cloned.tx_active() {
                            engine_cloned.with_sql_tx_connection(exec)
                        } else {
                            exec()
                        }
                    })
                    .map_err(|err| (ReddbStatus::InternalError, err))??
            } else {
                run_inline()?
            };

        #[cfg(target_family = "wasm")]
        let deleted = run_inline()?;

        if deleted {
            engine.mark_dirty();
        }
        Ok(deleted)
    }
}

/// Decode a C UTF-8 string argument where `len == usize::MAX` denotes
/// NUL-terminated input.
unsafe fn read_utf8_arg<'a>(
    ptr: *const c_char,
    len: usize,
    field: &str,
) -> Result<&'a str, (ReddbStatus, String)> {
    if ptr.is_null() {
        if len == 0 {
            return Ok("");
        }
        return Err((
            ReddbStatus::InvalidArgument,
            format!("{field} must not be NULL when len > 0"),
        ));
    }
    if len == usize::MAX {
        // SAFETY: caller passed `SIZE_MAX`, guaranteeing NUL termination.
        unsafe { CStr::from_ptr(ptr) }.to_str().map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                format!("{field} must be valid UTF-8"),
            )
        })
    } else {
        // SAFETY: caller guaranteed `len` readable bytes at `ptr`.
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        std::str::from_utf8(bytes).map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                format!("{field} must be valid UTF-8"),
            )
        })
    }
}

#[inline]
fn normalize_ttl_ms(ttl_ms: u64) -> Option<u64> {
    (ttl_ms > 0).then_some(ttl_ms)
}

// ---------------------------------------------------------------------------
// Additive C ABI Exports (100% backward-compatible with REDDB_ABI_VERSION 1)
// ---------------------------------------------------------------------------

/// Open a reusable typed KV collection slot pinned to `collection`.
///
/// Rejects `VAULT`, `red.config`, system collections, and collections declared
/// with non-`KV` models (`TABLE`, `DOCUMENT`, etc.) with `REDDB_CALL_ERROR`.
///
/// # Safety
///
/// `handle` must be a live handle from `reddb_open`, `collection` a
/// NUL-terminated UTF-8 string, `out_slot` writable, and `out_error` NULL or
/// writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_open(
    handle: *mut ReddbHandle,
    collection: *const c_char,
    out_slot: *mut *mut ReddbKvSlot,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_slot);
    ffi_status(out_error, || {
        if handle.is_null() || collection.is_null() || out_slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle, collection, and out_slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: guaranteed by C ABI contract.
        let handle = unsafe { &*handle };
        // SAFETY: guaranteed by C ABI contract.
        let collection = unsafe { CStr::from_ptr(collection) }
            .to_str()
            .map_err(|_| {
                (
                    ReddbStatus::InvalidArgument,
                    "collection must be valid UTF-8".to_string(),
                )
            })?;
        let engine = handle.get_engine()?;
        let slot = ReddbKvSlot::open(&engine, collection)?;
        // SAFETY: `out_slot` was validated non-null above.
        unsafe { ptr::write(out_slot, Box::into_raw(Box::new(slot))) };
        Ok(())
    }) as c_int
}

/// Look up `key` in `slot`'s KV collection.
///
/// Returns `REDDB_ROW` (`100`) on hit (value readable via `reddb_kv_value_*`),
/// `REDDB_DONE` (`101`) on miss or TTL expiry, or a `ReddbStatus` error code
/// (`1..4`) with optional `*out_error`.
///
/// # Safety
///
/// `slot` must be live; when `key_len == usize::MAX`, `key` must be
/// NUL-terminated; otherwise `key` must point to `key_len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_get(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_error);
    match catch_unwind(AssertUnwindSafe(|| {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).get(key_str) }
    })) {
        Ok(Ok(code)) => code,
        Ok(Err((status, message))) => {
            write_error(out_error, message);
            status as c_int
        }
        Err(_) => {
            write_error(out_error, "panic inside the embedded RedDB ABI");
            ReddbStatus::InternalError as c_int
        }
    }
}

/// Return the [`ReddbValueType`] of the value returned by the most recent
/// `reddb_kv_get` hit on `slot` (or `REDDB_TYPE_NULL` when absent/miss).
///
/// # Safety
///
/// `slot` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_type(slot: *const ReddbKvSlot) -> c_int {
    if slot.is_null() {
        return ReddbValueType::Null as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*slot).current_value.as_ref() }.map_or(ReddbValueType::Null, value_type_code)
        as c_int
}

/// Read the last `reddb_kv_get` value as a boolean (`0` or `1`).
///
/// # Safety
///
/// `slot` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_bool(slot: *const ReddbKvSlot) -> i32 {
    if slot.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*slot).current_value.as_ref() }.map_or(0, value_as_bool)
}

/// Read the last `reddb_kv_get` value as a signed 64-bit integer.
///
/// # Safety
///
/// `slot` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_int64(slot: *const ReddbKvSlot) -> i64 {
    if slot.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*slot).current_value.as_ref() }.map_or(0, value_as_int64)
}

/// Read the last `reddb_kv_get` value as an unsigned 64-bit integer.
///
/// # Safety
///
/// `slot` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_uint64(slot: *const ReddbKvSlot) -> u64 {
    if slot.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*slot).current_value.as_ref() }.map_or(0, value_as_uint64)
}

/// Read the last `reddb_kv_get` value as an IEEE-754 `f64`.
///
/// # Safety
///
/// `slot` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_double(slot: *const ReddbKvSlot) -> f64 {
    if slot.is_null() {
        return 0.0;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*slot).current_value.as_ref() }.map_or(0.0, value_as_double)
}

/// Borrow UTF-8 bytes directly from the last `reddb_kv_get` value with zero
/// allocations. Valid until the next `get`/`put`/`delete`/`close` on `slot`.
///
/// # Safety
///
/// `slot` must be NULL or live; `out_len` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_text(
    slot: *const ReddbKvSlot,
    out_len: *mut usize,
) -> *const c_char {
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, 0) };
    }
    if slot.is_null() {
        return ptr::null();
    }
    // SAFETY: guaranteed by C ABI contract.
    let Some(text) = unsafe { (&*slot).current_value.as_ref() }.and_then(value_borrowed_str) else {
        return ptr::null();
    };
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, text.len()) };
    }
    text.as_ptr().cast::<c_char>()
}

/// Borrow raw bytes directly from the last `reddb_kv_get` value with zero
/// allocations. Valid until the next `get`/`put`/`delete`/`close` on `slot`.
///
/// # Safety
///
/// `slot` must be NULL or live; `out_len` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_value_blob(
    slot: *const ReddbKvSlot,
    out_len: *mut usize,
) -> *const u8 {
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, 0) };
    }
    if slot.is_null() {
        return ptr::null();
    }
    // SAFETY: guaranteed by C ABI contract.
    let Some(bytes) = unsafe { (&*slot).current_value.as_ref() }.and_then(value_borrowed_bytes)
    else {
        return ptr::null();
    };
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, bytes.len()) };
    }
    bytes.as_ptr()
}

/// Write a UTF-8 text value to `key` with optional exact-ms TTL (`0` = no TTL).
///
/// # Safety
///
/// `slot` must be live; `key`/`utf8` must satisfy the UTF-8 slice contract
/// (`SIZE_MAX` for NUL-terminated); `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_text(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    utf8: *const c_char,
    val_len: usize,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: validated above.
        let val_str = unsafe { read_utf8_arg(utf8, val_len, "value") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).put(key_str, Value::text(val_str), normalize_ttl_ms(ttl_ms)) }
    }) as c_int
}

/// Write raw bytes (`BLOB`) to `key` with optional exact-ms TTL (`0` = no TTL).
///
/// # Safety
///
/// `slot` must be live; `bytes` must point to `val_len` readable bytes (or be
/// NULL when `val_len == 0`); `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_blob(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    bytes: *const u8,
    val_len: usize,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        let payload = if bytes.is_null() {
            if val_len == 0 {
                Vec::new()
            } else {
                return Err((
                    ReddbStatus::InvalidArgument,
                    "bytes must not be NULL when val_len > 0".to_string(),
                ));
            }
        } else {
            // SAFETY: caller guaranteed `val_len` readable bytes at `bytes`.
            unsafe { std::slice::from_raw_parts(bytes, val_len) }.to_vec()
        };
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).put(key_str, Value::Blob(payload), normalize_ttl_ms(ttl_ms)) }
    }) as c_int
}

/// Write a signed 64-bit integer to `key` with optional exact-ms TTL (`0` = no TTL).
///
/// # Safety
///
/// `slot` must be live; `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_int64(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    value: i64,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).put(key_str, Value::Integer(value), normalize_ttl_ms(ttl_ms)) }
    }) as c_int
}

/// Write an IEEE-754 `f64` to `key` with optional exact-ms TTL (`0` = no TTL).
///
/// # Safety
///
/// `slot` must be live; `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_double(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    value: f64,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).put(key_str, Value::Float(value), normalize_ttl_ms(ttl_ms)) }
    }) as c_int
}

/// Write a boolean (`0` = false, non-zero = true) to `key` with optional exact-ms TTL.
///
/// # Safety
///
/// `slot` must be live; `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_bool(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    value: i32,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe {
            (&mut *slot).put(
                key_str,
                Value::Boolean(value != 0),
                normalize_ttl_ms(ttl_ms),
            )
        }
    }) as c_int
}

/// Write `NULL` to `key` with optional exact-ms TTL (`0` = no TTL).
///
/// # Safety
///
/// `slot` must be live; `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_put_null(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    ttl_ms: u64,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *slot).put(key_str, Value::Null, normalize_ttl_ms(ttl_ms)) }
    }) as c_int
}

/// Delete `key` from `slot`'s KV collection. When `out_deleted` is non-NULL,
/// writes `1` if the key existed and `0` on miss.
///
/// # Safety
///
/// `slot` must be live; `out_deleted` and `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_delete(
    slot: *mut ReddbKvSlot,
    key: *const c_char,
    key_len: usize,
    out_deleted: *mut i32,
    out_error: *mut *mut c_char,
) -> c_int {
    if !out_deleted.is_null() {
        // SAFETY: caller supplied writable `out_deleted`.
        unsafe { ptr::write(out_deleted, 0) };
    }
    ffi_status(out_error, || {
        if slot.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "slot must not be NULL".to_string(),
            ));
        }
        // SAFETY: validated above.
        let key_str = unsafe { read_utf8_arg(key, key_len, "key") }?;
        // SAFETY: guaranteed by C ABI contract.
        let deleted = unsafe { (&mut *slot).delete(key_str) }?;
        if !out_deleted.is_null() {
            // SAFETY: caller supplied writable `out_deleted`.
            unsafe { ptr::write(out_deleted, i32::from(deleted)) };
        }
        Ok(())
    }) as c_int
}

/// Destroy a typed KV slot handle. Passing NULL is safe.
///
/// # Safety
///
/// `slot` must be NULL or a live pointer returned by `reddb_kv_open`, passed at
/// most once.
#[no_mangle]
pub unsafe extern "C" fn reddb_kv_close(slot: *mut ReddbKvSlot) {
    if !slot.is_null() {
        // SAFETY: ownership transfers back to Rust for destruction.
        drop(unsafe { Box::from_raw(slot) });
    }
}
