#ifndef REDDB_H
#define REDDB_H

#include <stddef.h>
#include <stdint.h>

#if defined(_WIN32) && !defined(REDDB_STATIC)
#if defined(REDDB_BUILD)
#define REDDB_API __declspec(dllexport)
#else
#define REDDB_API __declspec(dllimport)
#endif
#else
#define REDDB_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct reddb_handle reddb_handle;
typedef struct reddb_stmt reddb_stmt;
typedef struct reddb_kv_slot reddb_kv_slot;

#define REDDB_ABI_VERSION 1u

/* Step return codes for reddb_stmt_step (additive alongside reddb_status). */
#define REDDB_ROW 100
#define REDDB_DONE 101

typedef enum reddb_status {
    REDDB_OK = 0,
    REDDB_INVALID_ARGUMENT = 1,
    REDDB_OPEN_ERROR = 2,
    REDDB_CALL_ERROR = 3,
    REDDB_INTERNAL_ERROR = 4
} reddb_status;

typedef enum reddb_value_type {
    REDDB_TYPE_NULL = 0,
    REDDB_TYPE_BOOL = 1,
    REDDB_TYPE_INT64 = 2,
    REDDB_TYPE_UINT64 = 3,
    REDDB_TYPE_FLOAT64 = 4,
    REDDB_TYPE_TEXT = 5,
    REDDB_TYPE_BLOB = 6
} reddb_value_type;

/* Returns REDDB_ABI_VERSION for a compatible library. */
REDDB_API uint32_t reddb_abi_version(void);

/*
 * Open an in-process engine. A NULL or empty UTF-8 path creates a RAM-backed
 * database. The exact string "tmp://" creates a temporary .rdb file.
 * Every other path names the durable .rdb file.
 *
 * On success, *out_handle is owned by the caller and must be passed exactly
 * once to reddb_close. On failure, *out_error is either NULL or an allocated
 * UTF-8 string that must be released with reddb_string_free.
 */
REDDB_API reddb_status reddb_open(
    const char *path,
    reddb_handle **out_handle,
    char **out_error
);

/*
 * Execute one JSON-RPC 2.0 request against the embedded session. Stateless
 * autocommit requests (`query`, `prepare`, `execute_prepared`, `insert`,
 * `bulk_insert`, `get`, `delete`, `version`, `health`) execute concurrently
 * across caller threads; stateful transaction and cursor requests are
 * serialized on the session. The response and error outputs use
 * reddb_string_free. A successful "close" RPC checkpoints and closes the
 * engine, but the handle itself must still be released with reddb_close.
 */
REDDB_API reddb_status reddb_call(
    reddb_handle *handle,
    const char *request,
    char **out_response,
    char **out_error
);

/*
 * Invoke one RPC method without making the language binding unwrap JSON-RPC.
 * params_json must be one valid JSON value (normally an object). On success,
 * out_result contains the compact JSON value from the response's `result`.
 * A JSON-RPC application error returns REDDB_CALL_ERROR and places the compact
 * error object (including its stable code) in out_error.
 */
REDDB_API reddb_status reddb_invoke(
    reddb_handle *handle,
    const char *method,
    const char *params_json,
    char **out_result,
    char **out_error
);

/*
 * Execute one SQL statement directly without JSON-RPC framing or result
 * serialization (ideal for DDL, DML, BEGIN/COMMIT/ROLLBACK, and batch writes).
 * out_affected_rows and out_error may be NULL. Concurrent autocommit calls on
 * one handle execute in parallel across cores.
 */
REDDB_API reddb_status reddb_exec(
    reddb_handle *handle,
    const char *sql,
    uint64_t *out_affected_rows,
    char **out_error
);

/*
 * Prepare a parameterized SQL statement (`$1..$N`, `?`, `?1..`, or zero
 * parameters) for repeated binary execution without JSON parsing/formatting.
 *
 * Each reddb_stmt owns its own parameter bindings and result cursor, so
 * multiple threads may hold separate reddb_stmt instances against one shared
 * reddb_handle and execute concurrently across cores. Every statement must be
 * released with reddb_stmt_finalize before reddb_close.
 */
REDDB_API reddb_status reddb_prepare(
    reddb_handle *handle,
    const char *sql,
    reddb_stmt **out_stmt,
    char **out_error
);

/* Number of positional bind parameters expected by stmt (0 when none). */
REDDB_API uint32_t reddb_stmt_param_count(const reddb_stmt *stmt);

/* Reset row cursor so stmt can be rebound and stepped again (retains bindings). */
REDDB_API reddb_status reddb_stmt_reset(reddb_stmt *stmt);

/* Clear all bound parameter values back to NULL. */
REDDB_API reddb_status reddb_stmt_clear_bindings(reddb_stmt *stmt);

/* Typed parameter binders (1-based index, matching $1..$N and SQLite). */
REDDB_API reddb_status reddb_stmt_bind_null(reddb_stmt *stmt, uint32_t index);
REDDB_API reddb_status reddb_stmt_bind_bool(reddb_stmt *stmt, uint32_t index, int32_t value);
REDDB_API reddb_status reddb_stmt_bind_int64(reddb_stmt *stmt, uint32_t index, int64_t value);
REDDB_API reddb_status reddb_stmt_bind_uint64(reddb_stmt *stmt, uint32_t index, uint64_t value);
REDDB_API reddb_status reddb_stmt_bind_double(reddb_stmt *stmt, uint32_t index, double value);

/*
 * Bind UTF-8 text. If len == (size_t)-1, utf8 is treated as NUL-terminated.
 * Passing utf8 == NULL with len == 0 binds an empty string.
 */
REDDB_API reddb_status reddb_stmt_bind_text(
    reddb_stmt *stmt,
    uint32_t index,
    const char *utf8,
    size_t len
);

/* Bind raw binary bytes. Passing bytes == NULL with len == 0 binds an empty blob. */
REDDB_API reddb_status reddb_stmt_bind_blob(
    reddb_stmt *stmt,
    uint32_t index,
    const uint8_t *bytes,
    size_t len
);

/*
 * Execute (on first step after prepare/reset) or advance to the next row.
 * Returns REDDB_ROW (100) when a row is ready, REDDB_DONE (101) when finished,
 * or a reddb_status error code (1..4) with optional *out_error.
 */
REDDB_API int32_t reddb_stmt_step(reddb_stmt *stmt, char **out_error);

/* Affected row count from the most recent execution of stmt. */
REDDB_API uint64_t reddb_stmt_affected_rows(const reddb_stmt *stmt);

/* Column accessors for the current row (0-based col_index, valid while REDDB_ROW). */
REDDB_API uint32_t reddb_stmt_column_count(const reddb_stmt *stmt);

/*
 * Borrow column name bytes (NOT guaranteed NUL-terminated; length in *out_len).
 * Pointer stays valid until the next reddb_stmt_step / reset / finalize.
 */
REDDB_API const char *reddb_stmt_column_name(
    const reddb_stmt *stmt,
    uint32_t col_index,
    size_t *out_len
);

REDDB_API reddb_value_type reddb_stmt_column_type(const reddb_stmt *stmt, uint32_t col_index);
REDDB_API int32_t reddb_stmt_column_bool(const reddb_stmt *stmt, uint32_t col_index);
REDDB_API int64_t reddb_stmt_column_int64(const reddb_stmt *stmt, uint32_t col_index);
REDDB_API uint64_t reddb_stmt_column_uint64(const reddb_stmt *stmt, uint32_t col_index);
REDDB_API double reddb_stmt_column_double(const reddb_stmt *stmt, uint32_t col_index);

/*
 * Borrow UTF-8 bytes directly from the current row without copying or
 * allocating (NOT guaranteed NUL-terminated; exact byte length in *out_len).
 * Pointer stays valid until the next reddb_stmt_step / reset / finalize.
 * Returns NULL when the column is NULL or out of range.
 */
REDDB_API const char *reddb_stmt_column_text(
    const reddb_stmt *stmt,
    uint32_t col_index,
    size_t *out_len
);

/*
 * Borrow raw bytes directly from a BLOB/JSON/UUID/TEXT column without copying.
 * Pointer stays valid until the next reddb_stmt_step / reset / finalize.
 */
REDDB_API const uint8_t *reddb_stmt_column_blob(
    const reddb_stmt *stmt,
    uint32_t col_index,
    size_t *out_len
);

/* Destroy a prepared statement. NULL is safe. */
REDDB_API void reddb_stmt_finalize(reddb_stmt *stmt);

/*
 * Open a reusable typed KV slot pinned to one non-vault KV collection.
 * Rejects VAULT, red.config, system collections, and collections declared with
 * non-KV models (TABLE, DOCUMENT, etc.) with REDDB_CALL_ERROR.
 *
 * Each reddb_kv_slot is owned by one caller thread at a time; multiple threads
 * may hold separate slots against one shared reddb_handle and execute
 * concurrently. Every slot must be released with reddb_kv_close before
 * reddb_close.
 */
REDDB_API reddb_status reddb_kv_open(
    reddb_handle *handle,
    const char *collection,
    reddb_kv_slot **out_slot,
    char **out_error
);

/*
 * Look up a key in slot's KV collection.
 * Returns REDDB_ROW (100) on hit (value readable via reddb_kv_value_*),
 * REDDB_DONE (101) on miss or TTL expiry, or a reddb_status error code (1..4).
 * If key_len == (size_t)-1, key is treated as NUL-terminated UTF-8.
 */
REDDB_API int32_t reddb_kv_get(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    char **out_error
);

/* Typed value accessors for the most recent REDDB_ROW hit on slot. */
REDDB_API reddb_value_type reddb_kv_value_type(const reddb_kv_slot *slot);
REDDB_API int32_t reddb_kv_value_bool(const reddb_kv_slot *slot);
REDDB_API int64_t reddb_kv_value_int64(const reddb_kv_slot *slot);
REDDB_API uint64_t reddb_kv_value_uint64(const reddb_kv_slot *slot);
REDDB_API double reddb_kv_value_double(const reddb_kv_slot *slot);

/*
 * Borrow UTF-8 text or raw bytes directly from the last reddb_kv_get hit
 * without copying or allocating (NOT guaranteed NUL-terminated; exact byte
 * length in *out_len). Valid until the next get/put/delete/close on slot.
 */
REDDB_API const char *reddb_kv_value_text(const reddb_kv_slot *slot, size_t *out_len);
REDDB_API const uint8_t *reddb_kv_value_blob(const reddb_kv_slot *slot, size_t *out_len);

/*
 * Typed KV writes through the authoritative MVCC/TTL/WAL path.
 * ttl_ms == 0 stores without expiration; ttl_ms > 0 sets an exact-ms TTL.
 * If key_len or val_len == (size_t)-1, the corresponding UTF-8 pointer is
 * treated as NUL-terminated.
 */
REDDB_API reddb_status reddb_kv_put_text(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    const char *utf8,
    size_t val_len,
    uint64_t ttl_ms,
    char **out_error
);
REDDB_API reddb_status reddb_kv_put_blob(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    const uint8_t *bytes,
    size_t val_len,
    uint64_t ttl_ms,
    char **out_error
);
REDDB_API reddb_status reddb_kv_put_int64(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    int64_t value,
    uint64_t ttl_ms,
    char **out_error
);
REDDB_API reddb_status reddb_kv_put_double(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    double value,
    uint64_t ttl_ms,
    char **out_error
);
REDDB_API reddb_status reddb_kv_put_bool(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    int32_t value,
    uint64_t ttl_ms,
    char **out_error
);
REDDB_API reddb_status reddb_kv_put_null(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    uint64_t ttl_ms,
    char **out_error
);

/*
 * Delete a key from slot's KV collection. When out_deleted is non-NULL,
 * writes 1 if the key existed and 0 on miss.
 */
REDDB_API reddb_status reddb_kv_delete(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    int32_t *out_deleted,
    char **out_error
);

/* Destroy a typed KV slot. NULL is safe. */
REDDB_API void reddb_kv_close(reddb_kv_slot *slot);

/*
 * Checkpoint (when dirty), close, and release a handle. The handle is invalid
 * after this call even when checkpointing reports an error. Callers must ensure
 * no other thread is using the handle concurrently.
 */
REDDB_API reddb_status reddb_close(reddb_handle *handle, char **out_error);

/* Release a string returned through out_response or out_error. NULL is safe. */
REDDB_API void reddb_string_free(char *value);

#ifdef __cplusplus
}
#endif

#endif
