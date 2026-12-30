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

REDDB_API uint32_t reddb_abi_version(void);

REDDB_API reddb_status reddb_open(
    const char *path,
    reddb_handle **out_handle,
    char **out_error
);

REDDB_API reddb_status reddb_call(
    reddb_handle *handle,
    const char *request,
    char **out_response,
    char **out_error
);

REDDB_API reddb_status reddb_invoke(
    reddb_handle *handle,
    const char *method,
    const char *params_json,
    char **out_result,
    char **out_error
);

REDDB_API reddb_status reddb_exec(
    reddb_handle *handle,
    const char *sql,
    uint64_t *out_affected_rows,
    char **out_error
);

REDDB_API reddb_status reddb_prepare(
    reddb_handle *handle,
    const char *sql,
    reddb_stmt **out_stmt,
    char **out_error
);

REDDB_API uint32_t reddb_stmt_param_count(const reddb_stmt *stmt);

REDDB_API reddb_status reddb_stmt_reset(reddb_stmt *stmt);

REDDB_API reddb_status reddb_stmt_clear_bindings(reddb_stmt *stmt);

REDDB_API reddb_status reddb_stmt_bind_null(reddb_stmt *stmt, uint32_t index);
REDDB_API reddb_status reddb_stmt_bind_bool(reddb_stmt *stmt, uint32_t index, int32_t value);
REDDB_API reddb_status reddb_stmt_bind_int64(reddb_stmt *stmt, uint32_t index, int64_t value);
REDDB_API reddb_status reddb_stmt_bind_uint64(reddb_stmt *stmt, uint32_t index, uint64_t value);
REDDB_API reddb_status reddb_stmt_bind_double(reddb_stmt *stmt, uint32_t index, double value);

REDDB_API reddb_status reddb_stmt_bind_text(
    reddb_stmt *stmt,
    uint32_t index,
    const char *utf8,
    size_t len
);

REDDB_API reddb_status reddb_stmt_bind_blob(
    reddb_stmt *stmt,
    uint32_t index,
    const uint8_t *bytes,
    size_t len
);

REDDB_API int32_t reddb_stmt_step(reddb_stmt *stmt, char **out_error);

REDDB_API uint64_t reddb_stmt_affected_rows(const reddb_stmt *stmt);

REDDB_API uint32_t reddb_stmt_column_count(const reddb_stmt *stmt);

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

REDDB_API const char *reddb_stmt_column_text(
    const reddb_stmt *stmt,
    uint32_t col_index,
    size_t *out_len
);

REDDB_API const uint8_t *reddb_stmt_column_blob(
    const reddb_stmt *stmt,
    uint32_t col_index,
    size_t *out_len
);

REDDB_API void reddb_stmt_finalize(reddb_stmt *stmt);

REDDB_API reddb_status reddb_kv_open(
    reddb_handle *handle,
    const char *collection,
    reddb_kv_slot **out_slot,
    char **out_error
);

REDDB_API int32_t reddb_kv_get(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    char **out_error
);

REDDB_API reddb_value_type reddb_kv_value_type(const reddb_kv_slot *slot);
REDDB_API int32_t reddb_kv_value_bool(const reddb_kv_slot *slot);
REDDB_API int64_t reddb_kv_value_int64(const reddb_kv_slot *slot);
REDDB_API uint64_t reddb_kv_value_uint64(const reddb_kv_slot *slot);
REDDB_API double reddb_kv_value_double(const reddb_kv_slot *slot);

REDDB_API const char *reddb_kv_value_text(const reddb_kv_slot *slot, size_t *out_len);
REDDB_API const uint8_t *reddb_kv_value_blob(const reddb_kv_slot *slot, size_t *out_len);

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

REDDB_API reddb_status reddb_kv_delete(
    reddb_kv_slot *slot,
    const char *key,
    size_t key_len,
    int32_t *out_deleted,
    char **out_error
);

REDDB_API void reddb_kv_close(reddb_kv_slot *slot);

REDDB_API reddb_status reddb_close(reddb_handle *handle, char **out_error);

REDDB_API void reddb_string_free(char *value);

#ifdef __cplusplus
}
#endif

#endif
