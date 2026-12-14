#ifndef REDDB_H
#define REDDB_H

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

#define REDDB_ABI_VERSION 1u

typedef enum reddb_status {
    REDDB_OK = 0,
    REDDB_INVALID_ARGUMENT = 1,
    REDDB_OPEN_ERROR = 2,
    REDDB_CALL_ERROR = 3,
    REDDB_INTERNAL_ERROR = 4
} reddb_status;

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
 * Execute one JSON-RPC 2.0 request against the embedded session. Calls on one
 * handle are serialized. The response and error outputs use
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
 * Checkpoint, close, and release a handle. The handle is invalid after this
 * call even when checkpointing reports an error. Callers must ensure no other
 * thread is using the handle concurrently.
 */
REDDB_API reddb_status reddb_close(reddb_handle *handle, char **out_error);

/* Release a string returned through out_response or out_error. NULL is safe. */
REDDB_API void reddb_string_free(char *value);

#ifdef __cplusplus
}
#endif

#endif
