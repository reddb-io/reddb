// Package reddb provides a Go driver for RedDB that speaks RedWire (binary
// TCP) and the HTTP REST surface. Errors are typed so callers can switch on
// them without parsing strings.
package reddb

import (
	"errors"
	"fmt"
)

// ErrorCode classifies driver-level failures so application code can react
// without inspecting message text.
type ErrorCode string

const (
	// CodeUnsupportedScheme — URI scheme isn't one this driver understands.
	CodeUnsupportedScheme ErrorCode = "UNSUPPORTED_SCHEME"
	// CodeUnsupportedProto — `proto=` query parameter unknown.
	CodeUnsupportedProto ErrorCode = "UNSUPPORTED_PROTO"
	// CodeUnparseableURI — URL parser refused the input.
	CodeUnparseableURI ErrorCode = "UNPARSEABLE_URI"
	// CodeEmbeddedUnsupported — the native embedded library is unavailable or incompatible.
	CodeEmbeddedUnsupported ErrorCode = "EMBEDDED_UNSUPPORTED"
	// CodeNetwork — TCP / TLS / DNS error.
	CodeNetwork ErrorCode = "NETWORK"
	// CodeProtocol — wire protocol violation (bad frame, missing field, etc).
	CodeProtocol ErrorCode = "PROTOCOL"
	// CodeAuthRefused — handshake / login rejected the credentials.
	CodeAuthRefused ErrorCode = "AUTH_REFUSED"
	// CodeEngine — server returned an error envelope.
	CodeEngine ErrorCode = "ENGINE"
	// CodeFrameTooLarge — encoded frame > MAX_FRAME_SIZE.
	CodeFrameTooLarge ErrorCode = "FRAME_TOO_LARGE"
	// CodeCompressedButNoZstd — peer sent a COMPRESSED frame but the local zstd
	// codec isn't initialised.
	CodeCompressedButNoZstd ErrorCode = "COMPRESSED_BUT_NO_ZSTD"
	// CodeNotFound — server replied 404 / `Get` came back empty.
	CodeNotFound ErrorCode = "NOT_FOUND"
	// CodeClosed — operation attempted on a closed connection.
	CodeClosed ErrorCode = "CLOSED"
	// CodeParamsUnsupported — a parameterized query was issued but the server
	// did not advertise FEATURE_PARAMS (mirrors JS `PARAMS_UNSUPPORTED`).
	CodeParamsUnsupported ErrorCode = "PARAMS_UNSUPPORTED"
	// CodeInvalidArgument — helper input failed local validation before any
	// transport call (SDK Helper Spec ``INVALID_ARGUMENT``).
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	// CodeInvalidResponse — server returned a payload the helper cannot
	// reconcile with the SDK Helper Spec envelopes.
	CodeInvalidResponse ErrorCode = "INVALID_RESPONSE"
	// CodeQueueHandlerTimeout — a queue handler exceeded its cooperative deadline.
	CodeQueueHandlerTimeout ErrorCode = "QUEUE_HANDLER_TIMEOUT"
	// CodeReadOnly — a write operation or primary fallback was rejected by a
	// read-only connection or server session.
	CodeReadOnly ErrorCode = "READ_ONLY"
	// CodeMoved — a sharded node redirected the request to another range owner.
	CodeMoved ErrorCode = "MOVED"
)

// Error is the typed error returned across the driver surface.
type Error struct {
	Code    ErrorCode
	Message string
	Wrapped error
}

func (e *Error) Error() string {
	if e.Wrapped != nil {
		return fmt.Sprintf("reddb: %s: %s: %v", e.Code, e.Message, e.Wrapped)
	}
	return fmt.Sprintf("reddb: %s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.Wrapped }

// NewError constructs a typed error.
func NewError(code ErrorCode, msg string) *Error {
	return &Error{Code: code, Message: msg}
}

// WrapError pairs a wrapped cause with a typed code.
func WrapError(code ErrorCode, msg string, err error) *Error {
	return &Error{Code: code, Message: msg, Wrapped: err}
}

// IsCode reports whether err (or any error it wraps) carries the given code.
func IsCode(err error, code ErrorCode) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Code == code
	}
	return false
}
