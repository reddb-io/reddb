package reddb

import (
	"errors"
	"fmt"
)

type ErrorCode string

const (
	CodeUnsupportedScheme ErrorCode = "UNSUPPORTED_SCHEME"
	CodeUnsupportedProto ErrorCode = "UNSUPPORTED_PROTO"
	CodeUnparseableURI ErrorCode = "UNPARSEABLE_URI"
	CodeEmbeddedUnsupported ErrorCode = "EMBEDDED_UNSUPPORTED"
	CodeNetwork ErrorCode = "NETWORK"
	CodeProtocol ErrorCode = "PROTOCOL"
	CodeAuthRefused ErrorCode = "AUTH_REFUSED"
	CodeEngine ErrorCode = "ENGINE"
	CodeFrameTooLarge ErrorCode = "FRAME_TOO_LARGE"
	CodeCompressedButNoZstd ErrorCode = "COMPRESSED_BUT_NO_ZSTD"
	CodeNotFound ErrorCode = "NOT_FOUND"
	CodeClosed ErrorCode = "CLOSED"
	CodeParamsUnsupported ErrorCode = "PARAMS_UNSUPPORTED"
	CodeInvalidArgument ErrorCode = "INVALID_ARGUMENT"
	CodeInvalidResponse ErrorCode = "INVALID_RESPONSE"
	CodeQueueHandlerTimeout ErrorCode = "QUEUE_HANDLER_TIMEOUT"
	CodeReadOnly ErrorCode = "READ_ONLY"
	CodeMoved ErrorCode = "MOVED"
)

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

func NewError(code ErrorCode, msg string) *Error {
	return &Error{Code: code, Message: msg}
}

func WrapError(code ErrorCode, msg string, err error) *Error {
	return &Error{Code: code, Message: msg, Wrapped: err}
}

func IsCode(err error, code ErrorCode) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Code == code
	}
	return false
}
