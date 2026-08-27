package apperr

import (
	"errors"
	"fmt"
)

// Code is a stable machine-readable failure code used at every service boundary.
type Code string

const (
	InvalidRequest      Code = "INVALID_REQUEST"
	InvalidSignature    Code = "INVALID_SIGNATURE"
	UnsupportedVersion  Code = "UNSUPPORTED_VERSION"
	EpochRegression     Code = "EPOCH_REGRESSION"
	EpochConflict       Code = "EPOCH_CONFLICT"
	IdempotencyConflict Code = "IDEMPOTENCY_CONFLICT"
	DuplicateNotCounted Code = "DUPLICATE_NOT_COUNTED"
	LateAck             Code = "LATE_ACK"
	OptimisticConflict  Code = "OPTIMISTIC_CONFLICT"
	IllegalTransition   Code = "ILLEGAL_TRANSITION"
	ParticipationFrozen Code = "PARTICIPATION_FROZEN"
	StorageFailure      Code = "STORAGE_FAILURE"
	ResultConflict      Code = "RESULT_CONFLICT"
	ResultNotReady      Code = "RESULT_NOT_READY"
	DeviceUnreachable   Code = "DEVICE_UNREACHABLE"
	DeviceRejected      Code = "DEVICE_REJECTED"
	NotFound            Code = "NOT_FOUND"
	StageOrder          Code = "STAGE_ORDER_VIOLATION"
	LeaseBusy           Code = "LEASE_BUSY"
)

// Error carries a stable code while retaining an internal cause for logs/tests.
type Error struct {
	Code    Code
	Message string
	Cause   error
}

func (e *Error) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return string(e.Code)
}

func (e *Error) Unwrap() error { return e.Cause }

// New creates a coded error without exposing implementation details.
func New(code Code, message string) error {
	return &Error{Code: code, Message: message}
}

// Wrap attaches a cause to a stable error code.
func Wrap(code Code, message string, cause error) error {
	return &Error{Code: code, Message: message, Cause: cause}
}

// CodeOf returns the stable code for err, or STORAGE_FAILURE for unknown errors.
func CodeOf(err error) Code {
	if err == nil {
		return ""
	}
	var coded *Error
	if errors.As(err, &coded) {
		return coded.Code
	}
	return StorageFailure
}

// IsCode reports whether an error or a wrapped error has the requested code.
func IsCode(err error, code Code) bool { return CodeOf(err) == code }
