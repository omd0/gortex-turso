package store_turso

import (
	"context"
	"errors"
	"strings"

	turso "turso.tech/database/tursogo"
)

// StorageError identifies a failure reported by the persistent graph store.
// It is both returned by checked write capabilities and used as the payload of
// legacy Store-method panics. That distinction lets index/build boundaries
// recover storage failures without swallowing programmer or extractor panics.
type StorageError struct {
	err error
}

func (e *StorageError) Error() string {
	if e == nil || e.err == nil {
		return "store_turso: storage operation failed"
	}
	return "store_turso: " + e.err.Error()
}

func (e *StorageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isSQLiteFullFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, turso.ErrTursoDatabaseFull) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database or disk is full") || strings.Contains(msg, "database is full")
}

func isSQLiteInterrupt(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, turso.ErrTursoInterrupt) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "interrupted")
}

func contextInterrupt(ctx context.Context, err error) error {
	if err == nil || ctx.Err() == nil || !isSQLiteInterrupt(err) {
		return err
	}
	return ctx.Err()
}

func wrapStorageError(err error) error {
	if err == nil {
		return nil
	}
	var wrapped *StorageError
	if errors.As(err, &wrapped) {
		return err
	}
	return &StorageError{err: err}
}

func StorageErrorFromPanic(recovered any) (err error, ok bool) {
	storageErr, ok := recovered.(*StorageError)
	if !ok || storageErr == nil {
		return nil, false
	}
	return storageErr, true
}

// SafeStorageFailureReason returns a bounded, path-free message suitable for
// durable readiness state.
func SafeStorageFailureReason(err error) string {
	var storageErr *StorageError
	if !errors.As(err, &storageErr) {
		return "graph generation build failed; see daemon log"
	}
	switch {
	case errors.Is(storageErr, turso.ErrTursoDatabaseFull):
		return "graph storage volume is full; free disk space and retry"
	case errors.Is(storageErr, turso.ErrTursoCorrupt):
		return "graph storage reported corruption; check the store volume and daemon log"
	case errors.Is(storageErr, turso.ErrTursoReadOnly):
		return "graph storage is read-only; check the store permissions and daemon log"
	default:
		return "graph storage write failed; see daemon log"
	}
}

func isTursoDriverStorageErr(err error) bool {
	return errors.Is(err, turso.ErrTursoDatabaseFull) ||
		errors.Is(err, turso.ErrTursoCorrupt) ||
		errors.Is(err, turso.ErrTursoNotADb) ||
		errors.Is(err, turso.ErrTursoReadOnly) ||
		errors.Is(err, turso.ErrTursoGeneric)
}

func storageFailure(err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err, false
	}
	var storageErr *StorageError
	if errors.As(err, &storageErr) {
		return err, true
	}
	if isTursoDriverStorageErr(err) {
		return wrapStorageError(err), true
	}
	return err, false
}

func storageFailureReason(err error) (string, bool) {
	classified, ok := storageFailure(err)
	if !ok {
		return "", false
	}
	return SafeStorageFailureReason(classified), true
}
