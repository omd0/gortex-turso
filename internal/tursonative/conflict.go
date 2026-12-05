package tursonative

import (
	"errors"
	"strings"

	turso "turso.tech/database/tursogo"
)

// IsMVCCConflict reports whether err is a transient MVCC concurrency,
// snapshot staleness, schema refresh, or lock contention error that can be
// recovered by rolling back and retrying the transaction from the beginning.
//
// Application data/constraint errors (UNIQUE, CHECK, FOREIGN KEY, NOT NULL)
// always return false.
func IsMVCCConflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, turso.ErrTursoConstraint) {
		return false
	}
	if errors.Is(err, turso.ErrTursoBusy) {
		return true
	}
	msg := strings.ToLower(err.Error())
	// Exclude constraint errors before substring checks.
	if strings.Contains(msg, "constraint failed") ||
		strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "foreign key constraint") {
		return false
	}
	return strings.Contains(msg, "write-write conflict") ||
		strings.Contains(msg, "snapshot is stale") ||
		strings.Contains(msg, "commit dependency aborted") ||
		strings.Contains(msg, "schema conflict") ||
		strings.Contains(msg, "database schema changed") ||
		strings.Contains(msg, "transaction terminated") ||
		strings.Contains(msg, "conflict:") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "busy")
}
