// Package tursotest opens raw Turso handles for tests that inspect or seed a
// store file directly, replacing the retired SQLite driver in test code.
package tursotest

import (
	"database/sql"
	"net/url"
	"strings"

	"github.com/zzet/gortex/internal/tursonative"
)

// Open opens a raw single-connection Turso database from a path or a
// file: URI. SQLite-only query options (mode, _pragma, cache) are dropped.
func Open(dsn string) (*sql.DB, error) {
	return tursonative.OpenDB(normalize(dsn), "index_method")
}

func normalize(dsn string) string {
	if dsn == ":memory:" || strings.HasPrefix(dsn, ":memory:") {
		return ":memory:"
	}
	if i := strings.IndexByte(dsn, '?'); i >= 0 {
		dsn = dsn[:i]
	}
	if strings.HasPrefix(dsn, "file:") {
		dsn = strings.TrimPrefix(dsn, "file:")
		dsn = strings.TrimPrefix(dsn, "//")
		if u, err := url.PathUnescape(dsn); err == nil {
			dsn = u
		}
	}
	return dsn
}
