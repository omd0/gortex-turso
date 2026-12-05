// Package sqliteconn configures database connections using the native Turso driver.
package sqliteconn

import (
	"database/sql"
	"database/sql/driver"

	"github.com/zzet/gortex/internal/tursonative"
	turso "turso.tech/database/tursogo"
)

// Open opens a Turso database handle after ensuring the native FTS library is loaded.
func Open(dsn string) (*sql.DB, error) {
	if err := tursonative.Initialize(); err != nil {
		return nil, err
	}
	return sql.Open("turso", dsn)
}

// NewConnector returns a Turso driver.Connector after verifying native initialization.
func NewConnector(dsn string) (driver.Connector, error) {
	if err := tursonative.Initialize(); err != nil {
		return nil, err
	}
	return turso.NewConnector(dsn)
}
