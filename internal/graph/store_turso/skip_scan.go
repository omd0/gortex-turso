package store_turso

import (
	"context"
	"database/sql"
	"errors"
)

type rowQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// skipScanStrings performs an iterative loose index scan returning distinct ordered
// non-null strings without using WITH RECURSIVE. firstSQL yields the smallest key
// given baseArgs; nextSQL receives (baseArgs..., prevKey). When maxItems > 0 the
// walk stops once len(out) == maxItems.
func skipScanStrings(ctx context.Context, db rowQueryer, firstSQL, nextSQL string, baseArgs []any, maxItems int) ([]string, error) {
	var out []string
	var cur sql.NullString
	if err := db.QueryRowContext(ctx, firstSQL, baseArgs...).Scan(&cur); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		return nil, err
	}
	for cur.Valid {
		out = append(out, cur.String)
		if maxItems > 0 && len(out) >= maxItems {
			break
		}
		nextArgs := make([]any, 0, len(baseArgs)+1)
		nextArgs = append(nextArgs, baseArgs...)
		nextArgs = append(nextArgs, cur.String)
		cur = sql.NullString{}
		if err := db.QueryRowContext(ctx, nextSQL, nextArgs...).Scan(&cur); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			return out, err
		}
	}
	return out, nil
}

// skipScanInt64s is the int64 counterpart of skipScanStrings.
func skipScanInt64s(ctx context.Context, db rowQueryer, firstSQL, nextSQL string, baseArgs []any, maxItems int) ([]int64, error) {
	var out []int64
	var cur sql.NullInt64
	if err := db.QueryRowContext(ctx, firstSQL, baseArgs...).Scan(&cur); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		return nil, err
	}
	for cur.Valid {
		out = append(out, cur.Int64)
		if maxItems > 0 && len(out) >= maxItems {
			break
		}
		nextArgs := make([]any, 0, len(baseArgs)+1)
		nextArgs = append(nextArgs, baseArgs...)
		nextArgs = append(nextArgs, cur.Int64)
		cur = sql.NullInt64{}
		if err := db.QueryRowContext(ctx, nextSQL, nextArgs...).Scan(&cur); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			return out, err
		}
	}
	return out, nil
}
