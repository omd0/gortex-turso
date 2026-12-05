package store_turso

import (
	"context"
	"database/sql"
	"encoding/binary"
	"hash/fnv"
	"strconv"
)

// SymbolFTSScoringSnapshot returns global symbol FTS statistics and every
// requested prefix's matching-document count from one transaction.
func (s *Store) SymbolFTSScoringSnapshot(ctx context.Context, prefixes []string) (SymbolFTSStats, map[string]int64, error) {
	if s.coreless() {
		return SymbolFTSStats{}, nil, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SymbolFTSStats{}, nil, err
	}
	return s.symbolFTSScoringSnapshot(ctx, prefixes, s.rowCountersReady.Load())
}

// symbolFTSStatsTx computes corpus row count, token count, and stamp from the
// relational symbol_fts table in the caller's transaction.
func symbolFTSStatsTx(ctx context.Context, tx *sql.Tx) (SymbolFTSStats, error) {
	var stats SymbolFTSStats
	var maxRowID int64
	err := tx.QueryRowContext(ctx, `SELECT
		COUNT(*),
		COALESCE(SUM(CASE WHEN symbol_tokens = '' THEN 0 ELSE LENGTH(symbol_tokens) - LENGTH(REPLACE(symbol_tokens, ' ', '')) + 1 END), 0),
		COALESCE(MAX(rowid), 0)
	FROM symbol_fts`).Scan(&stats.Rows, &stats.Tokens, &maxRowID)
	if err != nil {
		return SymbolFTSStats{}, err
	}
	hash := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(stats.Rows))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(stats.Tokens))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(maxRowID))
	_, _ = hash.Write(buf[:])
	stats.Stamp = strconv.FormatUint(hash.Sum64(), 16)
	return stats, nil
}
