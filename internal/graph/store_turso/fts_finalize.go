package store_turso

import (
	"context"
	"time"
)

// optimizeFTSIndexLocked runs OPTIMIZE INDEX for a native Turso Tantivy FTS
// index after bulk writes or deletes. Callers hold writeMu. Maintenance errors
// are recorded in bulkFinalizeEvent without failing the index build.
func (s *Store) optimizeFTSIndexLocked(indexName, statement string) bulkFinalizeEvent {
	if s.ftsMaintenanceObserver != nil {
		s.ftsMaintenanceObserver(statement, nil)
	}
	started := time.Now()
	_, err := s.execActiveWriteLocked(context.Background(), statement)
	return bulkFinalizeEvent{Stage: "fts_merge", Name: indexName, Elapsed: time.Since(started), Err: err}
}

// FTSSegmentCounts describes physical FTS indexes, not an individual view or
// repository. Zero is a valid empty index; a failed read returns an error.
type FTSSegmentCounts struct {
	Symbols int64
	Content int64
}

// FTSSegments reports index availability in the native Turso FTS schema (1 per
// active Tantivy FTS index in sqlite_schema, 0 if absent). Native Turso exposes
// no SQLite FTS5 *_idx virtual shadow table.
func (s *Store) FTSSegments(ctx context.Context) (FTSSegmentCounts, error) {
	var counts FTSSegmentCounts
	err := s.db.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'idx_symbol_fts'),
		(SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'idx_content_fts')`).Scan(&counts.Symbols, &counts.Content)
	if err != nil {
		return FTSSegmentCounts{}, err
	}
	return counts, nil
}
