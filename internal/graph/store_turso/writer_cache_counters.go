package store_turso

import (
	"context"
	"sync/atomic"
	"time"
)

type writerCacheCounters struct {
	hits, misses, spills atomic.Int64
	skipped              atomic.Int64
}

var writerCacheTakeWait = 100 * time.Microsecond

var writerTLSSampleWait = time.Second

func (s *Store) installWriterCacheCounters() {
	// Native Turso manages its own buffer pool without SQLite C page-cache counters.
}

func (s *Store) collectWriterCacheCounters() {}

func (s *Store) collectWriterCacheCountersContext(_ context.Context) {}
