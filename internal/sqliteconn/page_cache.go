package sqliteconn

// PageCacheBytes reports page-cache telemetry when available. Native Turso
// manages its own buffer pool without SQLite C page-cache status counters.
func PageCacheBytes() (current, peak int64) {
	return 0, 0
}
