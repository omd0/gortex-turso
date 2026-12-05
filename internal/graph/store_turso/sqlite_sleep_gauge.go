package store_turso

import "sync/atomic"

type sqliteSleepCounters struct {
	busyNanos, busyCalls         atomic.Int64
	walRetryNanos, walRetryCalls atomic.Int64
	maxNanos                     atomic.Int64
	installed                    atomic.Bool
}

var sqliteSleeps sqliteSleepCounters

func installSQLiteSleepGauge() {}

type SQLiteSleepMark struct {
	Installed     bool  `json:"installed"`
	VFSOnly       bool  `json:"vfs_only"`
	BusyNanos     int64 `json:"busy_nanos"`
	BusyCalls     int64 `json:"busy_calls"`
	WALRetryNanos int64 `json:"wal_retry_nanos"`
	WALRetryCalls int64 `json:"wal_retry_calls"`
	MaxNanos      int64 `json:"max_nanos"`
}

func sqliteSleepMark() SQLiteSleepMark {
	return SQLiteSleepMark{
		Installed:     sqliteSleeps.installed.Load(),
		VFSOnly:       true,
		BusyNanos:     sqliteSleeps.busyNanos.Load(),
		BusyCalls:     sqliteSleeps.busyCalls.Load(),
		WALRetryNanos: sqliteSleeps.walRetryNanos.Load(),
		WALRetryCalls: sqliteSleeps.walRetryCalls.Load(),
		MaxNanos:      sqliteSleeps.maxNanos.Load(),
	}
}
