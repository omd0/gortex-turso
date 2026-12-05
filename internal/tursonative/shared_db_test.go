package tursonative

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	turso "turso.tech/database/tursogo"
)

func TestSharedDB_MVCCConcurrentWritesAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name string
		path func(t *testing.T) string
	}{
		{
			name: "file",
			path: func(t *testing.T) string { return filepath.Join(t.TempDir(), "shared.turso") },
		},
		{
			name: "memory",
			path: func(t *testing.T) string { return ":memory:" },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.path(t)
			sdb, err := OpenSharedDB(path, "index_method",
				WithBusyTimeout(5000),
				WithInitPragmas("PRAGMA foreign_keys = ON"),
			)
			require.NoError(t, err)

			db := sdb.OpenSQLDB(8, 4)
			_, err = db.Exec(`CREATE TABLE items (id TEXT PRIMARY KEY, val INTEGER NOT NULL)`)
			require.NoError(t, err)

			var mode string
			require.NoError(t, db.QueryRow(`PRAGMA journal_mode = 'mvcc'`).Scan(&mode))
			require.Equal(t, "mvcc", mode)

			ctx := context.Background()
			// Hold two BEGIN CONCURRENT transactions open simultaneously and commit disjoint rows.
			c1, err := db.Conn(ctx)
			require.NoError(t, err)
			c2, err := db.Conn(ctx)
			require.NoError(t, err)

			tx1, err := c1.BeginTx(WithConcurrentTx(ctx), nil)
			require.NoError(t, err)
			tx2, err := c2.BeginTx(WithConcurrentTx(ctx), nil)
			require.NoError(t, err)

			_, err = tx1.Exec(`INSERT INTO items (id, val) VALUES ('k1', 10)`)
			require.NoError(t, err)
			_, err = tx2.Exec(`INSERT INTO items (id, val) VALUES ('k2', 20)`)
			require.NoError(t, err)

			require.NoError(t, tx1.Commit())
			require.NoError(t, tx2.Commit())
			require.NoError(t, c1.Close())
			require.NoError(t, c2.Close())

			// Fan out concurrent writers across distinct keys.
			const workers = 6
			const perWorker = 25
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						var lastErr error
						for attempt := 0; attempt < 20; attempt++ {
							tx, bErr := db.BeginTx(WithConcurrentTx(ctx), nil)
							if bErr != nil {
								lastErr = bErr
								if IsMVCCConflict(bErr) {
									time.Sleep(time.Millisecond)
									continue
								}
								break
							}
							_, eErr := tx.Exec(`INSERT OR REPLACE INTO items (id, val) VALUES (?, ?)`,
								fmt.Sprintf("w%d-%d", worker, i), worker*1000+i)
							if eErr != nil {
								_ = tx.Rollback()
								lastErr = eErr
								if IsMVCCConflict(eErr) {
									time.Sleep(time.Millisecond)
									continue
								}
								break
							}
							cErr := tx.Commit()
							if cErr == nil {
								lastErr = nil
								break
							}
							_ = tx.Rollback()
							lastErr = cErr
							if IsMVCCConflict(cErr) {
								time.Sleep(time.Millisecond)
								continue
							}
							break
						}
						if lastErr != nil {
							errCh <- lastErr
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for wErr := range errCh {
				require.NoError(t, wErr)
			}

			var count int
			require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count))
			require.Equal(t, 2+workers*perWorker, count)

			require.NoError(t, db.Close())
			require.NoError(t, sdb.Close())

			if path != ":memory:" {
				reopened, err := OpenSharedDB(path, "index_method")
				require.NoError(t, err)
				defer func() { _ = reopened.Close() }()
				rdb := reopened.OpenSQLDB(4, 2)
				defer func() { _ = rdb.Close() }()

				var reopenedMode string
				require.NoError(t, rdb.QueryRow(`PRAGMA journal_mode`).Scan(&reopenedMode))
				require.Equal(t, "mvcc", reopenedMode)

				var reopenedCount int
				require.NoError(t, rdb.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&reopenedCount))
				require.Equal(t, 2+workers*perWorker, reopenedCount)
			}
		})
	}
}

func TestSharedDB_WriteWriteConflictAndPoolHygiene(t *testing.T) {
	path := filepath.Join(t.TempDir(), "conflict.turso")
	sdb, err := OpenSharedDB(path, "index_method", WithBusyTimeout(500))
	require.NoError(t, err)
	defer func() { _ = sdb.Close() }()

	db := sdb.OpenSQLDB(4, 4)
	defer func() { _ = db.Close() }()

	_, err = db.Exec(`CREATE TABLE counters (id TEXT PRIMARY KEY, val INTEGER NOT NULL)`)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO counters (id, val) VALUES ('hot', 0)`)
	require.NoError(t, err)

	var mode string
	require.NoError(t, db.QueryRow(`PRAGMA journal_mode = 'mvcc'`).Scan(&mode))
	require.Equal(t, "mvcc", mode)

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	require.NoError(t, err)
	c2, err := db.Conn(ctx)
	require.NoError(t, err)

	tx1, err := c1.BeginTx(WithConcurrentTx(ctx), nil)
	require.NoError(t, err)
	tx2, err := c2.BeginTx(WithConcurrentTx(ctx), nil)
	require.NoError(t, err)

	_, err = tx1.Exec(`UPDATE counters SET val = val + 1 WHERE id = 'hot'`)
	require.NoError(t, err)
	require.NoError(t, tx1.Commit())

	// tx2 started before tx1 committed and writes the same row -> conflict.
	_, err = tx2.Exec(`UPDATE counters SET val = val + 1 WHERE id = 'hot'`)
	if err == nil {
		err = tx2.Commit()
	}
	require.Error(t, err)
	require.True(t, IsMVCCConflict(err), "expected IsMVCCConflict=true for %v", err)
	require.NoError(t, tx2.Rollback())

	// Returning both connections to the pool must leave them clean and usable.
	require.NoError(t, c1.Close())
	require.NoError(t, c2.Close())

	// Now contend across goroutines on the same key with retry and verify zero lost updates or leaked transactions.
	const writers = 4
	const rounds = 20
	var conflicts atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				var lastErr error
				for attempt := 0; attempt < 200; attempt++ {
					tx, bErr := db.BeginTx(WithConcurrentTx(ctx), nil)
					if bErr != nil {
						lastErr = bErr
						if IsMVCCConflict(bErr) {
							conflicts.Add(1)
							time.Sleep(time.Millisecond)
							continue
						}
						break
					}
					_, eErr := tx.Exec(`UPDATE counters SET val = val + 1 WHERE id = 'hot'`)
					if eErr != nil {
						_ = tx.Rollback()
						lastErr = eErr
						if IsMVCCConflict(eErr) {
							conflicts.Add(1)
							time.Sleep(time.Millisecond)
							continue
						}
						break
					}
					cErr := tx.Commit()
					if cErr == nil {
						lastErr = nil
						break
					}
					_ = tx.Rollback()
					lastErr = cErr
					if IsMVCCConflict(cErr) {
						conflicts.Add(1)
						time.Sleep(time.Millisecond)
						continue
					}
					break
				}
				if lastErr != nil {
					errCh <- lastErr
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}

	var val int
	require.NoError(t, db.QueryRow(`SELECT val FROM counters WHERE id = 'hot'`).Scan(&val))
	require.Equal(t, 1+writers*rounds, val)
	t.Logf("observed %d conflict retries across %d contended updates", conflicts.Load(), writers*rounds)
}

func TestSharedDB_UpgradesExistingWALToMVCC(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal_to_mvcc.turso")
	walDB, err := OpenDB(path, "index_method")
	require.NoError(t, err)
	_, err = walDB.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)`)
	require.NoError(t, err)
	_, err = walDB.Exec(`INSERT INTO t (id, name) VALUES (1, 'before')`)
	require.NoError(t, err)
	var beforeMode string
	require.NoError(t, walDB.QueryRow(`PRAGMA journal_mode`).Scan(&beforeMode))
	require.Equal(t, "wal", beforeMode)
	require.NoError(t, walDB.Close())

	sdb, err := OpenSharedDB(path, "index_method")
	require.NoError(t, err)
	defer func() { _ = sdb.Close() }()
	db := sdb.OpenSQLDB(4, 2)
	defer func() { _ = db.Close() }()

	var afterMode string
	require.NoError(t, db.QueryRow(`PRAGMA journal_mode = 'mvcc'`).Scan(&afterMode))
	require.Equal(t, "mvcc", afterMode)

	var name string
	require.NoError(t, db.QueryRow(`SELECT name FROM t WHERE id = 1`).Scan(&name))
	require.Equal(t, "before", name)
}

func TestIsMVCCConflict(t *testing.T) {
	require.False(t, IsMVCCConflict(nil))
	require.False(t, IsMVCCConflict(errors.New("UNIQUE constraint failed: nodes.id")))
	require.False(t, IsMVCCConflict(fmt.Errorf("%w: UNIQUE constraint failed", turso.ErrTursoConstraint)))
	require.True(t, IsMVCCConflict(turso.ErrTursoBusy))
	require.True(t, IsMVCCConflict(errors.New("turso: error: Write-write conflict")))
	require.True(t, IsMVCCConflict(errors.New("database snapshot is stale, rollback and retry")))
	require.True(t, IsMVCCConflict(errors.New("Commit dependency aborted, rollback and retry")))
	require.True(t, IsMVCCConflict(errors.New("Database schema changed")))
	require.True(t, IsMVCCConflict(errors.New("Database schema conflict")))
}

var _ = sql.ErrTxDone
