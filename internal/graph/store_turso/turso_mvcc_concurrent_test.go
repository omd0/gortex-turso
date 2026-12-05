package store_turso

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative"
)

func TestTursoMVCC_EnabledAndPersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mvcc.turso")
	s, err := Open(path)
	require.NoError(t, err)

	var mode string
	require.NoError(t, s.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode))
	require.Equal(t, "mvcc", mode)
	require.Greater(t, s.ConcurrentWriterLimit(), 1)
	require.True(t, s.MVCCWriteStats().Enabled)

	require.NoError(t, s.AddBatchChecked([]*graph.Node{
		{ID: "repo::a.go::Alpha", Kind: graph.KindFunction, Name: "Alpha", FilePath: "a.go", RepoPrefix: "repo"},
	}, nil))
	require.NoError(t, s.Close())

	reopened, err := Open(path)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.NoError(t, reopened.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode))
	require.Equal(t, "mvcc", mode)
	got := reopened.GetNode("repo::a.go::Alpha")
	require.NotNil(t, got)
	require.Equal(t, "Alpha", got.Name)

	// An existing WAL-mode Turso store (including legacy v44 AUTOINCREMENT on
	// edges and content_fts) is upgraded in-place to MVCC on Open.
	walPath := filepath.Join(t.TempDir(), "upgrade_wal.turso")
	walDB, err := tursonative.OpenDB(walPath, "index_method")
	require.NoError(t, err)
	legacySchema := strings.Replace(schemaSQL, "id                      INTEGER PRIMARY KEY,", "id                      INTEGER PRIMARY KEY AUTOINCREMENT,", 1)
	legacySchema = strings.Replace(legacySchema, "id          INTEGER PRIMARY KEY,", "id          INTEGER PRIMARY KEY AUTOINCREMENT,", 1)
	_, err = walDB.Exec(legacySchema)
	require.NoError(t, err)
	_, err = walDB.Exec(
		`INSERT OR REPLACE INTO store_meta (key, value) VALUES ('engine', 'turso'), ('schema_version', ?)`,
		strconv.Itoa(currentSchemaVersion),
	)
	require.NoError(t, err)
	_, err = walDB.Exec(`INSERT INTO nodes (view_gen, id, kind, name, file_path, repo_prefix) VALUES (0, 'repo::legacy.go::LegacyFn', 'function', 'LegacyFn', 'legacy.go', 'repo')`)
	require.NoError(t, err)
	_, err = walDB.Exec(`INSERT INTO edges (view_gen, from_id, to_id, kind, file_path, line) VALUES (0, 'repo::legacy.go::LegacyFn', 'repo::legacy.go::LegacyCallee', 'calls', 'legacy.go', 12)`)
	require.NoError(t, err)
	_, err = walDB.Exec(`INSERT INTO content_fts (view_gen, node_id, repo_prefix, file_path, ordinal, body) VALUES (0, 'doc::legacy#0', 'repo', 'README.md', 0, 'legacy_wal_content_token')`)
	require.NoError(t, err)
	var beforeMode string
	require.NoError(t, walDB.QueryRow(`PRAGMA journal_mode`).Scan(&beforeMode))
	require.Equal(t, "wal", beforeMode)
	require.NoError(t, walDB.Close())

	upgraded, err := Open(walPath)
	require.NoError(t, err)
	defer func() { _ = upgraded.Close() }()
	var afterMode string
	require.NoError(t, upgraded.db.QueryRow(`PRAGMA journal_mode`).Scan(&afterMode))
	require.Equal(t, "mvcc", afterMode)
	for _, tbl := range []string{"edges", "content_fts"} {
		var ddl string
		require.NoError(t, upgraded.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, tbl).Scan(&ddl))
		require.NotContains(t, strings.ToUpper(ddl), "AUTOINCREMENT", "%s should have dropped AUTOINCREMENT on MVCC upgrade", tbl)
	}
	legacyNode := upgraded.GetNode("repo::legacy.go::LegacyFn")
	require.NotNil(t, legacyNode)
	require.Equal(t, "LegacyFn", legacyNode.Name)
	require.Equal(t, 1, upgraded.EdgeCount())
	require.NoError(t, upgraded.BuildContentIndex())
	legacyContent, err := upgraded.SearchContent("legacy_wal_content_token", "repo", 5)
	require.NoError(t, err)
	require.Len(t, legacyContent, 1)
	require.NoError(t, upgraded.AddBatchChecked(nil, []*graph.Edge{
		{From: "repo::legacy.go::LegacyFn", To: "repo::legacy.go::UpgradedCallee", Kind: graph.EdgeCalls, FilePath: "legacy.go", Line: 20},
	}))
	require.Equal(t, 2, upgraded.EdgeCount())
}

func TestTursoMVCC_ConcurrentAddBatchParallelWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "parallel.turso")
	s, err := Open(path)
	require.NoError(t, err)

	const (
		workers       = 8
		batchesWorker = 15
		nodesPerBatch = 20
	)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			repo := fmt.Sprintf("repo%d", worker)
			for b := 0; b < batchesWorker; b++ {
				nodes := make([]*graph.Node, 0, nodesPerBatch)
				edges := make([]*graph.Edge, 0, nodesPerBatch)
				file := fmt.Sprintf("pkg/f%d.go", b)
				for i := 0; i < nodesPerBatch; i++ {
					id := fmt.Sprintf("%s::%s::Fn_%d_%d", repo, file, b, i)
					nodes = append(nodes, &graph.Node{
						ID:         id,
						Kind:       graph.KindFunction,
						Name:       fmt.Sprintf("Fn_%d_%d", b, i),
						FilePath:   file,
						RepoPrefix: repo,
						StartLine:  i + 1,
						EndLine:    i + 5,
					})
					edges = append(edges, &graph.Edge{
						From:     id,
						To:       fmt.Sprintf("%s::%s::Target_%d_%d", repo, file, b, i),
						Kind:     graph.EdgeCalls,
						FilePath: file,
						Line:     i + 2,
					})
				}
				if wErr := s.AddBatchChecked(nodes, edges); wErr != nil {
					errCh <- wErr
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

	stats := s.MVCCWriteStats()
	t.Logf("parallel MVCC stats: %+v", stats)
	require.Greater(t, stats.PeakConcurrentWriters, int64(1), "expected multiple concurrent MVCC write transactions")
	require.GreaterOrEqual(t, stats.ConcurrentTxCommitted, int64(workers*batchesWorker))

	wantTotal := workers * batchesWorker * nodesPerBatch
	require.Equal(t, wantTotal, s.NodeCount())
	require.Equal(t, wantTotal, s.EdgeCount())
	require.NoError(t, s.Close())

	reopened, err := Open(path)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.Equal(t, wantTotal, reopened.NodeCount())
	require.Equal(t, wantTotal, reopened.EdgeCount())
	require.NotNil(t, reopened.GetNode("repo3::pkg/f7.go::Fn_7_11"))
}

func TestTursoMVCC_WriteWriteConflictRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "conflicts.turso")
	s, err := Open(path)
	require.NoError(t, err)

	const sharedKeys = 4
	seedNodes := make([]*graph.Node, sharedKeys)
	for i := 0; i < sharedKeys; i++ {
		seedNodes[i] = &graph.Node{
			ID:         fmt.Sprintf("shared::hot.go::HotSym%d", i),
			Kind:       graph.KindFunction,
			Name:       fmt.Sprintf("HotSym%d", i),
			FilePath:   "hot.go",
			RepoPrefix: "shared",
		}
	}
	require.NoError(t, s.AddBatchChecked(seedNodes, nil))

	const writers = 6
	const rounds = 25
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				nodes := make([]*graph.Node, 0, sharedKeys)
				edges := make([]*graph.Edge, 0, sharedKeys)
				for i := 0; i < sharedKeys; i++ {
					id := fmt.Sprintf("shared::hot.go::HotSym%d", i)
					nodes = append(nodes, &graph.Node{
						ID:         id,
						Kind:       graph.KindFunction,
						Name:       fmt.Sprintf("HotSym%d", i),
						FilePath:   "hot.go",
						RepoPrefix: "shared",
						StartLine:  worker*100 + r,
						EndLine:    worker*100 + r + 10,
					})
					edges = append(edges, &graph.Edge{
						From:     id,
						To:       "shared::builtin::go::fmt::Println",
						Kind:     graph.EdgeCalls,
						FilePath: "hot.go",
						Line:     worker*100 + r + 1,
					})
				}
				if wErr := s.AddBatchChecked(nodes, edges); wErr != nil {
					errCh <- fmt.Errorf("worker=%d round=%d: %w", worker, r, wErr)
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

	stats := s.MVCCWriteStats()
	t.Logf("conflict MVCC stats: %+v", stats)
	require.Greater(t, stats.Conflicts, int64(0), "expected overlapping MVCC writers to trigger conflict retries")
	require.Equal(t, stats.Conflicts, stats.ConflictRetries)
	require.Equal(t, sharedKeys+1, s.NodeCount()) // 4 hot nodes + 1 shared builtin stub
	require.Equal(t, sharedKeys*writers*rounds, s.EdgeCount())
	require.NoError(t, s.Close())

	reopened, err := Open(path)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.Equal(t, sharedKeys+1, reopened.NodeCount())
	require.Equal(t, sharedKeys*writers*rounds, reopened.EdgeCount())
	require.NotNil(t, reopened.GetNode("shared::builtin::go::fmt::Println"))
}

func TestTursoMVCC_ConcurrentCoordinatedBulkLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bulk.turso")
	s, err := Open(path)
	require.NoError(t, err)

	require.True(t, s.BeginCoordinatedBulkLoad())

	const repos = 4
	const batches = 12
	const rows = 25
	var wg sync.WaitGroup
	errCh := make(chan error, repos)
	for r := 0; r < repos; r++ {
		wg.Add(1)
		go func(repoIdx int) {
			defer wg.Done()
			repo := fmt.Sprintf("bulk%d", repoIdx)
			for b := 0; b < batches; b++ {
				nodes := make([]*graph.Node, 0, rows)
				edges := make([]*graph.Edge, 0, rows)
				file := fmt.Sprintf("f%d.go", b)
				for i := 0; i < rows; i++ {
					id := fmt.Sprintf("%s::%s::Sym_%d_%d", repo, file, b, i)
					nodes = append(nodes, &graph.Node{
						ID:         id,
						Kind:       graph.KindFunction,
						Name:       fmt.Sprintf("Sym_%d_%d", b, i),
						FilePath:   file,
						RepoPrefix: repo,
					})
					edges = append(edges, &graph.Edge{
						From:     id,
						To:       fmt.Sprintf("%s::%s::Callee_%d_%d", repo, file, b, i),
						Kind:     graph.EdgeCalls,
						FilePath: file,
						Line:     i + 1,
					})
				}
				if wErr := s.AddBatchChecked(nodes, edges); wErr != nil {
					errCh <- wErr
					return
				}
			}
		}(r)
	}
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}

	require.NoError(t, s.EndCoordinatedBulkLoad())

	stats := s.MVCCWriteStats()
	t.Logf("bulk MVCC stats: %+v", stats)
	require.Greater(t, stats.PeakConcurrentWriters, int64(1))

	// Secondary indexes dropped by BeginCoordinatedBulkLoad must be rebuilt.
	for _, idxName := range []string{"nodes_by_name", "edges_by_from", "nodes_by_repo"} {
		var present int
		require.NoError(t, s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?)`, idxName).Scan(&present))
		require.Equal(t, 1, present, "missing rebuilt index %s", idxName)
	}

	want := repos * batches * rows
	require.Equal(t, want, s.NodeCount())
	require.Equal(t, want, s.EdgeCount())
	require.NoError(t, s.Close())

	reopened, err := Open(path)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.Equal(t, want, reopened.NodeCount())
	require.Equal(t, want, reopened.EdgeCount())
	matches := reopened.FindNodesByName("Sym_5_9")
	require.Len(t, matches, repos)
}

func TestTursoMVCC_ConcurrentFTSContentMtimeRefFactsVectors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sidecars.turso")
	s, err := Open(path)
	require.NoError(t, err)

	// Seed one record so concurrent readers always observe valid state.
	seedID := "seed::init.go::InitStore"
	require.NoError(t, s.AddBatchChecked([]*graph.Node{{
		ID: seedID, Kind: graph.KindFunction, Name: "InitStore", FilePath: "init.go", RepoPrefix: "seed",
	}}, nil))
	require.NoError(t, s.BulkUpsertSymbolFTS("seed", []graph.SymbolFTSItem{{NodeID: seedID, Tokens: "InitStore seed bootstrap"}}))
	require.NoError(t, s.AppendContent("seed", []graph.ContentFTSItem{{NodeID: "doc::seed#0", FilePath: "README.md", Ordinal: 0, Body: "seed content guide"}}))
	require.NoError(t, s.BulkUpsertEmbeddings([]graph.VectorItem{{NodeID: seedID, Vec: []float32{1, 0, 0, 0}}}))

	const writers = 4
	const rounds = 10
	var wg sync.WaitGroup
	errCh := make(chan error, writers*2)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			repo := fmt.Sprintf("r%d", worker)
			for i := 0; i < rounds; i++ {
				id := fmt.Sprintf("%s::f%d.go::Handler%d_%d", repo, i, worker, i)
				file := fmt.Sprintf("f%d.go", i)
				node := &graph.Node{
					ID:         id,
					Kind:       graph.KindFunction,
					Name:       fmt.Sprintf("Handler%d_%d", worker, i),
					FilePath:   file,
					RepoPrefix: repo,
				}
				if wErr := s.AddBatchChecked([]*graph.Node{node}, nil); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.BatchUpsertSymbolFTS([]graph.SymbolFTSItem{{NodeID: id, Tokens: fmt.Sprintf("Handler%d_%d mvcc concurrent fts", worker, i)}}); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.AppendContent(repo, []graph.ContentFTSItem{{
					NodeID: fmt.Sprintf("doc::%s#%d", repo, i), FilePath: fmt.Sprintf("doc%d.md", i), Ordinal: 0,
					Body: fmt.Sprintf("concurrent content token%c%c", 'a'+worker, 'a'+i),
				}}); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.BulkSetFileMtimes(repo, map[string]int64{file: int64(1000 + i)}); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.BulkSetRefFacts(repo, []graph.RefFact{{
					FromID: id, ToID: seedID, Kind: "calls", RefName: "InitStore", Line: 10, Origin: "resolver", Tier: "exact", FilePath: file, Lang: "go",
				}}); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.BulkSetCloneCorpus(repo, []graph.CloneCorpusRow{{
					NodeID: id, RepoPrefix: repo, Shingles: []uint64{1, 2, uint64(i + 3)}, Signature: "sig", Finalized: true, TokenCount: 12,
				}}); wErr != nil {
					errCh <- wErr
					return
				}
				if wErr := s.BulkUpsertEmbeddings([]graph.VectorItem{{NodeID: id, Vec: []float32{0.9, 0.1, float32(worker) * 0.01, float32(i) * 0.01}}}); wErr != nil {
					errCh <- wErr
					return
				}
			}
		}(w)
	}

	// Concurrent readers querying graph, FTS, content, and vectors simultaneously.
	for r := 0; r < writers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				if _, rErr := s.SearchSymbols("bootstrap", 5); rErr != nil {
					errCh <- rErr
					return
				}
				if _, rErr := s.SearchContent("content guide", "seed", 5); rErr != nil {
					errCh <- rErr
					return
				}
				if _, rErr := s.SimilarTo([]float32{1, 0, 0, 0}, 5); rErr != nil {
					errCh <- rErr
					return
				}
				if s.GetNode(seedID) == nil {
					errCh <- fmt.Errorf("missing seed node during concurrent writes")
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		require.NoError(t, e)
	}

	require.NoError(t, s.BuildSymbolIndex())
	require.NoError(t, s.BuildContentIndex())
	require.NoError(t, s.BuildVectorIndex(4))
	require.NoError(t, s.Close())

	reopened, err := Open(path)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.Equal(t, 1+writers*rounds, reopened.NodeCount())

	symHits, err := reopened.SearchSymbols("Handler2_5", 10)
	require.NoError(t, err)
	require.NotEmpty(t, symHits)
	require.Equal(t, "r2::f5.go::Handler2_5", symHits[0].NodeID)

	cntHits, err := reopened.SearchContent("tokendh", "r3", 10)
	require.NoError(t, err)
	require.Len(t, cntHits, 1)
	require.Equal(t, "doc::r3#7", cntHits[0].NodeID)

	mtimes := reopened.LoadFileMtimes("r1")
	require.Len(t, mtimes, rounds)

	facts, err := reopened.LoadRefFactsByFiles("r0", []string{"f4.go"})
	require.NoError(t, err)
	require.Len(t, facts, 1)

	vecHits, err := reopened.SimilarTo([]float32{1, 0, 0, 0}, 5)
	require.NoError(t, err)
	require.Len(t, vecHits, 5)
}

func TestTursoMVCC_ExclusiveGateDrainsConcurrentWriters(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "excl.turso"))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	release, err := s.HoldWriteGate(context.Background())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- s.AddBatchCheckedContext(ctx, []*graph.Node{{
			ID: "repo::blocked.go::BlockedFn", Kind: graph.KindFunction, Name: "BlockedFn", FilePath: "blocked.go", RepoPrefix: "repo",
		}}, nil)
	}()

	require.Eventually(t, func() bool { return s.writeMu.waiting() > 0 }, 3*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	release()

	// Normal concurrent writes succeed cleanly after exclusive release.
	require.NoError(t, s.AddBatchCheckedContext(context.Background(), []*graph.Node{{
		ID: "repo::ok.go::OkFn", Kind: graph.KindFunction, Name: "OkFn", FilePath: "ok.go", RepoPrefix: "repo",
	}}, nil))
	require.NotNil(t, s.GetNode("repo::ok.go::OkFn"))
	require.Nil(t, s.GetNode("repo::blocked.go::BlockedFn"))
}
