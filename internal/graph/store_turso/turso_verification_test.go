package store_turso

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/search"
	"github.com/zzet/gortex/internal/tursonative"
)

func TestTurso_01_CleanSlateColdRestart(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "graph.turso")

	// Reject a pre-Turso / legacy DB without store_meta cleanly.
	legacyPath := filepath.Join(dir, "legacy.sqlite")
	legacyDB, err := tursonative.OpenDB(legacyPath, "index_method")
	require.NoError(t, err)
	_, err = legacyDB.Exec(`CREATE TABLE nodes (id TEXT PRIMARY KEY)`)
	require.NoError(t, err)
	require.NoError(t, legacyDB.Close())

	_, legacyErr := Open(legacyPath)
	require.Error(t, legacyErr)
	require.True(t, errors.Is(legacyErr, ErrLegacySQLiteStore), "expected ErrLegacySQLiteStore, got %v", legacyErr)

	// Reject mismatched store_meta cleanly.
	mismatchPath := filepath.Join(dir, "mismatch.turso")
	mismatchDB, err := tursonative.OpenDB(mismatchPath, "index_method")
	require.NoError(t, err)
	_, err = mismatchDB.Exec(`CREATE TABLE store_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`)
	require.NoError(t, err)
	_, err = mismatchDB.Exec(`INSERT INTO store_meta (key, value) VALUES ('engine', 'sqlite'), ('schema_version', '1')`)
	require.NoError(t, err)
	require.NoError(t, mismatchDB.Close())

	_, mismatchErr := Open(mismatchPath)
	require.Error(t, mismatchErr)
	require.True(t, errors.Is(mismatchErr, ErrStoreMetaMismatch), "expected ErrStoreMetaMismatch, got %v", mismatchErr)

	s, err := Open(dbPath)
	require.NoError(t, err)

	var engine, ver string
	require.NoError(t, s.db.QueryRow(`SELECT value FROM store_meta WHERE key = 'engine'`).Scan(&engine))
	require.NoError(t, s.db.QueryRow(`SELECT value FROM store_meta WHERE key = 'schema_version'`).Scan(&ver))
	require.Equal(t, "turso", engine)
	require.NotEmpty(t, ver)

	nodes := []*graph.Node{
		{
			ID:         "repo::pkg/store.go::OpenGraphDB",
			Kind:       graph.KindFunction,
			Name:       "OpenGraphDB",
			FilePath:   "pkg/store.go",
			RepoPrefix: "repo",
			StartLine:  10,
			EndLine:    42,
			Meta: map[string]any{
				"search_signature": "func OpenGraphDB(path string) (*Store, error)",
			},
		},
		{
			ID:         "repo::pkg/fts.go::BuildFTSQuery",
			Kind:       graph.KindFunction,
			Name:       "BuildFTSQuery",
			FilePath:   "pkg/fts.go",
			RepoPrefix: "repo",
			StartLine:  1,
			EndLine:    25,
			Meta: map[string]any{
				"search_signature": "func BuildFTSQuery(raw string) string",
			},
		},
		{
			ID:         "repo::pkg/caller.go::InitDaemon",
			Kind:       graph.KindFunction,
			Name:       "InitDaemon",
			FilePath:   "pkg/caller.go",
			RepoPrefix: "repo",
			StartLine:  5,
			EndLine:    20,
		},
	}
	edges := []*graph.Edge{
		{
			Kind:     graph.EdgeCalls,
			From:     nodes[2].ID,
			To:       nodes[0].ID,
			FilePath: "pkg/caller.go",
			Line:     12,
		},
	}
	require.NoError(t, s.AddBatchChecked(nodes, edges))

	require.NoError(t, s.BulkUpsertSymbolFTS("repo", []graph.SymbolFTSItem{
		{NodeID: nodes[0].ID, Tokens: "store_turso.OpenGraphDB open graph database connection"},
		{NodeID: nodes[1].ID, Tokens: "BuildFTSQuery escape tantivy query builder"},
		{NodeID: nodes[2].ID, Tokens: "InitDaemon boot startup lifecycle"},
	}))

	require.NoError(t, s.AppendContent("repo", []graph.ContentFTSItem{
		{
			NodeID:   "doc::readme.md#1",
			FilePath: "README.md",
			Ordinal:  0,
			Body:     "This guide explains checkpoint latency tuning and Turso native indexing.",
		},
	}))

	require.NoError(t, s.BulkUpsertEmbeddings([]graph.VectorItem{
		{NodeID: nodes[0].ID, Vec: []float32{0.95, 0.05, 0.0, 0.0}},
		{NodeID: nodes[1].ID, Vec: []float32{0.0, 0.95, 0.05, 0.0}},
		{NodeID: nodes[2].ID, Vec: []float32{0.0, 0.0, 0.95, 0.05}},
	}))
	require.NoError(t, s.BuildSymbolIndex())
	require.NoError(t, s.BuildContentIndex())
	require.NoError(t, s.BuildVectorIndex(4))

	// Cold restart: close completely and reopen from disk.
	require.NoError(t, s.Close())

	reopened, err := Open(dbPath)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	// 1. Verify graph nodes & traversal survive cold restart.
	gotNode := reopened.GetNode(nodes[0].ID)
	require.NotNil(t, gotNode)
	require.Equal(t, "OpenGraphDB", gotNode.Name)

	outEdges := reopened.GetOutEdges(nodes[2].ID)
	require.Len(t, outEdges, 1)
	require.Equal(t, nodes[0].ID, outEdges[0].To)

	// 2. Verify FTS ordering via fts_match / fts_score + Tier 0 lookup.
	exactHits, err := reopened.SearchSymbols("OpenGraphDB", 5)
	require.NoError(t, err)
	require.NotEmpty(t, exactHits)
	require.Equal(t, nodes[0].ID, exactHits[0].NodeID)

	ftsHits, err := reopened.SearchSymbols("open graph database", 5)
	require.NoError(t, err)
	require.NotEmpty(t, ftsHits)
	require.Equal(t, nodes[0].ID, ftsHits[0].NodeID)
	require.Greater(t, ftsHits[0].Score, 0.0)

	contentHits, err := reopened.SearchContent("checkpoint latency", "repo", 5)
	require.NoError(t, err)
	require.Len(t, contentHits, 1)
	require.Equal(t, "README.md", contentHits[0].FilePath)
	require.NotContains(t, contentHits[0].Snippet, "<mark>")
	require.Contains(t, contentHits[0].Snippet, "checkpoint")

	// 3. Verify vector8 persistence, vector_extract, and vector_distance_cos top-K.
	vecHits, err := reopened.SimilarTo([]float32{0.94, 0.06, 0.0, 0.0}, 3)
	require.NoError(t, err)
	require.Len(t, vecHits, 3)
	require.Equal(t, nodes[0].ID, vecHits[0].NodeID)
	for i := 1; i < len(vecHits); i++ {
		require.LessOrEqual(t, vecHits[i-1].Distance, vecHits[i].Distance)
	}

	gotVecs := reopened.GetEmbeddings([]string{nodes[0].ID, "missing"})
	require.Len(t, gotVecs, 1)
	require.Len(t, gotVecs[nodes[0].ID], 4)

	// 4. Verify Hybrid RRF fusion with delegated native vectors + SymbolSearcher text backend.
	delegated := search.NewDelegatedVector(4, reopened, 3, 0)
	defer delegated.Close()
	text := search.NewSymbolSearcherBackend(reopened)
	hybrid := search.NewHybrid(text, delegated, staticTestEmbedder{vec: []float32{0.95, 0.05, 0.0, 0.0}})
	fused := hybrid.Search("open graph", 3)
	require.NotEmpty(t, fused)
	require.Equal(t, nodes[0].ID, fused[0].ID)
}

type staticTestEmbedder struct{ vec []float32 }

func (e staticTestEmbedder) Embed(context.Context, string) ([]float32, error) { return e.vec, nil }
func (e staticTestEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = e.vec
	}
	return out, nil
}
func (e staticTestEmbedder) Dimensions() int { return len(e.vec) }
func (e staticTestEmbedder) Close() error    { return nil }

func TestTurso_02_IncrementalUpdateDeleteAndOptimize(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "inc.turso"))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	nA := &graph.Node{ID: "repo::a.go::AlphaHandler", Kind: graph.KindFunction, Name: "AlphaHandler", FilePath: "a.go", RepoPrefix: "repo"}
	nB := &graph.Node{ID: "repo::b.go::BetaHandler", Kind: graph.KindFunction, Name: "BetaHandler", FilePath: "b.go", RepoPrefix: "repo"}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{nA, nB}, nil))
	require.NoError(t, s.BulkUpsertSymbolFTS("repo", []graph.SymbolFTSItem{
		{NodeID: nA.ID, Tokens: "AlphaHandler handle alpha"},
		{NodeID: nB.ID, Tokens: "BetaHandler handle beta obsolete_unique_token"},
	}))
	require.NoError(t, s.AppendContent("repo", []graph.ContentFTSItem{
		{NodeID: "doc::b.md#1", FilePath: "b.md", Ordinal: 0, Body: "vanished content token_xyz"},
	}))

	// Edit a.go (rename/re-tokenize) and delete b.go / b.md.
	nAUpdated := &graph.Node{ID: nA.ID, Kind: graph.KindFunction, Name: "AlphaRenamedService", FilePath: "a.go", RepoPrefix: "repo"}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{nAUpdated}, nil))
	require.NoError(t, s.BatchUpsertSymbolFTS([]graph.SymbolFTSItem{
		{NodeID: nA.ID, Tokens: "AlphaRenamedService handle modern service"},
	}))
	require.NoError(t, s.BatchDeleteSymbolFTS([]string{nB.ID}))
	s.EvictFile("b.go")
	require.NoError(t, s.WipeContentFile("b.md"))

	// Removed symbol & content must return 0 hits.
	betaHits, err := s.SearchSymbols("obsolete_unique_token", 10)
	require.NoError(t, err)
	require.Empty(t, betaHits)

	removedExact, err := s.SearchSymbols("BetaHandler", 10)
	require.NoError(t, err)
	require.Empty(t, removedExact)

	removedContent, err := s.SearchContent("token_xyz", "repo", 10)
	require.NoError(t, err)
	require.Empty(t, removedContent)

	// Updated symbol must rank cleanly.
	alphaHits, err := s.SearchSymbols("modern service", 10)
	require.NoError(t, err)
	require.NotEmpty(t, alphaHits)
	require.Equal(t, nA.ID, alphaHits[0].NodeID)

	// OPTIMIZE INDEX must succeed cleanly after edits & deletes.
	require.NoError(t, s.BuildSymbolIndex())
	require.NoError(t, s.BuildContentIndex())

	afterOpt, err := s.SearchSymbols("AlphaRenamedService", 10)
	require.NoError(t, err)
	require.NotEmpty(t, afterOpt)
	require.Equal(t, nA.ID, afterOpt[0].NodeID)
}

func TestTurso_03_HostileCodeInputsAndInvalidUTF8(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "hostile.turso"))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	invalidName := string([]byte{'b', 'a', 'd', 0xff, 0xfe, 'U', 'T', 'F', '8', 'S', 'y', 'm'})
	n1 := &graph.Node{ID: "repo::cpp.cc::foo_bar", Kind: graph.KindFunction, Name: "foo::bar", FilePath: "cpp.cc", RepoPrefix: "repo"}
	n2 := &graph.Node{ID: "repo::bad.go::badutf8", Kind: graph.KindFunction, Name: invalidName, FilePath: "bad.go", RepoPrefix: "repo"}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{n1, n2}, nil))
	require.NoError(t, s.BulkUpsertSymbolFTS("repo", []graph.SymbolFTSItem{
		{NodeID: n1.ID, Tokens: "foo::bar a-b err != nil \"quoted\" (parens) ^2 * + - :"},
		{NodeID: n2.ID, Tokens: invalidName},
	}))
	require.NoError(t, s.AppendContent("repo", []graph.ContentFTSItem{
		{NodeID: "doc::h#1", FilePath: "h.md", Ordinal: 0, Body: "foo::bar err != nil " + string([]byte{0xff, 0xfe})},
	}))

	// Invalid UTF-8 replaced deterministically with U+FFFD on readback.
	gotBad := s.GetNode(n2.ID)
	require.NotNil(t, gotBad)
	require.Contains(t, gotBad.Name, "\uFFFD")

	hostileQueries := []string{
		"foo::bar",
		"a-b",
		"err != nil",
		`"unclosed quote`,
		`parens) ( unmatched ^boost * + - :colon /slash \back`,
		"",
		invalidName,
	}
	for _, q := range hostileQueries {
		_, err := s.SearchSymbols(q, 10)
		require.NoError(t, err, "SearchSymbols failed on %q", q)
		_, err = s.SearchContent(q, "repo", 10)
		require.NoError(t, err, "SearchContent failed on %q", q)
	}
	fooHits, err := s.SearchSymbols("foo::bar", 10)
	require.NoError(t, err)
	require.NotEmpty(t, fooHits)
	require.Equal(t, n1.ID, fooHits[0].NodeID)
}

func TestTurso_04_TransactionBoundaryDiscipline(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "tx.turso"))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	// Rollback must leave zero node rows and zero FTS entries behind.
	tx, err := s.beginWrite()
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO nodes (view_gen, id, kind, name, file_path, repo_prefix) VALUES (0, 'repo::rb.go::RolledBackSym', 'function', 'RolledBackSym', 'rb.go', 'repo')`)
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO symbol_fts (view_gen, node_id, repo_prefix, symbol_raw, symbol_tokens, signature, body) VALUES (0, 'repo::rb.go::RolledBackSym', 'repo', 'RolledBackSym', 'rolled back sym', '', 'rolled back')`)
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO content_fts (view_gen, node_id, repo_prefix, file_path, ordinal, body) VALUES (0, 'doc::rb#1', 'repo', 'rb.md', 0, 'rolled back markdown body')`)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())

	require.Nil(t, s.GetNode("repo::rb.go::RolledBackSym"))

	symHits, err := s.SearchSymbols("RolledBackSym", 10)
	require.NoError(t, err)
	require.Empty(t, symHits)

	cntHits, err := s.SearchContent("rolled back markdown", "repo", 10)
	require.NoError(t, err)
	require.Empty(t, cntHits)

	// ReplaceSymbolFTS must commit before returning so immediate FTS search hits.
	nC := &graph.Node{ID: "repo::c.go::CommittedSym", Kind: graph.KindFunction, Name: "CommittedSym", FilePath: "c.go", RepoPrefix: "repo"}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{nC}, nil))
	require.NoError(t, s.ReplaceSymbolFTS("repo", func(emit func([]graph.SymbolFTSItem) error) error {
		return emit([]graph.SymbolFTSItem{{NodeID: nC.ID, Tokens: "CommittedSym commit boundary verification"}})
	}))
	committedHits, err := s.SearchSymbols("boundary verification", 10)
	require.NoError(t, err)
	require.NotEmpty(t, committedHits)
	require.Equal(t, nC.ID, committedHits[0].NodeID)
}

func TestTurso_05_WriteConcurrencyAndCursorHygiene(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "conc.turso"))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	seedNode := &graph.Node{ID: "repo::seed.go::SeedWorker", Kind: graph.KindFunction, Name: "SeedWorker", FilePath: "seed.go", RepoPrefix: "repo"}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{seedNode}, nil))
	require.NoError(t, s.BulkUpsertSymbolFTS("repo", []graph.SymbolFTSItem{{NodeID: seedNode.ID, Tokens: "SeedWorker concurrent query seed"}}))
	require.NoError(t, s.BulkUpsertEmbeddings([]graph.VectorItem{{NodeID: seedNode.ID, Vec: []float32{1, 0, 0, 0}}}))

	// Exercise strict cursor closing with INSERT ... RETURNING followed immediately by writes.
	for i := 0; i < 10; i++ {
		var insertedID int64
		rows, qErr := s.db.Query(`INSERT INTO content_fts (view_gen, node_id, repo_prefix, file_path, ordinal, body) VALUES (0, ?, 'repo', 'ret.md', ?, ?) RETURNING id`,
			fmt.Sprintf("doc::ret#%d", i), i, fmt.Sprintf("returning cursor hygiene %d", i))
		require.NoError(t, qErr)
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&insertedID))
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Greater(t, insertedID, int64(0))
	}

	const readers = 4
	const ops = 25
	var wg sync.WaitGroup
	errCh := make(chan error, readers*ops+ops)

	// Writer goroutine performing batched writes.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < ops; i++ {
			id := fmt.Sprintf("repo::w.go::Worker%d", i)
			node := &graph.Node{
				ID:         id,
				Kind:       graph.KindFunction,
				Name:       fmt.Sprintf("Worker%d", i),
				FilePath:   "w.go",
				RepoPrefix: "repo",
			}
			if wErr := s.AddBatchChecked([]*graph.Node{node}, nil); wErr != nil {
				errCh <- fmt.Errorf("AddBatchChecked %d: %w", i, wErr)
				return
			}
			if wErr := s.BatchUpsertSymbolFTS([]graph.SymbolFTSItem{{NodeID: id, Tokens: fmt.Sprintf("Worker%d concurrent batch write", i)}}); wErr != nil {
				errCh <- fmt.Errorf("BatchUpsertSymbolFTS %d: %w", i, wErr)
				return
			}
			if wErr := s.UpsertEmbedding(id, []float32{0.8, 0.2, float32(i) * 0.01, 0}); wErr != nil {
				errCh <- fmt.Errorf("UpsertEmbedding %d: %w", i, wErr)
				return
			}
		}
	}()

	// Reader goroutines performing concurrent graph, FTS, content, and vector reads.
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				if _, rErr := s.SearchSymbols("concurrent", 10); rErr != nil {
					errCh <- fmt.Errorf("SearchSymbols: %w", rErr)
					return
				}
				if _, rErr := s.SearchContent("cursor hygiene", "repo", 10); rErr != nil {
					errCh <- fmt.Errorf("SearchContent: %w", rErr)
					return
				}
				if _, rErr := s.SimilarTo([]float32{1, 0, 0, 0}, 5); rErr != nil {
					errCh <- fmt.Errorf("SimilarTo: %w", rErr)
					return
				}
				n := s.GetNode(seedNode.ID)
				if n == nil || !strings.HasPrefix(n.Name, "SeedWorker") {
					errCh <- fmt.Errorf("GetNode returned %+v", n)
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
}
