package store_turso

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative/tursotest"
)

func ftsDocs(prefix string, n int, tokens func(i int) string) ([]*graph.Node, []graph.SymbolFTSItem) {
	var nodes []*graph.Node
	var items []graph.SymbolFTSItem
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s/f%03d.go::S%03d", payloadRepo, i, i)
		nodes = append(nodes, &graph.Node{ID: id, Kind: graph.KindFunction, Name: fmt.Sprintf("S%03d", i), FilePath: fmt.Sprintf("%s/f%03d.go", payloadRepo, i), RepoPrefix: payloadRepo})
		items = append(items, graph.SymbolFTSItem{NodeID: id, Tokens: prefix + " " + tokens(i)})
	}
	return nodes, items
}

func sqliteExplainPlan(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(t, err)
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		details = append(details, detail)
	}
	require.NoError(t, rows.Err())
	return strings.Join(details, "\n")
}

func queryPlan(t *testing.T, s *Store, query string, args ...any) string {
	t.Helper()
	return sqliteExplainPlan(t, s.db, query, args...)
}

// withRawDB opens a bare Turso handle on path, runs fn, and closes it — used to
// seed or inspect a closed store file without going through Open.
func withRawDB(t *testing.T, path string, fn func(db *sql.DB)) {
	t.Helper()
	db, err := tursotest.Open(path)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer db.Close()
	fn(db)
}

func nodeCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM nodes").Scan(&n); err != nil {
		t.Fatalf("count nodes: %v", err)
	}
	return n
}
