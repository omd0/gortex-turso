package store_turso

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/zzet/gortex/internal/graph"
)

func TestBFSAdmissionSingletonSeeksEdgeEndpoint(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "graph.turso"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, tc := range []struct {
		name      string
		direction graph.Direction
		seek      string
	}{
		{"callers", graph.DirectionBackward, "EDGES_BY_TO (VIEW_GEN=? AND TO_ID=?"},
		{"callees", graph.DirectionForward, "EDGES_BY_FROM (VIEW_GEN=? AND FROM_ID=?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := graph.BFSAdmissionRequest{
				Direction: tc.direction,
				Kinds:     []graph.EdgeKind{graph.EdgeCalls, graph.EdgeReferences, graph.EdgeImplements},
			}
			rows, err := s.db.Query("EXPLAIN QUERY PLAN "+bfsAdmissionFrontierSQL(req, 1, ""),
				s.viewGen, "repo/file.go::symbol", graph.EdgeCalls, graph.EdgeReferences, graph.EdgeImplements)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
					t.Fatal(err)
				}
				plan = append(plan, strings.ToUpper(detail))
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(strings.Join(plan, "\n"), tc.seek) {
				t.Fatalf("single-symbol traversal must seek by endpoint, not traverse the whole generation:\n%v", plan)
			}
		})
	}
}
