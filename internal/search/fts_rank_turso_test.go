package search_test

import (
	"context"
	"strings"
	"testing"

	"github.com/zzet/gortex/internal/search"
)

type memoryFTSRankSource struct {
	stats      search.FTSRankStats
	rowsByGen  map[int64][]search.FTSRankRow
	prefixHits map[string]int64
}

func (m *memoryFTSRankSource) SymbolFTSStats(_ context.Context) (search.FTSRankStats, error) {
	return m.stats, nil
}

func (m *memoryFTSRankSource) SymbolFTSPrefixHits(_ context.Context, terms []string) (map[string]int64, string, error) {
	out := make(map[string]int64, len(terms))
	for _, t := range terms {
		out[t] = m.prefixHits[t]
	}
	return out, m.stats.Stamp, nil
}

func (m *memoryFTSRankSource) SymbolFTSScoringSnapshot(ctx context.Context, terms []string) (search.FTSRankStats, map[string]int64, error) {
	hits, _, err := m.SymbolFTSPrefixHits(ctx, terms)
	return m.stats, hits, err
}

func (m *memoryFTSRankSource) SymbolFTSGenerationRows(_ context.Context, generation int64, _ string, repoAllow []string) ([]search.FTSRankRow, error) {
	rows := m.rowsByGen[generation]
	if len(repoAllow) == 0 {
		return append([]search.FTSRankRow(nil), rows...), nil
	}
	allowed := map[string]bool{"": true}
	for _, r := range repoAllow {
		allowed[r] = true
	}
	var filtered []search.FTSRankRow
	for _, r := range rows {
		if allowed[r.RepoPrefix] {
			filtered = append(filtered, r)
		}
	}
	return filtered, nil
}

func TestFTSRankerTursoQueryAndInMemoryRanking(t *testing.T) {
	terms, ok := search.FTSRankTerms("OpenGraphDB")
	if !ok || len(terms) == 0 {
		t.Fatalf("expected terms for OpenGraphDB, got %v (ok=%v)", terms, ok)
	}
	match := search.FTSRankMatch(terms)
	if !strings.Contains(match, "symbol_tokens:") {
		t.Fatalf("expected Tantivy symbol_tokens field prefix query, got %q", match)
	}
	if _, ok := search.FTSRankTerms("café"); ok {
		t.Fatal("expected non-ASCII query to decline in-memory exact tokenization")
	}

	src := &memoryFTSRankSource{
		stats: search.FTSRankStats{Rows: 4, Tokens: 16, Stamp: "s1"},
		rowsByGen: map[int64][]search.FTSRankRow{
			1: {
				{Rowid: 1, NodeID: "app/db.go::OpenGraphDB", RepoPrefix: "app", Tokens: "open graph db opengraphdb", TokenCount: 4},
				{Rowid: 2, NodeID: "app/util.go::Open", RepoPrefix: "app", Tokens: "open helper file", TokenCount: 3},
				{Rowid: 3, NodeID: "other/db.go::OpenGraphDB", RepoPrefix: "other", Tokens: "open graph db opengraphdb", TokenCount: 4},
			},
			2: {
				{Rowid: 4, NodeID: "shared/core.go::GraphDB", RepoPrefix: "", Tokens: "graph db core", TokenCount: 3},
			},
		},
		prefixHits: map[string]int64{
			"open":        3,
			"graph":       3,
			"db":          3,
			"opengraphdb": 2,
		},
	}

	ranker := search.NewFTSRanker(src)
	ranked, declined, err := ranker.RankGenerations(context.Background(), []int64{1, 2}, "OpenGraphDB", []string{"app"}, 10)
	if err != nil {
		t.Fatalf("RankGenerations: %v", err)
	}
	if len(declined) != 0 {
		t.Fatalf("unexpected declined generations: %v", declined)
	}
	gen1 := ranked[1]
	if len(gen1) != 2 {
		t.Fatalf("expected 2 scoped hits in gen 1 (excluding other repo), got %v", gen1)
	}
	if gen1[0].NodeID != "app/db.go::OpenGraphDB" {
		t.Fatalf("expected exact multi-token symbol to rank first, got %v", gen1)
	}
	if len(ranked[2]) != 1 || ranked[2][0].NodeID != "shared/core.go::GraphDB" {
		t.Fatalf("expected unowned generation 2 hit to be admitted, got %v", ranked[2])
	}
}
