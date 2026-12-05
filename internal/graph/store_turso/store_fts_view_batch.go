package store_turso

import (
	"context"
	"fmt"
	"strings"

	"github.com/zzet/gortex/internal/graph"
)

// SymbolSearchViewGeneration identifies the generation this search handle is
// pinned to.
func (s *Store) SymbolSearchViewGeneration() int64 {
	if s == nil {
		return 0
	}
	return s.viewGen
}

// SharesSymbolSearchCore reports whether other is a Store handle backed by
// the same open database core.
func (s *Store) SharesSymbolSearchCore(other any) bool {
	peer, ok := other.(*Store)
	return ok && !s.coreless() && !peer.coreless() && s.storeCore == peer.storeCore
}

var symbolFTSStreamObserver func(generations []int64)

func symbolFTSViewBatchQuery(generations, repos int) string {
	var sb strings.Builder
	sb.WriteString(`SELECT view_gen, node_id, fts_score(symbol_tokens, signature, body, ?1) AS score
FROM symbol_fts
WHERE fts_match(symbol_tokens, signature, body, ?1)
  AND view_gen IN (?2`)
	nextParam := 3
	for i := 1; i < generations; i++ {
		sb.WriteString(fmt.Sprintf(",?%d", nextParam))
		nextParam++
	}
	sb.WriteByte(')')
	if repos > 0 {
		sb.WriteString(` AND repo_prefix IN (''`)
		for i := 0; i < repos; i++ {
			sb.WriteString(fmt.Sprintf(",?%d", nextParam))
			nextParam++
		}
		sb.WriteByte(')')
	}
	sb.WriteString(` ORDER BY score DESC`)
	return sb.String()
}

// SearchSymbolsViewGenerationsRepoScopedContext returns the ranked symbol hits
// for each requested generation using a single native Turso FTS query.
func (s *Store) SearchSymbolsViewGenerationsRepoScopedContext(
	ctx context.Context,
	query string,
	repoAllow []string,
	viewGens []int64,
	limit int,
) (map[int64][]graph.SymbolHit, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		limit = 20
	}
	hitsByGeneration, unresolved, err := s.SymbolExactHitsViewGenerations(ctx, query, repoAllow, viewGens, limit)
	if err != nil {
		return nil, err
	}
	if len(unresolved) == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return hitsByGeneration, nil
	}

	match := buildSymbolFTSQuery(query, true)
	if match == "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return hitsByGeneration, nil
	}

	if observe := symbolFTSStreamObserver; observe != nil {
		observe(append([]int64(nil), unresolved...))
	}

	q := symbolFTSViewBatchQuery(len(unresolved), len(repoAllow))
	args := make([]any, 0, 1+len(unresolved)+len(repoAllow))
	args = append(args, match)
	for _, generation := range unresolved {
		args = append(args, generation)
	}
	if len(repoAllow) > 0 {
		for _, repo := range repoAllow {
			args = append(args, repo)
		}
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	remaining := len(unresolved)
	filled := make(map[int64]struct{}, len(unresolved))
	for rows.Next() {
		var (
			generation int64
			id         string
			score      float64
		)
		if err := rows.Scan(&generation, &id, &score); err != nil {
			return nil, err
		}
		if id == "" || len(hitsByGeneration[generation]) >= limit {
			continue
		}
		hitsByGeneration[generation] = append(
			hitsByGeneration[generation],
			graph.SymbolHit{NodeID: id, Score: score},
		)
		if len(hitsByGeneration[generation]) == limit {
			if _, alreadyFilled := filled[generation]; !alreadyFilled {
				filled[generation] = struct{}{}
				remaining--
			}
			if remaining == 0 {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close batched symbol search rows: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return hitsByGeneration, nil
}

// SymbolExactHitsViewGenerations answers the exact-name tier for each
// requested generation and returns the generations needing full-text search.
func (s *Store) SymbolExactHitsViewGenerations(
	ctx context.Context,
	query string,
	repoAllow []string,
	viewGens []int64,
	limit int,
) (map[int64][]graph.SymbolHit, []int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		limit = 20
	}
	hitsByGeneration := make(map[int64][]graph.SymbolHit, len(viewGens))
	generations := make([]int64, 0, len(viewGens))
	for _, generation := range viewGens {
		if _, seen := hitsByGeneration[generation]; seen {
			continue
		}
		hitsByGeneration[generation] = nil
		generations = append(generations, generation)
	}
	if query == "" || len(generations) == 0 {
		return hitsByGeneration, nil, nil
	}
	var allowed map[string]struct{}
	if len(repoAllow) > 0 {
		allowed = make(map[string]struct{}, len(repoAllow))
		for _, repo := range repoAllow {
			allowed[repo] = struct{}{}
		}
	}
	if !isIdentifierQuery(query) {
		return hitsByGeneration, generations, nil
	}
	unresolved := make([]int64, 0, len(generations))
	for _, generation := range generations {
		generationStore := *s
		generationStore.viewGen = generation
		nodes, err := generationStore.symbolExactNodesContext(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		for _, node := range nodes {
			if node.ID == "" || !tier0ShortCircuitKind(node.Kind) {
				continue
			}
			if allowed != nil && node.RepoPrefix != "" {
				if _, ok := allowed[node.RepoPrefix]; !ok {
					continue
				}
			}
			hitsByGeneration[generation] = append(
				hitsByGeneration[generation],
				graph.SymbolHit{NodeID: node.ID, Score: 100.0},
			)
			if len(hitsByGeneration[generation]) >= limit {
				break
			}
		}
		if len(hitsByGeneration[generation]) == 0 {
			unresolved = append(unresolved, generation)
		}
	}
	return hitsByGeneration, unresolved, ctx.Err()
}

// SymbolSearchCoreKey names the open database core this handle searches.
func (s *Store) SymbolSearchCoreKey() any {
	if s == nil || s.coreless() {
		return nil
	}
	return s.storeCore
}
