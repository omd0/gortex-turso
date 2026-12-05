package store_turso

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/zzet/gortex/internal/graph"
)

var (
	_ graph.CallAncestorReader         = (*Store)(nil)
	_ graph.FilteredCallAncestorReader = (*Store)(nil)
)

func (s *Store) CallAncestorsContext(ctx context.Context, candidates []string) ([]graph.CallAncestorRow, error) {
	return s.CallAncestorsFilteredContext(ctx, candidates, graph.OutlineEdgeFilter{})
}

// CallAncestorsFilteredContext enumerates calls/references reaching candidates via
// iterative level-by-level frontier queries (replacing WITH RECURSIVE). Cycles
// terminate via visited tracking, and ExcludeVia filtering uses outlineMetaVia in Go.
func (s *Store) CallAncestorsFilteredContext(ctx context.Context, candidates []string, filter graph.OutlineEdgeFilter) ([]graph.CallAncestorRow, error) {
	ctx = liveNameContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	candidates = dedupeNonEmpty(candidates)
	if len(candidates) == 0 {
		return nil, nil
	}

	visited := make(map[string]bool, len(candidates))
	for _, id := range candidates {
		visited[id] = true
	}
	frontier := candidates
	var out []graph.CallAncestorRow

	predicate, filterArgs := outlineEdgePredicate(filter, "source", "target")
	joins := ` LEFT JOIN nodes source ON source.id = e.from_id AND source.view_gen = e.view_gen`
	if len(filter.ExcludeNodeKinds) > 0 {
		joins += ` LEFT JOIN nodes target ON target.id = e.to_id AND target.view_gen = e.view_gen`
	}

	for len(frontier) > 0 {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		var nextFrontier []string
		for i := 0; i < len(frontier); i += lookupChunkSize {
			end := minInt(i+lookupChunkSize, len(frontier))
			chunk := frontier[i:end]
			q := `SELECT e.from_id, e.to_id, e.meta, COALESCE(source.kind, ''), COALESCE(source.file_path, '')
				FROM edges e INDEXED BY edges_by_to` + joins + `
				WHERE e.view_gen = ? AND e.to_id IN (` + inPlaceholders(len(chunk)) + `)
				AND e.kind IN ('calls', 'references')` + predicate
			args := make([]any, 0, 1+len(chunk)+len(filterArgs))
			args = append(args, s.viewGen)
			args = append(args, toAnyArgs(chunk)...)
			args = append(args, filterArgs...)

			rows, err := outlineRows(ctx, s.db, outlineQuery{sql: q, args: args})
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var row graph.CallAncestorRow
				var metaBlob sql.RawBytes
				if err := rows.Scan(&row.From, &row.To, &metaBlob, &row.FromKind, &row.FromFile); err != nil {
					_ = rows.Close()
					return nil, err
				}
				if filter.ExcludeVia != "" {
					if matched, _ := outlineMetaVia(metaBlob, filter.ExcludeVia); matched {
						continue
					}
				}
				out = append(out, row)
				if row.From != "" && !visited[row.From] {
					visited[row.From] = true
					nextFrontier = append(nextFrontier, row.From)
				}
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, err
			}
			_ = rows.Close()
		}
		frontier = nextFrontier
	}
	return out, ctx.Err()
}

// Keep json import referenced cleanly when ExcludeNodeKinds expands.
var _ = json.Marshal
