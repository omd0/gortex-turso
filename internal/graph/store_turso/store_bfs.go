package store_turso

import (
	"context"
	"sort"

	"github.com/zzet/gortex/internal/graph"
)

var _ graph.BFSCapable = (*Store)(nil)

// BFS runs a bounded breadth-first traversal iteratively per frontier level
// without WITH RECURSIVE — the disk-backed sibling of the in-memory
// (*graph.Graph).BFS reference. See graph.BFSCapable for the contract.
func (s *Store) BFS(seeds []string, dir graph.Direction, kinds []graph.EdgeKind, maxDepth, limit int) ([]graph.BFSHop, error) {
	return s.BFSContext(context.Background(), seeds, dir, kinds, maxDepth, limit)
}

// BFSContext is BFS bound to a request context.
func (s *Store) BFSContext(ctx context.Context, seeds []string, dir graph.Direction, kinds []graph.EdgeKind, maxDepth, limit int) ([]graph.BFSHop, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(seeds))
	uniqSeeds := make([]string, 0, len(seeds))
	for _, sd := range seeds {
		if sd == "" {
			continue
		}
		if _, ok := seen[sd]; ok {
			continue
		}
		seen[sd] = struct{}{}
		uniqSeeds = append(uniqSeeds, sd)
	}
	if len(uniqSeeds) == 0 {
		return nil, nil
	}

	uniqKinds := anaDedupeEdgeKinds(kinds)

	// Seed-only fast path: with no edge kinds to follow or a non-positive
	// depth bound the result is exactly the seeds at depth 0.
	if len(uniqKinds) == 0 || maxDepth <= 0 {
		hops := make([]graph.BFSHop, 0, len(uniqSeeds))
		for _, sd := range uniqSeeds {
			hops = append(hops, graph.BFSHop{NodeID: sd, Depth: 0})
		}
		sortBFSHops(hops)
		if limit > 0 && len(hops) > limit {
			hops = hops[:limit]
		}
		return hops, nil
	}

	visited := make(map[string]graph.BFSHop, len(uniqSeeds))
	for _, sd := range uniqSeeds {
		visited[sd] = graph.BFSHop{NodeID: sd, Depth: 0}
	}
	joinCol, nextCol, edgeIdx := "e.from_id", "e.to_id", "edges_by_from"
	if dir == graph.DirectionBackward {
		joinCol, nextCol, edgeIdx = "e.to_id", "e.from_id", "edges_by_to"
	}

	frontier := uniqSeeds
	kindArgs := make([]any, len(uniqKinds))
	for i, k := range uniqKinds {
		kindArgs[i] = string(k)
	}
	kindPlaceholders := inPlaceholders(len(uniqKinds))

	for depth := 1; depth <= maxDepth && len(frontier) > 0; depth++ {
		if limit > 0 && len(visited) >= limit {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var nextFrontier []string
		for i := 0; i < len(frontier); i += lookupChunkSize {
			end := minInt(i+lookupChunkSize, len(frontier))
			chunk := frontier[i:end]
			query := `SELECT ` + nextCol + `, ` + joinCol + `, e.kind FROM edges e INDEXED BY ` + edgeIdx + `
				JOIN nodes n ON n.id = ` + nextCol + ` AND n.view_gen = e.view_gen
				WHERE ` + joinCol + ` IN (` + inPlaceholders(len(chunk)) + `)
				AND e.kind IN (` + kindPlaceholders + `) AND e.view_gen = ?`
			args := make([]any, 0, len(chunk)+len(kindArgs)+1)
			args = append(args, toAnyArgs(chunk)...)
			args = append(args, kindArgs...)
			args = append(args, s.viewGen)

			rows, err := s.db.QueryContext(ctx, query, args...)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var nodeID, parentID, edgeKind string
				if err := rows.Scan(&nodeID, &parentID, &edgeKind); err != nil {
					_ = rows.Close()
					return nil, err
				}
				kindVal := graph.EdgeKind(edgeKind)
				if prev, seen := visited[nodeID]; seen {
					if prev.Depth == depth && (parentID < prev.ParentID || (parentID == prev.ParentID && kindVal < prev.EdgeKind)) {
						visited[nodeID] = graph.BFSHop{
							NodeID:   nodeID,
							Depth:    depth,
							ParentID: parentID,
							EdgeKind: kindVal,
						}
					}
					continue
				}
				visited[nodeID] = graph.BFSHop{
					NodeID:   nodeID,
					Depth:    depth,
					ParentID: parentID,
					EdgeKind: kindVal,
				}
				nextFrontier = append(nextFrontier, nodeID)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, err
			}
			_ = rows.Close()
		}
		frontier = nextFrontier
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	out := make([]graph.BFSHop, 0, len(visited))
	for _, hop := range visited {
		out = append(out, hop)
	}
	sortBFSHops(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// sortBFSHops orders hops by (depth, node_id).
func sortBFSHops(hops []graph.BFSHop) {
	sort.Slice(hops, func(i, j int) bool {
		if hops[i].Depth != hops[j].Depth {
			return hops[i].Depth < hops[j].Depth
		}
		return hops[i].NodeID < hops[j].NodeID
	})
}
