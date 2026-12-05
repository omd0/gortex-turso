package store_turso

import (
	"context"
	"database/sql"
	"sort"
	"strings"

	"github.com/zzet/gortex/internal/graph"
)

var _ graph.FilteredBFSAdmissionReader = (*Store)(nil)

func bfsAdmissionColumns(dir graph.Direction) (anchor, next, index string) {
	if dir == graph.DirectionBackward {
		return "to_id", "from_id", "edges_by_to"
	}
	return "from_id", "to_id", "edges_by_from"
}

func isBFSResolvedNeighbor(id string) bool {
	return !strings.HasPrefix(id, "unresolved::") &&
		!strings.Contains(id, "::unresolved::") &&
		!strings.HasPrefix(id, "external::")
}

// BFSAdmissionFilteredContext reads an indexed neighborhood via iterative
// frontier queries without WITH RECURSIVE, preserving Go's admission and budgets.
func (s *Store) BFSAdmissionFilteredContext(ctx context.Context, request graph.BFSAdmissionRequest, filter graph.OutlineEdgeFilter) (graph.BFSAdmissionSnapshot, bool, error) {
	ctx = liveNameContext(ctx)
	if err := ctx.Err(); err != nil {
		return graph.BFSAdmissionSnapshot{}, false, err
	}
	statesBudget, edgeBudget, supported := graph.BFSAdmissionBudgets(request)
	if !supported || (request.Direction != graph.DirectionForward && request.Direction != graph.DirectionBackward) {
		return graph.BFSAdmissionSnapshot{}, false, nil
	}
	request.Kinds = anaDedupeEdgeKinds(request.Kinds)
	if len(request.Kinds) == 0 {
		return graph.BFSAdmissionSnapshot{}, false, nil
	}

	excludedNodeKinds := make(map[graph.NodeKind]bool, len(filter.ExcludeNodeKinds))
	for _, k := range filter.ExcludeNodeKinds {
		excludedNodeKinds[k] = true
	}

	seedNode, err := s.fetchSingleNodeByID(ctx, request.Seed)
	if err != nil {
		return graph.BFSAdmissionSnapshot{}, false, err
	}
	if seedNode != nil && excludedNodeKinds[seedNode.Kind] {
		return graph.BFSAdmissionSnapshot{
			Nodes:     make(map[string]*graph.Node),
			Adjacency: make(map[string]graph.KindAdjacency),
		}, true, nil
	}

	repoAllowSet := make(map[string]bool, len(request.Scope.RepoAllow))
	for r, allowed := range request.Scope.RepoAllow {
		if allowed && r != "" {
			repoAllowSet[r] = true
		}
	}
	seedRepo := ""
	if seedNode != nil {
		seedRepo = seedNode.RepoPrefix
	}
	inBroadScope := func(n *graph.Node) bool {
		if n == nil {
			return false
		}
		if len(repoAllowSet) > 0 {
			return repoAllowSet[n.RepoPrefix]
		}
		if request.Scope.WorkspaceID != "" {
			if seedRepo != "" && n.RepoPrefix == seedRepo {
				return true
			}
			return request.Scope.Allows(n)
		}
		return true
	}

	type orderedEdge struct {
		edge *graph.Edge
		id   int64
	}

	anchorCol, _, edgeIdx := bfsAdmissionColumns(request.Direction)
	kindArgs := make([]any, len(request.Kinds))
	for i, k := range request.Kinds {
		kindArgs[i] = string(k)
	}
	edgeMask, edgeMaskArgs := outlineEdgePredicate(graph.OutlineEdgeFilter{
		ExcludeKinds:   filter.ExcludeKinds,
		ExcludeNodeIDs: filter.ExcludeNodeIDs,
	}, "", "")
	walkedDepth := map[string]int{request.Seed: 0}
	hydratedNodes := make(map[string]*graph.Node)
	if seedNode != nil {
		hydratedNodes[seedNode.ID] = seedNode
	}
	anchorEdges := make(map[string][]orderedEdge)
	frontier := []string{request.Seed}
	totalWalkStates := 1
	totalAdmittedEdges := 0

	for depth := 0; depth < request.Depth && len(frontier) > 0; depth++ {
		if err := ctx.Err(); err != nil {
			return graph.BFSAdmissionSnapshot{}, false, err
		}
		var rawEdges []orderedEdge
		candidateNeighborIDs := make(map[string]struct{})

		for i := 0; i < len(frontier); i += lookupChunkSize {
			end := minInt(i+lookupChunkSize, len(frontier))
			chunk := frontier[i:end]
			q := bfsAdmissionFrontierSQL(request, len(chunk), edgeMask)
			args := make([]any, 0, 1+len(chunk)+len(kindArgs)+len(edgeMaskArgs))
			args = append(args, s.viewGen)
			args = append(args, toAnyArgs(chunk)...)
			args = append(args, kindArgs...)
			args = append(args, edgeMaskArgs...)

			rows, err := outlineRows(ctx, s.db, outlineQuery{sql: q, args: args})
			if err != nil {
				return graph.BFSAdmissionSnapshot{}, false, err
			}
			for rows.Next() {
				var rowID int64
				edge, scanErr := s.scanEdgeCursor(bfsEdgeWithIDScanner{rows: rows, id: &rowID})
				if scanErr != nil {
					_ = rows.Close()
					return graph.BFSAdmissionSnapshot{}, false, scanErr
				}
				if edge == nil {
					continue
				}
				if filter.ExcludeVia != "" {
					if viaVal, _ := edge.Meta["via"].(string); viaVal == filter.ExcludeVia {
						continue
					}
				}
				rawEdges = append(rawEdges, orderedEdge{edge: edge, id: rowID})
				nbrID := edge.To
				if request.Direction == graph.DirectionBackward {
					nbrID = edge.From
				}
				if nbrID != "" {
					candidateNeighborIDs[nbrID] = struct{}{}
				}
			}
			if rowsErr := rows.Err(); rowsErr != nil {
				_ = rows.Close()
				return graph.BFSAdmissionSnapshot{}, false, rowsErr
			}
			_ = rows.Close()
		}

		needHydrate := make([]string, 0, len(candidateNeighborIDs))
		for id := range candidateNeighborIDs {
			if _, ok := hydratedNodes[id]; !ok {
				needHydrate = append(needHydrate, id)
			}
		}
		if len(needHydrate) > 0 {
			fetched, fetchErr := s.fetchNodesMapByIDs(ctx, needHydrate)
			if fetchErr != nil {
				return graph.BFSAdmissionSnapshot{}, false, fetchErr
			}
			for id, n := range fetched {
				hydratedNodes[id] = n
			}
		}

		nextFrontierSeen := make(map[string]struct{})
		var nextFrontier []string
		for _, oe := range rawEdges {
			anchorID := oe.edge.From
			nbrID := oe.edge.To
			if request.Direction == graph.DirectionBackward {
				anchorID = oe.edge.To
				nbrID = oe.edge.From
			}
			nbr := hydratedNodes[nbrID]
			if nbr != nil && excludedNodeKinds[nbr.Kind] {
				continue
			}
			resolved := isBFSResolvedNeighbor(nbrID)
			if resolved && nbr != nil && nbrID != request.Seed && !inBroadScope(nbr) {
				continue
			}
			totalAdmittedEdges++
			if totalAdmittedEdges > edgeBudget {
				return graph.BFSAdmissionSnapshot{}, false, nil
			}
			anchorEdges[anchorID] = append(anchorEdges[anchorID], oe)

			if nbrID != request.Seed && resolved && nbr != nil && inBroadScope(nbr) {
				if _, seen := walkedDepth[nbrID]; !seen {
					totalWalkStates++
					if totalWalkStates > statesBudget {
						return graph.BFSAdmissionSnapshot{}, false, nil
					}
					walkedDepth[nbrID] = depth + 1
					if _, queued := nextFrontierSeen[nbrID]; !queued {
						nextFrontierSeen[nbrID] = struct{}{}
						nextFrontier = append(nextFrontier, nbrID)
					}
				}
			}
		}
		frontier = nextFrontier
	}

	out := graph.BFSAdmissionSnapshot{
		Nodes:     make(map[string]*graph.Node, len(walkedDepth)),
		Adjacency: make(map[string]graph.KindAdjacency, len(walkedDepth)),
	}
	for id := range walkedDepth {
		if id != request.Seed {
			if n := hydratedNodes[id]; n != nil {
				out.Nodes[id] = n
			}
		}
	}
	room := request.Limit - len(walkedDepth)
	for anchorID, d := range walkedDepth {
		if d >= request.Depth {
			continue
		}
		rawCount, countErr := s.countAnchorEdges(ctx, anchorCol, edgeIdx, anchorID, request.Limit)
		if countErr != nil {
			return graph.BFSAdmissionSnapshot{}, false, countErr
		}
		values := anchorEdges[anchorID]
		total := rawCount
		if total >= room {
			total = len(values)
			if request.Limit > 0 && total > request.Limit {
				total = request.Limit
			}
		}
		sort.SliceStable(values, func(i, j int) bool {
			if request.Direction == graph.DirectionBackward {
				if values[i].edge.Kind != values[j].edge.Kind {
					return values[i].edge.Kind < values[j].edge.Kind
				}
			} else if values[i].edge.Line != values[j].edge.Line {
				return values[i].edge.Line < values[j].edge.Line
			}
			return values[i].id < values[j].id
		})
		adj := graph.KindAdjacency{Total: total, Edges: make([]*graph.Edge, 0, len(values))}
		for _, v := range values {
			adj.Edges = append(adj.Edges, v.edge)
		}
		out.Adjacency[anchorID] = adj
	}
	return out, true, ctx.Err()
}

var bfsAdmissionStructuralSQL = strings.NewReplacer("kind", "e.kind", "to_id", "e.to_id").Replace(structuralTargetInvalidSQL)

func bfsAdmissionFrontierSQL(request graph.BFSAdmissionRequest, anchors int, edgeMask string) string {
	anchorCol, _, edgeIdx := bfsAdmissionColumns(request.Direction)
	anchor := anchorCol + ` IN (` + inPlaceholders(anchors) + `)`
	if anchors == 1 {
		// Turso only seeks by view_gen for IN (?), even on the endpoint index.
		anchor = anchorCol + ` = ?`
	}
	return `SELECT e.id, ` + lookupEdgeCols + ` FROM edges e INDEXED BY ` + edgeIdx + `
		WHERE e.view_gen = ? AND ` + anchor + `
		AND e.kind IN (` + inPlaceholders(len(request.Kinds)) + `)
		AND NOT ` + bfsAdmissionStructuralSQL + edgeMask
}

func (s *Store) fetchSingleNodeByID(ctx context.Context, id string) (*graph.Node, error) {
	if id == "" {
		return nil, nil
	}
	m, err := s.fetchNodesMapByIDs(ctx, []string{id})
	if err != nil {
		return nil, err
	}
	return m[id], nil
}

func (s *Store) fetchNodesMapByIDs(ctx context.Context, ids []string) (map[string]*graph.Node, error) {
	out := make(map[string]*graph.Node, len(ids))
	for i := 0; i < len(ids); i += lookupChunkSize {
		end := minInt(i+lookupChunkSize, len(ids))
		chunk := ids[i:end]
		q := `SELECT ` + lookupNodeCols + ` FROM ` + nodesByIDSource + ` WHERE id IN (` + inPlaceholders(len(chunk)) + `) AND view_gen = ?`
		args := append(toAnyArgs(chunk), s.viewGen)
		nodes, err := s.queryNodesSQLContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		for _, n := range nodes {
			if n != nil {
				out[n.ID] = n
			}
		}
	}
	return out, nil
}

func (s *Store) countAnchorEdges(ctx context.Context, anchorCol, edgeIdx, anchorID string, limit int) (int, error) {
	q := `SELECT COUNT(*) FROM (SELECT 1 FROM edges AS e INDEXED BY ` + edgeIdx + ` WHERE e.view_gen = ? AND ` + anchorCol + ` = ? LIMIT ?)`
	rows, err := outlineRows(ctx, s.db, outlineQuery{sql: q, args: []any{s.viewGen, anchorID, limit}})
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int
	if rows.Next() {
		if err := rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	return n, rows.Err()
}

type bfsEdgeWithIDScanner struct {
	rows *sql.Rows
	id   *int64
}

func (s bfsEdgeWithIDScanner) Scan(edgeDest ...any) error {
	dest := make([]any, 0, len(edgeDest)+1)
	dest = append(dest, s.id)
	dest = append(dest, edgeDest...)
	return s.rows.Scan(dest...)
}
