package store_turso

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/search"
	"github.com/zzet/gortex/internal/tursonative"
)

// This file implements graph.SymbolSearcher + graph.SymbolBundleSearcher on the
// native Turso backend using the relational symbol_fts table and its Tantivy FTS
// index idx_symbol_fts declared in schema.go.
//
// Semantics:
//
//   - Code-symbol tokenization runs at write time into symbol_tokens alongside
//     symbol_raw, signature, and body so camelCase, snake_case, ::, ., and /
//     boundaries match reliably under Turso's Tantivy FTS tokenizer.
//
//   - BulkUpsertSymbolFTS and ResetSymbolFTS wipe only rows owned by
//     (view_gen, repo_prefix), keeping sibling repos isolated.
//
//   - SearchSymbols tier 0: literal identifier queries resolve exact node names
//     directly with score 100.0; misses fall through to Tantivy fts_match /
//     fts_score over (symbol_tokens, signature, body).
//
//   - Turso FTS does not expose uncommitted writes within an open transaction, so
//     all mutating FTS methods commit before returning and call OPTIMIZE INDEX
//     from BuildSymbolIndex after bulk loads.

// Compile-time assertions: *Store satisfies the symbol-search capabilities.
var (
	_ graph.SymbolSearcher             = (*Store)(nil)
	_ graph.SymbolFTSBatchUpserter     = (*Store)(nil)
	_ graph.SymbolFTSRepoResetter      = (*Store)(nil)
	_ graph.SymbolFTSRepoReplacer      = (*Store)(nil)
	_ graph.SymbolFTSBatchDeleter      = (*Store)(nil)
	_ graph.SymbolBundleSearcher       = (*Store)(nil)
	_ graph.ScopedSymbolBundleSearcher = (*Store)(nil)
	_ graph.BundleFingerprintSink      = (*Store)(nil)
)

// ftsInsertChunkRows bounds the rows per multi-row INSERT into symbol_fts.
// Each row binds 7 host params (view_gen, node_id, repo_prefix, symbol_raw,
// symbol_tokens, signature, body); 130 rows is 910 params, below SQLite/Turso's
// conservative 999-variable limit.
const ftsInsertChunkRows = 130

// UpsertSymbolFTS is the compatibility single-item entry point. Incremental
// indexing uses BatchUpsertSymbolFTS.
func (s *Store) UpsertSymbolFTS(nodeID, tokens string) error {
	return s.BatchUpsertSymbolFTS([]graph.SymbolFTSItem{{NodeID: nodeID, Tokens: tokens}})
}

// SymbolFTSCount reports how many symbols are indexed in the active view
// generation.
func (s *Store) SymbolFTSCount() (int, error) {
	var count int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM symbol_fts WHERE view_gen = ?`, s.viewGen).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

// symbolFTSBatchStats records bounded SQL statements executed by an
// incremental batch.
type symbolFTSBatchStats struct {
	allocatorQueries    int
	lookupStatements    int
	deleteStatements    int
	insertStatements    int
	ownershipStatements int
	commits             int
}

// ResetSymbolFTS deletes one repository's symbol FTS rows in the active view
// generation.
func (s *Store) ResetSymbolFTS(repoPrefix string) error {
	s.markFreshFTSIncomplete(s.viewGen)
	return s.withMVCCWriteTx(context.Background(), "reset_symbol_fts", func(ctx context.Context, tx *sql.Tx) error {
		_, err := countSymbolFTSWrite(tx.ExecContext(ctx, `DELETE FROM symbol_fts WHERE view_gen = ? AND repo_prefix = ?`, s.viewGen, tursonative.ValidUTF8(repoPrefix)))
		return err
	})
}

// BatchUpsertSymbolFTS replaces only the supplied symbols without wiping the
// repository corpus.
func (s *Store) BatchUpsertSymbolFTS(items []graph.SymbolFTSItem) error {
	_, err := s.batchUpsertSymbolFTS(items)
	return err
}

// BatchDeleteSymbolFTS removes the supplied node documents in one transaction.
func (s *Store) BatchDeleteSymbolFTS(nodeIDs []string) error {
	ids := make([]string, 0, len(nodeIDs))
	seen := make(map[string]struct{}, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		if nodeID == "" {
			continue
		}
		if _, duplicate := seen[nodeID]; duplicate {
			continue
		}
		seen[nodeID] = struct{}{}
		ids = append(ids, nodeID)
	}
	if len(ids) == 0 {
		return nil
	}

	if err := s.withMVCCWriteTx(context.Background(), "batch_delete_symbol_fts", func(_ context.Context, tx *sql.Tx) error {
		return s.deleteSymbolFTSTx(tx, ids)
	}); err != nil {
		return err
	}
	s.forgetFreshFTSNodes(s.viewGen, ids)
	return nil
}

// deleteSymbolFTSTx deletes only the supplied node IDs in the caller's existing
// write transaction.
func (s *Store) deleteSymbolFTSTx(tx *sql.Tx, ids []string) error {
	const deleteChunk = 500
	for start := 0; start < len(ids); start += deleteChunk {
		end := minInt(start+deleteChunk, len(ids))
		chunk := ids[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, 0, len(chunk)+1)
		args = append(args, s.viewGen)
		for _, nodeID := range chunk {
			args = append(args, nodeID)
		}
		if _, err := countSymbolFTSWrite(tx.Exec(`DELETE FROM symbol_fts WHERE view_gen = ? AND node_id IN (`+placeholders+`)`, args...)); err != nil {
			return err
		}
	}
	return nil
}

// dedupeSymbolFTSItems drops empty IDs and collapses repeats with
// last-write-wins semantics.
func dedupeSymbolFTSItems(items []graph.SymbolFTSItem) []graph.SymbolFTSItem {
	positions := make(map[string]int, len(items))
	deduped := make([]graph.SymbolFTSItem, 0, len(items))
	for _, item := range items {
		if item.NodeID == "" {
			continue
		}
		if pos, ok := positions[item.NodeID]; ok {
			deduped[pos] = item
			continue
		}
		positions[item.NodeID] = len(deduped)
		deduped = append(deduped, item)
	}
	return deduped
}

type symbolNodeMeta struct {
	repoPrefix string
	name       string
	signature  string
}

type symbolFTSRowPayload struct {
	nodeID       string
	repoPrefix   string
	symbolRaw    string
	symbolTokens string
	signature    string
	body         string
}

func fetchSymbolNodeMetaTx(tx *sql.Tx, viewGen int64, ids []string) (map[string]symbolNodeMeta, error) {
	out := make(map[string]symbolNodeMeta, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	const queryChunk = 500
	for start := 0; start < len(ids); start += queryChunk {
		end := minInt(start+queryChunk, len(ids))
		chunk := ids[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, 0, len(chunk)+1)
		args = append(args, viewGen)
		for _, id := range chunk {
			args = append(args, id)
		}
		rows, err := tx.Query(`SELECT id, repo_prefix, name, COALESCE(search_signature, '') FROM nodes WHERE view_gen = ? AND id IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			var meta symbolNodeMeta
			if err := rows.Scan(&id, &meta.repoPrefix, &meta.name, &meta.signature); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[id] = meta
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

func fetchExistingSymbolFTSTx(tx *sql.Tx, viewGen int64, ids []string) (map[string]symbolFTSRowPayload, error) {
	out := make(map[string]symbolFTSRowPayload, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	const queryChunk = 500
	for start := 0; start < len(ids); start += queryChunk {
		end := minInt(start+queryChunk, len(ids))
		chunk := ids[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, 0, len(chunk)+1)
		args = append(args, viewGen)
		for _, id := range chunk {
			args = append(args, id)
		}
		rows, err := tx.Query(`SELECT node_id, repo_prefix, symbol_raw, symbol_tokens, signature, body FROM symbol_fts WHERE view_gen = ? AND node_id IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var r symbolFTSRowPayload
			if err := rows.Scan(&r.nodeID, &r.repoPrefix, &r.symbolRaw, &r.symbolTokens, &r.signature, &r.body); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[r.nodeID] = r
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

func buildSymbolFTSPayload(item graph.SymbolFTSItem, meta symbolNodeMeta, hasMeta bool, fallbackRepo string) symbolFTSRowPayload {
	nodeID := tursonative.ValidUTF8(item.NodeID)
	body := tursonative.ValidUTF8(item.Tokens)
	repoPrefix := tursonative.ValidUTF8(fallbackRepo)
	symbolRaw := ""
	signature := ""
	if hasMeta {
		if meta.repoPrefix != "" || repoPrefix == "" {
			repoPrefix = tursonative.ValidUTF8(meta.repoPrefix)
		}
		symbolRaw = tursonative.ValidUTF8(meta.name)
		signature = tursonative.ValidUTF8(meta.signature)
	}
	tokenSource := body
	if symbolRaw != "" {
		if tokenSource != "" {
			tokenSource = symbolRaw + " " + tokenSource
		} else {
			tokenSource = symbolRaw
		}
	}
	symbolTokens := BuildCodeSymbolTokens(tokenSource)
	return symbolFTSRowPayload{
		nodeID:       nodeID,
		repoPrefix:   repoPrefix,
		symbolRaw:    symbolRaw,
		symbolTokens: symbolTokens,
		signature:    signature,
		body:         body,
	}
}

func upsertSymbolFTSChunkTx(tx *sql.Tx, viewGen int64, fallbackRepo string, chunk []graph.SymbolFTSItem, checkNoop bool, stats *symbolFTSBatchStats, collect *[]SymbolFTSRow) error {
	ids := make([]string, len(chunk))
	for i, it := range chunk {
		ids[i] = tursonative.ValidUTF8(it.NodeID)
	}
	metas, err := fetchSymbolNodeMetaTx(tx, viewGen, ids)
	if err != nil {
		return err
	}
	if stats != nil {
		stats.lookupStatements++
	}
	var existing map[string]symbolFTSRowPayload
	if checkNoop {
		existing, err = fetchExistingSymbolFTSTx(tx, viewGen, ids)
		if err != nil {
			return err
		}
		if stats != nil {
			stats.lookupStatements++
		}
	}

	toWrite := make([]symbolFTSRowPayload, 0, len(chunk))
	for _, it := range chunk {
		meta, hasMeta := metas[it.NodeID]
		payload := buildSymbolFTSPayload(it, meta, hasMeta, fallbackRepo)
		if checkNoop {
			if prev, ok := existing[payload.nodeID]; ok && prev == payload {
				if collect != nil {
					*collect = append(*collect, SymbolFTSRow{
						NodeID:     payload.nodeID,
						RepoPrefix: payload.repoPrefix,
						Tokens:     payload.symbolTokens,
					})
				}
				continue
			}
		}
		toWrite = append(toWrite, payload)
		if collect != nil {
			*collect = append(*collect, SymbolFTSRow{
				NodeID:     payload.nodeID,
				RepoPrefix: payload.repoPrefix,
				Tokens:     payload.symbolTokens,
			})
		}
	}
	if len(toWrite) == 0 {
		return nil
	}

	var insert strings.Builder
	insert.WriteString(`INSERT OR REPLACE INTO symbol_fts (view_gen, node_id, repo_prefix, symbol_raw, symbol_tokens, signature, body) VALUES `)
	args := make([]any, 0, len(toWrite)*7)
	for i, p := range toWrite {
		if i > 0 {
			insert.WriteByte(',')
		}
		insert.WriteString(`(?,?,?,?,?,?,?)`)
		args = append(args, viewGen, p.nodeID, p.repoPrefix, p.symbolRaw, p.symbolTokens, p.signature, p.body)
	}
	if _, err := countSymbolFTSWrite(tx.Exec(insert.String(), args...)); err != nil {
		return err
	}
	if stats != nil {
		stats.insertStatements++
	}
	return nil
}

func (s *Store) batchUpsertSymbolFTS(items []graph.SymbolFTSItem) (symbolFTSBatchStats, error) {
	var stats symbolFTSBatchStats
	if len(items) == 0 {
		return stats, nil
	}
	items = dedupeSymbolFTSItems(items)
	if len(items) == 0 {
		return stats, nil
	}

	var committedFresh []SymbolFTSRow
	if err := s.withMVCCWriteTx(context.Background(), "batch_upsert_symbol_fts", func(_ context.Context, tx *sql.Tx) error {
		attemptStats := symbolFTSBatchStats{}
		var fresh *[]SymbolFTSRow
		if s.viewGen > baseViewGeneration && !freshFTSOff.Load() {
			collected := make([]SymbolFTSRow, 0, len(items))
			fresh = &collected
		}
		for start := 0; start < len(items); start += ftsInsertChunkRows {
			end := minInt(start+ftsInsertChunkRows, len(items))
			if err := upsertSymbolFTSChunkTx(tx, s.viewGen, "", items[start:end], true, &attemptStats, fresh); err != nil {
				return err
			}
		}
		stats = attemptStats
		if fresh != nil {
			committedFresh = *fresh
		} else {
			committedFresh = nil
		}
		return nil
	}); err != nil {
		return stats, err
	}
	stats.commits++
	if committedFresh != nil {
		s.recordFreshFTS(s.viewGen, committedFresh)
	}
	return stats, nil
}

// ReplaceSymbolFTS swaps one repository's whole symbol corpus atomically.
// Items produced by produce are buffered before acquiring the single-writer
// transaction so produce can safely read from s.db without self-deadlocking on
// Turso's single-connection pool.
func (s *Store) ReplaceSymbolFTS(repoPrefix string, produce func(emit func([]graph.SymbolFTSItem) error) error) error {
	if produce == nil {
		return nil
	}
	s.markFreshFTSIncomplete(s.viewGen)
	var collected []graph.SymbolFTSItem
	emit := func(batch []graph.SymbolFTSItem) error {
		collected = append(collected, batch...)
		return nil
	}
	if err := produce(emit); err != nil {
		return err
	}
	items := dedupeSymbolFTSItems(collected)

	cleanRepo := tursonative.ValidUTF8(repoPrefix)
	return s.withMVCCWriteTx(context.Background(), "replace_symbol_fts", func(_ context.Context, tx *sql.Tx) error {
		if _, err := countSymbolFTSWrite(tx.Exec(`DELETE FROM symbol_fts WHERE view_gen = ? AND repo_prefix = ?`, s.viewGen, cleanRepo)); err != nil {
			return err
		}
		for start := 0; start < len(items); start += ftsInsertChunkRows {
			end := minInt(start+ftsInsertChunkRows, len(items))
			if err := upsertSymbolFTSChunkTx(tx, s.viewGen, cleanRepo, items[start:end], false, nil, nil); err != nil {
				return err
			}
		}
		return nil
	})
}

// BulkUpsertSymbolFTS wipes repoPrefix's stale rows and inserts deduped items
// atomically in one transaction.
func (s *Store) BulkUpsertSymbolFTS(repoPrefix string, items []graph.SymbolFTSItem) error {
	if len(items) == 0 {
		return nil
	}
	s.markFreshFTSIncomplete(s.viewGen)
	items = dedupeSymbolFTSItems(items)
	if len(items) == 0 {
		return nil
	}

	cleanRepo := tursonative.ValidUTF8(repoPrefix)
	return s.withMVCCWriteTx(context.Background(), "bulk_upsert_symbol_fts", func(_ context.Context, tx *sql.Tx) error {
		if _, err := countSymbolFTSWrite(tx.Exec(`DELETE FROM symbol_fts WHERE view_gen = ? AND repo_prefix = ?`, s.viewGen, cleanRepo)); err != nil {
			return err
		}
		for start := 0; start < len(items); start += ftsInsertChunkRows {
			end := minInt(start+ftsInsertChunkRows, len(items))
			if err := upsertSymbolFTSChunkTx(tx, s.viewGen, cleanRepo, items[start:end], false, nil, nil); err != nil {
				return err
			}
		}
		return nil
	})
}

// BuildSymbolIndex runs OPTIMIZE INDEX idx_symbol_fts on base view updates to
// compact Tantivy segments after bulk loads or deletions.
func (s *Store) BuildSymbolIndex() error {
	if s.viewGen > 0 {
		return nil
	}
	s.writeMu.Lock()
	var event bulkFinalizeEvent
	merged := false
	defer func() {
		s.writeMu.Unlock()
		if merged {
			s.emitBulkFinalizeEvent(event)
		}
	}()
	if s.coordinatedBulkLoad {
		s.deferredFTSOptimize = true
		return nil
	}
	event = s.optimizeFTSIndexLocked("idx_symbol_fts", `OPTIMIZE INDEX idx_symbol_fts`)
	merged = true
	return nil
}

// SearchSymbols runs a symbol query and returns hits ordered by descending
// relevance (higher Score = more relevant).
func (s *Store) SearchSymbols(query string, limit int) ([]graph.SymbolHit, error) {
	return s.SearchSymbolsContext(context.Background(), query, limit)
}

// SearchSymbolsContext is SearchSymbols with request cancellation propagated.
func (s *Store) SearchSymbolsContext(ctx context.Context, query string, limit int) ([]graph.SymbolHit, error) {
	return s.SearchSymbolsRepoScopedContext(ctx, query, nil, limit)
}

// SearchSymbolsRepoScoped narrows results to repoAllow prefixes in SQL.
func (s *Store) SearchSymbolsRepoScoped(query string, repoAllow []string, limit int) ([]graph.SymbolHit, error) {
	return s.SearchSymbolsRepoScopedContext(context.Background(), query, repoAllow, limit)
}

// SearchSymbolsRepoScopedContext is SearchSymbolsRepoScoped with request
// cancellation propagated.
func (s *Store) SearchSymbolsRepoScopedContext(ctx context.Context, query string, repoAllow []string, limit int) ([]graph.SymbolHit, error) {
	return s.searchSymbolsPathScopedContext(ctx, query, repoAllow, nil, limit)
}

func (s *Store) searchSymbolsPathScopedContext(ctx context.Context, query string, repoAllow, pathPrefixes []string, limit int) ([]graph.SymbolHit, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if query == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 20
	}
	var allowed map[string]struct{}
	if len(repoAllow) > 0 {
		allowed = make(map[string]struct{}, len(repoAllow))
		for _, r := range repoAllow {
			allowed[r] = struct{}{}
		}
	}

	// Tier 0: exact-name lookup for identifier-shaped queries.
	if isIdentifierQuery(query) {
		ns, err := s.symbolExactNodesContext(ctx, query)
		if err != nil {
			return nil, err
		}
		if len(ns) > 0 {
			out := make([]graph.SymbolHit, 0, minInt(len(ns), limit))
			for _, n := range ns {
				if n.ID == "" || !tier0ShortCircuitKind(n.Kind) {
					continue
				}
				if allowed != nil && n.RepoPrefix != "" {
					if _, ok := allowed[n.RepoPrefix]; !ok {
						continue
					}
				}
				if !symbolPathAllowed(n.FilePath, n.RepoPrefix, pathPrefixes) {
					continue
				}
				out = append(out, graph.SymbolHit{NodeID: n.ID, Score: 100.0})
				if len(out) >= limit {
					break
				}
			}
			if len(out) > 0 {
				return out, nil
			}
		}
	}

	match := buildSymbolFTSQuery(query, true)
	if match == "" {
		return nil, nil
	}

	var sb strings.Builder
	sb.WriteString(`SELECT node_id, fts_score(symbol_tokens, signature, body, ?1) AS score
FROM symbol_fts
WHERE fts_match(symbol_tokens, signature, body, ?1)
  AND view_gen = ?2`)
	args := []any{match, s.viewGen}
	nextParam := 3

	if len(repoAllow) > 0 {
		sb.WriteString(` AND repo_prefix IN (''`)
		for _, r := range repoAllow {
			sb.WriteString(fmt.Sprintf(",?%d", nextParam))
			nextParam++
			args = append(args, r)
		}
		sb.WriteByte(')')
	}
	if len(pathPrefixes) > 0 {
		predicate, pathArgs := symbolPathPredicateNumbered(pathPrefixes, &nextParam)
		sb.WriteString(fmt.Sprintf(` AND node_id IN (SELECT path_node.id FROM nodes AS path_node WHERE path_node.view_gen = ?%d AND (`+predicate+`))`, nextParam))
		nextParam++
		args = append(args, s.viewGen)
		args = append(args, pathArgs...)
	}
	sb.WriteString(fmt.Sprintf(` ORDER BY score DESC LIMIT ?%d`, nextParam))
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hits []graph.SymbolHit
	for rows.Next() {
		var (
			id    string
			score float64
		)
		if err := rows.Scan(&id, &score); err != nil {
			return nil, err
		}
		if id == "" {
			continue
		}
		hits = append(hits, graph.SymbolHit{NodeID: id, Score: score})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

type symbolExactNode struct {
	FilePath   string
	ID         string
	Kind       graph.NodeKind
	RepoPrefix string
}

// symbolExactNodesContext reads only the fields the tier-0 short circuit uses.
func (s *Store) symbolExactNodesContext(ctx context.Context, name string) ([]symbolExactNode, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, kind, repo_prefix, file_path
FROM nodes
WHERE name = ? AND view_gen = ?
ORDER BY id`, tursonative.ValidUTF8(name), s.viewGen)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []symbolExactNode
	for rows.Next() {
		var (
			n    symbolExactNode
			kind string
		)
		if err := rows.Scan(&n.ID, &kind, &n.RepoPrefix, &n.FilePath); err != nil {
			return nil, err
		}
		n.Kind = graph.NodeKind(kind)
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func tier0ShortCircuitKind(k graph.NodeKind) bool {
	switch k {
	case graph.KindModule, graph.KindPackage, graph.KindFile, graph.KindImport,
		graph.KindLocal, graph.KindParam, graph.KindGenericParam, graph.KindClosure,
		graph.KindBuiltin:
		return false
	}
	return true
}

// buildFTSMatch builds a Tantivy-safe query string. When normalize is true it
// produces field-boosted queries over symbol_tokens/signature/body; when false
// it builds a sanitized content query over body.
func (s *Store) buildFTSMatch(query string, normalize bool) string {
	if normalize {
		return buildSymbolFTSQuery(query, true)
	}
	return BuildContentFTSQuery(query)
}

// SearchSymbolBundles returns ranked hits hydrated with nodes and in/out edges.
func (s *Store) SearchSymbolBundles(query string, limit int) ([]graph.SymbolBundle, error) {
	return s.SearchSymbolBundlesContext(context.Background(), query, limit)
}

// SearchSymbolBundlesContext is SearchSymbolBundles with cancellation.
func (s *Store) SearchSymbolBundlesContext(ctx context.Context, query string, limit int) ([]graph.SymbolBundle, error) {
	stats, observe := bundleTimingsForContext(ctx)
	if observe != nil {
		defer func() { observe(*stats) }()
	}
	rankStart := bundleLegStart(stats)
	hits, err := s.SearchSymbolsContext(ctx, query, limit)
	if stats != nil {
		stats.RankMS = bundleLegMS(rankStart)
		stats.RankedHits = len(hits)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.bundlesForHits(hits, stats)
}

// SearchSymbolBundlesRepoScoped is SearchSymbolBundles narrowed to repoAllow.
func (s *Store) SearchSymbolBundlesRepoScoped(query string, repoAllow []string, limit int) ([]graph.SymbolBundle, error) {
	return s.SearchSymbolBundlesRepoScopedContext(context.Background(), query, repoAllow, limit)
}

// SearchSymbolBundlesRepoScopedContext is SearchSymbolBundlesRepoScoped with cancellation.
func (s *Store) SearchSymbolBundlesRepoScopedContext(ctx context.Context, query string, repoAllow []string, limit int) ([]graph.SymbolBundle, error) {
	stats, observe := bundleTimingsForContext(ctx)
	if observe != nil {
		defer func() { observe(*stats) }()
	}
	rankStart := bundleLegStart(stats)
	hits, err := s.SearchSymbolsRepoScopedContext(ctx, query, repoAllow, limit)
	if stats != nil {
		stats.RankMS = bundleLegMS(rankStart)
		stats.RankedHits = len(hits)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.bundlesForHits(hits, stats)
}

func (s *Store) bundlesForHits(hits []graph.SymbolHit, stats *search.SymbolBundleTimings) ([]graph.SymbolBundle, error) {
	if len(hits) == 0 {
		return nil, nil
	}

	ids := make([]string, 0, len(hits))
	scoreByID := make(map[string]float64, len(hits))
	for _, h := range hits {
		if h.NodeID == "" {
			continue
		}
		if _, dup := scoreByID[h.NodeID]; dup {
			continue
		}
		scoreByID[h.NodeID] = h.Score
		ids = append(ids, h.NodeID)
	}
	if len(ids) == 0 {
		return nil, nil
	}

	cached := make(map[string]graph.SymbolBundle, len(ids))
	missIDs := ids
	if s.bundles != nil {
		missIDs = missIDs[:0:0]
		for _, id := range ids {
			if b, ok := s.bundles.lookup(s.viewGen, id); ok {
				cached[id] = b
				continue
			}
			missIDs = append(missIDs, id)
		}
	}

	if stats != nil {
		stats.UniqueIDs = len(ids)
		stats.CacheHits = len(cached)
		stats.CacheMisses = len(missIDs)
	}

	var nodes map[string]*graph.Node
	var out, in map[string][]*graph.Edge
	if len(missIDs) > 0 {
		legStart := bundleLegStart(stats)
		nodes = s.GetNodesByIDs(missIDs)
		if stats != nil {
			stats.NodeMS = bundleLegMS(legStart)
			stats.NodeRows = len(nodes)
		}
		legStart = bundleLegStart(stats)
		out = s.GetOutEdgesByNodeIDs(missIDs)
		if stats != nil {
			stats.OutMS = bundleLegMS(legStart)
			for _, rows := range out {
				stats.OutRows += len(rows)
			}
		}
		legStart = bundleLegStart(stats)
		in = s.GetInEdgesByNodeIDs(missIDs)
		if stats != nil {
			stats.InMS = bundleLegMS(legStart)
			for _, rows := range in {
				stats.InRows += len(rows)
			}
		}
	}

	bundles := make([]graph.SymbolBundle, 0, len(ids))
	for _, id := range ids {
		if b, ok := cached[id]; ok {
			b.Score = scoreByID[id]
			bundles = append(bundles, b)
			continue
		}
		n := nodes[id]
		if n == nil {
			continue
		}
		b := graph.SymbolBundle{
			Node:     n,
			Score:    scoreByID[id],
			OutEdges: out[id],
			InEdges:  in[id],
		}
		if s.bundles != nil {
			s.bundles.store(s.viewGen, b)
		}
		bundles = append(bundles, b)
	}
	return bundles, nil
}

func isIdentifierQuery(q string) bool {
	if q == "" {
		return false
	}
	for _, r := range q {
		switch r {
		case ' ', '\t', '\n', '/', '.', ':', ',':
			return false
		}
	}
	return true
}

// SearchSymbolBundlesPathScopedContext narrows ranked candidates by repo and
// slash-boundary file path prefixes.
func (s *Store) SearchSymbolBundlesPathScopedContext(ctx context.Context, query string, repos, paths []string, limit int) ([]graph.SymbolBundle, error) {
	stats, observe := bundleTimingsForContext(ctx)
	if observe != nil {
		defer func() { observe(*stats) }()
	}
	rankStart := bundleLegStart(stats)
	hits, err := s.searchSymbolsPathScopedContext(ctx, query, repos, paths, limit)
	if stats != nil {
		stats.RankMS = bundleLegMS(rankStart)
		stats.RankedHits = len(hits)
	}
	if err != nil {
		return nil, err
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.bundlesForHits(hits, stats)
}

func symbolPathAllowed(filePath, repo string, paths []string) bool {
	if len(paths) == 0 {
		return true
	}
	rel := strings.ReplaceAll(filePath, "\\", "/")
	if repo != "" {
		rel = strings.TrimPrefix(rel, repo+"/")
	}
	for _, path := range paths {
		if rel == path || strings.HasPrefix(rel, path+"/") {
			return true
		}
	}
	return false
}

func symbolPathPredicate(paths []string) (string, []any) {
	next := 1
	return symbolPathPredicateNumbered(paths, &next)
}

func symbolPathPredicateNumbered(paths []string, nextParam *int) (string, []any) {
	normalized := `replace(path_node.file_path, '\', '/')`
	relative := `(CASE WHEN path_node.repo_prefix <> '' AND substr(` + normalized + `,1,length(path_node.repo_prefix)+1) = path_node.repo_prefix || '/' THEN substr(` + normalized + `,length(path_node.repo_prefix)+2) ELSE ` + normalized + ` END)`
	clauses := make([]string, 0, len(paths))
	args := make([]any, 0, len(paths)*3)
	for _, path := range paths {
		p1 := *nextParam
		p2 := p1 + 1
		p3 := p1 + 2
		*nextParam += 3
		clauses = append(clauses, fmt.Sprintf("%s = ?%d OR substr(%s,1,length(?%d)+1) = ?%d || '/'", relative, p1, relative, p2, p3))
		args = append(args, path, path, path)
	}
	return strings.Join(clauses, " OR "), args
}

func bundleTimingsForContext(ctx context.Context) (*search.SymbolBundleTimings, func(search.SymbolBundleTimings)) {
	observe := search.SymbolBundleTimingsObserver(ctx)
	if observe == nil {
		return nil, nil
	}
	return &search.SymbolBundleTimings{Calls: 1}, observe
}

func bundleLegStart(stats *search.SymbolBundleTimings) time.Time {
	if stats == nil {
		return time.Time{}
	}
	return time.Now()
}

func bundleLegMS(start time.Time) float64 {
	return float64(time.Since(start)) / float64(time.Millisecond)
}
