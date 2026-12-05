package store_turso

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// SymbolFTSStats are corpus statistics for symbol_fts: document count, total
// token count, and a corpus stamp.
type SymbolFTSStats struct {
	Rows   int64
	Tokens int64
	Stamp  string
	Lo, Hi int64
}

// SymbolFTSStats reads whole-table statistics and stamp from symbol_fts.
func (s *Store) SymbolFTSStats(ctx context.Context) (SymbolFTSStats, error) {
	var out SymbolFTSStats
	if s.coreless() {
		return out, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := s.db.QueryRowContext(ctx, `SELECT
		COUNT(*),
		COALESCE(SUM(CASE WHEN symbol_tokens = '' THEN 0 ELSE LENGTH(symbol_tokens) - LENGTH(REPLACE(symbol_tokens, ' ', '')) + 1 END), 0)
	FROM symbol_fts`).Scan(&out.Rows, &out.Tokens)
	if err != nil {
		return out, err
	}
	out.Stamp = s.symbolFTSCorpusStamp()
	return out, nil
}

var generationFTSStats sync.Map // key: generationFTSStatsKey

type generationFTSStatsKey struct {
	core       *storeCore
	generation int64
}

// SymbolFTSGenerationStats returns one generation's document/token counts,
// rowid span, and stamp.
func (s *Store) SymbolFTSGenerationStats(ctx context.Context, generation int64) (SymbolFTSStats, error) {
	var out SymbolFTSStats
	if s.coreless() {
		return out, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_, sealed := s.sealedGeneration(generation)
	key := generationFTSStatsKey{s.storeCore, generation}
	if sealed {
		if v, ok := generationFTSStats.Load(key); ok {
			return v.(SymbolFTSStats), nil
		}
	}
	err := s.db.QueryRowContext(ctx, `SELECT
		COUNT(*),
		COALESCE(SUM(CASE WHEN symbol_tokens = '' THEN 0 ELSE LENGTH(symbol_tokens) - LENGTH(REPLACE(symbol_tokens, ' ', '')) + 1 END), 0),
		COALESCE(MIN(rowid), 0),
		COALESCE(MAX(rowid), 0)
	FROM symbol_fts WHERE view_gen = ?`, generation).Scan(&out.Rows, &out.Tokens, &out.Lo, &out.Hi)
	if err != nil {
		return out, err
	}
	if !sealed {
		out.Stamp = "corpus:" + s.symbolFTSCorpusStamp()
		return out, nil
	}
	out.Stamp = "gen:" + strconv.FormatInt(generation, 10) + ":" + strconv.FormatInt(out.Lo, 10) + "-" +
		strconv.FormatInt(out.Hi, 10) + ":" + strconv.FormatInt(out.Rows, 10) + ":" + strconv.FormatInt(out.Tokens, 10)
	generationFTSStats.Store(key, out)
	return out, nil
}

// SymbolFTSPrefixHits returns, per prefix, the count of documents matching it
// in symbol_fts (whole table when generation < 0, or one generation).
func (s *Store) SymbolFTSPrefixHits(ctx context.Context, generation int64, prefixes []string) (map[string]int64, error) {
	out := make(map[string]int64, len(prefixes))
	if s.coreless() {
		return out, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if generation < 0 && s.rowCountersReady.Load() {
		if hits, err := s.symbolFTSPrefixHitsIncremental(ctx, prefixes); err == nil {
			return hits, nil
		}
	}
	var stamp string
	if generation < 0 {
		stamp = "corpus:" + s.symbolFTSCorpusStamp()
	} else {
		st, err := s.SymbolFTSGenerationStats(ctx, generation)
		if err != nil {
			return nil, err
		}
		stamp = st.Stamp
	}
	for _, prefix := range prefixes {
		term := ftsPrefixTerm(prefix)
		if term == "" {
			out[prefix] = 0
			continue
		}
		memo := stamp + "\x00" + strconv.FormatInt(generation, 10) + "\x00" + term
		if v, ok := symbolFTSPrefixMemo.Load(memoKey{s.storeCore, memo}); ok {
			out[prefix] = v.(int64)
			continue
		}
		var n int64
		var err error
		noteSymbolFTSPrefixWalk()
		if generation < 0 {
			err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE fts_match(symbol_tokens, signature, body, ?)`, term).Scan(&n)
		} else {
			err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE view_gen = ? AND fts_match(symbol_tokens, signature, body, ?)`, generation, term).Scan(&n)
		}
		if err != nil {
			return nil, fmt.Errorf("symbol fts prefix hits %q: %w", prefix, err)
		}
		symbolFTSPrefixMemo.Store(memoKey{s.storeCore, memo}, n)
		out[prefix] = n
	}
	return out, nil
}

type memoKey struct {
	core *storeCore
	key  string
}

var symbolFTSPrefixMemo sync.Map

// ftsPrefixTerm renders a prefix as a Tantivy prefix query against symbol_tokens.
func ftsPrefixTerm(prefix string) string {
	prefix = strings.ToLower(strings.TrimSpace(prefix))
	if prefix == "" {
		return ""
	}
	esc := EscapeTantivyTerm(prefix)
	if esc == "" {
		return ""
	}
	return "symbol_tokens:" + esc + "*"
}

// SymbolFTSRow is one document of a generation.
type SymbolFTSRow struct {
	RowID      int64
	NodeID     string
	RepoPrefix string
	Tokens     string
	TokenCount int
}

// SymbolFTSGenerationRows returns one generation's documents in rowid order
// after afterRowID, filtered by match when non-empty.
func (s *Store) SymbolFTSGenerationRows(ctx context.Context, generation int64, match string, afterRowID int64, limit int) (rows []SymbolFTSRow, next int64, err error) {
	if s.coreless() {
		return nil, 0, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		limit = 1000
	}
	var q string
	var args []any
	if match == "" {
		q = `SELECT rowid, node_id, repo_prefix, symbol_tokens
FROM symbol_fts
WHERE view_gen = ? AND rowid > ?
ORDER BY rowid LIMIT ?`
		args = []any{generation, afterRowID, limit + 1}
	} else {
		q = `SELECT rowid, node_id, repo_prefix, symbol_tokens
FROM symbol_fts
WHERE fts_match(symbol_tokens, signature, body, ?)
  AND view_gen = ? AND rowid > ?
ORDER BY rowid LIMIT ?`
		args = []any{match, generation, afterRowID, limit + 1}
	}
	cur, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, err
	}
	defer cur.Close()
	for cur.Next() {
		var r SymbolFTSRow
		if err := cur.Scan(&r.RowID, &r.NodeID, &r.RepoPrefix, &r.Tokens); err != nil {
			return nil, 0, err
		}
		r.TokenCount = len(strings.Fields(r.Tokens))
		rows = append(rows, r)
	}
	if err := cur.Err(); err != nil {
		return nil, 0, err
	}
	if len(rows) > limit {
		rows = rows[:limit]
		next = rows[len(rows)-1].RowID
	}
	return rows, next, ctx.Err()
}

var symbolFTSPrefixWalkObserver func()

func noteSymbolFTSPrefixWalk() {
	if observe := symbolFTSPrefixWalkObserver; observe != nil {
		observe()
	}
}

type symbolFTSPrefixBaseline struct {
	count int64
	rows  int64
	revs  map[int64]int64
}

type symbolFTSPrefixState struct {
	mu    sqliteWriteGate
	terms map[string]*symbolFTSPrefixBaseline
}

var symbolFTSPrefixStates sync.Map // *storeCore -> *symbolFTSPrefixState

const symbolFTSSmallGeneration = 64

func (s *Store) symbolFTSPrefixHitsIncremental(ctx context.Context, prefixes []string) (map[string]int64, error) {
	_, hits, err := s.symbolFTSScoringSnapshot(ctx, prefixes, true)
	return hits, err
}

func (s *Store) symbolFTSScoringSnapshot(ctx context.Context, prefixes []string, incremental bool) (SymbolFTSStats, map[string]int64, error) {
	var state *symbolFTSPrefixState
	if incremental {
		v, _ := symbolFTSPrefixStates.LoadOrStore(s.storeCore, &symbolFTSPrefixState{terms: map[string]*symbolFTSPrefixBaseline{}})
		state = v.(*symbolFTSPrefixState)
		if err := state.mu.LockContext(ctx); err != nil {
			return SymbolFTSStats{}, nil, err
		}
		defer state.mu.Unlock()
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return SymbolFTSStats{}, nil, err
	}
	defer tx.Rollback() //nolint:errcheck // read-only snapshot
	stats, err := symbolFTSStatsTx(ctx, tx)
	if err != nil {
		return SymbolFTSStats{}, nil, err
	}
	if !incremental {
		out := make(map[string]int64, len(prefixes))
		for _, prefix := range prefixes {
			term := ftsPrefixTerm(prefix)
			if term == "" {
				out[prefix] = 0
				continue
			}
			var count int64
			noteSymbolFTSPrefixWalk()
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE fts_match(symbol_tokens, signature, body, ?)`, term).Scan(&count); err != nil {
				return SymbolFTSStats{}, nil, err
			}
			out[prefix] = count
		}
		if err := ctx.Err(); err != nil {
			return SymbolFTSStats{}, nil, err
		}
		return stats, out, nil
	}
	revs := map[int64]int64{}
	rows, err := tx.QueryContext(ctx, `SELECT view_gen, rev FROM `+symbolFTSRevisionsTable)
	if err != nil {
		return SymbolFTSStats{}, nil, err
	}
	for rows.Next() {
		var generation, revision int64
		if err := rows.Scan(&generation, &revision); err != nil {
			_ = rows.Close()
			return SymbolFTSStats{}, nil, err
		}
		revs[generation] = revision
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return SymbolFTSStats{}, nil, err
	}
	if err := rows.Close(); err != nil {
		return SymbolFTSStats{}, nil, err
	}
	addedRows := map[int64][]SymbolFTSRow{}
	addedCounted := map[int64]int64{}
	streams := newSymbolFTSAddedStreams(tx, prefixes, state.terms, revs, stats.Rows, addedCounted)
	out := make(map[string]int64, len(prefixes))
	for _, prefix := range prefixes {
		term := ftsPrefixTerm(prefix)
		if term == "" {
			out[prefix] = 0
			continue
		}
		folded := strings.ToLower(strings.TrimSpace(prefix))
		base := state.terms[folded]
		fresh := base == nil
		var added []int64
		if !fresh {
			for g, r := range base.revs {
				if revs[g] != r {
					fresh = true
					break
				}
			}
		}
		if !fresh {
			for g := range revs {
				if _, known := base.revs[g]; !known {
					added = append(added, g)
				}
			}
			var addedDocs int64
			for _, g := range added {
				n, ok := addedCounted[g]
				if !ok {
					if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE view_gen = ?`, g).Scan(&n); err != nil {
						return SymbolFTSStats{}, nil, err
					}
					addedCounted[g] = n
				}
				addedDocs += n
			}
			if base.rows+addedDocs != stats.Rows {
				fresh = true
			}
		}
		if fresh {
			var n int64
			noteSymbolFTSPrefixWalk()
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE fts_match(symbol_tokens, signature, body, ?)`, term).Scan(&n); err != nil {
				return SymbolFTSStats{}, nil, err
			}
			state.terms[folded] = &symbolFTSPrefixBaseline{count: n, rows: stats.Rows, revs: cloneRevs(revs)}
			out[prefix] = n
			continue
		}
		var addedHits int64
		var remaining []int64
		for _, generation := range added {
			n, streamed, err := streams.count(ctx, generation, folded)
			if err != nil {
				return SymbolFTSStats{}, nil, err
			}
			if streamed {
				addedHits += n
			} else {
				remaining = append(remaining, generation)
			}
		}
		fallbackHits, err := s.generationsPrefixCountTx(ctx, tx, remaining, folded, term, addedRows)
		if err != nil {
			return SymbolFTSStats{}, nil, err
		}
		addedHits += fallbackHits
		count := base.count + addedHits
		state.terms[folded] = &symbolFTSPrefixBaseline{count: count, rows: stats.Rows, revs: cloneRevs(revs)}
		out[prefix] = count
	}
	if err := ctx.Err(); err != nil {
		return SymbolFTSStats{}, nil, err
	}
	return stats, out, nil
}

func (s *Store) generationPrefixCountTx(ctx context.Context, tx *sql.Tx, generation int64, folded, term string, cache map[int64][]SymbolFTSRow) (int64, error) {
	return s.generationsPrefixCountTx(ctx, tx, []int64{generation}, folded, term, cache)
}

func (s *Store) generationsPrefixCountTx(ctx context.Context, tx *sql.Tx, generations []int64, folded, term string, cache map[int64][]SymbolFTSRow) (int64, error) {
	var count int64
	var fallback []int64
	seen := make(map[int64]bool, len(generations))
	for _, generation := range generations {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if seen[generation] {
			continue
		}
		seen[generation] = true
		rows, ok := cache[generation]
		if !ok {
			cur, err := tx.QueryContext(ctx, `SELECT symbol_tokens FROM symbol_fts WHERE view_gen = ? LIMIT ?`, generation, symbolFTSSmallGeneration+1)
			if err != nil {
				return 0, err
			}
			for cur.Next() {
				var r SymbolFTSRow
				if err := cur.Scan(&r.Tokens); err != nil {
					_ = cur.Close()
					return 0, err
				}
				rows = append(rows, r)
			}
			if err := cur.Err(); err != nil {
				_ = cur.Close()
				return 0, err
			}
			if err := cur.Close(); err != nil {
				return 0, err
			}
			cache[generation] = rows
		}
		if len(rows) <= symbolFTSSmallGeneration && asciiFoldable(folded) {
			var n int64
			inGo := true
			for _, r := range rows {
				has, ascii := asciiTokensHavePrefix(r.Tokens, folded)
				if !ascii {
					inGo = false
					break
				}
				if has {
					n++
				}
			}
			if inGo {
				count += n
				continue
			}
		}
		fallback = append(fallback, generation)
	}
	if len(fallback) == 0 {
		return count, ctx.Err()
	}
	noteSymbolFTSPrefixWalk()
	const genChunk = 400
	for start := 0; start < len(fallback); start += genChunk {
		end := minInt(start+genChunk, len(fallback))
		chunk := fallback[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, 0, len(chunk)+1)
		args = append(args, term)
		for _, g := range chunk {
			args = append(args, g)
		}
		var n int64
		err := tx.QueryRowContext(ctx, `SELECT count(*) FROM symbol_fts WHERE fts_match(symbol_tokens, signature, body, ?) AND view_gen IN (`+placeholders+`)`, args...).Scan(&n)
		if err != nil {
			return 0, err
		}
		count += n
	}
	return count, nil
}

func asciiFoldable(term string) bool {
	if term == "" {
		return false
	}
	for i := 0; i < len(term); i++ {
		c := term[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func asciiTokensHavePrefix(text, prefix string) (has, ascii bool) {
	start := -1
	for i := 0; i <= len(text); i++ {
		alnum := false
		if i < len(text) {
			c := text[i]
			if c >= 0x80 {
				return false, false
			}
			alnum = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		}
		if alnum && start < 0 {
			start = i
		}
		if !alnum && start >= 0 {
			if !has && i-start >= len(prefix) && strings.EqualFold(text[start:start+len(prefix)], prefix) {
				has = true
			}
			start = -1
		}
	}
	return has, true
}

func cloneRevs(in map[int64]int64) map[int64]int64 {
	out := make(map[int64]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SymbolFTSViewGenerationRows runs match once across the requested generations
// and collects matching rows per generation up to perGeneration.
func (s *Store) SymbolFTSViewGenerationRows(ctx context.Context, generations []int64, match string, perGeneration int) (map[int64][]SymbolFTSRow, map[int64]bool, error) {
	if s.coreless() {
		return nil, nil, errMaintenanceNoCore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows := make(map[int64][]SymbolFTSRow, len(generations))
	over := make(map[int64]bool, len(generations))
	if match == "" || len(generations) == 0 {
		return rows, over, ctx.Err()
	}
	var gens []int64
	seen := make(map[int64]bool, len(generations))
	for _, g := range generations {
		if seen[g] {
			continue
		}
		seen[g] = true
		rows[g] = nil
		gens = append(gens, g)
	}
	if len(gens) == 0 {
		return rows, over, ctx.Err()
	}

	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(gens)), ",")
	q := `SELECT rowid, view_gen, node_id, repo_prefix, symbol_tokens
FROM symbol_fts
WHERE view_gen IN (` + placeholders + `)
  AND fts_match(symbol_tokens, signature, body, ?)
ORDER BY rowid`
	args := make([]any, 0, len(gens)+1)
	for _, g := range gens {
		args = append(args, g)
	}
	args = append(args, match)

	cur, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, nil, err
	}
	defer cur.Close()
	for cur.Next() {
		var r SymbolFTSRow
		var g int64
		if err := cur.Scan(&r.RowID, &g, &r.NodeID, &r.RepoPrefix, &r.Tokens); err != nil {
			return nil, nil, err
		}
		if over[g] {
			continue
		}
		if perGeneration > 0 && len(rows[g]) >= perGeneration {
			over[g] = true
			rows[g] = nil
			continue
		}
		r.TokenCount = len(strings.Fields(r.Tokens))
		rows[g] = append(rows[g], r)
	}
	if err := cur.Err(); err != nil {
		return nil, nil, err
	}
	return rows, over, ctx.Err()
}
