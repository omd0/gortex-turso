package store_turso

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative"
)

// This file implements graph.ContentSearcher on the native Turso backend using
// the content_fts table and idx_content_fts Tantivy FTS index declared in
// schema.go.

// Compile-time assertions: *Store satisfies the content-search capabilities.
var (
	_ graph.ContentSearcher         = (*Store)(nil)
	_ graph.ContentFTSBatchReplacer = (*Store)(nil)
)

// contentInsertChunkRows bounds rows per multi-row INSERT into content_fts.
// Each row binds 6 host params (view_gen, node_id, repo_prefix, file_path,
// ordinal, body); 150 rows is 900 params, below the 999-variable limit.
const contentInsertChunkRows = 150

const (
	contentReplaceMaxFiles = 64
	contentReplaceMaxItems = 2048
	contentReplaceMaxBytes = 8 << 20
)

type contentFTSReplaceStats struct {
	allocatorQueries          int
	ftsDeleteStatements       int
	ownershipDeleteStatements int
	insertStatements          int
	ownershipInsertStatements int
	commits                   int
}

const (
	contentOwnerByRepo     = `view_gen = ? AND repo_prefix = ?`
	contentOwnerByFile     = `view_gen = ? AND file_path = ?`
	contentOwnerByRepoFile = `view_gen = ? AND repo_prefix = ? AND file_path = ?`
)

func deleteContentFTSTx(tx *sql.Tx, predicate string, args ...any) (int64, error) {
	result, err := countContentFTSWrite(tx.Exec(`DELETE FROM content_fts WHERE `+predicate, args...))
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// WipeContent removes a repo's content rows before a full rebuild.
func (s *Store) WipeContent(repoPrefix string) error {
	return s.withMVCCWriteTx(context.Background(), "wipe_content", func(_ context.Context, tx *sql.Tx) error {
		_, err := deleteContentFTSTx(tx, contentOwnerByRepo, s.viewGen, tursonative.ValidUTF8(repoPrefix))
		return err
	})
}

// WipeContentFile removes one file's content rows.
func (s *Store) WipeContentFile(filePath string) error {
	if filePath == "" {
		return nil
	}
	return s.withMVCCWriteTx(context.Background(), "wipe_content_file", func(_ context.Context, tx *sql.Tx) error {
		_, err := deleteContentFTSTx(tx, contentOwnerByFile, s.viewGen, tursonative.ValidUTF8(filePath))
		return err
	})
}

// ContentRepoHasRows reports whether a repository owns any persisted content
// rows (empty repoPrefix checks across all repos in the active viewGen).
func (s *Store) ContentRepoHasRows(repoPrefix string) (bool, error) {
	var exists bool
	if repoPrefix == "" {
		err := s.db.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM content_fts WHERE view_gen = ? LIMIT 1
	)`, s.viewGen).Scan(&exists)
		return exists, err
	}
	err := s.db.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM content_fts WHERE view_gen = ? AND repo_prefix = ? LIMIT 1
	)`, s.viewGen, tursonative.ValidUTF8(repoPrefix)).Scan(&exists)
	return exists, err
}

// WipeContentFileInRepo removes one file's content rows scoped to a repo.
func (s *Store) WipeContentFileInRepo(repoPrefix, filePath string) error {
	if filePath == "" {
		return nil
	}
	return s.withMVCCWriteTx(context.Background(), "wipe_content_file_in_repo", func(_ context.Context, tx *sql.Tx) error {
		_, err := deleteContentFTSTx(tx, contentOwnerByRepoFile, s.viewGen, tursonative.ValidUTF8(repoPrefix), tursonative.ValidUTF8(filePath))
		return err
	})
}

// DeleteContentFilesForRepoNotIn sweeps a repo's content rows down to keep.
// Empty keep is a safety net no-op; callers wanting a full wipe call WipeContent.
func (s *Store) DeleteContentFilesForRepoNotIn(repoPrefix string, keep map[string]struct{}) error {
	if len(keep) == 0 {
		return nil
	}
	cleanRepo := tursonative.ValidUTF8(repoPrefix)
	return s.withMVCCWriteTx(context.Background(), "delete_content_files_not_in", func(_ context.Context, tx *sql.Tx) error {
		rows, err := tx.Query(`SELECT DISTINCT file_path FROM content_fts WHERE view_gen = ? AND repo_prefix = ?`, s.viewGen, cleanRepo)
		if err != nil {
			return err
		}
		var stale []string
		for rows.Next() {
			var fp string
			if err := rows.Scan(&fp); err != nil {
				_ = rows.Close()
				return err
			}
			if _, kept := keep[fp]; !kept {
				stale = append(stale, fp)
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
		if len(stale) == 0 {
			return nil
		}

		const delChunk = 250
		for start := 0; start < len(stale); start += delChunk {
			end := minInt(start+delChunk, len(stale))
			chunk := stale[start:end]
			placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
			args := make([]any, 0, len(chunk)+2)
			args = append(args, s.viewGen, cleanRepo)
			for _, fp := range chunk {
				args = append(args, fp)
			}
			if _, err := deleteContentFTSTx(tx, `view_gen = ? AND repo_prefix = ? AND file_path IN (`+placeholders+`)`, args...); err != nil {
				return err
			}
		}
		return nil
	})
}

// ReplaceContentFiles atomically replaces the complete section set for many files.
func (s *Store) ReplaceContentFiles(repoPrefix string, files []graph.ContentFTSFileReplacement) error {
	_, err := s.replaceContentFiles(files, repoPrefix)
	return err
}

func normalizeContentReplacements(files []graph.ContentFTSFileReplacement) []graph.ContentFTSFileReplacement {
	positions := make(map[string]int, len(files))
	normalized := make([]graph.ContentFTSFileReplacement, 0, len(files))
	for _, file := range files {
		if file.FilePath == "" {
			continue
		}

		itemPositions := make(map[string]int, len(file.Items))
		items := make([]graph.ContentFTSItem, 0, len(file.Items))
		for _, item := range file.Items {
			if item.NodeID == "" {
				continue
			}
			item.FilePath = file.FilePath
			if pos, ok := itemPositions[item.NodeID]; ok {
				items[pos] = item
				continue
			}
			itemPositions[item.NodeID] = len(items)
			items = append(items, item)
		}
		file.Items = items
		if pos, ok := positions[file.FilePath]; ok {
			normalized[pos] = file
			continue
		}
		positions[file.FilePath] = len(normalized)
		normalized = append(normalized, file)
	}
	return normalized
}

func contentReplacementWeight(file graph.ContentFTSFileReplacement) (items, bytes int) {
	items = len(file.Items)
	for _, item := range file.Items {
		bytes += len(item.NodeID) + len(item.Body) + len(file.FilePath) + 32
	}
	return items, bytes
}

func (s *Store) replaceContentFiles(
	files []graph.ContentFTSFileReplacement,
	repoPrefix string,
) (contentFTSReplaceStats, error) {
	var stats contentFTSReplaceStats
	files = normalizeContentReplacements(files)
	if len(files) == 0 {
		return stats, nil
	}

	for start := 0; start < len(files); {
		end := start
		itemCount := 0
		bodyBytes := 0
		for end < len(files) {
			fileItems, fileBytes := contentReplacementWeight(files[end])
			wouldOverflow := end > start && (end-start >= contentReplaceMaxFiles ||
				itemCount+fileItems > contentReplaceMaxItems ||
				bodyBytes+fileBytes > contentReplaceMaxBytes)
			if wouldOverflow {
				break
			}
			itemCount += fileItems
			bodyBytes += fileBytes
			end++
		}
		if end == start {
			return stats, fmt.Errorf("content replacement made no progress at file %q", files[start].FilePath)
		}
		if err := s.replaceContentFileGroupConcurrent(repoPrefix, files[start:end], &stats); err != nil {
			return stats, err
		}
		start = end
	}
	return stats, nil
}

func (s *Store) replaceContentFileGroupConcurrent(
	repoPrefix string,
	files []graph.ContentFTSFileReplacement,
	stats *contentFTSReplaceStats,
) error {
	cleanRepo := tursonative.ValidUTF8(repoPrefix)
	paths := make([]string, len(files))
	itemCount := 0
	for i, file := range files {
		paths[i] = tursonative.ValidUTF8(file.FilePath)
		itemCount += len(file.Items)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(paths)), ",")
	delArgs := make([]any, 0, len(paths)+2)
	delArgs = append(delArgs, s.viewGen, cleanRepo)
	for _, p := range paths {
		delArgs = append(delArgs, p)
	}

	var items []graph.ContentFTSItem
	if itemCount > 0 {
		items = make([]graph.ContentFTSItem, 0, itemCount)
		for _, file := range files {
			items = append(items, file.Items...)
		}
	}

	var groupStats contentFTSReplaceStats
	err := s.withMVCCWriteTx(context.Background(), "replace_content_files", func(_ context.Context, tx *sql.Tx) error {
		attemptStats := contentFTSReplaceStats{}
		if _, err := deleteContentFTSTx(tx, `view_gen = ? AND repo_prefix = ? AND file_path IN (`+placeholders+`)`, delArgs...); err != nil {
			return err
		}
		attemptStats.ftsDeleteStatements++

		for start := 0; start < len(items); start += contentInsertChunkRows {
			end := minInt(start+contentInsertChunkRows, len(items))
			chunk := items[start:end]

			var insert strings.Builder
			insert.WriteString(`INSERT INTO content_fts (view_gen, node_id, repo_prefix, file_path, ordinal, body) VALUES `)
			args := make([]any, 0, len(chunk)*6)
			for i, item := range chunk {
				if i > 0 {
					insert.WriteByte(',')
				}
				insert.WriteString(`(?,?,?,?,?,?)`)
				args = append(args,
					s.viewGen,
					tursonative.ValidUTF8(item.NodeID),
					cleanRepo,
					tursonative.ValidUTF8(item.FilePath),
					item.Ordinal,
					tursonative.ValidUTF8(item.Body),
				)
			}
			if _, err := countContentFTSWrite(tx.Exec(insert.String(), args...)); err != nil {
				return err
			}
			attemptStats.insertStatements++
		}
		groupStats = attemptStats
		return nil
	})
	if err != nil {
		return err
	}
	stats.ftsDeleteStatements += groupStats.ftsDeleteStatements
	stats.insertStatements += groupStats.insertStatements
	stats.commits++
	return nil
}

// AppendContent inserts content rows for repoPrefix without wiping prior rows.
func (s *Store) AppendContent(repoPrefix string, items []graph.ContentFTSItem) error {
	if len(items) == 0 {
		return nil
	}
	cleanRepo := tursonative.ValidUTF8(repoPrefix)
	return s.withMVCCWriteTx(context.Background(), "append_content", func(_ context.Context, tx *sql.Tx) error {
		for start := 0; start < len(items); start += contentInsertChunkRows {
			end := minInt(start+contentInsertChunkRows, len(items))
			chunk := items[start:end]

			var b strings.Builder
			b.WriteString(`INSERT INTO content_fts (view_gen, node_id, repo_prefix, file_path, ordinal, body) VALUES `)
			args := make([]any, 0, len(chunk)*6)
			for _, it := range chunk {
				if it.NodeID == "" {
					continue
				}
				if len(args) > 0 {
					b.WriteByte(',')
				}
				b.WriteString(`(?,?,?,?,?,?)`)
				args = append(args,
					s.viewGen,
					tursonative.ValidUTF8(it.NodeID),
					cleanRepo,
					tursonative.ValidUTF8(it.FilePath),
					it.Ordinal,
					tursonative.ValidUTF8(it.Body),
				)
			}
			if len(args) == 0 {
				continue
			}
			if _, err := countContentFTSWrite(tx.Exec(b.String(), args...)); err != nil {
				return err
			}
		}
		return nil
	})
}

// BuildContentIndex runs OPTIMIZE INDEX idx_content_fts after base view builds.
func (s *Store) BuildContentIndex() error {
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
		s.deferredContentFTS = true
		return nil
	}
	event = s.optimizeFTSIndexLocked("idx_content_fts", `OPTIMIZE INDEX idx_content_fts`)
	merged = true
	return nil
}

// SearchContent runs a Tantivy FTS content query scoped to repoPrefix (empty =
// all repos) and returns hits ordered by descending fts_score, slicing a clean
// excerpt around Turso's fts_highlight tags.
func (s *Store) SearchContent(query, repoPrefix string, limit int) ([]graph.ContentHit, error) {
	if query == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 20
	}
	match := BuildContentFTSQuery(query)
	if match == "" {
		return nil, nil
	}

	var sb strings.Builder
	sb.WriteString(`SELECT node_id, file_path, ordinal, fts_highlight(body, '<mark>', '</mark>', ?1) AS highlighted, fts_score(body, ?1) AS score
FROM content_fts
WHERE fts_match(body, ?1)
  AND view_gen = ?2`)
	args := []any{match, s.viewGen}
	nextParam := 3
	if repoPrefix != "" {
		sb.WriteString(fmt.Sprintf(` AND repo_prefix = ?%d`, nextParam))
		nextParam++
		args = append(args, tursonative.ValidUTF8(repoPrefix))
	}
	sb.WriteString(fmt.Sprintf(` ORDER BY score DESC LIMIT ?%d`, nextParam))
	args = append(args, limit)

	rows, err := s.db.Query(sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hits []graph.ContentHit
	for rows.Next() {
		var (
			id, fp, highlighted string
			ordinal             int
			score               float64
		)
		if err := rows.Scan(&id, &fp, &ordinal, &highlighted, &score); err != nil {
			return nil, err
		}
		if id == "" {
			continue
		}
		hits = append(hits, graph.ContentHit{
			NodeID:   id,
			FilePath: fp,
			Ordinal:  ordinal,
			Score:    score,
			Snippet:  SliceHighlightSnippet(highlighted, 160),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

// ScanContent streams every content row (scoped to repoPrefix; empty = all
// repos) to fn with its full body.
func (s *Store) ScanContent(repoPrefix string, fn func(nodeID, filePath, body string) bool) error {
	var rows *sql.Rows
	var err error
	const scan = `SELECT node_id, file_path, body FROM content_fts WHERE view_gen = ?`
	if repoPrefix == "" {
		rows, err = s.db.Query(scan, s.viewGen)
	} else {
		rows, err = s.db.Query(scan+` AND repo_prefix = ?`, s.viewGen, tursonative.ValidUTF8(repoPrefix))
	}
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var nodeID, filePath, body string
		if err := rows.Scan(&nodeID, &filePath, &body); err != nil {
			return err
		}
		if !fn(nodeID, filePath, body) {
			return nil
		}
	}
	return rows.Err()
}
