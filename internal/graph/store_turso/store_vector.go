package store_turso

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative"
)

// Compile-time assertion that Store satisfies the engine-native vector-search
// capability.
var _ graph.VectorSearcher = (*Store)(nil)

// errInvalidDims is returned by BuildVectorIndex for a negative width.
var errInvalidDims = errors.New("store_turso: invalid vector dims")

// vectorChunk bounds rows per multi-row INSERT in BulkUpsertEmbeddings and
// ReplaceVectorCorpus. Six host parameters per row; 150 leaves headroom under
// SQLite/Turso's 999-parameter limit.
const vectorChunk = 150

// encodeVec serialises a float32 slice to a little-endian BLOB (4 bytes/elem).
func encodeVec(vec []float32) []byte {
	b := make([]byte, len(vec)*4)
	for i, f := range vec {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(f))
	}
	return b
}

// decodeVec decodes a little-endian float32 BLOB.
func decodeVec(b []byte) []float32 {
	if len(b)%4 != 0 {
		return nil
	}
	out := make([]float32, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[i*4:]))
	}
	return out
}

// formatVectorJSON encodes vec as a compact JSON array for Turso's vector8(?).
func formatVectorJSON(vec []float32) string {
	if len(vec) == 0 {
		return "[]"
	}
	var b strings.Builder
	b.Grow(len(vec)*8 + 2)
	b.WriteByte('[')
	for i, f := range vec {
		if i > 0 {
			b.WriteByte(',')
		}
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			b.WriteByte('0')
			continue
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

// parseExtractedVector decodes Turso's vector_extract(vec) JSON text.
func parseExtractedVector(raw string) []float32 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []float32
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

// UpsertEmbedding persists one node's embedding as a native Turso vector8
// BLOB, replacing any prior vector for that node ID.
func (s *Store) UpsertEmbedding(nodeID string, vec []float32) error {
	cleanID := tursonative.ValidUTF8(nodeID)
	cleanRepo := tursonative.ValidUTF8(graph.RepoPrefixOfID(nodeID))
	return s.withMVCCWriteTx(context.Background(), "upsert_embedding", func(ctx context.Context, tx *sql.Tx) error {
		if len(vec) == 0 {
			_, err := tx.ExecContext(ctx,
				`INSERT OR REPLACE INTO vectors (view_gen, node_id, repo_prefix, parent_id, dims, vec) VALUES (?, ?, ?, '', 0, NULL)`,
				s.viewGen, cleanID, cleanRepo,
			)
			return err
		}
		_, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO vectors (view_gen, node_id, repo_prefix, parent_id, dims, vec) VALUES (?, ?, ?, '', ?, vector8(?))`,
			s.viewGen, cleanID, cleanRepo, len(vec), formatVectorJSON(vec),
		)
		return err
	})
}

// BulkUpsertEmbeddings persists many embeddings in a single transaction via
// Turso's vector8(?) encoding. Empty input is a no-op.
func (s *Store) BulkUpsertEmbeddings(items []graph.VectorItem) error {
	if len(items) == 0 {
		return nil
	}

	return s.withMVCCWriteTx(context.Background(), "bulk_upsert_embeddings", func(ctx context.Context, tx *sql.Tx) error {
		for start := 0; start < len(items); start += vectorChunk {
			end := start + vectorChunk
			if end > len(items) {
				end = len(items)
			}
			batch := items[start:end]

			args := make([]any, 0, len(batch)*5)
			var stmt strings.Builder
			stmt.WriteString("INSERT OR REPLACE INTO vectors (view_gen, node_id, repo_prefix, parent_id, dims, vec) VALUES ")
			for i, it := range batch {
				if i > 0 {
					stmt.WriteByte(',')
				}
				cleanID := tursonative.ValidUTF8(it.NodeID)
				cleanRepo := tursonative.ValidUTF8(graph.RepoPrefixOfID(it.NodeID))
				if len(it.Vec) == 0 {
					stmt.WriteString("(?, ?, ?, '', 0, NULL)")
					args = append(args, s.viewGen, cleanID, cleanRepo)
					continue
				}
				stmt.WriteString("(?, ?, ?, '', ?, vector8(?))")
				args = append(args, s.viewGen, cleanID, cleanRepo, len(it.Vec), formatVectorJSON(it.Vec))
			}
			if _, err := tx.ExecContext(ctx, stmt.String(), args...); err != nil {
				return err
			}
		}
		return nil
	})
}

// BuildVectorIndex validates the declared vector width.
func (s *Store) BuildVectorIndex(dims int) error {
	if dims < 0 {
		return errInvalidDims
	}
	return nil
}

// GetEmbeddings reads stored vectors for explicit node IDs via vector_extract,
// omitting rows with NULL vec or missing IDs.
func (s *Store) GetEmbeddings(ids []string) map[string][]float32 {
	out := make(map[string][]float32, len(ids))
	if len(ids) == 0 {
		return out
	}

	for start := 0; start < len(ids); start += vectorChunk {
		end := start + vectorChunk
		if end > len(ids) {
			end = len(ids)
		}
		batch := ids[start:end]

		var stmt strings.Builder
		stmt.WriteString("SELECT node_id, vector_extract(vec) FROM vectors WHERE view_gen = ? AND vec IS NOT NULL AND node_id IN (")
		args := make([]any, 0, len(batch)+1)
		args = append(args, s.viewGen)
		for i, id := range batch {
			if i > 0 {
				stmt.WriteByte(',')
			}
			stmt.WriteByte('?')
			args = append(args, tursonative.ValidUTF8(id))
		}
		stmt.WriteByte(')')

		rows, err := s.db.Query(stmt.String(), args...)
		if err != nil {
			return out
		}
		for rows.Next() {
			var (
				id        string
				extracted sql.NullString
			)
			if err := rows.Scan(&id, &extracted); err != nil {
				_ = rows.Close()
				return out
			}
			if extracted.Valid {
				if vec := parseExtractedVector(extracted.String); vec != nil {
					out[id] = vec
				}
			}
		}
		_ = rows.Err()
		_ = rows.Close()
	}

	return out
}

// SimilarTo returns up to limit stored vectors closest to vec using Turso's
// native vector_distance_cos over vector8 embeddings, ordered ascending by
// cosine distance.
func (s *Store) SimilarTo(vec []float32, limit int) ([]graph.VectorHit, error) {
	return s.SimilarToScoped(context.Background(), vec, nil, nil, limit)
}

// SimilarToScoped narrows vector search with selective WHERE clauses
// (repoAllow and nodeKinds) before running vector_distance_cos(vec, vector8(?)).
func (s *Store) SimilarToScoped(ctx context.Context, vec []float32, repoAllow []string, nodeKinds []graph.NodeKind, limit int) ([]graph.VectorHit, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 || len(vec) == 0 || norm(vec) == 0 {
		return nil, nil
	}

	queryJSON := formatVectorJSON(vec)
	var sb strings.Builder
	sb.WriteString(`SELECT node_id, parent_id, vector_distance_cos(vec, vector8(?)) AS distance
FROM vectors
WHERE view_gen = ? AND dims = ? AND vec IS NOT NULL`)
	args := []any{queryJSON, s.viewGen, len(vec)}

	if len(repoAllow) > 0 {
		sb.WriteString(` AND repo_prefix IN ('', ?` + strings.Repeat(`,?`, len(repoAllow)-1) + `)`)
		for _, r := range repoAllow {
			args = append(args, tursonative.ValidUTF8(r))
		}
	}
	if len(nodeKinds) > 0 {
		sb.WriteString(` AND (node_id IN (SELECT id FROM nodes WHERE view_gen = ? AND kind IN (?` + strings.Repeat(`,?`, len(nodeKinds)-1) + `))` +
			` OR parent_id IN (SELECT id FROM nodes WHERE view_gen = ? AND kind IN (?` + strings.Repeat(`,?`, len(nodeKinds)-1) + `)))`)
		args = append(args, s.viewGen)
		for _, k := range nodeKinds {
			args = append(args, string(k))
		}
		args = append(args, s.viewGen)
		for _, k := range nodeKinds {
			args = append(args, string(k))
		}
	}
	sb.WriteString(` ORDER BY distance ASC LIMIT ?`)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	hits := make([]graph.VectorHit, 0, minInt(limit, 32))
	for rows.Next() {
		var h graph.VectorHit
		if err := rows.Scan(&h.NodeID, &h.ParentID, &h.Distance); err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

func norm(v []float32) float64 {
	var sum float64
	for _, f := range v {
		d := float64(f)
		sum += d * d
	}
	return math.Sqrt(sum)
}
