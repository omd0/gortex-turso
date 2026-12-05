package store_turso

import (
	"encoding/binary"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"github.com/zzet/gortex/internal/graph"
)

type symbolFTSRow struct {
	id    string
	repo  string
	score float64
}

type symbolFTSPageCache struct {
	mu      sync.RWMutex
	entries map[string]*symbolFTSPageEntry
	order   []string
}

type symbolFTSPageEntry struct {
	rows     []symbolFTSRow
	complete bool
}

func (c *symbolFTSPageCache) page(key string, limit int, sqlLimit bool) ([]graph.SymbolHit, bool) {
	return nil, false
}

func (c *symbolFTSPageCache) store(key string, rows []symbolFTSRow, complete bool) {}

// symbolFTSCorpusStamp names the current state of the symbol_fts table from
// its document count, token total, and high-water rowid.
func (s *Store) symbolFTSCorpusStamp() string {
	var rows, tokens, maxRowID int64
	err := s.db.QueryRow(`SELECT
		COUNT(*),
		COALESCE(SUM(CASE WHEN symbol_tokens = '' THEN 0 ELSE LENGTH(symbol_tokens) - LENGTH(REPLACE(symbol_tokens, ' ', '')) + 1 END), 0),
		COALESCE(MAX(rowid), 0)
	FROM symbol_fts`).Scan(&rows, &tokens, &maxRowID)
	if err != nil {
		return "unstamped:" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(rows))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(tokens))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(maxRowID))
	_, _ = h.Write(buf[:])
	return strconv.FormatUint(h.Sum64(), 16)
}
