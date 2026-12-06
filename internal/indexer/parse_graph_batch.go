package indexer

import (
	"context"
	"sync"

	"github.com/zzet/gortex/internal/graph"
)

const (
	parseGraphBatchFiles = 128
	parseGraphBatchNodes = 12_000
	parseGraphBatchEdges = 48_000
	parseGraphBatchBytes = 32 << 20
)

type parseGraphBatchLimits struct {
	files int
	nodes int
	edges int
	bytes int64
}

var defaultParseGraphBatchLimits = parseGraphBatchLimits{
	files: parseGraphBatchFiles,
	nodes: parseGraphBatchNodes,
	edges: parseGraphBatchEdges,
	bytes: parseGraphBatchBytes,
}

type stagedParseGraph struct {
	nodes     []*graph.Node
	edges     []*graph.Edge
	onDurable func()
}

type detachedParseBatch struct {
	nodes     []*graph.Node
	edges     []*graph.Edge
	callbacks []func()
}

// parseGraphBatch amortises direct-to-SQLite parse writes without building a
// repository-sized in-memory graph. Parsed files are retained only until the
// first file/node/edge/byte threshold is reached, then detached under mu and
// committed outside mu so parallel parse workers can drive concurrent MVCC
// AddBatch writes simultaneously. Callbacks run only after a successful
// write, so a persisted mtime never advertises graph rows that aren't durable.
type parseGraphBatch struct {
	store  graph.Store
	limits parseGraphBatchLimits

	mu        sync.Mutex
	pending   []stagedParseGraph
	nodeCount int
	edgeCount int
	bytes     int64
	inFlight  sync.WaitGroup
	writeErr  error
}

// newParseGraphBatch enables the accumulator only for the direct durable path.
// FileMtimeWriter is the same capability IndexCtx uses to distinguish SQLite
// from an in-memory whole-repo or streaming-chunk shadow. Unsupported adapters
// retain the existing immediate AddBatch fallback.
func newParseGraphBatch(store graph.Store) *parseGraphBatch {
	if store == nil {
		return nil
	}
	if _, ok := store.(graph.FileMtimeWriter); !ok {
		return nil
	}
	return newParseGraphBatchWithLimits(store, defaultParseGraphBatchLimits)
}

func newParseGraphBatchWithLimits(store graph.Store, limits parseGraphBatchLimits) *parseGraphBatch {
	if store == nil || limits.files <= 0 || limits.nodes <= 0 || limits.edges <= 0 || limits.bytes <= 0 {
		return nil
	}
	return &parseGraphBatch{store: store, limits: limits}
}

func (b *parseGraphBatch) add(ctx context.Context, nodes []*graph.Node, edges []*graph.Edge, onDurable func()) (bool, error) {
	if b == nil {
		return false, nil
	}
	entryBytes := estimateParseGraphBytes(nodes, edges)
	var ready []detachedParseBatch
	b.mu.Lock()
	if err := b.writeErr; err != nil {
		b.mu.Unlock()
		return true, err
	}
	if len(b.pending) > 0 && b.wouldExceed(len(nodes), len(edges), entryBytes) {
		ready = append(ready, b.detachLocked())
	}
	b.pending = append(b.pending, stagedParseGraph{
		nodes: nodes, edges: edges, onDurable: onDurable,
	})
	b.nodeCount += len(nodes)
	b.edgeCount += len(edges)
	b.bytes += entryBytes
	if b.atLimit() {
		ready = append(ready, b.detachLocked())
	}
	if len(ready) > 0 {
		b.inFlight.Add(len(ready))
	}
	b.mu.Unlock()

	for i, batch := range ready {
		if err := b.commitDetached(ctx, batch); err != nil {
			b.inFlight.Add(i + 1 - len(ready))
			return true, err
		}
	}
	return true, nil
}

func (b *parseGraphBatch) flush(ctx context.Context) error {
	if b == nil {
		return nil
	}
	for {
		b.inFlight.Wait()
		b.mu.Lock()
		if err := b.writeErr; err != nil {
			b.mu.Unlock()
			return err
		}
		if len(b.pending) == 0 {
			b.mu.Unlock()
			return nil
		}
		batch := b.detachLocked()
		b.inFlight.Add(1)
		b.mu.Unlock()
		if err := b.commitDetached(ctx, batch); err != nil {
			return err
		}
	}
}

func (b *parseGraphBatch) wouldExceed(nodes, edges int, bytes int64) bool {
	return len(b.pending)+1 > b.limits.files ||
		b.nodeCount+nodes > b.limits.nodes ||
		b.edgeCount+edges > b.limits.edges ||
		b.bytes+bytes > b.limits.bytes
}

func (b *parseGraphBatch) atLimit() bool {
	return len(b.pending) >= b.limits.files ||
		b.nodeCount >= b.limits.nodes ||
		b.edgeCount >= b.limits.edges ||
		b.bytes >= b.limits.bytes
}

func (b *parseGraphBatch) detachLocked() detachedParseBatch {
	nodes := make([]*graph.Node, 0, b.nodeCount)
	edges := make([]*graph.Edge, 0, b.edgeCount)
	callbacks := make([]func(), 0, len(b.pending))
	for _, entry := range b.pending {
		nodes = append(nodes, entry.nodes...)
		edges = append(edges, entry.edges...)
		if entry.onDurable != nil {
			callbacks = append(callbacks, entry.onDurable)
		}
	}
	clear(b.pending)
	b.pending = b.pending[:0]
	b.nodeCount = 0
	b.edgeCount = 0
	b.bytes = 0
	return detachedParseBatch{
		nodes:     nodes,
		edges:     edges,
		callbacks: callbacks,
	}
}

func (b *parseGraphBatch) commitDetached(ctx context.Context, batch detachedParseBatch) error {
	defer b.inFlight.Done()
	if err := drainWrite(ctx, b.store, batch.nodes, batch.edges); err != nil {
		b.mu.Lock()
		if b.writeErr == nil {
			b.writeErr = err
		}
		err = b.writeErr
		b.mu.Unlock()
		return err
	}
	for _, cb := range batch.callbacks {
		cb()
	}
	return nil
}

func estimateParseGraphBytes(nodes []*graph.Node, edges []*graph.Edge) int64 {
	var total int64
	for _, node := range nodes {
		if node == nil {
			continue
		}
		total += 256 + int64(len(node.ID)+len(node.Name)+len(node.QualName)+
			len(node.FilePath)+len(node.Language)+len(node.RepoPrefix)+
			len(node.WorkspaceID)+len(node.ProjectID)+len(node.Origin))
		for key, value := range node.Meta {
			total += int64(len(key)) + estimateParseMetaBytes(value)
		}
	}
	for _, edge := range edges {
		if edge == nil {
			continue
		}
		total += 192 + int64(len(edge.From)+len(edge.To)+len(edge.FilePath)+
			len(edge.Origin)+len(edge.ConfidenceLabel)+len(edge.Context)+
			len(edge.ReturnUsage)+len(edge.Via)+len(edge.Alias))
		for key, value := range edge.Meta {
			total += int64(len(key)) + estimateParseMetaBytes(value)
		}
	}
	return total
}

func estimateParseMetaBytes(value any) int64 {
	switch typed := value.(type) {
	case string:
		return int64(len(typed))
	case []byte:
		return int64(len(typed))
	case []string:
		var total int64
		for _, item := range typed {
			total += int64(len(item))
		}
		return total
	case map[string]string:
		var total int64
		for key, item := range typed {
			total += int64(len(key) + len(item))
		}
		return total
	default:
		return 16
	}
}
