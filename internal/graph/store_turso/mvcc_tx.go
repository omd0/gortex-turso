package store_turso

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/tursonative"
)

const (
	mvccConflictRetryBaseDelay = 1 * time.Millisecond
	mvccConflictRetryMaxDelay  = 50 * time.Millisecond
)

func isMVCCPassiveCheckpointUnsupportedErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "experimental_mvcc_passive_checkpoint") ||
		strings.Contains(msg, "supports only truncate")
}

func (s *Store) canRunConcurrentWrite() bool {
	return s != nil && !s.coreless() && s.mvccEnabled && s.maxConcurrentWriters > 1 && s.generationBulkLoadGen.Load() == 0
}

func (s *Store) recordMVCCConcurrentEnter() {
	cur := s.mvccConcurrentActive.Add(1)
	for {
		peak := s.mvccConcurrentPeak.Load()
		if cur <= peak || s.mvccConcurrentPeak.CompareAndSwap(peak, cur) {
			return
		}
	}
}

func (s *Store) recordMVCCConcurrentExit() {
	s.mvccConcurrentActive.Add(-1)
}

func mvccJitteredDelay(base time.Duration) time.Duration {
	if base <= 0 {
		base = mvccConflictRetryBaseDelay
	}
	half := int64(base) / 2
	if half <= 0 {
		return base
	}
	// [0.5*base, 1.5*base) to avoid lockstep retries across colliding writers.
	return time.Duration(half + rand.Int64N(int64(base)))
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return ctx.Err()
	}
}

func (s *Store) beginConcurrentWriteOnWithLifetimeContext(ctx, lifetime context.Context, conn *sql.Conn) (*sql.Tx, error) {
	tx, err := conn.BeginTx(tursonative.WithConcurrentTx(lifetime), nil)
	if err != nil {
		return nil, contextInterrupt(lifetime, err)
	}
	writeTransactionsBegun.Add(1)
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, tx.Rollback())
	}
	if s.managedPayloadGeneration {
		if err := checkManagedPayloadWriteTx(ctx, tx, s.viewGen); err != nil {
			err = errors.Join(err, tx.Rollback())
			return nil, err
		}
	}
	return tx, nil
}

// withMVCCWriteTx executes fn inside a BEGIN CONCURRENT transaction on a
// pooled writer connection when MVCC concurrent writes are enabled, retrying
// whole transactions on transient MVCC conflicts. When concurrent writes are
// unavailable (e.g., generation bulk window or maxWriters <= 1), it falls back
// to the exclusive write gate and a normal owned write transaction.
func (s *Store) withMVCCWriteTx(
	ctx context.Context,
	operation string,
	fn func(ctx context.Context, tx *sql.Tx) error,
) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !s.canRunConcurrentWrite() {
		if err := s.writeMu.LockContext(ctx); err != nil {
			return err
		}
		defer s.writeMu.Unlock()
		if err := s.refuseSealedPayloadWriteContext(ctx); err != nil {
			return err
		}
		owner, err := s.beginOwnedWrite(ctx)
		if err != nil {
			return err
		}
		defer owner.finish(&retErr)
		if err := fn(ctx, owner.tx); err != nil {
			return err
		}
		return owner.commit(ctx)
	}

	if err := s.writeMu.LockConcurrentContext(ctx); err != nil {
		return err
	}
	defer s.writeMu.UnlockConcurrent()

	started := time.Now()
	retryDeadline := started.Add(s.sqliteBusyRetryWindow())
	delay := mvccConflictRetryBaseDelay
	retries := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.refuseSealedPayloadWriteContext(ctx); err != nil {
			return err
		}

		conn, err := s.writerDB.Conn(ctx)
		if err != nil {
			return err
		}
		tx, err := s.beginConcurrentWriteOnWithLifetimeContext(ctx, context.WithoutCancel(ctx), conn)
		if err != nil {
			_ = conn.Close()
			if !tursonative.IsMVCCConflict(err) || ctx.Err() != nil {
				return err
			}
			s.mvccConcurrentTxConflicts.Add(1)
			remaining := time.Until(retryDeadline)
			if remaining <= 0 {
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, err, context.DeadlineExceeded))
			}
			retries++
			s.mvccConcurrentTxRetries.Add(1)
			if sleepErr := sleepContext(ctx, minDuration(mvccJitteredDelay(delay), remaining)); sleepErr != nil {
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, err, sleepErr))
			}
			if delay *= 2; delay > mvccConflictRetryMaxDelay {
				delay = mvccConflictRetryMaxDelay
			}
			continue
		}

		s.mvccConcurrentTxBegun.Add(1)
		s.recordMVCCConcurrentEnter()

		fnErr := fn(ctx, tx)
		if fnErr != nil {
			_ = tx.Rollback()
			s.recordMVCCConcurrentExit()
			_ = conn.Close()
			if !tursonative.IsMVCCConflict(fnErr) || ctx.Err() != nil {
				return fnErr
			}
			s.mvccConcurrentTxConflicts.Add(1)
			remaining := time.Until(retryDeadline)
			if remaining <= 0 {
				log.Printf("store_turso: mvcc conflict exhausted operation=%s retries=%d elapsed=%s error=%q", operation, retries, time.Since(started), fnErr)
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, fnErr, context.DeadlineExceeded))
			}
			retries++
			s.mvccConcurrentTxRetries.Add(1)
			if sleepErr := sleepContext(ctx, minDuration(mvccJitteredDelay(delay), remaining)); sleepErr != nil {
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, fnErr, sleepErr))
			}
			if delay *= 2; delay > mvccConflictRetryMaxDelay {
				delay = mvccConflictRetryMaxDelay
			}
			continue
		}

		if err := ctx.Err(); err != nil {
			_ = tx.Rollback()
			s.recordMVCCConcurrentExit()
			_ = conn.Close()
			return err
		}

		commitErr := tx.Commit()
		if commitErr != nil {
			_ = tx.Rollback()
			s.recordMVCCConcurrentExit()
			_ = conn.Close()
			if !tursonative.IsMVCCConflict(commitErr) || ctx.Err() != nil {
				return commitErr
			}
			s.mvccConcurrentTxConflicts.Add(1)
			remaining := time.Until(retryDeadline)
			if remaining <= 0 {
				log.Printf("store_turso: mvcc commit conflict exhausted operation=%s retries=%d elapsed=%s error=%q", operation, retries, time.Since(started), commitErr)
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, commitErr, context.DeadlineExceeded))
			}
			retries++
			s.mvccConcurrentTxRetries.Add(1)
			if sleepErr := sleepContext(ctx, minDuration(mvccJitteredDelay(delay), remaining)); sleepErr != nil {
				return fmt.Errorf("%s: %w", operation, errors.Join(errSQLiteBusyRetryExhausted, commitErr, sleepErr))
			}
			if delay *= 2; delay > mvccConflictRetryMaxDelay {
				delay = mvccConflictRetryMaxDelay
			}
			continue
		}

		s.recordMVCCConcurrentExit()
		_ = conn.Close()
		s.mvccConcurrentTxCommitted.Add(1)
		return nil
	}
}

func (s *Store) addBatchConcurrentMVCCLocked(
	ctx context.Context,
	nodes []*graph.Node,
	edges []*graph.Edge,
) (sqliteAddBatchStats, error) {
	var zeroStats sqliteAddBatchStats
	if err := ctx.Err(); err != nil {
		return zeroStats, err
	}

	buffers, _ := s.jsonbPool.Get().(*jsonbIngestBuffers)
	if buffers == nil {
		buffers = &jsonbIngestBuffers{}
	}
	defer func() {
		buffers.trim()
		s.jsonbPool.Put(buffers)
	}()

	variableLimit := int(s.batchVariableLimitAtomic.Load())
	if variableLimit <= 0 {
		variableLimit = min(sqliteFallbackVariableLimit, sqliteBatchVariableHardCap)
		s.batchVariableLimitAtomic.CompareAndSwap(0, int64(variableLimit))
	}

	realNodes := nodes
	stubs := graph.BuiltinStubNodes(edges)
	var explicit map[string]struct{}
	if len(stubs) > 0 {
		explicit = make(map[string]struct{}, len(nodes))
		for _, node := range nodes {
			if node != nil && node.ID != "" && !graph.IsProxyNode(node) {
				explicit[node.ID] = struct{}{}
			}
		}
	}

	started := time.Now()
	retryDeadline := started.Add(s.sqliteBusyRetryWindow())
	delay := mvccConflictRetryBaseDelay
	retries := 0

	for {
		if err := ctx.Err(); err != nil {
			return zeroStats, err
		}

		var fallbackBuiltins []*graph.Node
		var freshBuiltinKeys []string
		if len(stubs) > 0 {
			for _, stub := range stubs {
				if _, supplied := explicit[stub.ID]; supplied {
					continue
				}
				key := builtinSeenKey(s.viewGen, stub.ID)
				if _, dup := s.builtinSeen.Load(key); !dup {
					fallbackBuiltins = append(fallbackBuiltins, stub)
					freshBuiltinKeys = append(freshBuiltinKeys, key)
				}
			}
		}

		allNodes := realNodes
		if len(fallbackBuiltins) > 0 {
			allNodes = make([]*graph.Node, 0, len(fallbackBuiltins)+len(realNodes))
			allNodes = append(allNodes, fallbackBuiltins...)
			allNodes = append(allNodes, realNodes...)
		}

		hasGraphInput := false
		for _, node := range allNodes {
			if node != nil && node.ID != "" && !graph.IsProxyNode(node) {
				hasGraphInput = true
				break
			}
		}
		if !hasGraphInput {
			for _, edge := range edges {
				if edge != nil && !graph.IsProxyID(edge.From) && !graph.IsProxyID(edge.To) {
					hasGraphInput = true
					break
				}
			}
		}
		if !hasGraphInput {
			return zeroStats, nil
		}

		if err := s.refuseSealedPayloadWriteContext(ctx); err != nil {
			return zeroStats, err
		}

		conn, err := s.writerDB.Conn(ctx)
		if err != nil {
			return zeroStats, err
		}
		tx, err := s.beginConcurrentWriteOnWithLifetimeContext(ctx, context.WithoutCancel(ctx), conn)
		if err != nil {
			_ = conn.Close()
			if !tursonative.IsMVCCConflict(err) || ctx.Err() != nil {
				return zeroStats, err
			}
			s.mvccConcurrentTxConflicts.Add(1)
			remaining := time.Until(retryDeadline)
			if remaining <= 0 {
				return zeroStats, fmt.Errorf("add_batch: %w", errors.Join(errSQLiteBusyRetryExhausted, err, context.DeadlineExceeded))
			}
			retries++
			s.mvccConcurrentTxRetries.Add(1)
			if sleepErr := sleepContext(ctx, minDuration(mvccJitteredDelay(delay), remaining)); sleepErr != nil {
				return zeroStats, fmt.Errorf("add_batch: %w", errors.Join(errSQLiteBusyRetryExhausted, err, sleepErr))
			}
			if delay *= 2; delay > mvccConflictRetryMaxDelay {
				delay = mvccConflictRetryMaxDelay
			}
			continue
		}

		s.mvccConcurrentTxBegun.Add(1)
		s.recordMVCCConcurrentEnter()

		attemptStats := sqliteAddBatchStats{}
		attemptLimit := variableLimit

		execAttempt := func() error {
			if hookErr := s.runBatchWriteHook(len(allNodes), len(edges)); hookErr != nil {
				return hookErr
			}
			useJSONB := false
			if jsonbIngestEnabled() {
				var supErr error
				useJSONB, supErr = jsonbIngestSupportedContext(ctx, tx)
				if supErr != nil {
					return supErr
				}
			}
			var nErr error
			if useJSONB {
				attemptStats.nodeRowsChanged, attemptStats.nodeStatements, _, nErr = insertNodeChunksJSONBTxWithBuffersContext(ctx, tx, s.viewGen, realNodes, false, buffers)
			} else {
				attemptStats.nodeRowsChanged, attemptStats.nodeStatements, _, nErr = insertNodeChunksTxWithConflictContext(ctx, tx, s.viewGen, realNodes, false, &attemptLimit, nodeUpsertClause)
			}
			if nErr != nil {
				return nErr
			}
			if len(fallbackBuiltins) > 0 {
				inserted, statements, _, insertErr := insertNodeChunksTxWithConflictContext(ctx, tx, s.viewGen, fallbackBuiltins, false, &attemptLimit, ` ON CONFLICT(id, view_gen) DO NOTHING`)
				if insertErr != nil {
					return insertErr
				}
				attemptStats.nodeRowsChanged += inserted
				attemptStats.nodeStatements += statements
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if corpusRows := cloneCorpusRowsFromNodes(allNodes); len(corpusRows) > 0 {
				if err := upsertCloneCorpusTxContext(ctx, tx, s.viewGen, "", corpusRows); err != nil {
					return err
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var eErr error
			if useJSONB {
				attemptStats.edgeRowsInserted, attemptStats.edgeStatements, _, eErr = insertEdgeChunksJSONBTxWithBuffersContext(ctx, tx, s.viewGen, edges, false, buffers)
			} else {
				attemptStats.edgeRowsInserted, attemptStats.edgeStatements, _, eErr = insertEdgeChunksTxLimitedContext(ctx, tx, s.viewGen, edges, false, &attemptLimit)
			}
			return eErr
		}

		txErr := execAttempt()
		if txErr == nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				txErr = ctxErr
			} else {
				txErr = tx.Commit()
			}
		}
		if txErr != nil {
			_ = tx.Rollback()
			s.recordMVCCConcurrentExit()
			_ = conn.Close()
			if !tursonative.IsMVCCConflict(txErr) || ctx.Err() != nil {
				return attemptStats, txErr
			}
			s.mvccConcurrentTxConflicts.Add(1)
			remaining := time.Until(retryDeadline)
			if remaining <= 0 {
				log.Printf("store_turso: mvcc add_batch switching to exclusive replay retries=%d elapsed=%s error=%q", retries, time.Since(started), txErr)
				return attemptStats, fmt.Errorf("add_batch: %w", errors.Join(errSQLiteBusyRetryExhausted, txErr, context.DeadlineExceeded))
			}
			retries++
			s.mvccConcurrentTxRetries.Add(1)
			if sleepErr := sleepContext(ctx, minDuration(mvccJitteredDelay(delay), remaining)); sleepErr != nil {
				return attemptStats, fmt.Errorf("add_batch: %w", errors.Join(errSQLiteBusyRetryExhausted, txErr, sleepErr))
			}
			if delay *= 2; delay > mvccConflictRetryMaxDelay {
				delay = mvccConflictRetryMaxDelay
			}
			continue
		}

		s.recordMVCCConcurrentExit()
		_ = conn.Close()
		s.mvccConcurrentTxCommitted.Add(1)

		for _, key := range freshBuiltinKeys {
			s.builtinSeen.Store(key, struct{}{})
		}
		for _, edge := range edges {
			if edge != nil && graph.IsUnresolvedTarget(edge.To) &&
				!graph.IsProxyID(edge.From) && !graph.IsProxyID(edge.To) {
				s.unresolvedInserts.Add(1)
			}
		}
		if attemptLimit != variableLimit {
			s.batchVariableLimitAtomic.Store(int64(attemptLimit))
		}
		changed := attemptStats.nodeRowsChanged > 0 || attemptStats.edgeRowsInserted > 0
		s.finishAnalysisMutationLocked(changed)
		return attemptStats, nil
	}
}
