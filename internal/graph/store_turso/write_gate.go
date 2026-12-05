package store_turso

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type gateWaiter struct {
	ch      chan struct{}
	granted bool
}

// sqliteWriteGate is a zero-value, context-aware two-tier write gate.
//
// Exclusive callers (Lock / LockContext / lockReclaim / TryLock) wait until all
// active exclusive and concurrent holders exit and block new concurrent arrivals
// (exclusive-preferring fairness). Concurrent callers (LockConcurrentContext)
// admit up to maxConc simultaneous MVCC writers whenever no exclusive hold or
// exclusive waiter is pending.
type sqliteWriteGate struct {
	mu          sync.Mutex
	exclusive   bool
	activeConc  int
	maxConc     int
	exclWaiters []*gateWaiter
	concWaiters []*gateWaiter

	// waiters counts callers parked in LockContext / LockConcurrentContext
	// because the gate was held. A holder that can give the gate up early
	// (the WAL reclaim's open-gate stage) watches it and yields as soon as a
	// writer queues.
	waiters        atomic.Int32
	reclaimWaiters atomic.Int32 // maintenance queues are not foreground writer demand
	// holder is the current exclusive hold, recorded only while the hold watchdog runs.
	holder atomic.Pointer[holdRecord]
	// onRelease runs at every exclusive Unlock while the gate is still held (the
	// writer connection's page-cache counters; writer_cache_counters.go).
	onRelease atomic.Pointer[func()]
	// writerTLS is the libc TLS of the store's writer connection, set only on
	// a store's writer gate (writer_cache_counters.go); owned is the current
	// hold when a writer attribution owns it (writer_attribution.go).
	writerTLS atomic.Uintptr
	owned     atomic.Pointer[ownedWriterHold]
	// holds counts completed holds (measurement: how often a path takes the
	// writer).
	holds atomic.Int64
	// A WAL reclaim takes the gate through lockReclaim. reclaimSince is when
	// its hold began and reclaimQueued when another writer first queued
	// behind it (gateClock readings, zero when unset); Unlock turns them into
	// how long the reclaim held the writer and how long writers waited for it.
	reclaimSince                                 atomic.Int64
	reclaimQueued                                atomic.Int64
	reclaimHold                                  durationHistogram
	reclaimBurstHold                             durationHistogram
	reclaimBurst                                 atomic.Bool
	reclaimBurstCheck                            atomic.Pointer[func() bool]
	reclaimBulkExceptions, reclaimHardExceptions atomic.Int64
	reclaimWait                                  durationHistogram
	// admit, when installed, runs before a foreground caller takes or waits
	// for the gate (wal_background_bound.go): a background writer may wait
	// there, holding nothing, while the WAL reclaim resets the log. The
	// reclaim's own acquisitions (foreground=false) and TryLock never call it.
	admit atomic.Pointer[func(context.Context) error]
}

// gateEpoch anchors gateClock to the monotonic clock, so a wall-clock step
// cannot bend a recorded hold or wait.
var gateEpoch = time.Now()

// gateClock is nanoseconds since gateEpoch, never zero.
func gateClock() int64 { return int64(time.Since(gateEpoch)) + 1 }

func (g *sqliteWriteGate) effectiveMaxConcLocked() int {
	if g.maxConc < 1 {
		return 1
	}
	return g.maxConc
}

func (g *sqliteWriteGate) setMaxConcurrent(n int) {
	if n < 1 {
		n = 1
	}
	g.mu.Lock()
	g.maxConc = n
	g.dispatchLocked()
	g.mu.Unlock()
}

// held reports whether someone holds the gate right now (exclusive or concurrent).
func (g *sqliteWriteGate) held() bool {
	g.mu.Lock()
	h := g.exclusive || g.activeConc > 0
	g.mu.Unlock()
	return h
}

// waiting reports how many callers are parked waiting for the gate.
func (g *sqliteWriteGate) waiting() int32 { return g.waiters.Load() }

func (g *sqliteWriteGate) dispatchLocked() {
	if g.exclusive {
		return
	}
	if len(g.exclWaiters) > 0 {
		if g.activeConc == 0 {
			w := g.exclWaiters[0]
			copy(g.exclWaiters, g.exclWaiters[1:])
			g.exclWaiters[len(g.exclWaiters)-1] = nil
			g.exclWaiters = g.exclWaiters[:len(g.exclWaiters)-1]
			w.granted = true
			g.exclusive = true
			close(w.ch)
		}
		return
	}
	limit := g.effectiveMaxConcLocked()
	for g.activeConc < limit && len(g.concWaiters) > 0 {
		w := g.concWaiters[0]
		copy(g.concWaiters, g.concWaiters[1:])
		g.concWaiters[len(g.concWaiters)-1] = nil
		g.concWaiters = g.concWaiters[:len(g.concWaiters)-1]
		w.granted = true
		g.activeConc++
		close(w.ch)
	}
}

func removeGateWaiter(q []*gateWaiter, target *gateWaiter) []*gateWaiter {
	for i, w := range q {
		if w == target {
			copy(q[i:], q[i+1:])
			q[len(q)-1] = nil
			return q[:len(q)-1]
		}
	}
	return q
}

func (g *sqliteWriteGate) Lock() {
	_ = g.LockContext(context.Background())
}

func (g *sqliteWriteGate) LockContext(ctx context.Context) error {
	return g.lockContext(ctx, true)
}

func (g *sqliteWriteGate) lockContext(ctx context.Context, foreground bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if foreground {
		if admit := g.admit.Load(); admit != nil {
			if err := (*admit)(ctx); err != nil {
				return err
			}
		}
	}
	// Decided before waiting, outside the hold: a goroutine blocked here
	// cannot enter or leave a writer attribution.
	owner := g.acquiringOwner()

	g.mu.Lock()
	if !g.exclusive && g.activeConc == 0 {
		g.exclusive = true
		g.mu.Unlock()
		g.holder.Store(newHoldRecord())
		g.attributeHold(owner)
		return nil
	}
	w := &gateWaiter{ch: make(chan struct{})}
	g.exclWaiters = append(g.exclWaiters, w)
	g.mu.Unlock()

	waiters := &g.waiters
	if !foreground {
		waiters = &g.reclaimWaiters
	}
	waiters.Add(1)
	defer waiters.Add(-1)
	if foreground && g.reclaimSince.Load() != 0 {
		g.reclaimQueued.CompareAndSwap(0, gateClock())
	}

	select {
	case <-w.ch:
		if err := ctx.Err(); err != nil {
			g.mu.Lock()
			g.exclusive = false
			g.dispatchLocked()
			g.mu.Unlock()
			return err
		}
		g.holder.Store(newHoldRecord())
		g.attributeHold(owner)
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		if w.granted {
			g.exclusive = false
			g.dispatchLocked()
		} else {
			g.exclWaiters = removeGateWaiter(g.exclWaiters, w)
			g.dispatchLocked()
		}
		g.mu.Unlock()
		return ctx.Err()
	}
}

// LockConcurrentContext acquires one concurrent writer slot for MVCC
// BEGIN CONCURRENT transactions. It blocks behind any active exclusive holder
// or pending exclusive waiter so exclusive operations never starve.
func (g *sqliteWriteGate) LockConcurrentContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if admit := g.admit.Load(); admit != nil {
		if err := (*admit)(ctx); err != nil {
			return err
		}
	}

	g.mu.Lock()
	limit := g.effectiveMaxConcLocked()
	if !g.exclusive && len(g.exclWaiters) == 0 && g.activeConc < limit {
		g.activeConc++
		g.mu.Unlock()
		return nil
	}
	w := &gateWaiter{ch: make(chan struct{})}
	g.concWaiters = append(g.concWaiters, w)
	g.mu.Unlock()

	g.waiters.Add(1)
	defer g.waiters.Add(-1)
	if g.reclaimSince.Load() != 0 {
		g.reclaimQueued.CompareAndSwap(0, gateClock())
	}

	select {
	case <-w.ch:
		if err := ctx.Err(); err != nil {
			g.mu.Lock()
			g.activeConc--
			g.dispatchLocked()
			g.mu.Unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		if w.granted {
			g.activeConc--
			g.dispatchLocked()
		} else {
			g.concWaiters = removeGateWaiter(g.concWaiters, w)
		}
		g.mu.Unlock()
		return ctx.Err()
	}
}

// UnlockConcurrent releases one concurrent writer slot acquired via LockConcurrentContext.
func (g *sqliteWriteGate) UnlockConcurrent() {
	g.holds.Add(1)
	g.mu.Lock()
	if g.activeConc <= 0 {
		g.mu.Unlock()
		panic("store_turso: unlock of unheld concurrent write gate")
	}
	g.activeConc--
	g.dispatchLocked()
	g.mu.Unlock()
}

// lockReclaim takes the gate for a WAL reclaim. Its Unlock records how long
// the reclaim held the writer and, when other writers queued meanwhile, how
// long the first of them waited for it. Other holders record neither.
func (g *sqliteWriteGate) lockReclaim(ctx context.Context) error {
	if err := g.lockContext(ctx, false); err != nil {
		return err
	}
	g.beginReclaim(false)
	return nil
}

func (g *sqliteWriteGate) beginReclaim(burst bool) {
	g.reclaimBurst.Store(burst)
	now := gateClock()
	g.reclaimQueued.Store(0)
	g.reclaimSince.Store(now)
	// Writers parked before the reclaim got the gate wait on it from now.
	// A writer that parks after the store above marks reclaimQueued itself.
	if g.waiters.Load() > 0 {
		g.reclaimQueued.CompareAndSwap(0, now)
	}
}

func (g *sqliteWriteGate) TryLock() bool {
	owner := g.acquiringOwner()
	g.mu.Lock()
	if g.exclusive || g.activeConc > 0 {
		g.mu.Unlock()
		return false
	}
	g.exclusive = true
	g.mu.Unlock()
	g.holder.Store(newHoldRecord())
	g.attributeHold(owner)
	return true
}

func (g *sqliteWriteGate) Unlock() {
	owned := g.owned.Load()
	var released time.Time
	if owned != nil {
		released = time.Now()
	}
	if f := g.onRelease.Load(); f != nil {
		(*f)()
	}
	if owned != nil {
		g.finishOwnedHold(owned, released)
	}
	// Only the reclaim holding the gate sets reclaimSince, so an ordinary
	// release pays one load here.
	if since := g.reclaimSince.Load(); since != 0 {
		g.reclaimSince.Store(0)
		now := gateClock()
		g.reclaimHold.observe(time.Duration(now - since))
		burst := g.reclaimBurst.Swap(false)
		if check := g.reclaimBurstCheck.Swap(nil); check != nil {
			burst = burst || (*check)()
		}
		if burst {
			g.reclaimBurstHold.observe(time.Duration(now - since))
		}
		if queued := g.reclaimQueued.Swap(0); queued != 0 {
			g.reclaimWait.observe(time.Duration(now - max(since, queued)))
		}
	}
	endHold(g.holder.Swap(nil), "write gate")
	g.holds.Add(1)
	g.mu.Lock()
	if !g.exclusive {
		g.mu.Unlock()
		panic("store_turso: unlock of unlocked write gate")
	}
	g.exclusive = false
	g.dispatchLocked()
	g.mu.Unlock()
}

// HoldWriteGate takes the store's mutation gate and returns the release.
//
// It is the exclusive-writer window in its own right, the way ResolveMutex is
// the resolver's: a caller that needs every other write to queue behind it
// holds this, and the read pool keeps answering throughout. It is also the
// only way a package that cannot see the gate can reproduce a saturated
// writer — the state a long build leaves the store in — and prove that a read
// path never reaches for it.
//
// Nothing bounds how long the gate may be held, so the release belongs on a
// defer. It is idempotent; releasing twice does not free somebody else's turn.
func (s *Store) HoldWriteGate(ctx context.Context) (func(), error) {
	if err := s.writeMu.LockContext(ctx); err != nil {
		return nil, err
	}
	var once sync.Once
	return func() { once.Do(s.writeMu.Unlock) }, nil
}
