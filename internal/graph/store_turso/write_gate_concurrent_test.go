package store_turso

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWriteGateConcurrentAdmissionAndExclusivePreference(t *testing.T) {
	var gate sqliteWriteGate
	gate.setMaxConcurrent(4)
	ctx := context.Background()

	// Up to maxConc concurrent holders can enter simultaneously.
	var active atomic.Int32
	var peak atomic.Int32
	allIn := make(chan struct{})
	releaseConc := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, gate.LockConcurrentContext(ctx))
			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			if cur == 4 {
				close(allIn)
			}
			<-releaseConc
			active.Add(-1)
			gate.UnlockConcurrent()
		}()
	}

	select {
	case <-allIn:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for 4 concurrent holders")
	}
	require.Equal(t, int32(4), peak.Load())
	require.True(t, gate.held())
	require.False(t, gate.TryLock())

	// A 5th concurrent caller queues behind maxConc.
	fifthEntered := make(chan struct{})
	go func() {
		require.NoError(t, gate.LockConcurrentContext(ctx))
		close(fifthEntered)
		gate.UnlockConcurrent()
	}()
	require.Eventually(t, func() bool { return gate.waiting() > 0 }, 3*time.Second, time.Millisecond)

	// An exclusive caller blocks while concurrent holders are active and preempts queued concurrent callers.
	exclEntered := make(chan struct{})
	exclRelease := make(chan struct{})
	go func() {
		require.NoError(t, gate.LockContext(ctx))
		close(exclEntered)
		<-exclRelease
		gate.Unlock()
	}()
	require.Eventually(t, func() bool { return gate.waiting() >= 2 }, 3*time.Second, time.Millisecond)

	select {
	case <-exclEntered:
		t.Fatal("exclusive lock entered while concurrent holders were active")
	default:
	}

	// Release the 4 concurrent holders: exclusive must enter BEFORE the queued 5th concurrent waiter.
	close(releaseConc)
	select {
	case <-exclEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("exclusive lock did not acquire after concurrent holders exited")
	}
	select {
	case <-fifthEntered:
		t.Fatal("concurrent waiter jumped ahead of pending exclusive waiter")
	default:
	}

	close(exclRelease)
	select {
	case <-fifthEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("queued concurrent waiter did not acquire after exclusive unlock")
	}
	wg.Wait()
	require.False(t, gate.held())
}

func TestWriteGateConcurrentAndExclusiveCancellation(t *testing.T) {
	var gate sqliteWriteGate
	gate.setMaxConcurrent(2)

	// Hold exclusive while queuing both concurrent and exclusive canceled waiters.
	gate.Lock()
	c1, cancel1 := context.WithCancel(context.Background())
	c2, cancel2 := context.WithCancel(context.Background())
	err1 := make(chan error, 1)
	err2 := make(chan error, 1)
	go func() { err1 <- gate.LockConcurrentContext(c1) }()
	go func() { err2 <- gate.LockContext(c2) }()

	require.Eventually(t, func() bool { return gate.waiting() == 2 }, 3*time.Second, time.Millisecond)
	cancel1()
	cancel2()
	require.ErrorIs(t, <-err1, context.Canceled)
	require.ErrorIs(t, <-err2, context.Canceled)
	gate.Unlock()

	// Gate must remain clean and grant full capacity afterwards.
	require.NoError(t, gate.LockConcurrentContext(context.Background()))
	require.NoError(t, gate.LockConcurrentContext(context.Background()))
	gate.UnlockConcurrent()
	gate.UnlockConcurrent()
	require.True(t, gate.TryLock())
	gate.Unlock()
}
