package store_turso

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/graph"
)

func TestTursoMVCC_LateAddBatchConflictCommitsWholeBatch(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "late-conflict.turso"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.True(t, s.canRunConcurrentWrite())
	s.busyRetryTimeout = time.Nanosecond

	node := func(name string) *graph.Node {
		return &graph.Node{ID: "shared", Name: name, Kind: graph.KindFunction, FilePath: "shared.go"}
	}
	require.NoError(t, s.AddBatchChecked([]*graph.Node{node("seed")}, nil))

	entered, resume := make(chan struct{}), make(chan struct{})
	var hold, release sync.Once
	t.Cleanup(s.SetBatchWriteHookForTest(func(_, edgeRows int) error {
		if edgeRows > 0 {
			hold.Do(func() {
				close(entered)
				<-resume
			})
		}
		return nil
	}))
	releaseWriter := func() { release.Do(func() { close(resume) }) }
	writerDone := make(chan struct{})
	t.Cleanup(func() {
		releaseWriter()
		waitCheckpointSignal(t, writerDone)
	})

	edge := &graph.Edge{From: "shared", To: "target", Kind: graph.EdgeCalls, FilePath: "shared.go"}
	done := make(chan error, 1)
	go func() {
		defer close(writerDone)
		done <- s.AddBatchCheckedContext(t.Context(), []*graph.Node{node("replayed")}, []*graph.Edge{edge})
	}()
	waitCheckpointSignal(t, entered)
	// Commit a change to the same row after the first writer's snapshot.
	require.NoError(t, s.AddBatchChecked([]*graph.Node{node("competing")}, nil))
	releaseWriter()
	waitCheckpointSignal(t, writerDone)
	require.NoError(t, <-done, "a late conflict must not discard the batch")
	require.Equal(t, int64(1), s.MVCCWriteStats().Conflicts)
	require.Equal(t, "replayed", s.GetNode("shared").Name)
	require.Equal(t, 1, s.EdgeCount())
}
