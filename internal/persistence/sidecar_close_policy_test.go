package persistence

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSidecarLastClosePreservesCommittedNotesAndMemoriesAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sidecar.sqlite")
	sc, err := OpenSidecar(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sc.Close()) })

	note := NoteEntry{ID: "retained-note", Body: strings.Repeat("note", 1024), Tags: []string{"retained"}, AutoLinks: []string{"symbol"}}
	memory := MemoryEntry{ID: "retained-memory", Body: strings.Repeat("memory", 1024), Title: "Retained", Kind: "decision", SymbolIDs: []string{"symbol"}, FilePaths: []string{"file.go"}, AutoLinks: []string{"related"}, Tags: []string{"retained"}}
	require.NoError(t, sc.UpsertNote("repo", note))
	require.NoError(t, sc.UpsertMemory("repo", memory))

	require.NoError(t, CloseSidecar(path))
	require.Zero(t, sc.db.Stats().OpenConnections, "physical handles must actually close")

	reopened, err := OpenSidecar(path)
	require.NoError(t, err)
	require.NotSame(t, sc, reopened, "closed owner remained in shared cache")
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })

	notes, err := reopened.LoadNotesRows("repo")
	require.NoError(t, err)
	require.Len(t, notes, 1)
	require.Equal(t, note, notes[0])

	memories, err := reopened.LoadMemoriesRows("repo")
	require.NoError(t, err)
	require.Len(t, memories, 1)
	require.Equal(t, memory, memories[0])

	require.NoError(t, CloseSidecar(path))
	require.NoError(t, CloseSidecar(path))
	require.Zero(t, reopened.db.Stats().OpenConnections)
	require.NoError(t, os.RemoveAll(dir))
}
