package serverstack

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGraphBackendRejectsSQLiteBeforeOpeningStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "existing.sqlite")
	original := []byte("existing database must not change")
	require.NoError(t, os.WriteFile(path, original, 0o600))

	store, closeStore, err := OpenBackend("sqlite", path, nil, true)
	require.ErrorContains(t, err, "refusing to open SQLite store")
	require.Nil(t, store)
	require.Nil(t, closeStore)
	after, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	require.Equal(t, original, after)
}
