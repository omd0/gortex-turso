package sqliteconn

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpenTursoConnectionRequiresInitializedNativeLibrary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "conn.turso")
	db, err := Open(path + "?experimental=index_method")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	var one int
	require.NoError(t, db.QueryRow("SELECT 1").Scan(&one))
	require.Equal(t, 1, one)
}
