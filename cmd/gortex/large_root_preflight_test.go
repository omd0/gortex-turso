package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/testenv"
)

func TestLargeRootPreflightStopsNormalCommandsBeforeWrites(t *testing.T) {
	testenv.SandboxAt(t, t.TempDir())
	root := t.TempDir()
	for i := 0; i < normalRootFileLimit; i++ {
		require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("f%03d.go", i)), []byte("package fixture\n"), 0600))
	}
	extra := filepath.Join(root, "extra.go")
	require.NoError(t, os.WriteFile(extra, []byte("package fixture\n"), 0600))
	ignore := filepath.Join(root, ".gortexignore")
	require.NoError(t, os.WriteFile(ignore, []byte("extra.go\n"), 0600))
	require.NoError(t, checkNormalRootSize(t.Context(), root, "track"), "exactly 500 admitted files are allowed")
	require.NoError(t, os.Remove(ignore))

	require.ErrorContains(t, runTrack(trackCmd, []string{root}), "Use Smart Track")
	require.ErrorContains(t, runInit(initCmd, []string{root}), "--force-large")
	require.NoFileExists(t, config.DefaultGlobalConfigPath())
	require.NoDirExists(t, filepath.Join(root, ".gortex"))
}
