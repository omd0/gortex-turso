package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zzet/gortex/internal/config"
)

func projectStoreTestRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	git("init", "-q")
	require.NoError(t, os.WriteFile(filepath.Join(root, "main.go"), []byte("package project\n"), 0600))
	git("add", "main.go")
	return root
}

func TestProjectStoreKeepsSmallRepositoryOnMain(t *testing.T) {
	root := projectStoreTestRepo(t)
	routes := newProjectStores(t.Context(), 1, zap.NewNop())
	t.Cleanup(func() { require.NoError(t, routes.close()) })
	entry := config.RepoEntry{Path: root}
	target, err := routes.reserve(t.Context(), entry)
	require.NoError(t, err)
	require.Nil(t, target)
	require.True(t, routes.includeMain(entry))
	require.NoDirExists(t, projectStoreDir(root))
}

func TestProjectStoreFailureNeverFallsBackToMain(t *testing.T) {
	root := projectStoreTestRepo(t)
	dir := projectStoreDir(root)
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.yaml"), nil, 0600))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "store.sqlite"), 0700))

	routes := newProjectStores(t.Context(), 1, zap.NewNop())
	t.Cleanup(func() { require.NoError(t, routes.close()) })
	entry := config.RepoEntry{Path: root}
	target, err := routes.reserve(t.Context(), entry)
	require.NoError(t, err)
	require.NotNil(t, target)
	_, err = routes.track(t.Context(), target)
	require.ErrorContains(t, err, "not a regular file")
	require.False(t, routes.includeMain(entry))
	require.Same(t, target, routes.routeCWD(filepath.Join(root, "src")))
}
