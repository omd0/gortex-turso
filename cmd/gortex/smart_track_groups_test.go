package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/stretchr/testify/require"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/daemon"
)

func TestStatusWatchRecoversSmartTrackGroupsWithoutConfig(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "alpha")
	other := filepath.Join(dir, "beta")
	for _, checkout := range []string{root, other} {
		require.NoError(t, os.MkdirAll(filepath.Join(checkout, ".git"), 0755))
	}
	split := func(path string) daemon.TrackedRepoStatus {
		hash := sha256.Sum256([]byte(path))
		return daemon.TrackedRepoStatus{Path: path, Prefix: fmt.Sprintf("%s-%x", filepath.Base(path), hash[:4]), Files: 1, Nodes: 1}
	}
	first := split(filepath.Join(root, "packages", "app-00-"+strings.Repeat("long", 20)))
	repos := []daemon.TrackedRepoStatus{first}
	for i := 1; i < 40; i++ {
		repos = append(repos, split(filepath.Join(root, "packages", fmt.Sprintf("app-%02d", i))))
	}
	repos = append(repos,
		split(filepath.Join(other, "one")),
		split(filepath.Join(other, "two")),
		daemon.TrackedRepoStatus{Path: filepath.Join(root, "ordinary"), Prefix: "ordinary-deadbeef", Files: 1, Nodes: 1},
	)
	st := daemon.StatusResponse{TrackedRepos: repos}
	model, _ := newStatusTUI(time.Second).Update(tea.WindowSizeMsg{Width: 80, Height: 24})
	model, _ = model.Update(tuiGroupedStatusMsg{status: st})
	view := model.View()
	require.Contains(t, view, "43 roots")
	require.Contains(t, view, "40 roots · 40f")
	require.Contains(t, view, "2 roots · 2f")
	require.Contains(t, view, "ordinary-deadbeef")
	require.NotContains(t, view, "app-00")

	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	require.Contains(t, model.View(), "alpha roots")
	require.Contains(t, model.View(), "packages/app-00")
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	view = model.View()
	require.Contains(t, view, "repo details")
	var unwrapped strings.Builder
	for _, line := range strings.Split(view, "\n") {
		require.LessOrEqual(t, lipgloss.Width(line), 80)
		unwrapped.WriteString(strings.TrimSpace(line))
	}
	require.Contains(t, unwrapped.String(), first.Path)

	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEsc})
	require.Contains(t, model.View(), "alpha roots")
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEsc})
	require.Contains(t, model.View(), "40 roots · 40f")
	model, _ = model.Update(tuiGroupedStatusMsg{status: st, expand: true})
	require.NotContains(t, model.View(), "40 roots · 40f")
	require.Len(t, model.(statusTUI).repos.Items(), 43)
}

func TestSmartTrackGroupsCollapseStatusWithoutChangingTrackedRoots(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "monorepo")
	api, web, neighbor := filepath.Join(root, "apps", "api"), filepath.Join(root, "apps", "web"), root+"-other"
	previous := cfgFile
	cfgFile = filepath.Join(dir, "config.yaml")
	t.Cleanup(func() { cfgFile = previous })
	gc := &config.GlobalConfig{
		Repos:            []config.RepoEntry{{Path: api, Name: "api-index"}, {Path: web, Name: "web-index"}, {Path: neighbor, Name: "unrelated"}},
		SmartTrackGroups: map[string]string{root: "monorepo"},
	}
	gc.SetConfigPath(cfgFile)
	require.NoError(t, gc.Save())
	st := daemon.StatusResponse{TrackedRepos: []daemon.TrackedRepoStatus{
		{Prefix: "api-index", Path: api, Files: 5, Nodes: 10},
		{Prefix: "web-index", Path: web, Files: 7, Nodes: 20},
		{Prefix: "unrelated", Path: neighbor, Files: 2, Nodes: 3},
	}}
	var out bytes.Buffer
	require.NoError(t, renderDaemonStatusTo(&out, st, "text"))
	require.Contains(t, out.String(), "monorepo (2 roots)")
	require.NotContains(t, out.String(), "api-index")
	require.NotContains(t, out.String(), "web-index")
	require.Contains(t, out.String(), "unrelated")
	out.Reset()
	require.NoError(t, renderDaemonStatusTo(&out, st, "json"))
	require.Contains(t, out.String(), `"prefix": "api-index"`)
	require.Contains(t, out.String(), `"prefix": "web-index"`)

	model, _ := newStatusTUI(time.Second).Update(tea.WindowSizeMsg{Width: 100, Height: 24})
	model, _ = model.Update(tuiGroupedStatusMsg{status: st, groups: configuredStatusGroups()})
	require.Contains(t, model.View(), "2 roots · 12f · 30n")
	require.NotContains(t, model.View(), "api-index")

	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	require.Contains(t, model.View(), "monorepo roots")
	require.Contains(t, model.View(), "apps/api")
	require.Contains(t, model.View(), "apps/web")
	require.NotContains(t, model.View(), "unrelated")
	model, _ = model.Update(tuiGroupedStatusMsg{status: st, groups: configuredStatusGroups()})
	require.Contains(t, model.View(), "apps/api", "refresh must keep the group open")
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEsc})
	require.Contains(t, model.View(), "unrelated")
	require.NotContains(t, model.View(), "apps/api")
}
