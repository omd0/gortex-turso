package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/daemon"
)

func init() {
	workspaceCmd.AddCommand(&cobra.Command{
		Use:   "group <name> <root>",
		Short: "Group tracked roots under one label in daemon status",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := filepath.Abs(args[1])
			if err != nil {
				return err
			}
			root, err = filepath.EvalSymlinks(root)
			if err != nil {
				return err
			}
			gc, err := config.LoadGlobal(cfgFile)
			if err != nil {
				return err
			}
			name := strings.TrimSpace(args[0])
			if name == "" || strings.ContainsAny(name, "\n\r\t") {
				return fmt.Errorf("invalid group name")
			}
			for path, label := range gc.SmartTrackGroups {
				if path != root && label == name {
					return fmt.Errorf("group %q already names %s", name, path)
				}
			}
			if gc.SmartTrackGroups == nil {
				gc.SmartTrackGroups = make(map[string]string)
			}
			gc.SmartTrackGroups[root] = name
			if err := gc.Save(); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Status group %q saved for %s\n", name, root)
			return nil
		},
	})
}

func configuredStatusGroups() map[string]string {
	gc, err := config.LoadGlobal(cfgFile)
	if err != nil {
		return nil
	}
	return gc.SmartTrackGroups
}

type statusRepoRow struct {
	daemon.TrackedRepoStatus
	members []daemon.TrackedRepoStatus
}

func statusGroupProblems(repos []daemon.TrackedRepoStatus) int {
	n := 0
	for _, repo := range repos {
		if repoItemState(repo) != "" {
			n++
		}
	}
	return n
}

func statusOverviewRows(repos []daemon.TrackedRepoStatus, groups map[string]string, expand bool) []statusRepoRow {
	if expand {
		return groupedStatusRows(repos, nil, nil)
	}
	// Smart Track gives each split root a name ending in the first four
	// bytes of its path hash. Recover its checkout when no label was saved.
	// Do not group ordinary names, tracked checkout roots, or lone splits.
	checkouts := make(map[string]string)
	byPath := make(map[string]string)
	counts := make(map[string]int)
	for _, repo := range repos {
		if !filepath.IsAbs(repo.Path) {
			continue
		}
		hash := sha256.Sum256([]byte(repo.Path))
		if !strings.HasSuffix(repo.Prefix, fmt.Sprintf("-%x", hash[:4])) {
			continue
		}
		root := statusCheckoutRoot(filepath.Clean(repo.Path), checkouts)
		if root != "" && root != filepath.Clean(repo.Path) {
			byPath[repo.Path] = root
			counts[root]++
		}
	}
	for path, root := range byPath {
		if counts[root] < 2 {
			delete(byPath, path)
		}
	}
	return groupedStatusRows(repos, groups, byPath)
}

func statusCheckoutRoot(path string, cache map[string]string) (root string) {
	if root, ok := cache[path]; ok {
		return root
	}
	defer func() { cache[path] = root }()
	info, err := os.Stat(filepath.Join(path, ".git"))
	switch {
	case err == nil && (info.IsDir() || info.Mode().IsRegular()):
		return path
	case !os.IsNotExist(err) && err != nil:
		return ""
	}
	if parent := filepath.Dir(path); parent != path {
		return statusCheckoutRoot(parent, cache)
	}
	return ""
}

func groupedStatusRows(repos []daemon.TrackedRepoStatus, groups, inferred map[string]string) []statusRepoRow {
	rows := make([]statusRepoRow, 0, len(repos))
	index := make(map[string]int)
	for _, repo := range repos {
		var group string
		if repo.Path != "" {
			for path := filepath.Clean(repo.Path); ; path = filepath.Dir(path) {
				if groups[path] != "" {
					group = path
					break
				}
				if filepath.Dir(path) == path {
					break
				}
			}
		}
		if group == "" {
			group = inferred[repo.Path]
		}
		if group == "" {
			rows = append(rows, statusRepoRow{TrackedRepoStatus: repo})
			continue
		}
		i, found := index[group]
		if !found {
			i = len(rows)
			index[group] = i
			label := firstNonEmpty(groups[group], filepath.Base(group))
			rows = append(rows, statusRepoRow{TrackedRepoStatus: daemon.TrackedRepoStatus{Prefix: label, Path: group}})
		}
		row := &rows[i]
		row.members = append(row.members, repo)
		row.Files += repo.Files
		row.Nodes += repo.Nodes
		row.Edges += repo.Edges
		row.Memory.NodesBytes += repo.Memory.NodesBytes
		row.Memory.EdgesBytes += repo.Memory.EdgesBytes
		row.Memory.SearchBytes += repo.Memory.SearchBytes
		row.Memory.VectorsBytes += repo.Memory.VectorsBytes
		row.Memory.TotalBytes += repo.Memory.TotalBytes
	}
	return rows
}
