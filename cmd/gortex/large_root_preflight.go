package main

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/zzet/gortex/internal/indexer"
	"github.com/zzet/gortex/internal/parser"
	"github.com/zzet/gortex/internal/parser/languages"
)

const normalRootFileLimit = 500

func checkNormalRootSize(ctx context.Context, root, operation string) error {
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf("checking indexable files in %q: %w", root, err)
	}
	cfg := initRepoConfig("", canonical, nil)
	reg := parser.NewRegistry()
	languages.RegisterAll(reg)
	count, err := indexer.CountIndexableFiles(ctx, canonical, cfg.Index, reg, normalRootFileLimit+1)
	if err != nil {
		return fmt.Errorf("checking indexable files in %q: %w", root, err)
	}
	if count > normalRootFileLimit {
		return fmt.Errorf("warning: %q has more than %d indexable files. Use Smart Track (/gortex-smart-track in OmO/Pi), or rerun `gortex %s --force-large %q` to continue as one root", root, normalRootFileLimit, operation, root)
	}
	return nil
}
