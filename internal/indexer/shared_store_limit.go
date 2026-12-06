package indexer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/gitcmd"
)

var ErrSharedStoreRepoLimit = errors.New("shared-store repository admission refused")

// SetStorePlacementPolicy initializes storage admission before the indexer
// is published to callers. Isolated stacks already own a private database.
func (mi *MultiIndexer) SetStorePlacementPolicy(isolated bool, include func(config.RepoEntry) bool) {
	mi.isolatedStore = isolated
	mi.configuredRepoFilter = include
}

func (mi *MultiIndexer) checkSharedStoreRepoLimit(ctx context.Context, root string) error {
	if mi.isolatedStore {
		return nil
	}
	return CheckSharedStoreRepoLimit(ctx, root)
}

// SharedStoreRepoLimit returns zero when size-based admission is disabled.
func SharedStoreRepoLimit() (int, error) {
	raw := os.Getenv("GORTEX_SHARED_STORE_MAX_TRACKED_FILES")
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 {
		return 0, fmt.Errorf("%w: GORTEX_SHARED_STORE_MAX_TRACKED_FILES must be a positive integer", ErrSharedStoreRepoLimit)
	}
	return limit, nil
}

func RepoTrackedFileCount(ctx context.Context, root string) (int, error) {
	probe, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := gitcmd.Output(probe, root, "ls-files", "-z")
	return strings.Count(out, "\x00"), err
}

// CheckSharedStoreRepoLimit enforces the optional shared-store admission
// policy before registration or full indexing can touch the graph.
func CheckSharedStoreRepoLimit(ctx context.Context, root string) error {
	limit, err := SharedStoreRepoLimit()
	if err != nil || limit == 0 {
		return err
	}
	count, err := RepoTrackedFileCount(ctx, root)
	if err != nil {
		return fmt.Errorf("%w: cannot verify size for %s; use an isolated Gortex store: %w", ErrSharedStoreRepoLimit, root, err)
	}
	if count > limit {
		return fmt.Errorf("%w: %s has %d tracked files (limit: %d); use an isolated Gortex store", ErrSharedStoreRepoLimit, root, count, limit)
	}
	return nil
}
