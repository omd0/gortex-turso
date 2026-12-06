package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/daemon"
	"github.com/zzet/gortex/internal/gitcmd"
	"github.com/zzet/gortex/internal/indexer"
	"github.com/zzet/gortex/internal/pathkey"
)

type projectStores struct {
	ctx    context.Context
	cancel context.CancelFunc
	log    *zap.Logger
	limit  int

	mu      sync.RWMutex
	closing bool
	routes  map[string]*projectStore
	jobs    sync.WaitGroup
}

type projectStore struct {
	entry config.RepoEntry
	done  chan struct{}

	state      *daemonState
	controller *realController
	dispatch   *mcpDispatcher
	err        error
	untracked  atomic.Bool
}

func newProjectStores(ctx context.Context, limit int, logger *zap.Logger) *projectStores {
	ctx, cancel := context.WithCancel(ctx)
	return &projectStores{ctx: ctx, cancel: cancel, limit: limit, log: logger, routes: make(map[string]*projectStore)}
}

func projectStoreDir(root string) string {
	return filepath.Join(root, ".gortex", "isolated-store")
}

func (p *projectStores) placement(ctx context.Context, root string) (bool, error) {
	for _, name := range []string{"config.yaml", "store.sqlite"} {
		if _, err := os.Lstat(filepath.Join(projectStoreDir(root), name)); err == nil {
			return true, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	count, err := indexer.RepoTrackedFileCount(ctx, root)
	if err != nil {
		return false, fmt.Errorf("%w: cannot determine store placement for %s: %w", indexer.ErrSharedStoreRepoLimit, root, err)
	}
	return count > p.limit, nil
}

func (p *projectStores) includeMain(entry config.RepoEntry) bool {
	return p.route(pathkey.CanonicalExistingRoot(entry.Path)) == nil
}

func (p *projectStores) route(root string) *projectStore {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.routes[root]
}

func (p *projectStores) routeCWD(cwd string) *projectStore {
	if cwd == "" {
		return nil
	}
	cwd = pathkey.CanonicalPath(cwd)
	p.mu.RLock()
	defer p.mu.RUnlock()
	var best *projectStore
	for root, target := range p.routes {
		if pathkey.HasPathPrefix(cwd, root) && (best == nil || len(root) > len(best.entry.Path)) {
			best = target
		}
	}
	return best
}

func (p *projectStores) routeRepo(rootOrPrefix string) *projectStore {
	if filepath.IsAbs(rootOrPrefix) {
		return p.route(pathkey.CanonicalExistingRoot(rootOrPrefix))
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var found *projectStore
	for _, target := range p.routes {
		if config.ResolvePrefix(target.entry) == rootOrPrefix {
			if found != nil {
				return nil
			}
			found = target
		}
	}
	return found
}

type projectMCPSession struct {
	mu     sync.Mutex
	write  func([]byte) error
	init   []byte
	bound  map[*mcpDispatcher]bool
	closed bool
}

func (s *projectMCPSession) bind(ctx context.Context, sess *daemon.Session, target *mcpDispatcher) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return context.Canceled
	}
	if s.bound[target] {
		return nil
	}
	target.SessionStarted(sess, s.write)
	if len(s.init) > 0 {
		if _, err := target.Dispatch(ctx, sess, s.init); err != nil {
			target.SessionEnded(sess)
			return err
		}
	}
	s.bound[target] = true
	return nil
}

func (p *projectStores) reserve(ctx context.Context, entry config.RepoEntry) (*projectStore, error) {
	entry.Path = pathkey.CanonicalExistingRoot(entry.Path)
	if target := p.route(entry.Path); target != nil {
		return target, nil
	}
	isolated, err := p.placement(ctx, entry.Path)
	if err == nil && !isolated {
		return nil, nil
	}
	return p.reserveIsolated(entry, err)
}

func (p *projectStores) reserveConfigured(ctx context.Context, gc *config.GlobalConfig) error {
	for _, entry := range gc.AllRepoEntries() {
		if reason := indexer.UnsafeIndexRootReason(entry.Path); reason != "" && !entry.AllowBroadRoot {
			continue
		}
		if _, err := p.reserve(ctx, entry); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *projectStores) reserveIsolated(entry config.RepoEntry, placementErr error) (*projectStore, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing := p.routes[entry.Path]; existing != nil {
		return existing, nil
	}
	if p.closing {
		return nil, context.Canceled
	}
	target := &projectStore{entry: entry, done: make(chan struct{})}
	p.routes[entry.Path] = target
	if placementErr != nil {
		target.err = placementErr
		close(target.done)
		return target, nil
	}
	p.jobs.Add(1)
	go func() {
		defer p.jobs.Done()
		defer close(target.done)
		target.err = p.build(target)
		if target.err != nil && p.ctx.Err() == nil {
			p.log.Error("daemon: isolated repository unavailable", zap.String("repo", target.entry.Path), zap.Error(target.err))
		}
	}()
	return target, nil
}

func prepareProjectStoreDir(ctx context.Context, root string) (string, error) {
	dir := projectStoreDir(root)
	tracked, err := gitcmd.Output(ctx, root, "ls-files", "-z", "--", ".gortex/isolated-store")
	if err != nil {
		return "", err
	}
	if tracked != "" {
		return "", fmt.Errorf("refusing to write SQLite files under tracked directory %s", dir)
	}
	for _, path := range []string{filepath.Dir(dir), dir} {
		if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return "", err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("project store directory %s is not a real directory", path)
		}
	}
	for _, name := range []string{"config.yaml", "store.sqlite", "store.sqlite-lock", "store.sqlite.lock", "store.sqlite-shm", "store.sqlite-wal", "sidecar.sqlite"} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if err == nil && !info.Mode().IsRegular() {
			return "", fmt.Errorf("project store path %s is not a regular file", filepath.Join(dir, name))
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	ignore := filepath.Join(dir, ".gitignore")
	file, err := os.OpenFile(ignore, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		_, writeErr := file.WriteString("*\n")
		if err := errors.Join(writeErr, file.Close()); err != nil {
			return "", err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return "", err
	}
	for _, name := range []string{"store.sqlite", "store.sqlite-wal", "store.sqlite-shm", "store.sqlite.lock", "config.yaml"} {
		if _, err := gitcmd.Output(ctx, root, "check-ignore", "--", ".gortex/isolated-store/"+name); err != nil {
			return "", fmt.Errorf("project store path %s is not excluded by git: %w", filepath.Join(dir, name), err)
		}
	}
	return dir, nil
}

func (p *projectStores) build(target *projectStore) error {
	dir, err := prepareProjectStoreDir(p.ctx, target.entry.Path)
	if err != nil {
		return err
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	local := &config.GlobalConfig{Repos: []config.RepoEntry{target.entry}}
	local.SetConfigPath(cfgPath)
	local.Repos[0].Exclude = append(local.Repos[0].Exclude, ".gortex/isolated-store/**")
	if err := local.Save(); err != nil {
		return err
	}
	stack, err := buildProjectDaemonState(p.log.With(zap.String("isolated_repo", target.entry.Path)), cfgPath, dir)
	if err != nil {
		return err
	}
	target.state = stack
	stack.multiIndexer.SetStorePlacementPolicy(true, func(entry config.RepoEntry) bool {
		return pathkey.CanonicalExistingRoot(entry.Path) == target.entry.Path
	})
	stack.mcpServer.SetProjectStoreTrack(func(_ context.Context, entry config.RepoEntry) (bool, error) {
		if pathkey.CanonicalExistingRoot(entry.Path) != target.entry.Path {
			return true, errors.New("track a different repository from that repository's own working directory")
		}
		return false, nil
	})
	disp := newMCPDispatcher(stack.mcpServer, stack.multiIndexer, p.log)
	installRepoLoadTracking(stack, disp)
	controller := newProjectController(stack, p.log)
	target.controller = controller
	declareConfiguredDaemonRepos(stack)
	if err := stack.lifecycle.Seed(p.ctx); err != nil {
		return err
	}
	start := time.Now()
	_, timings := warmupDaemonStateContext(p.ctx, stack, p.log, func() {
		controller.MarkReady(time.Since(start))
	}, controller.startAndAttachWatcher)
	if !timings.canFinalize(p.ctx) {
		return errors.Join(timings.err, p.ctx.Err(), errors.New("isolated repository warmup did not complete"))
	}
	if _, prefix := stack.multiIndexer.IndexerForFile(target.entry.Path); prefix == "" {
		return fmt.Errorf("isolated repository did not register: %s", target.entry.Path)
	}
	publishReadinessPhase(stack, "enrichment_complete", true, nil)
	controller.MarkEnriched(time.Since(start))
	target.dispatch = disp
	return nil
}

func newProjectController(state *daemonState, logger *zap.Logger) *realController {
	return &realController{
		graph: state.graph, indexer: state.indexer, multiIndexer: state.multiIndexer,
		configManager: state.configManager, lifecycle: state.lifecycle, logger: logger,
		viewMaterializer: state.mcpServer.Materializer(),
	}
}

func (p *projectStores) close() error {
	p.mu.Lock()
	p.closing = true
	p.cancel()
	p.mu.Unlock()
	p.jobs.Wait()
	var errs []error
	for _, target := range p.routes {
		if target.controller != nil {
			target.controller.StopWatcher()
		}
		if target.state != nil {
			errs = append(errs, target.state.shared.Close())
		}
	}
	return errors.Join(errs...)
}

func (p *projectStores) track(ctx context.Context, target *projectStore) (json.RawMessage, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-target.done:
	}
	if target.err != nil {
		return nil, target.err
	}
	if target.untracked.Load() {
		if _, err := target.controller.Track(ctx, daemon.TrackParams{Path: target.entry.Path, Name: target.entry.Name}); err != nil {
			return nil, err
		}
		target.untracked.Store(false)
	}
	return json.Marshal(map[string]string{"status": "tracked", "path": target.entry.Path, "store": target.state.backendPath})
}

func (c *realController) untrackIsolated(ctx context.Context, target *projectStore, params daemon.UntrackParams) (json.RawMessage, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-target.done:
	}
	if target.err != nil {
		return nil, target.err
	}
	params.PathOrPrefix = target.entry.Path
	raw, err := target.controller.Untrack(ctx, params)
	if err != nil {
		return nil, err
	}
	var result struct{ Status string }
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, err
	}
	if result.Status == "untracked" || result.Status == "demoted" {
		target.untracked.Store(true)
		if _, err := c.configManager.Global().RemoveRepoAndSaveIfPresent(target.entry.Path); err != nil {
			return nil, err
		}
	}
	return raw, nil
}

func (c *realController) persistIsolatedRepo(entry config.RepoEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	gc := c.configManager.Global()
	if gc.FindRepoByPath(entry.Path) != nil {
		return nil
	}
	if err := gc.AddRepo(entry); err != nil {
		return err
	}
	return gc.Save()
}

func (c *realController) trackIsolatedFromMCP(ctx context.Context, entry config.RepoEntry) (bool, error) {
	target, err := c.reserveIsolatedRepo(ctx, entry)
	if err != nil || target == nil {
		return false, err
	}
	select {
	case <-target.done:
		if target.err != nil {
			return true, target.err
		}
		if target.untracked.Load() {
			if _, err := c.projectStores.track(ctx, target); err != nil {
				return true, err
			}
		}
	default:
	}
	return true, c.persistIsolatedRepo(entry)
}

func (c *realController) reserveIsolatedRepo(ctx context.Context, entry config.RepoEntry) (*projectStore, error) {
	root := pathkey.CanonicalExistingRoot(entry.Path)
	if reason := indexer.UnsafeIndexRootReason(root); reason != "" && !entry.Force && !entry.AllowBroadRoot {
		return nil, errors.New(reason)
	}
	if _, prefix := c.multiIndexer.IndexerForFile(root); prefix != "" {
		isolated, err := c.projectStores.placement(ctx, root)
		if err != nil {
			return nil, err
		}
		if isolated {
			return nil, fmt.Errorf("%w: %s is currently in the main store; restart the daemon for isolated placement", indexer.ErrSharedStoreRepoLimit, root)
		}
		return nil, nil
	}
	return c.projectStores.reserve(ctx, entry)
}

func (p *projectStores) addProbe(resp *daemon.ProbeResponse) {
	for i, repo := range resp.TrackedRepos {
		target := p.route(pathkey.CanonicalExistingRoot(repo.Path))
		if target == nil {
			continue
		}
		select {
		case <-target.done:
			if target.err != nil {
				resp.TrackedRepos[i].State = daemon.RepoStateFailed
				resp.TrackedRepos[i].StateReason = target.err.Error()
			} else {
				resp.TrackedRepos[i].State = daemon.RepoStateReady
				if resp.LoadedRoots != nil {
					*resp.LoadedRoots = append(*resp.LoadedRoots, repo.Path)
				}
			}
		default:
			resp.TrackedRepos[i].State = daemon.RepoStateLoading
		}
	}
}

func (p *projectStores) addStatus(ctx context.Context, resp *daemon.StatusResponse) {
	for i, repo := range resp.TrackedRepos {
		target := p.route(pathkey.CanonicalExistingRoot(repo.Path))
		if target == nil {
			continue
		}
		resp.TrackedRepos[i].StorePath = filepath.Join(projectStoreDir(target.entry.Path), "store.sqlite")
		select {
		case <-target.done:
			if target.err != nil {
				resp.TrackedRepos[i].ErrorCode = "isolated_store_unavailable"
				resp.TrackedRepos[i].IndexHealthError = target.err.Error()
				resp.TrackedRepos[i].Loading = false
				continue
			}
			status, err := target.controller.Status(ctx)
			if err == nil && len(status.TrackedRepos) == 1 {
				status.TrackedRepos[0].StorePath = resp.TrackedRepos[i].StorePath
				resp.TrackedRepos[i] = status.TrackedRepos[0]
			}
		default:
			resp.TrackedRepos[i].Loading = true
		}
	}
}
