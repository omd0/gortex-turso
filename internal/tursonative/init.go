// Package tursonative initializes the source-built Turso library once per process.
package tursonative

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	tursoLibs "github.com/tursodatabase/turso-go-platform-libs"
	turso "turso.tech/database/tursogo"
)

var (
	// pinnedLibraryDir may be injected at link time via -ldflags
	// "-X github.com/zzet/gortex/internal/tursonative.pinnedLibraryDir=/abs/dir"
	// so built binaries resolve the pinned source-built FTS library even when
	// LD_LIBRARY_PATH / DYLD_LIBRARY_PATH is unset in the caller's environment.
	pinnedLibraryDir string

	resolvedMu          sync.Mutex
	resolvedLibraryPath string
)

var initialize = sync.OnceValue(func() error {
	return initializeLibrary()
})

// Initialize loads the explicitly selected native library and checks FTS support.
func Initialize() error {
	return initialize()
}

// ResolvedLibraryPath initializes the native Turso FTS library if needed and
// returns the verified absolute path of the loaded shared library.
func ResolvedLibraryPath() (string, error) {
	if err := Initialize(); err != nil {
		return "", err
	}
	resolvedMu.Lock()
	defer resolvedMu.Unlock()
	return resolvedLibraryPath, nil
}

// ValidUTF8 replaces invalid UTF-8 byte sequences with U+FFFD so values can
// be safely stored in Turso TEXT columns.
func ValidUTF8(s string) string {
	return strings.ToValidUTF8(s, "\uFFFD")
}

// DSN builds a Turso DSN with experimental features fixed at open time.
// An empty features string defaults to "index_method".
func DSN(path, experimentalFeatures string) string {
	if strings.TrimSpace(experimentalFeatures) == "" {
		experimentalFeatures = "index_method"
	}
	q := url.Values{}
	q.Set("experimental", experimentalFeatures)
	q.Set("_busy_timeout", "5000")
	return path + "?" + q.Encode()
}

// OpenDB initializes the native Turso FTS library and opens a single-pool
// *sql.DB with the requested experimental features enabled at open time.
func OpenDB(path, experimentalFeatures string) (*sql.DB, error) {
	if err := Initialize(); err != nil {
		return nil, err
	}
	db, err := sql.Open("turso", DSN(path, experimentalFeatures))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	var one int
	if err := db.QueryRow("SELECT 1").Scan(&one); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func initializeLibrary() (err error) {
	var env, filename string
	switch runtime.GOOS {
	case "linux":
		env, filename = "LD_LIBRARY_PATH", "libturso_sync_sdk_kit.so"
	case "darwin":
		env, filename = "DYLD_LIBRARY_PATH", "libturso_sync_sdk_kit.dylib"
	case "windows":
		return fmt.Errorf("native Turso library selection is not supported on Windows")
	default:
		return fmt.Errorf("native Turso library selection is not supported on %s", runtime.GOOS)
	}
	dir, needSetEnv, err := resolveLibraryDir(env)
	if err != nil {
		return err
	}
	library := filepath.Join(dir, filename)
	info, err := os.Stat(library)
	if err != nil {
		return fmt.Errorf("inspect native Turso library %q: %w", library, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("native Turso library %q is not a regular file", library)
	}
	if needSetEnv {
		if err := os.Setenv(env, dir); err != nil {
			return fmt.Errorf("set %s for native Turso library: %w", env, err)
		}
	}
	// The upstream initializer panics on a loader error and cannot be retried.
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("load native Turso library %q: %v", library, value)
		}
	}()
	turso.InitLibrary(tursoLibs.LoadTursoLibraryConfig{LoadStrategy: tursoLibs.SystemLibraryLoadStrategy})
	db, err := sql.Open("turso", ":memory:?experimental=index_method")
	if err != nil {
		return fmt.Errorf("open Turso FTS self-test database: %w", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close Turso FTS self-test database: %w", closeErr)
		}
	}()
	for _, statement := range []string{
		"CREATE TABLE fts_selftest (body TEXT)",
		"CREATE INDEX fts_selftest_idx ON fts_selftest USING fts (body)",
	} {
		if _, err := db.Exec(statement); err != nil {
			return fmt.Errorf("Turso FTS self-test failed for library %q: %w", library, err)
		}
	}
	resolvedMu.Lock()
	resolvedLibraryPath = library
	resolvedMu.Unlock()
	return nil
}

func resolveLibraryDir(env string) (dir string, needSetEnv bool, err error) {
	if explicit := strings.TrimSpace(os.Getenv("GORTEX_TURSO_LIBRARY_DIR")); explicit != "" {
		if !filepath.IsAbs(explicit) || strings.ContainsRune(explicit, os.PathListSeparator) {
			return "", false, fmt.Errorf("GORTEX_TURSO_LIBRARY_DIR must name exactly one absolute directory containing the source-built Turso library")
		}
		return explicit, true, nil
	}
	if fromEnv := os.Getenv(env); fromEnv != "" {
		if !filepath.IsAbs(fromEnv) || strings.ContainsRune(fromEnv, os.PathListSeparator) {
			return "", false, fmt.Errorf("%s must name exactly one absolute directory containing the source-built Turso library", env)
		}
		return fromEnv, false, nil
	}
	if pinned := strings.TrimSpace(pinnedLibraryDir); pinned != "" {
		if !filepath.IsAbs(pinned) || strings.ContainsRune(pinned, os.PathListSeparator) {
			return "", false, fmt.Errorf("pinned Turso library directory %q must be a single absolute directory", pinned)
		}
		return pinned, true, nil
	}
	return "", false, fmt.Errorf("%s must name exactly one absolute directory containing the source-built Turso library", env)
}
