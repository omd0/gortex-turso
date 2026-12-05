package serverstack

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gofrs/flock"
	"go.uber.org/zap"

	"github.com/zzet/gortex/internal/config"
	"github.com/zzet/gortex/internal/graph/store_turso"
	"github.com/zzet/gortex/internal/tursonative"
)

func TestOpenBackendRetainsNewerSchemaWithoutRestartAdvice(t *testing.T) {
	for _, allowRebuild := range []bool{false, true} {
		name := "refuse"
		if allowRebuild {
			name = "rebuild_requested"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "future.turso")
			db, err := tursonative.OpenDB(path, "index_method")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`CREATE TABLE store_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
				INSERT INTO store_meta (key, value) VALUES ('engine', 'turso'), ('schema_version', '2147483647');`); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			g, cleanup, err := OpenBackend("turso", path, zap.NewNop(), allowRebuild)
			if cleanup != nil {
				if cleanupErr := cleanup(); cleanupErr != nil {
					t.Fatalf("cleanup after attempted backend open: %v (open error: %v)", cleanupErr, err)
				}
			}
			if g != nil || !errors.Is(err, store_turso.ErrStoreMetaMismatch) {
				t.Fatalf("newer schema: store=%v, error=%v", g, err)
			}
			if strings.Contains(err.Error(), "daemon stop") || strings.Contains(err.Error(), "daemon restart") {
				t.Fatalf("version incompatibility must not recommend disrupting another daemon: %v", err)
			}
			after, readErr := os.ReadFile(path)
			if readErr != nil || !bytes.Equal(after, before) {
				t.Fatalf("newer store mutated on refused open: readErr=%v", readErr)
			}
		})
	}
}

func TestSharedServerReleasesLockWhenBackendOpenFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "invalid.turso")
	original := []byte("not a Turso database")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := SharedServerConfig{
		Lifecycle:         LifecycleDaemon,
		Backend:           "turso",
		BackendPath:       path,
		Index:             dir,
		Config:            &config.Config{},
		Logger:            zap.NewNop(),
		SavingsPath:       filepath.Join(dir, "savings.sqlite"),
		SavingsLegacyJSON: filepath.Join(dir, "savings.json"),
	}
	server, err := NewSharedServer(cfg)
	if server != nil {
		_ = server.Close()
	}
	if err == nil {
		t.Fatal("invalid database unexpectedly opened")
	}
	after, readErr := os.ReadFile(path)
	if readErr != nil || !bytes.Equal(after, original) {
		t.Fatalf("failed open changed database: read error=%v", readErr)
	}
	lock := flock.New(path + ".lock")
	locked, lockErr := lock.TryLock()
	if lockErr != nil {
		t.Fatal(lockErr)
	}
	if !locked {
		t.Fatal("failed constructor retained the store lock")
	}
	if err := lock.Unlock(); err != nil {
		t.Fatal(err)
	}
}
