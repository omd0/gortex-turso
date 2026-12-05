package tursonative

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	tursoLibs "github.com/tursodatabase/turso-go-platform-libs"
)

func TestInitializeRequiresExplicitNativeLibrary(t *testing.T) {
	if os.Getenv("GORTEX_TURSO_TEST_CHILD") == "missing" {
		err := Initialize()
		if err == nil || !strings.Contains(err.Error(), "exactly one absolute directory") {
			t.Fatalf("missing library directory: got %v", err)
		}
		return
	}
	if runtime.GOOS != "linux" {
		t.Skip("the subprocess environment below is Linux-specific")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestInitializeRequiresExplicitNativeLibrary$")
	cmd.Env = append(withoutEnv(os.Environ(), "LD_LIBRARY_PATH"), "GORTEX_TURSO_TEST_CHILD=missing")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("missing library subprocess: %v\n%s", err, output)
	}
}

func TestInitializeRejectsLibraryWithoutFTS(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("the bundled non-FTS fixture is specific to Linux amd64")
	}
	if os.Getenv("GORTEX_TURSO_TEST_CHILD") == "nofts" {
		err := Initialize()
		if err == nil || !strings.Contains(err.Error(), "FTS self-test failed") {
			t.Fatalf("non-FTS library: got %v", err)
		}
		return
	}
	cache := t.TempDir()
	t.Setenv("TURSO_GO_CACHE_DIR", cache)
	if _, err := tursoLibs.LoadTursoLibrary(tursoLibs.LoadTursoLibraryConfig{}); err != nil {
		t.Fatalf("extract bundled library: %v", err)
	}
	matches, err := filepath.Glob(filepath.Join(cache, "turso-go", "*", "libturso_sync_sdk_kit.so"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("find bundled library: %v, %v", matches, err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestInitializeRejectsLibraryWithoutFTS$")
	cmd.Env = append(withoutEnv(os.Environ(), "LD_LIBRARY_PATH"),
		"LD_LIBRARY_PATH="+filepath.Dir(matches[0]), "GORTEX_TURSO_TEST_CHILD=nofts")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("non-FTS library subprocess: %v\n%s", err, output)
	}
}

func TestInitializeAcceptsSourceBuiltFTS(t *testing.T) {
	if os.Getenv("GORTEX_TURSO_TEST_CHILD") == "fts" {
		got, err := ResolvedLibraryPath()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(got, "libturso_sync_sdk_kit.so") && !strings.HasSuffix(got, "libturso_sync_sdk_kit.dylib") {
			t.Fatalf("unexpected resolved library path %q", got)
		}
		return
	}
	dir := os.Getenv("GORTEX_TURSO_TEST_LIBRARY_DIR")
	if dir == "" {
		t.Skip("set GORTEX_TURSO_TEST_LIBRARY_DIR to the source-built FTS library directory")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestInitializeAcceptsSourceBuiltFTS$")
	cmd.Env = append(withoutEnv(os.Environ(), "LD_LIBRARY_PATH"),
		"LD_LIBRARY_PATH="+dir, "GORTEX_TURSO_TEST_CHILD=fts")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("source-built library subprocess: %v\n%s", err, output)
	}
}

func TestInitializeUsesPinnedLibraryDirWhenEnvUnset(t *testing.T) {
	if os.Getenv("GORTEX_TURSO_TEST_CHILD") == "pinned" {
		pinnedLibraryDir = os.Getenv("GORTEX_TURSO_PIN_TARGET")
		got, err := ResolvedLibraryPath()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(got, pinnedLibraryDir) {
			t.Fatalf("resolved %q, want prefix %q", got, pinnedLibraryDir)
		}
		return
	}
	dir := os.Getenv("GORTEX_TURSO_TEST_LIBRARY_DIR")
	if dir == "" {
		t.Skip("set GORTEX_TURSO_TEST_LIBRARY_DIR to the source-built FTS library directory")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestInitializeUsesPinnedLibraryDirWhenEnvUnset$")
	cmd.Env = append(withoutEnv(os.Environ(), "LD_LIBRARY_PATH"),
		"GORTEX_TURSO_PIN_TARGET="+dir, "GORTEX_TURSO_TEST_CHILD=pinned")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pinned library subprocess: %v\n%s", err, output)
	}
}

func withoutEnv(env []string, name string) []string {
	var filtered []string
	for _, value := range env {
		if !strings.HasPrefix(value, name+"=") &&
			!strings.HasPrefix(value, "GORTEX_TURSO_LIBRARY_DIR=") &&
			!strings.HasPrefix(value, "GORTEX_TURSO_TEST_CHILD=") {
			filtered = append(filtered, value)
		}
	}
	return filtered
}
