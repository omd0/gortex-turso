package graphview

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/zzet/gortex/internal/graph/store_turso"
)

// seedBindingCheckout writes one checkout row under the shared test family.
func seedBindingCheckout(t *testing.T, store *store_turso.Store, id, root string, mode store_turso.CheckoutMode, state store_turso.CheckoutState) {
	t.Helper()
	if err := store.Catalog().UpsertCheckout(context.Background(), store_turso.Checkout{
		CheckoutID:    id,
		Incarnation:   "inc-" + id,
		FamilyID:      testFamilyID,
		RootPath:      root,
		GitDir:        filepath.Join(root, ".git"),
		AdminName:     id,
		State:         state,
		DesiredMode:   mode,
		EffectiveMode: mode,
		LastSeen:      101,
	}); err != nil {
		t.Fatalf("UpsertCheckout(%s): %v", id, err)
	}
}

// TestCheckoutForPathPicksTheInnermostCheckout pins the rule that makes a
// nested worktree reachable: a path inside two registered roots belongs to
// the deeper one, not to whichever the catalog listed first.
func TestCheckoutForPathPicksTheInnermostCheckout(t *testing.T) {
	store := openStackStore(t, "binding")
	seedStackControlPlane(t, store)
	base := t.TempDir()
	outer := filepath.Join(base, "repo")
	inner := filepath.Join(outer, "worktrees", "feature")
	seedBindingCheckout(t, store, "co-outer", outer, store_turso.CheckoutModeDedicated, store_turso.CheckoutStateReady)
	seedBindingCheckout(t, store, "co-inner", inner, store_turso.CheckoutModeAutomatic, store_turso.CheckoutStateReady)

	ctx := context.Background()
	families := []string{testFamilyID}
	for _, tc := range []struct {
		path string
		want string
	}{
		{outer, "co-outer"},
		{filepath.Join(outer, "internal", "x.go"), "co-outer"},
		{inner, "co-inner"},
		{filepath.Join(inner, "internal", "x.go"), "co-inner"},
	} {
		checkout, found, err := CheckoutForPath(ctx, store.Catalog(), families, tc.path)
		if err != nil {
			t.Fatalf("CheckoutForPath(%s): %v", tc.path, err)
		}
		if !found || checkout.CheckoutID != tc.want {
			t.Errorf("CheckoutForPath(%s) = %q (found %v), want %q", tc.path, checkout.CheckoutID, found, tc.want)
		}
	}

	outside := filepath.Join(base, "elsewhere")
	if _, found, err := CheckoutForPath(ctx, store.Catalog(), families, outside); err != nil || found {
		t.Errorf("CheckoutForPath(%s) = found %v, err %v; want no checkout and no error", outside, found, err)
	}
	// A sibling whose name merely starts with a registered root is not inside
	// it: the match respects path components.
	sibling := outer + "-fork"
	if _, found, _ := CheckoutForPath(ctx, store.Catalog(), families, sibling); found {
		t.Errorf("CheckoutForPath(%s) matched a root it only shares a prefix with", sibling)
	}
}

func TestCheckoutForPathResolvesCanonicalAlias(t *testing.T) {
	store := openStackStore(t, "binding-alias")
	seedStackControlPlane(t, store)
	base := t.TempDir()
	realParent := filepath.Join(base, "real")
	realRoot := filepath.Join(realParent, "repo")
	realNested := filepath.Join(realRoot, "internal")
	if err := os.MkdirAll(realNested, 0o755); err != nil {
		t.Fatal(err)
	}
	aliasParent := filepath.Join(base, "alias")
	if err := os.Symlink(realParent, aliasParent); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	seedBindingCheckout(t, store, "co-real", realRoot,
		store_turso.CheckoutModeAutomatic, store_turso.CheckoutStateReady)

	checkout, found, err := CheckoutForPath(context.Background(), store.Catalog(),
		[]string{testFamilyID}, filepath.Join(aliasParent, "repo", "internal"))
	if err != nil {
		t.Fatal(err)
	}
	if !found || checkout.CheckoutID != "co-real" {
		t.Fatalf("aliased checkout = %q (found %v), want co-real", checkout.CheckoutID, found)
	}

	if err := os.RemoveAll(realRoot); err != nil {
		t.Fatal(err)
	}
	checkout, found, err = CheckoutForPath(context.Background(), store.Catalog(),
		[]string{testFamilyID}, filepath.Join(aliasParent, "repo", "internal", "missing.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !found || checkout.CheckoutID != "co-real" {
		t.Fatalf("removed aliased checkout = %q (found %v), want co-real", checkout.CheckoutID, found)
	}
}

func TestCheckoutForPathRanksCanonicalNestedAliases(t *testing.T) {
	store := openStackStore(t, "binding-nested-alias")
	seedStackControlPlane(t, store)
	base := t.TempDir()
	realParent := filepath.Join(base, "real")
	inner := filepath.Join(realParent, "outer", "inner")
	if err := os.MkdirAll(inner, 0o755); err != nil {
		t.Fatal(err)
	}
	longAlias := filepath.Join(base, "a-very-long-alias-spelling")
	shortAlias := filepath.Join(base, "x")
	queryAlias := filepath.Join(base, "query")
	for _, alias := range []string{longAlias, shortAlias, queryAlias} {
		if err := os.Symlink(realParent, alias); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
	}
	seedBindingCheckout(t, store, "co-outer", filepath.Join(longAlias, "outer"),
		store_turso.CheckoutModeDedicated, store_turso.CheckoutStateReady)
	seedBindingCheckout(t, store, "co-inner", filepath.Join(shortAlias, "outer", "inner"),
		store_turso.CheckoutModeAutomatic, store_turso.CheckoutStateReady)

	checkout, found, err := CheckoutForPath(context.Background(), store.Catalog(),
		[]string{testFamilyID}, filepath.Join(queryAlias, "outer", "inner", "file.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !found || checkout.CheckoutID != "co-inner" {
		t.Fatalf("canonical nested checkout = %q (found %v), want co-inner", checkout.CheckoutID, found)
	}
}

func TestServesAutomaticViewRequiresLiveAndAutomatic(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state store_turso.CheckoutState
		mode  store_turso.CheckoutMode
		want  bool
	}{
		{"live automatic", store_turso.CheckoutStateReady, store_turso.CheckoutModeAutomatic, true},
		{"live dedicated", store_turso.CheckoutStateReady, store_turso.CheckoutModeDedicated, false},
		{"unavailable automatic", store_turso.CheckoutStateUnavailable, store_turso.CheckoutModeAutomatic, false},
		{"reconciling automatic", store_turso.CheckoutStateReconciling, store_turso.CheckoutModeAutomatic, false},
	} {
		got := ServesAutomaticView(store_turso.Checkout{State: tc.state, EffectiveMode: tc.mode})
		if got != tc.want {
			t.Errorf("%s: ServesAutomaticView = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRouteReadyRequiresBothSlots(t *testing.T) {
	for _, tc := range []struct {
		name  string
		route store_turso.CheckoutRoute
		want  bool
	}{
		{"active with both slots", store_turso.CheckoutRoute{State: store_turso.RouteActive, CommitGenerationID: 1, DirtyGenerationID: 2}, true},
		{"active without the working tree", store_turso.CheckoutRoute{State: store_turso.RouteActive, CommitGenerationID: 1}, false},
		{"active without a commit", store_turso.CheckoutRoute{State: store_turso.RouteActive, DirtyGenerationID: 2}, false},
		{"pending with both slots", store_turso.CheckoutRoute{State: store_turso.RoutePending, CommitGenerationID: 1, DirtyGenerationID: 2}, false},
		{"retired with both slots", store_turso.CheckoutRoute{State: store_turso.RouteRetired, CommitGenerationID: 1, DirtyGenerationID: 2}, false},
	} {
		if got := RouteReady(tc.route); got != tc.want {
			t.Errorf("%s: RouteReady = %v, want %v", tc.name, got, tc.want)
		}
	}
}
