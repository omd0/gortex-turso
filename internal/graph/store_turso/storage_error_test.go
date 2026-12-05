package store_turso

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// SafeStorageFailureReason's classification, from the side that consumes it.
//
// The reason string is what a person reads on a health census when a daemon
// has stopped collecting payload, so two things have to be true of it at once:
// it must be produced for the failures a person can act on — a full volume, a
// failing disk, a damaged database — and it must NOT be produced for the
// ordinary outcomes of a background pass, because "check the store volume" in
// front of someone whose volume is fine makes the surface worthless the first
// time it matters.

// TestOrdinaryFailuresAreNotStorageFailures is the other half, and it is the
// half that keeps the surface usable: a background pass whose context expired,
// a retirement that lost its fence, and a programmer error are all normal and
// none of them is a disk problem.
func TestOrdinaryFailuresAreNotStorageFailures(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "nil", err: nil},
		{name: "cancelled", err: fmt.Errorf("payload generation gc: %w", context.Canceled)},
		{name: "deadline", err: fmt.Errorf("payload generation gc: %w", context.DeadlineExceeded)},
		{name: "lost fence", err: errors.New("payload generation gc: generation 7 left the retiring state")},
		{name: "lifecycle refusal", err: fmt.Errorf("%w: generation 7", ErrPayloadGenerationInUse)},
		{name: "budget yield", err: fmt.Errorf("%w: generation 7", ErrPayloadSweepBudgetExhausted)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := storageFailure(tc.err); ok {
				t.Fatalf("%v was classified as a storage failure", tc.err)
			}
			if reason, ok := storageFailureReason(tc.err); ok {
				t.Fatalf("%v was given the readiness reason %q", tc.err, reason)
			}
		})
	}
}

// TestAStorageErrorWithoutADriverCauseStillStatesSomething covers the write
// gate's own wrapping: panicOnFatal produces a *StorageError whose cause may
// be a sealed-generation refusal rather than a driver error, and the reason
// for that must still be a sentence rather than an empty string.
func TestAStorageErrorWithoutADriverCauseStillStatesSomething(t *testing.T) {
	reason, ok := storageFailureReason(&StorageError{})
	if !ok {
		t.Fatal("a *StorageError was refused a reason")
	}
	if reason == "" || !strings.Contains(reason, "graph storage") {
		t.Fatalf("reason %q does not state a storage problem", reason)
	}
}
