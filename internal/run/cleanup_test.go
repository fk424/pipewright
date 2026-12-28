package run

import (
	"context"
	"errors"
	"testing"
)

func TestRunCleanupRetriesFailures(t *testing.T) {
	ctx := WithCleanupRegistry(context.Background())
	attempts := 0
	RegisterCleanup(ctx, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("temporary cleanup failure")
		}
		return nil
	})
	if err := runCleanup(ctx); err != nil {
		t.Fatalf("runCleanup() error = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("cleanup attempts = %d, want 3", attempts)
	}
}

func TestRunCleanupContinuesAfterPanic(t *testing.T) {
	ctx := WithCleanupRegistry(context.Background())
	called := false
	RegisterCleanup(ctx, func(context.Context) error { panic("broken cleanup") })
	RegisterCleanup(ctx, func(context.Context) error {
		called = true
		return nil
	})
	if err := runCleanup(ctx); err == nil {
		t.Fatal("runCleanup() error = nil, want panic error")
	}
	if !called {
		t.Fatal("cleanup registry stopped after a panicking callback")
	}
}
