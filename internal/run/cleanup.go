package run

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

type cleanupRegistry struct {
	mu    sync.Mutex
	items []func(context.Context) error
}

type cleanupRegistryKey struct{}

// WithCleanupRegistry attaches run-scoped cleanup storage to the execution
// context. The worker invokes registered callbacks after the runner returns.
func WithCleanupRegistry(ctx context.Context) context.Context {
	return context.WithValue(ctx, cleanupRegistryKey{}, &cleanupRegistry{})
}

// RegisterCleanup adds a callback to the current run. Registration is a
// no-op for contexts created outside WorkerPool (for example, unit tests).
func RegisterCleanup(ctx context.Context, fn func(context.Context) error) {
	if fn == nil {
		return
	}
	registry, _ := ctx.Value(cleanupRegistryKey{}).(*cleanupRegistry)
	if registry == nil {
		return
	}
	registry.mu.Lock()
	registry.items = append(registry.items, fn)
	registry.mu.Unlock()
}

// CleanupRegistryAvailable reports whether ctx belongs to a managed run.
func CleanupRegistryAvailable(ctx context.Context) bool {
	registry, _ := ctx.Value(cleanupRegistryKey{}).(*cleanupRegistry)
	return registry != nil
}

func runCleanup(ctx context.Context) error {
	registry, _ := ctx.Value(cleanupRegistryKey{}).(*cleanupRegistry)
	if registry == nil {
		return nil
	}
	registry.mu.Lock()
	items := append([]func(context.Context) error(nil), registry.items...)
	registry.items = nil
	registry.mu.Unlock()

	cleanupCtx := context.WithoutCancel(ctx)
	var firstErr error
	for i := len(items) - 1; i >= 0; i-- {
		var err error
		for attempt := 1; attempt <= 3; attempt++ {
			attemptCtx, cancel := context.WithTimeout(cleanupCtx, 30*time.Second)
			err = invokeCleanup(items[i], attemptCtx)
			cancel()
			if err == nil {
				break
			}
			if attempt < 3 {
				log.Printf("[run] cleanup attempt %d/3 failed: %v", attempt, err)
			}
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			log.Printf("[run] cleanup failed after 3 attempts: %v", err)
		}
	}
	if firstErr != nil {
		return fmt.Errorf("run cleanup failed: %w", firstErr)
	}
	return nil
}

func invokeCleanup(fn func(context.Context) error, ctx context.Context) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("cleanup panic: %v", rec)
		}
	}()
	return fn(ctx)
}
