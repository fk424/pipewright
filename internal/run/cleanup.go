package run

import (
	"context"
	"sync"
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

func runCleanup(ctx context.Context) {
	registry, _ := ctx.Value(cleanupRegistryKey{}).(*cleanupRegistry)
	if registry == nil {
		return
	}
	registry.mu.Lock()
	items := append([]func(context.Context) error(nil), registry.items...)
	registry.items = nil
	registry.mu.Unlock()

	cleanupCtx := context.WithoutCancel(ctx)
	for i := len(items) - 1; i >= 0; i-- {
		_ = items[i](cleanupCtx)
	}
}
