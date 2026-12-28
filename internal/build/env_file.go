package build

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
)

// envFileCommander is an optional Commander extension used to hand a batch of
// environment entries to the container CLI through a short-lived private file
// instead of repeating `-e KEY=VALUE` for every variable.
type envFileCommander interface {
	CreateEnvFile(ctx context.Context, content string) (path string, cleanup func(), err error)
}

var errEnvFileUnsupported = errors.New("build: env-file transport unsupported")

// envFileContent validates that every entry can be represented safely in
// Docker's --env-file format, returning the file contents.
func envFileContent(env []string) (string, bool) {
	if len(env) == 0 {
		return "", false
	}
	var b strings.Builder
	for _, kv := range env {
		i := strings.IndexByte(kv, '=')
		if i <= 0 || !validEnvFileKey(kv[:i]) {
			return "", false
		}
		value := kv[i+1:]
		if strings.ContainsAny(value, "\x00\r\n") || strings.TrimSpace(value) != value {
			return "", false
		}
		b.WriteString(kv)
		b.WriteByte('\n')
	}
	return b.String(), true
}

func validEnvFileKey(key string) bool {
	for i, r := range key {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return key != ""
}

// appendContainerEnv adds environment entries to a docker run/create argv.
// When the Commander supports private env files, all variables are passed with
// a single --env-file flag; otherwise it falls back to the original -e flags.
func (d *shellDriver) appendContainerEnv(ctx context.Context, args, display, env []string) ([]string, []string, func()) {
	if len(env) == 0 {
		return args, display, nil
	}
	if content, ok := envFileContent(env); ok {
		if creator, ok := d.cmdr.(envFileCommander); ok {
			path, cleanup, err := creator.CreateEnvFile(ctx, content)
			if err == nil && strings.TrimSpace(path) != "" {
				args = append(args, "--env-file", path)
				display = append(display, "--env-file", path)
				return args, display, cleanup
			}
			if cleanup != nil {
				cleanup()
			}
		}
	}
	for _, kv := range env {
		args = append(args, "-e", kv)
		display = append(display, "-e", maskKV(kv))
	}
	return args, display, nil
}

// CreateEnvFile writes a mode-0600 temporary env file for the local container
// CLI and returns a cleanup callback that removes it.
func (execCommander) CreateEnvFile(_ context.Context, content string) (string, func(), error) {
	f, err := os.CreateTemp("", "pw-env-*")
	if err != nil {
		return "", nil, err
	}
	path := f.Name()
	cleanup := func() { _ = os.Remove(path) }
	if _, err := io.WriteString(f, content); err != nil {
		_ = f.Close()
		cleanup()
		return "", nil, err
	}
	if err := f.Close(); err != nil {
		cleanup()
		return "", nil, err
	}
	return path, cleanup, nil
}
