package target

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

// PinnedExecutor binds deployment IO to a server-created connection snapshot.
// It adds no HTTP permission or command execution endpoint. Unlike observation
// reads, a build may use the caller's longer deadline; output stays bounded.
type PinnedExecutor interface {
	LimitedExecutor
	ExecPinned(context.Context, ConnectionSnapshot, []string, ExecutionLimits) (*LimitedResult, error)
	UploadPinned(context.Context, ConnectionSnapshot, io.Reader, string) error
}

type limitedStdinRunner interface {
	RunLimitedWithStdin(context.Context, string, SSHConfig, []string, io.Reader, ExecutionLimits) (*LimitedResult, error)
}

func (s *service) ExecPinned(ctx context.Context, approved ConnectionSnapshot, cmd []string, limits ExecutionLimits) (*LimitedResult, error) {
	return s.execApproved(ctx, approved, cmd, limits, 30*time.Minute, 256, 32<<10)
}

// ExecWithStdin sends sensitive input over the SSH session's stdin, never in
// argv. It is reserved for internal runner commands (not exposed over HTTP).
func (s *service) ExecWithStdin(ctx context.Context, serverID string, cmd []string, stdin io.Reader) (*ExecResult, error) {
	if stdin == nil || len(cmd) == 0 || len(cmd) > 64 {
		return nil, errors.New("target: invalid stdin command")
	}
	for _, arg := range cmd {
		if len(arg) > 16<<10 || strings.ContainsRune(arg, 0) {
			return nil, errors.New("target: invalid stdin command")
		}
	}
	runner, ok := s.dialer.(limitedStdinRunner)
	if !ok {
		return nil, ErrLimitedUnavailable
	}
	approved, err := s.Capture(ctx, serverID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	var result *LimitedResult
	err = s.withApprovedSSH(ctx, approved, func(addr string, cfg SSHConfig) error {
		var runErr error
		result, runErr = runner.RunLimitedWithStdin(ctx, addr, cfg, cmd, stdin, ExecutionLimits{Bytes: 4096, Lines: 40})
		return runErr
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrLimitedUnavailable
	}
	return &ExecResult{Stdout: result.Stdout, Stderr: result.Stderr, ExitCode: result.ExitCode}, nil
}

func (s *service) UploadPinned(ctx context.Context, approved ConnectionSnapshot, content io.Reader, remotePath string) error {
	if content == nil || strings.TrimSpace(remotePath) == "" || len(remotePath) > 4096 || strings.ContainsAny(remotePath, "\x00\r\n") {
		return errors.New("target: invalid upload")
	}
	runner, ok := s.dialer.(limitedStdinRunner)
	if !ok {
		return ErrLimitedUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	return s.withApprovedSSH(ctx, approved, func(addr string, cfg SSHConfig) error {
		cmd := []string{"sh", "-c", `mkdir -p "$(dirname "$0")" && cat > "$0"`, remotePath}
		result, err := runner.RunLimitedWithStdin(ctx, addr, cfg, cmd, content, ExecutionLimits{Bytes: 4096, Lines: 40})
		if err != nil {
			return err
		}
		if result == nil || result.ExitCode != 0 {
			// Remote stderr may contain script data; never expose it in errors.
			return errors.New("target: pinned upload failed")
		}
		return nil
	})
}
