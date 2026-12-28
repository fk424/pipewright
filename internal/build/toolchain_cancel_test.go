package build

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/target"
)

type cancelingCommander struct {
	cancel    context.CancelFunc
	runArgs   [][]string
	runCtxErr []error
}

func (c *cancelingCommander) Run(ctx context.Context, _ string, args []string, _ string) (string, string, int, error) {
	c.runArgs = append(c.runArgs, append([]string(nil), args...))
	c.runCtxErr = append(c.runCtxErr, ctx.Err())
	return "", "", 0, nil
}

func (c *cancelingCommander) Stream(ctx context.Context, _ string, args []string, _ string, _ func(string, string)) (int, error) {
	if len(args) > 0 && args[0] == "run" {
		c.cancel()
		return -1, ctx.Err()
	}
	return 0, nil
}

func TestRunToolchainCancellationRemovesLocalContainer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmdr := &cancelingCommander{cancel: cancel}
	d := &shellDriver{bin: "docker", cmdr: cmdr}
	code, err := d.RunToolchain(ctx, "alpine", t.TempDir(), "/workspace", nil,
		[]string{"sh", "-c", "sleep 3600"}, pipeline.Resource{}, ToolchainRunOptions{}, nil)
	if code != -1 || err == nil {
		t.Fatalf("canceled run: code=%d err=%v", code, err)
	}
	if len(cmdr.runArgs) != 1 || len(cmdr.runArgs[0]) != 3 {
		t.Fatalf("cleanup commands = %v", cmdr.runArgs)
	}
	got := cmdr.runArgs[0]
	if got[0] != "rm" || got[1] != "-f" || !strings.HasPrefix(got[2], "pipewright-build-") {
		t.Fatalf("cleanup command = %v", got)
	}
	if cmdr.runCtxErr[0] != nil {
		t.Fatalf("cleanup inherited canceled context: %v", cmdr.runCtxErr[0])
	}
}

type cancelingRemoteExecer struct {
	cancel  context.CancelFunc
	cmds    [][]string
	ctxErrs []error
}

func (f *cancelingRemoteExecer) Exec(ctx context.Context, _ string, cmd []string) (*target.ExecResult, error) {
	f.cmds = append(f.cmds, append([]string(nil), cmd...))
	f.ctxErrs = append(f.ctxErrs, ctx.Err())
	return &target.ExecResult{ExitCode: 0}, nil
}

func (f *cancelingRemoteExecer) ExecStreamWithExit(ctx context.Context, serverID string, cmd []string) (target.ExitStream, error) {
	f.cmds = append(f.cmds, append([]string(nil), cmd...))
	f.ctxErrs = append(f.ctxErrs, ctx.Err())
	f.cancel()
	return &fakeExitStream{ReadCloser: io.NopCloser(strings.NewReader(""))}, nil
}

func TestRunToolchainCancellationRemovesRemoteContainer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	execer := &cancelingRemoteExecer{cancel: cancel}
	drv := NewRemoteDriver(execer, "srv-1", "docker")
	code, err := drv.RunToolchain(ctx, "alpine", "/remote/ws", "/workspace", nil,
		[]string{"sh", "-c", "sleep 3600"}, pipeline.Resource{}, ToolchainRunOptions{}, nil)
	if code != -1 || err == nil {
		t.Fatalf("canceled run: code=%d err=%v", code, err)
	}
	if len(execer.cmds) != 2 {
		t.Fatalf("remote commands = %v", execer.cmds)
	}
	run := execer.cmds[0]
	name := ""
	for i := 0; i+1 < len(run); i++ {
		if run[i] == "--name" {
			name = run[i+1]
		}
	}
	if !strings.HasPrefix(name, "pipewright-build-") {
		t.Fatalf("remote run was not named: %v", run)
	}
	cleanup := execer.cmds[1]
	if len(cleanup) != 4 || cleanup[0] != "docker" || cleanup[1] != "rm" || cleanup[2] != "-f" || cleanup[3] != name {
		t.Fatalf("remote cleanup command = %v", cleanup)
	}
	if execer.ctxErrs[1] != nil {
		t.Fatalf("remote cleanup inherited canceled context: %v", execer.ctxErrs[1])
	}
}
