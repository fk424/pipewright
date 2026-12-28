package build

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/target"
)

type envFileTestCommander struct {
	t             *testing.T
	path          string
	content       string
	mode          os.FileMode
	created       int
	cleaned       bool
	existedInRun  bool
	streamArgs    []string
	streamDisplay string
}

func (c *envFileTestCommander) Run(context.Context, string, []string, string) (string, string, int, error) {
	return "", "", 0, nil
}

func (c *envFileTestCommander) Stream(_ context.Context, _ string, args []string, _ string, _ func(string, string)) (int, error) {
	c.streamArgs = append([]string(nil), args...)
	if c.path == "" {
		return 0, nil
	}
	if _, err := os.Stat(c.path); err == nil {
		c.existedInRun = true
	}
	return 0, nil
}

func (c *envFileTestCommander) CreateEnvFile(_ context.Context, content string) (string, func(), error) {
	c.created++
	c.content = content
	f, err := os.CreateTemp(c.t.TempDir(), "pw-env-*")
	if err != nil {
		return "", nil, err
	}
	path := f.Name()
	if _, err := io.WriteString(f, content); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		_ = os.Remove(path)
		return "", nil, err
	}
	c.path = path
	c.mode = info.Mode().Perm()
	cleanup := func() {
		c.cleaned = true
		_ = os.Remove(path)
	}
	return path, cleanup, nil
}

func hasArg(args []string, want string) bool {
	for _, arg := range args {
		if arg == want {
			return true
		}
	}
	return false
}

func TestRunToolchainPassesEnvThroughSingleEnvFile(t *testing.T) {
	cmdr := &envFileTestCommander{t: t}
	d := &shellDriver{bin: "docker", cmdr: cmdr}
	env := []string{"PARAM_A=one", "MYSQL_PASSWORD=top-secret-value"}
	var logs []string
	code, err := d.RunToolchain(context.Background(), "alpine:3.20", t.TempDir(), "/workspace", env,
		[]string{"sh", "-c", "true"}, pipeline.Resource{}, ToolchainRunOptions{ClearEntrypoint: true},
		func(_, line string) { logs = append(logs, line) })
	if err != nil || code != 0 {
		t.Fatalf("RunToolchain: code=%d err=%v", code, err)
	}
	if cmdr.created != 1 || cmdr.content != "PARAM_A=one\nMYSQL_PASSWORD=top-secret-value\n" {
		t.Fatalf("env file content = %q created=%d", cmdr.content, cmdr.created)
	}
	if !cmdr.existedInRun {
		t.Fatal("env file was removed before docker run started")
	}
	if !cmdr.cleaned {
		t.Fatal("env file cleanup was not called")
	}
	if _, err := os.Stat(cmdr.path); !os.IsNotExist(err) {
		t.Fatalf("env file still exists after cleanup: %v", err)
	}
	if !cmdContainsPair(cmdr.streamArgs, "--env-file", cmdr.path) || hasArg(cmdr.streamArgs, "-e") {
		t.Fatalf("docker run args should use one --env-file: %v", cmdr.streamArgs)
	}
	joined := strings.Join(cmdr.streamArgs, " ")
	if strings.Contains(joined, "top-secret-value") || strings.Contains(joined, "MYSQL_PASSWORD") {
		t.Fatalf("secret leaked into docker run argv: %s", joined)
	}
	visible := strings.Join(logs, "\n")
	if !strings.Contains(visible, "--env-file "+cmdr.path) || strings.Contains(visible, "-e ") || strings.Contains(visible, "top-secret-value") {
		t.Fatalf("unexpected command display: %s", visible)
	}
}

func TestRunToolchainFallsBackToIndividualEnvFlags(t *testing.T) {
	cmdr := &envFileTestCommander{t: t}
	d := &shellDriver{bin: "docker", cmdr: cmdr}
	env := []string{"MULTILINE=first\nsecond", "PLAIN=visible"}
	var logs []string
	_, err := d.RunToolchain(context.Background(), "alpine:3.20", t.TempDir(), "/workspace", env,
		[]string{"sh", "-c", "true"}, pipeline.Resource{}, ToolchainRunOptions{ClearEntrypoint: true},
		func(_, line string) { logs = append(logs, line) })
	if err != nil {
		t.Fatalf("RunToolchain: %v", err)
	}
	if cmdr.created != 0 {
		t.Fatalf("unsafe env-file content should not be created: %q", cmdr.content)
	}
	if !cmdContainsPair(cmdr.streamArgs, "-e", env[0]) || !cmdContainsPair(cmdr.streamArgs, "-e", env[1]) {
		t.Fatalf("fallback env flags missing: %v", cmdr.streamArgs)
	}
	visible := strings.Join(logs, "\n")
	if !strings.Contains(visible, "MULTILINE=***") || !strings.Contains(visible, "PLAIN=***") {
		t.Fatalf("fallback display did not mask values: %s", visible)
	}
}

func TestLocalExecCommanderEnvFileIsPrivateAndCleaned(t *testing.T) {
	path, cleanup, err := (execCommander{}).CreateEnvFile(context.Background(), "A=1\n")
	if err != nil {
		t.Fatalf("CreateEnvFile: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat env file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("env file mode = %o, want 600", info.Mode().Perm())
	}
	cleanup()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("env file not removed: %v", err)
	}
}

type remoteEnvFileExecer struct {
	cmds   [][]string
	files  map[string]string
	inputs []string
}

func (f *remoteEnvFileExecer) Exec(_ context.Context, _ string, cmd []string) (*target.ExecResult, error) {
	f.cmds = append(f.cmds, append([]string(nil), cmd...))
	return &target.ExecResult{ExitCode: 0}, nil
}

func (f *remoteEnvFileExecer) ExecWithStdin(_ context.Context, _ string, cmd []string, input io.Reader) (*target.ExecResult, error) {
	f.cmds = append(f.cmds, append([]string(nil), cmd...))
	data, err := io.ReadAll(input)
	if err != nil {
		return nil, err
	}
	if f.files == nil {
		f.files = map[string]string{}
	}
	if len(cmd) > 0 {
		f.files[cmd[len(cmd)-1]] = string(data)
	}
	f.inputs = append(f.inputs, string(data))
	return &target.ExecResult{ExitCode: 0}, nil
}

func TestRemoteRunToolchainUsesPrivateEnvFileAndCleansItUp(t *testing.T) {
	execer := &remoteEnvFileExecer{}
	drv := NewRemoteDriver(execer, "srv-1", "docker")
	env := []string{"PARAM_A=one", "MYSQL_PASSWORD=top-secret-value"}
	if code, err := drv.RunToolchain(context.Background(), "alpine:3.20", "/remote/ws", "/workspace", env,
		[]string{"sh", "-c", "true"}, pipeline.Resource{}, ToolchainRunOptions{ClearEntrypoint: true}, nil); err != nil || code != 0 {
		t.Fatalf("RunToolchain: code=%d err=%v", code, err)
	}
	var runCmd []string
	for _, cmd := range execer.cmds {
		if len(cmd) > 1 && cmd[0] == "docker" && cmd[1] == "run" {
			runCmd = cmd
		}
	}
	if runCmd == nil {
		t.Fatalf("missing remote docker run: %v", execer.cmds)
	}
	envPath := ""
	for i := 0; i+1 < len(runCmd); i++ {
		if runCmd[i] == "--env-file" {
			envPath = runCmd[i+1]
		}
	}
	if envPath == "" || !strings.HasPrefix(envPath, "/tmp/pw-env-") {
		t.Fatalf("missing remote --env-file: %v", runCmd)
	}
	if hasArg(runCmd, "-e") || strings.Contains(strings.Join(runCmd, " "), "top-secret-value") {
		t.Fatalf("remote command should not repeat -e/secret flags: %v", runCmd)
	}
	if execer.files[envPath] != "PARAM_A=one\nMYSQL_PASSWORD=top-secret-value\n" {
		t.Fatalf("remote env file content = %q", execer.files[envPath])
	}
	var uploaded bool
	for _, cmd := range execer.cmds {
		if len(cmd) > 4 && cmd[0] == "sh" && cmd[3] == "pipewright-env" && cmd[4] == envPath {
			uploaded = true
		}
		if len(cmd) >= 4 && cmd[0] == "rm" && cmd[1] == "-f" && cmd[2] == "--" && cmd[3] == envPath {
			return
		}
	}
	t.Fatalf("remote env file was not uploaded securely and cleaned up: uploaded=%t cmds=%v", uploaded, execer.cmds)
}
