package build

// remote.go 是「远程构建 runner 池」(Story 8-14 / FR-8-14)的**远程执行地基**:把构建工具链命令
// 从中控机下沉到一台已登记的远程构建机执行,复用 target 层的 SSH 通道(Epic 4 / Story 4.1)。
//
// 设计:沿用本包既有的 Commander 抽象(driver.go)——shellDriver 经 Commander 跑 docker/nerdctl/podman
// 子命令。本文件提供 **SSH 版 Commander**(sshCommander):同一条 array 命令不在本机 os/exec 跑,
// 而是经 target.Service.Exec 投递到远程机执行,退出码/输出原样取回。于是
//
//	NewRemoteDriver(execer, serverID, "docker")  →  shellDriver{bin:"docker", cmdr: sshCommander}
//
// 即得到一个「在远程机上跑容器工具链」的 Driver,可注入 Builder(WithDriver),无需改 Builder/DAG。
//
// 边界(本期地基,后续增量另起):
//   - **流式**:优先使用 target 的带退出码流，输出到达时逐行回调，流结束后返回 SSH
//     session 的真实退出码；不支持该扩展的旧 RemoteExecer 保留同步 Exec 回退。
//   - **stdin**:target.Exec 不收 stdin,故 docker login --password-stdin 这类 secret-stdin 操作
//     在远程模式暂不支持(Run/Stream stdin 非空 → 明确报错)。镜像推送的远程化留后续增量。
//   - **远程克隆 + runner 调度/标签**:把源码安全送上远程机(token 不进 argv/日志,需 target 层加
//     stdin/env 注入)与「按 stage 选 runner」的调度,是后续增量;本文件只交付**远程命令执行内核**
//     (已单测 + 真容器 e2e)。

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/huangchengsir/pipewright/internal/target"
)

// ErrRemoteStdinUnsupported 表示远程模式暂不支持 stdin(如 docker login --password-stdin)。
var ErrRemoteStdinUnsupported = errors.New("build: remote runner does not support stdin (e.g. --password-stdin)")

// RemoteExecer 抽象「在某远程机上执行一条 array 命令」的能力(target.Service 即满足)。
// 便于 fake 单测注入(不触真 SSH);array 命令经 target 层 shell 转义后交 SSH session(AC-SEC-02)。
type RemoteExecer interface {
	Exec(ctx context.Context, serverID string, cmd []string) (*target.ExecResult, error)
}

type remoteExitStreamExecer interface {
	ExecStreamWithExit(context.Context, string, []string) (target.ExitStream, error)
}

type remoteStdinExecer interface {
	ExecWithStdin(context.Context, string, []string, io.Reader) (*target.ExecResult, error)
}

// sshCommander 是经 SSH 投递到远程机执行的 Commander(实现 build.Commander)。
// 同一条命令不在本机跑,而是 execer.Exec(serverID, cmd) 投到远程;退出码/输出原样取回。
type sshCommander struct {
	execer   RemoteExecer
	serverID string
}

// NewRemoteCommander 构造一个把命令投递到 serverID 远程机执行的 Commander。
func NewRemoteCommander(execer RemoteExecer, serverID string) Commander {
	return &sshCommander{execer: execer, serverID: serverID}
}

// NewRemoteDriver 构造一个「在远程机上跑容器工具链」的 Driver:shellDriver 经 SSH Commander 执行,
// bin 为远程机上的容器 CLI 名(空 → 默认 "docker")。可注入 Builder(WithDriver)使构建在远程机发生。
func NewRemoteDriver(execer RemoteExecer, serverID, bin string) Driver {
	if strings.TrimSpace(bin) == "" {
		bin = "docker"
	}
	return &shellDriver{bin: bin, cmdr: NewRemoteCommander(execer, serverID), disableDefaultAttestations: bin == "docker"}
}

// Run 实现 Commander.Run:把 name+args 投到远程机同步执行,取回 stdout/stderr/退出码。
// stdin 非空 → ErrRemoteStdinUnsupported(远程模式本期不支持 secret-stdin)。
// exitCode<0 表示无法在远程启动 / SSH 连接错误(err 非 nil)。
func (c *sshCommander) Run(ctx context.Context, name string, args []string, stdin string) (string, string, int, error) {
	if stdin != "" {
		return c.runWithStdin(ctx, name, args, stdin)
	}
	cmd := make([]string, 0, len(args)+1)
	cmd = append(cmd, name)
	cmd = append(cmd, args...)
	res, err := c.execer.Exec(ctx, c.serverID, cmd)
	if err != nil {
		return "", "", -1, err
	}
	if res == nil {
		return "", "", -1, nil
	}
	return res.Stdout, res.Stderr, res.ExitCode, nil
}

// Stream 实现 Commander.Stream。优先使用带退出码的 SSH 流，输出到达时
// 按行回调，流结束后返回远端 session 的真实退出码；旧适配器回退到 Exec。
func (c *sshCommander) Stream(ctx context.Context, name string, args []string, stdin string, onLine func(stream, line string)) (int, error) {
	if stdin != "" {
		_, _, code, err := c.runWithStdin(ctx, name, args, stdin)
		// Do not replay output from a secret-bearing command. A remote process
		// could echo stdin, so even sink-side masking is not sufficient here.
		return code, err
	}
	cmd := make([]string, 0, len(args)+1)
	cmd = append(cmd, name)
	cmd = append(cmd, args...)
	if stream, ok := c.execer.(remoteExitStreamExecer); ok {
		rc, err := stream.ExecStreamWithExit(ctx, c.serverID, cmd)
		if err != nil {
			return -1, err
		}
		defer rc.Close()
		scanner := bufio.NewScanner(rc)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			if onLine != nil {
				onLine("stdout", scanner.Text())
			}
		}
		if err := scanner.Err(); err != nil {
			return -1, err
		}
		return rc.Wait()
	}
	res, err := c.execer.Exec(ctx, c.serverID, cmd)
	if err != nil {
		return -1, err
	}
	if res == nil {
		return -1, nil
	}
	if onLine != nil {
		replayLines(res.Stdout, "stdout", onLine)
		replayLines(res.Stderr, "stderr", onLine)
	}
	return res.ExitCode, nil
}

func (c *sshCommander) CreateEnvFile(ctx context.Context, content string) (string, func(), error) {
	stdinExec, ok := c.execer.(remoteStdinExecer)
	if !ok {
		return "", nil, errEnvFileUnsupported
	}
	path := "/tmp/pw-env-" + uuid.NewString()
	cmd := []string{"sh", "-c", `umask 077; cat > "$1"`, "pipewright-env", path}
	res, err := stdinExec.ExecWithStdin(ctx, c.serverID, cmd, strings.NewReader(content))
	if err != nil {
		return "", nil, err
	}
	if res == nil || res.ExitCode != 0 {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = c.execer.Exec(cleanupCtx, c.serverID, []string{"rm", "-f", "--", path})
		return "", nil, errors.New("build: remote env-file creation failed")
	}
	cleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = c.execer.Exec(cleanupCtx, c.serverID, []string{"rm", "-f", "--", path})
	}
	return path, cleanup, nil
}

func (c *sshCommander) runWithStdin(ctx context.Context, name string, args []string, stdin string) (string, string, int, error) {
	execer, ok := c.execer.(remoteStdinExecer)
	if !ok {
		return "", "", -1, ErrRemoteStdinUnsupported
	}
	cmd := append([]string{name}, args...)
	res, err := execer.ExecWithStdin(ctx, c.serverID, cmd, strings.NewReader(stdin))
	if err != nil {
		return "", "", -1, err
	}
	if res == nil {
		return "", "", -1, ErrRemoteStdinUnsupported
	}
	return "", "", res.ExitCode, nil
}

// replayLines 把整段输出按行回调 onLine(去掉末尾空行;保持与逐行流式同形,供 sink 落库/SSE)。
func replayLines(out, stream string, onLine func(stream, line string)) {
	if out == "" {
		return
	}
	for _, line := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		onLine(stream, line)
	}
}
