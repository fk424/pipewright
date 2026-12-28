package build

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/huangchengsir/pipewright/internal/dagrun"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

// write_file runs on the Remote Runner host workspace. It supports three ways to
// supply the file text:
//
//   - contentFile mode: read the source file (a path relative to the workspace
//     root, e.g. templates/env.template) from the Runner and write it to
//     filePath. This takes precedence when set.
//   - content mode (preferred inline form): the user writes the text directly.
//   - command mode (legacy): one echo/print output command per line.
//
// For contentFile and content modes the text is fed through a heredoc so POSIX
// sh performs its normal environment-variable expansion — ${NAME} (e.g.
// ${PIPEWRIGHT_COMMIT_SHORT}) and $NAME resolve against the injected
// environment, and \$ escapes a literal dollar sign. Set expandVariables=false
// to disable expansion and write the text verbatim (a quoted heredoc).
//
// Either way this node owns file truncation, parent-directory creation and the
// final atomic move. Redirection in command mode is rejected.
type writeFileSpec struct {
	FilePath    string
	Content     string   // inline text (content mode)
	ContentFile string   // source path relative to workspace root (contentFile mode)
	Expand      bool     // expand ${VAR}/$VAR (default true); contentFile/content only
	Commands    []string // legacy shell commands producing the file content
}

const writeFileLocalUnavailableMessage = "write_file 节点仅支持在远程 Runner 主机工作区执行；当前未使用远程 Runner，已拒绝放行"

func isWriteFileJob(jobType string) bool {
	return strings.TrimSpace(jobType) == "write_file"
}

func writeFileFromJob(job pipeline.Job) (writeFileSpec, error) {
	filePath := strings.TrimSpace(cfgString(job.Config, "filePath"))
	if !deploymentFilePathValid(filePath) {
		return writeFileSpec{}, errors.New("write_file 节点需要合法的相对 filePath")
	}
	expand := cfgBoolDefault(job.Config, "expandVariables", true)

	contentSource := strings.TrimSpace(cfgString(job.Config, "contentSource"))
	// Empty is the legacy inline mode. New configurations should use text.
	if contentSource == "" {
		contentSource = "text"
	}
	if contentSource != "text" && contentSource != "file" {
		return writeFileSpec{}, fmt.Errorf("write_file contentSource 必须是 text 或 file")
	}

	sourceFile := strings.TrimSpace(cfgString(job.Config, "contentFile"))
	if contentSource == "file" && sourceFile == "" {
		return writeFileSpec{}, errors.New("write_file contentSource=file 需要提供 contentFile")
	}
	if contentSource == "file" {
		if !deploymentFilePathValid(sourceFile) {
			return writeFileSpec{}, errors.New("write_file contentFile 需要合法的相对路径")
		}
		return writeFileSpec{FilePath: filePath, ContentFile: sourceFile, Expand: expand}, nil
	}

	if content, present, err := writeFileContent(job.Config); err != nil {
		return writeFileSpec{}, err
	} else if present {
		return writeFileSpec{FilePath: filePath, Content: content, Expand: expand}, nil
	}

	commands, err := writeFileCommands(job.Config)
	if err != nil {
		return writeFileSpec{}, err
	}
	if len(commands) == 0 {
		return writeFileSpec{}, errors.New("write_file 节点缺少 content / contentFile 或 commands / lines")
	}
	for _, command := range commands {
		if hasUnquotedOutputRedirect(command) {
			return writeFileSpec{}, errors.New("write_file 命令不能包含输出重定向，节点会自动写入 filePath")
		}
		if !remoteScriptLineTraceSafe(command) {
			return writeFileSpec{}, errors.New("write_file 每行只能是一条独立命令")
		}
	}
	return writeFileSpec{
		FilePath: filePath,
		Commands: commands,
	}, nil
}

// cfgBoolDefault reads a boolean config value tolerating the shapes produced by
// YAML (bool), the flat string map from the canvas (string), and JSON numbers.
// A missing or unrecognized value yields def.
func cfgBoolDefault(cfg map[string]any, key string, def bool) bool {
	if cfg == nil {
		return def
	}
	switch v := cfg[key].(type) {
	case bool:
		return v
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes", "on", "y":
			return true
		case "false", "0", "no", "off", "n":
			return false
		}
	case int:
		return v != 0
	case int64:
		return v != 0
	case float64:
		return v != 0
	}
	return def
}

// ValidateWriteFileJob reuses the runtime config parser for read-only callers.
func ValidateWriteFileJob(job pipeline.Job) []pipeline.Issue {
	if _, err := writeFileFromJob(job); err != nil {
		return []pipeline.Issue{{Severity: pipeline.SeverityError, Code: "write_file_incomplete", Scope: pipeline.ScopeCanvas}}
	}
	return nil
}

func writeFileCommands(config map[string]any) ([]string, error) {
	raw, ok := config["commands"]
	if !ok || emptyWriteFileCommands(raw) {
		raw, ok = config["lines"]
	}
	if !ok || raw == nil {
		return nil, nil
	}
	switch value := raw.(type) {
	case string:
		return splitCommands(value), nil
	case []string:
		return normalizeWriteFileLines(value), nil
	case []any:
		lines := make([]string, 0, len(value))
		for _, item := range value {
			line, ok := item.(string)
			if !ok {
				return nil, errors.New("write_file commands 必须是字符串或字符串数组")
			}
			lines = append(lines, line)
		}
		return normalizeWriteFileLines(lines), nil
	default:
		return nil, errors.New("write_file commands 必须是字符串或字符串数组")
	}
}

func emptyWriteFileCommands(raw any) bool {
	switch value := raw.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(value) == ""
	case []string:
		return len(normalizeWriteFileLines(value)) == 0
	case []any:
		for _, item := range value {
			line, ok := item.(string)
			if !ok {
				return false
			}
			if strings.TrimSpace(line) != "" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func normalizeWriteFileLines(lines []string) []string {
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}

// writeFileContent parses the direct-text `content` field. It reports whether
// content mode should be used (present=true) so the caller can prefer it over
// commands/lines. Accepted shapes: a multiline string, or a string array whose
// elements are joined with newlines (blank lines are preserved, unlike the
// command mode which trims them).
func writeFileContent(config map[string]any) (string, bool, error) {
	raw, ok := config["content"]
	if !ok || raw == nil || emptyWriteFileContent(raw) {
		return "", false, nil
	}
	switch value := raw.(type) {
	case string:
		return strings.ReplaceAll(value, "\r\n", "\n"), true, nil
	case []string:
		return strings.Join(normalizeContentLines(value), "\n"), true, nil
	case []any:
		lines := make([]string, 0, len(value))
		for _, item := range value {
			line, ok := item.(string)
			if !ok {
				return "", false, errors.New("write_file content 必须是字符串或字符串数组")
			}
			lines = append(lines, line)
		}
		return strings.Join(normalizeContentLines(lines), "\n"), true, nil
	default:
		return "", false, errors.New("write_file content 必须是字符串或字符串数组")
	}
}

// normalizeContentLines only strips a trailing carriage return per line, keeping
// blank lines intact so content mode reproduces the text exactly.
func normalizeContentLines(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = strings.TrimRight(line, "\r")
	}
	return out
}

func emptyWriteFileContent(raw any) bool {
	switch value := raw.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(value) == ""
	case []string:
		for _, line := range value {
			if strings.TrimSpace(line) != "" {
				return false
			}
		}
		return true
	case []any:
		for _, item := range value {
			line, ok := item.(string)
			if !ok {
				return false
			}
			if strings.TrimSpace(line) != "" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func hasUnquotedOutputRedirect(line string) bool {
	var single, double, escaped bool
	for _, r := range line {
		if escaped {
			escaped = false
			continue
		}
		if r == '\\' && !single {
			escaped = true
			continue
		}
		if r == '\'' && !double {
			single = !single
			continue
		}
		if r == '"' && !single {
			double = !double
			continue
		}
		if single || double {
			continue
		}
		if r == '>' {
			return true
		}
	}
	return false
}

func writeFileShellScript(workspace, filePath string, commands []string) string {
	workspace = path.Clean(workspace)
	output := path.Join(workspace, filePath)
	parent := path.Dir(output)
	joined := strings.Join(commands, "\n")
	delimiter := "__PIPEWRIGHT_WRITE_EOF__"
	for strings.Contains(joined, delimiter) {
		delimiter += "_"
	}

	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString("cd " + shellQuote(workspace) + "\n")
	// POSIX helper so either `echo` or `print` may be used one command per line.
	b.WriteString("print() { printf '%s\\n' \"$@\"; }\n")
	b.WriteString("__pw_out=" + shellQuote(output) + "\n")
	if parent != "/" && parent != "." {
		b.WriteString("mkdir -p " + shellQuote(parent) + "\n")
	}
	b.WriteString("__pw_tmp=\"${__pw_out}.pipewright-tmp.$$\"\n")
	b.WriteString("__pw_chunk=\"${__pw_out}.pipewright-chunk.$$\"\n")
	b.WriteString("__pw_cleanup() { rm -f -- \"$__pw_tmp\" \"$__pw_chunk\"; }\n")
	b.WriteString("trap '__pw_cleanup' 0\n")
	b.WriteString(": > \"$__pw_tmp\"\n")
	b.WriteString("while IFS= read -r __pw_write_cmd; do\n")
	b.WriteString("  case \"$__pw_write_cmd\" in ''|'#'*) continue ;; esac\n")
	b.WriteString("  printf '+ %s\\n' \"$__pw_write_cmd\"\n")
	b.WriteString("  eval \"$__pw_write_cmd\" > \"$__pw_chunk\"\n")
	b.WriteString("  cat \"$__pw_chunk\" >> \"$__pw_tmp\"\n")
	b.WriteString("  cat \"$__pw_chunk\"\n")
	b.WriteString("done <<'" + delimiter + "'\n")
	b.WriteString(joined)
	if !strings.HasSuffix(joined, "\n") {
		b.WriteByte('\n')
	}
	b.WriteString(delimiter + "\n")
	b.WriteString("mv -f -- \"$__pw_tmp\" \"$__pw_out\"\n")
	return b.String()
}

// writeFileContentShellScript writes literal text through a heredoc. When
// expand is true the delimiter is unquoted so ${NAME}/$NAME expand from the
// injected environment (e.g. ${PIPEWRIGHT_COMMIT_SHORT}) and \$ escapes a
// literal dollar sign; when false the delimiter is quoted so the text is
// written byte-for-byte with no expansion at all. A unique delimiter and an
// atomic mv keep the write safe and all-or-nothing.
func writeFileContentShellScript(workspace, filePath, content string, expand bool) string {
	workspace = path.Clean(workspace)
	output := path.Join(workspace, filePath)
	parent := path.Dir(output)
	delimiter := "__PIPEWRIGHT_CONTENT_EOF__"
	for strings.Contains(content, delimiter) {
		delimiter += "_"
	}
	open := "<<" + delimiter
	if !expand {
		open = "<<'" + delimiter + "'"
	}

	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString("cd " + shellQuote(workspace) + "\n")
	b.WriteString("__pw_out=" + shellQuote(output) + "\n")
	if parent != "/" && parent != "." {
		b.WriteString("mkdir -p " + shellQuote(parent) + "\n")
	}
	b.WriteString("__pw_tmp=\"${__pw_out}.pipewright-tmp.$$\"\n")
	b.WriteString("__pw_cleanup() { rm -f -- \"$__pw_tmp\"; }\n")
	b.WriteString("trap '__pw_cleanup' 0\n")
	b.WriteString("cat > \"$__pw_tmp\" " + open + "\n")
	b.WriteString(content)
	if !strings.HasSuffix(content, "\n") {
		b.WriteByte('\n')
	}
	b.WriteString(delimiter + "\n")
	b.WriteString("mv -f -- \"$__pw_tmp\" \"$__pw_out\"\n")
	return b.String()
}

// readRemoteWorkspaceFile streams one workspace file from the Runner into
// memory, bounded by maxDeploymentFiles. It backs write_file contentFile mode
// and mirrors the generated-file read in collectRemoteDeploymentFiles.
func readRemoteWorkspaceFile(ctx context.Context, streamer target.ExitStreamingExecer, serverID, workspace, relPath string) ([]byte, error) {
	rc, err := streamer.ExecStreamWithExit(ctx, serverID, []string{"cat", "--", path.Join(workspace, relPath)})
	if err != nil {
		return nil, fmt.Errorf("读取源文件 %q 失败: %w", relPath, err)
	}
	data, readErr := io.ReadAll(io.LimitReader(rc, maxDeploymentFiles+1))
	code, waitErr := rc.Wait()
	_ = rc.Close()
	if readErr != nil || waitErr != nil || code != 0 || len(data) > maxDeploymentFiles {
		return nil, fmt.Errorf("源文件 %q 不存在、过大或不可读 (exit=%d read=%v wait=%v bytes=%d)", relPath, code, readErr, waitErr, len(data))
	}
	return data, nil
}

func runWriteFile(ctx context.Context, tgt remoteExec, serverID string, job pipeline.Job, workspace string, environment []string, onLine func(string, string)) error {
	spec, err := writeFileFromJob(job)
	if err != nil {
		return fmt.Errorf("write_file job %q: %w", job.Name, err)
	}
	streamer, ok := tgt.(target.ExitStreamingExecer)
	if !ok {
		return fmt.Errorf("remote runner does not support exit-aware streaming")
	}
	var script string
	switch {
	case spec.ContentFile != "":
		data, err := readRemoteWorkspaceFile(ctx, streamer, serverID, workspace, spec.ContentFile)
		if err != nil {
			return fmt.Errorf("write_file job %q: %w", job.Name, err)
		}
		if onLine != nil {
			onLine(streamStdout, fmt.Sprintf("· write_file 读取 %s(%d bytes) → 写入 %s", spec.ContentFile, len(data), spec.FilePath))
		}
		script = writeFileContentShellScript(workspace, spec.FilePath, string(data), spec.Expand)
	case spec.Content != "":
		// Content mode writes the text directly; the shell only expands the
		// environment variables referenced by ${NAME}/$NAME (unless expand is
		// disabled). No command trace is emitted, so a brief summary is logged.
		if onLine != nil {
			onLine(streamStdout, fmt.Sprintf("· write_file 写入 %s(%d bytes)", spec.FilePath, len(spec.Content)))
		}
		script = writeFileContentShellScript(workspace, spec.FilePath, spec.Content, spec.Expand)
	default:
		script = writeFileShellScript(workspace, spec.FilePath, spec.Commands)
	}
	parts := []string{"cd", shellQuote(workspace), "&&", "env"}
	for _, value := range environment {
		parts = append(parts, shellQuote(value))
	}
	parts = append(parts, "sh", "-c", shellQuote(script), "pipewright-write-file")
	rc, err := streamer.ExecStreamWithExit(ctx, serverID, []string{"sh", "-c", strings.Join(parts, " ")})
	if err != nil {
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		return err
	}
	defer rc.Close()
	scanner := bufio.NewScanner(rc)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		if onLine != nil {
			onLine(streamStdout, scanner.Text())
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		return err
	}
	code, err := rc.Wait()
	if err != nil {
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		return err
	}
	if code != 0 {
		if ctx.Err() != nil {
			return run.ErrCanceled
		}
		return fmt.Errorf("write_file job %q exited with code %d", job.Name, code)
	}
	return nil
}

func rejectLocalWriteFileJobs(ctx context.Context, stage pipeline.Stage, rep dagrun.StageReporter) bool {
	found := false
	for _, job := range stage.Jobs {
		if !isWriteFileJob(job.Type) {
			continue
		}
		found = true
		_ = rep.JobRunning(ctx, job.ID)
		_ = rep.JobReporter(job.ID).Log(ctx, streamStderr, writeFileLocalUnavailableMessage)
		_ = rep.JobDone(context.WithoutCancel(ctx), job.ID, run.StepFailed)
	}
	return found
}
