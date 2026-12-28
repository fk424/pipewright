package build

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

func TestWriteFileFromJobValidatesTargetAndCommands(t *testing.T) {
	invalid := []struct {
		name string
		cfg  map[string]any
	}{
		{"missing path", map[string]any{"commands": "echo a"}},
		{"absolute path", map[string]any{"filePath": "/etc/passwd", "commands": "echo a"}},
		{"traversal", map[string]any{"filePath": "../secret", "commands": "echo a"}},
		{"nested traversal", map[string]any{"filePath": "a/../b", "commands": "echo a"}},
		{"git metadata", map[string]any{"filePath": ".git/config", "commands": "echo a"}},
		{"leading dash", map[string]any{"filePath": "-env", "commands": "echo a"}},
		{"backslash", map[string]any{"filePath": `a\b`, "commands": "echo a"}},
		{"colon", map[string]any{"filePath": "a:b", "commands": "echo a"}},
		{"missing commands", map[string]any{"filePath": ".env"}},
		{"blank commands", map[string]any{"filePath": ".env", "commands": "  \n\n"}},
		{"redirect", map[string]any{"filePath": ".env", "commands": "echo A=1 > .env"}},
		{"append redirect", map[string]any{"filePath": ".env", "commands": "echo A=1 >> .env"}},
		{"stderr redirect", map[string]any{"filePath": ".env", "commands": "echo A=1 2>&1"}},
		{"unbalanced quote", map[string]any{"filePath": ".env", "commands": `echo "unterminated`}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: tc.cfg}); err == nil {
				t.Fatalf("expected validation failure for %#v", tc.cfg)
			}
			if issues := ValidateWriteFileJob(pipeline.Job{Type: "write_file", Config: tc.cfg}); len(issues) == 0 || issues[0].Code != "write_file_incomplete" {
				t.Fatalf("issues = %#v", issues)
			}
		})
	}

	valid := []struct {
		name string
		cfg  map[string]any
		want []string
	}{
		{"dotfile", map[string]any{"filePath": ".env", "commands": "echo A=1\necho B=2"}, []string{"echo A=1", "echo B=2"}},
		{"lines alias", map[string]any{"filePath": "config/.env.runtime", "lines": []string{`print "ENV=$ENV"`, "  "}}, []string{`print "ENV=$ENV"`}},
		{"quoted redirect is text", map[string]any{"filePath": "docs/note.txt", "commands": `echo "a > b"`}, []string{`echo "a > b"`}},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: tc.cfg})
			if err != nil {
				t.Fatalf("writeFileFromJob: %v", err)
			}
			if !reflect.DeepEqual(spec.Commands, tc.want) {
				t.Fatalf("commands = %#v, want %#v", spec.Commands, tc.want)
			}
			if issues := ValidateWriteFileJob(pipeline.Job{Type: "write_file", Config: tc.cfg}); len(issues) != 0 {
				t.Fatalf("unexpected issues: %#v", issues)
			}
		})
	}
}

func TestWriteFileShellScriptWritesAtomicOutput(t *testing.T) {
	workspace := t.TempDir()
	output := filepath.Join(workspace, "config", "app", ".env")
	if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, []byte("old content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	commands := []string{
		`echo "ENV=$ENV"`,
		`print "LINE2"`,
		`echo '# keep $ENV literal'`,
	}
	script := writeFileShellScript(workspace, "config/app/.env", commands)
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append(os.Environ(), "ENV=staging")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("write_file script failed: %v\n%s", err, out)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	want := "ENV=staging\nLINE2\n# keep $ENV literal\n"
	if string(data) != want {
		t.Fatalf("file content = %q, want %q", data, want)
	}
	trace := string(out)
	ordered := []string{
		`+ echo "ENV=$ENV"`,
		"ENV=staging",
		`+ print "LINE2"`,
		"LINE2",
		`+ echo '# keep $ENV literal'`,
		"# keep $ENV literal",
	}
	last := -1
	for _, want := range ordered {
		idx := strings.Index(trace, want)
		if idx < 0 {
			t.Fatalf("trace missing %q:\n%s", want, trace)
		}
		if idx <= last {
			t.Fatalf("trace not ordered at %q:\n%s", want, trace)
		}
		last = idx
	}
}

func TestWriteFileShellScriptFailureKeepsOriginalFile(t *testing.T) {
	workspace := t.TempDir()
	output := filepath.Join(workspace, ".env")
	if err := os.WriteFile(output, []byte("original\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	script := writeFileShellScript(workspace, ".env", []string{"echo changed", "false", "echo never"})
	cmd := exec.Command("sh", "-c", script)
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("expected failure, output=%s", out)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "original\n" {
		t.Fatalf("original file was replaced: %q", data)
	}
	entries, err := os.ReadDir(workspace)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), "pipewright-tmp") || strings.Contains(entry.Name(), "pipewright-chunk") {
			t.Fatalf("temporary file left behind: %s", entry.Name())
		}
	}
}

type localExecStreamTarget struct {
	cmds   [][]string
	output []byte
}

func (f *localExecStreamTarget) Exec(context.Context, string, []string) (*target.ExecResult, error) {
	return &target.ExecResult{ExitCode: 0}, nil
}

func (f *localExecStreamTarget) Upload(context.Context, string, io.Reader, string) error {
	return nil
}

func (f *localExecStreamTarget) ExecStreamWithExit(ctx context.Context, _ string, cmd []string) (target.ExitStream, error) {
	f.cmds = append(f.cmds, cmd)
	var command *exec.Cmd
	if len(cmd) == 3 && cmd[0] == "cat" && cmd[1] == "--" {
		// contentFile read: run cat directly against the local workspace path.
		command = exec.CommandContext(ctx, "cat", "--", cmd[2])
	} else {
		command = exec.CommandContext(ctx, "sh", "-c", cmd[2])
	}
	out, err := command.CombinedOutput()
	f.output = out
	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			return nil, err
		}
		code = exitErr.ExitCode()
	}
	return &fakeExitStream{ReadCloser: io.NopCloser(bytes.NewReader(out)), code: code}, nil
}

func TestRunWriteFileInjectsEnvironmentAndTraces(t *testing.T) {
	workspace := t.TempDir()
	tgt := &localExecStreamTarget{}
	job := pipeline.Job{
		ID: "env", Name: "runtime env", Type: "write_file",
		Config: map[string]any{
			"filePath": ".env.runtime",
			"commands": "echo \"ENV=$ENV\"\nprint \"VALUE=$PW_PARAM_FOO\"",
		},
	}
	var lines []string
	err := runWriteFile(context.Background(), tgt, "srv-1", job, workspace, []string{"ENV=staging", "PW_PARAM_FOO=bar"}, func(_, line string) {
		lines = append(lines, line)
	})
	if err != nil {
		t.Fatalf("runWriteFile: %v", err)
	}
	if len(tgt.cmds) != 1 || len(tgt.cmds[0]) != 3 || tgt.cmds[0][0] != "sh" || tgt.cmds[0][1] != "-c" {
		t.Fatalf("unexpected remote invocation: %v", tgt.cmds)
	}
	joined := strings.Join(tgt.cmds[0], " ")
	if !strings.Contains(joined, "ENV=staging") || !strings.Contains(joined, "PW_PARAM_FOO=bar") {
		t.Fatalf("resolved environment was not passed: %s", joined)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env.runtime"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "ENV=staging\nVALUE=bar\n" {
		t.Fatalf("file content = %q", data)
	}
	output := strings.Join(lines, "\n")
	for _, want := range []string{`+ echo "ENV=$ENV"`, "ENV=staging", `+ print "VALUE=$PW_PARAM_FOO"`, "VALUE=bar"} {
		if !strings.Contains(output, want) {
			t.Fatalf("trace missing %q:\n%s", want, output)
		}
	}
	if strings.Index(output, `+ echo "ENV=$ENV"`) > strings.Index(output, "ENV=staging") {
		t.Fatalf("trace should print command before output:\n%s", output)
	}
}

func TestRunWriteFileRejectsInvalidConfigBeforeDispatch(t *testing.T) {
	tgt := &localExecStreamTarget{}
	job := pipeline.Job{Name: "bad", Type: "write_file", Config: map[string]any{"filePath": ".env", "commands": "echo A=1 > .env"}}
	if err := runWriteFile(context.Background(), tgt, "srv-1", job, t.TempDir(), nil, nil); err == nil {
		t.Fatal("expected redirect rejection")
	}
	if len(tgt.cmds) != 0 {
		t.Fatalf("invalid job must not dispatch: %v", tgt.cmds)
	}
}

func TestLocalWriteFileFailsExplicitly(t *testing.T) {
	job := pipeline.Job{
		ID: "wf", Name: "write env", Type: "write_file",
		Config: map[string]any{"filePath": ".env", "commands": "echo A=1"},
	}
	stage := pipeline.Stage{ID: "s", Name: "s", Kind: pipeline.KindBuild, Jobs: []pipeline.Job{job}}
	for _, mode := range []string{"local", "no-runner"} {
		t.Run(mode, func(t *testing.T) {
			drv := &recordingDriver{}
			b := newDAGTestBuilder(drv, &markerCloner{})
			rep := &fakeReporter{}
			var err error
			if mode == "local" {
				err = NewStageExecutor(b, nil)(context.Background(), &run.Run{ID: "r", ProjectID: "p1"}, stage, rep)
			} else {
				exec := NewStageExecutorWithRunner(b, nil, fakeRunnerLookup{}, &fakeRemoteTarget{})
				err = exec(context.Background(), &run.Run{ID: "r", ProjectID: "p1"}, stage, rep)
			}
			if !errors.Is(err, ErrBuildFailed) {
				t.Fatalf("error = %v, want ErrBuildFailed", err)
			}
			if drv.callCount != 0 {
				t.Fatalf("local write_file must not start containers: calls=%d", drv.callCount)
			}
			if !reflect.DeepEqual(rep.jobDone, []string{"wf=" + run.StepFailed}) {
				t.Fatalf("jobDone = %v", rep.jobDone)
			}
			if !strings.Contains(strings.Join(rep.logs, "\n"), writeFileLocalUnavailableMessage) {
				t.Fatalf("explicit failure log missing: %v", rep.logs)
			}
		})
	}
}

func TestGeneratedDeploymentFilesIncludeWriteFileTarget(t *testing.T) {
	job := pipeline.Job{Type: "write_file", Config: map[string]any{
		"filePath":                 "config/.env.runtime",
		"commands":                 "echo ENV=staging",
		"generatedDeploymentFiles": `["config/.env.runtime","extra.txt"]`,
	}}
	files := generatedDeploymentFilesForJob(job)
	want := []string{"config/.env.runtime", "extra.txt"}
	if !reflect.DeepEqual(files, want) {
		t.Fatalf("generated files = %v, want %v", files, want)
	}
}

func TestConfigProjectionRecognizesWriteFile(t *testing.T) {
	if kind := ConfigJobKind("write_file"); kind != "write_file" {
		t.Fatalf("ConfigJobKind = %q", kind)
	}
	valid := pipeline.Job{ID: "wf", Name: "wf", Type: "write_file", Config: map[string]any{"filePath": ".env", "commands": "echo A=1"}}
	invalid := pipeline.Job{ID: "wf", Name: "wf", Type: "write_file", Config: map[string]any{"filePath": "../.env", "commands": "echo A=1"}}
	if issues := ConfigExecutionIssues(pipeline.Spec{Stages: []pipeline.Stage{{Jobs: []pipeline.Job{valid}}}}); len(issues) != 0 {
		t.Fatalf("valid write_file issues: %#v", issues)
	}
	if issues := ConfigExecutionIssues(pipeline.Spec{Stages: []pipeline.Stage{{Jobs: []pipeline.Job{invalid}}}}); len(issues) == 0 || issues[0].Code != "write_file_incomplete" {
		t.Fatalf("invalid write_file issues: %#v", issues)
	}
}

func TestWriteFileContentParsing(t *testing.T) {
	valid := []struct {
		name string
		cfg  map[string]any
		want string
	}{
		{"string", map[string]any{"filePath": ".env", "content": "A=1\nB=${X}\n"}, "A=1\nB=${X}\n"},
		{"string precedence over commands", map[string]any{"filePath": ".env", "content": "direct", "commands": "echo ignored"}, "direct"},
		{"string array keeps blank lines", map[string]any{"filePath": ".env", "content": []string{"A=1", "", "B=2"}}, "A=1\n\nB=2"},
		{"any array", map[string]any{"filePath": ".env", "content": []any{"A=1", "B=2"}}, "A=1\nB=2"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: tc.cfg})
			if err != nil {
				t.Fatalf("writeFileFromJob: %v", err)
			}
			if spec.Content != tc.want {
				t.Fatalf("content = %q, want %q", spec.Content, tc.want)
			}
			if len(spec.Commands) != 0 {
				t.Fatalf("commands should be empty in content mode: %#v", spec.Commands)
			}
			if issues := ValidateWriteFileJob(pipeline.Job{Type: "write_file", Config: tc.cfg}); len(issues) != 0 {
				t.Fatalf("unexpected issues: %#v", issues)
			}
		})
	}

	// blank content falls back to commands (legacy alias still works).
	spec, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{"filePath": ".env", "content": "  \n", "commands": "echo A=1"}})
	if err != nil {
		t.Fatalf("writeFileFromJob: %v", err)
	}
	if spec.Content != "" || len(spec.Commands) != 1 {
		t.Fatalf("blank content should fall back to commands: content=%q commands=%#v", spec.Content, spec.Commands)
	}

	// neither content nor commands → reject.
	if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{"filePath": ".env"}}); err == nil {
		t.Fatal("expected rejection when content and commands are both missing")
	}
	// non-string content → reject.
	if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{"filePath": ".env", "content": 42}}); err == nil {
		t.Fatal("expected rejection for non-string content")
	}
}

func TestWriteFileContentShellScriptExpandsEnv(t *testing.T) {
	workspace := t.TempDir()
	content := "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nENV=${ENV}\nPRICE=\\$5.00\n"
	script := writeFileContentShellScript(workspace, "config/.env", content, true)
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append(os.Environ(), "PIPEWRIGHT_COMMIT_SHORT=abc1234", "ENV=staging")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("content script failed: %v\n%s", err, out)
	}
	data, err := os.ReadFile(filepath.Join(workspace, "config", ".env"))
	if err != nil {
		t.Fatal(err)
	}
	want := "IMAGE_TAG=abc1234\nENV=staging\nPRICE=$5.00\n"
	if string(data) != want {
		t.Fatalf("content = %q, want %q", data, want)
	}
}

func TestRunWriteFileContentMode(t *testing.T) {
	workspace := t.TempDir()
	tgt := &localExecStreamTarget{}
	job := pipeline.Job{
		ID: "c", Name: "env file", Type: "write_file",
		Config: map[string]any{
			"filePath": ".env",
			"content":  "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nENV=${ENV}\n",
		},
	}
	var lines []string
	err := runWriteFile(context.Background(), tgt, "srv-1", job, workspace, []string{"PIPEWRIGHT_COMMIT_SHORT=abc1234", "ENV=staging"}, func(_, line string) {
		lines = append(lines, line)
	})
	if err != nil {
		t.Fatalf("runWriteFile: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "IMAGE_TAG=abc1234\nENV=staging\n" {
		t.Fatalf("file content = %q", data)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "写入 .env(") {
		t.Fatalf("summary line missing: %q", joined)
	}
	if strings.Contains(joined, "+ ") {
		t.Fatalf("content mode must not emit command traces: %q", joined)
	}
}

func TestWriteFileContentShellScriptNoExpand(t *testing.T) {
	workspace := t.TempDir()
	content := "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nPRICE=\\$5.00\n"
	script := writeFileContentShellScript(workspace, ".env", content, false)
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append(os.Environ(), "PIPEWRIGHT_COMMIT_SHORT=abc1234")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("no-expand script failed: %v\n%s", err, out)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	// Quoted heredoc: everything byte-for-byte, no ${VAR} expansion, no \$ unescaping.
	want := "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nPRICE=\\$5.00\n"
	if string(data) != want {
		t.Fatalf("content = %q, want %q", data, want)
	}
}

func TestWriteFileContentShellScriptEscapeBraced(t *testing.T) {
	workspace := t.TempDir()
	// $ENV expands, \${PIPEWRIGHT_COMMIT_SHORT} stays literal, \$\$ stays literal $$.
	content := "ENV=${ENV}\nKEEP=\\${PIPEWRIGHT_COMMIT_SHORT}\nPID=\\$\\$\n"
	script := writeFileContentShellScript(workspace, ".env", content, true)
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append(os.Environ(), "ENV=staging")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("escape script failed: %v\n%s", err, out)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	want := "ENV=staging\nKEEP=${PIPEWRIGHT_COMMIT_SHORT}\nPID=$$\n"
	if string(data) != want {
		t.Fatalf("content = %q, want %q", data, want)
	}
}

func TestWriteFileFromJobContentFileMode(t *testing.T) {
	// Explicit file mode reads contentFile. Legacy empty contentSource remains inline.
	spec, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{
		"filePath":      ".env",
		"contentSource": "file",
		"contentFile":   "templates/env.template",
		"content":       "inline",
		"commands":      "echo legacy",
	}})
	if err != nil {
		t.Fatalf("writeFileFromJob: %v", err)
	}
	if spec.ContentFile != "templates/env.template" || spec.Content != "" || len(spec.Commands) != 0 {
		t.Fatalf("spec = %#v", spec)
	}
	if !spec.Expand {
		t.Fatalf("expand should default to true: %#v", spec)
	}
	legacy, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{
		"filePath": ".env", "content": "inline", "contentFile": "ignored",
	}})
	if err != nil || legacy.Content != "inline" || legacy.ContentFile != "" {
		t.Fatalf("legacy inline config = %#v, err=%v", legacy, err)
	}

	// expandVariables=false is honored (string and bool shapes).
	for _, cfg := range []map[string]any{
		{"filePath": ".env", "content": "x", "expandVariables": false},
		{"filePath": ".env", "content": "x", "expandVariables": "false"},
		{"filePath": ".env", "contentSource": "file", "contentFile": "t", "expandVariables": "0"},
	} {
		spec, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: cfg})
		if err != nil {
			t.Fatalf("writeFileFromJob(%#v): %v", cfg, err)
		}
		if spec.Expand {
			t.Fatalf("expand should be false for %#v", cfg)
		}
	}

	// invalid contentFile path → reject.
	for _, bad := range []string{"../x", "/abs", ".git/config", "-x", "a:b", `a\b`} {
		if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{
			"filePath": ".env", "contentFile": bad,
		}}); err == nil {
			t.Fatalf("expected rejection for contentFile %q", bad)
		}
	}

	// contentSource=file requires a contentFile.
	if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{
		"filePath": ".env", "contentSource": "file",
	}}); err == nil {
		t.Fatal("expected rejection when contentSource=file but contentFile is missing")
	}
	if _, err := writeFileFromJob(pipeline.Job{Type: "write_file", Config: map[string]any{
		"filePath": ".env", "contentSource": "compose-runtime-env", "content": "x",
	}}); err == nil {
		t.Fatal("expected rejection when custom node name is used as contentSource")
	}
}

func TestRunWriteFileContentFileMode(t *testing.T) {
	workspace := t.TempDir()
	srcDir := filepath.Join(workspace, "templates")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(srcDir, "env.template")
	if err := os.WriteFile(src, []byte("IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nENV=${ENV}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	tgt := &localExecStreamTarget{}
	job := pipeline.Job{
		ID: "f", Name: "env from template", Type: "write_file",
		Config: map[string]any{"filePath": ".env", "contentFile": "templates/env.template"},
	}
	var lines []string
	err := runWriteFile(context.Background(), tgt, "srv-1", job, workspace, []string{"PIPEWRIGHT_COMMIT_SHORT=abc1234", "ENV=staging"}, func(_, line string) {
		lines = append(lines, line)
	})
	if err != nil {
		t.Fatalf("runWriteFile: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "IMAGE_TAG=abc1234\nENV=staging\n" {
		t.Fatalf("file content = %q", data)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "读取 templates/env.template(") || !strings.Contains(joined, "写入 .env") {
		t.Fatalf("file-mode summary missing: %q", joined)
	}
}

func TestRunWriteFileContentFileModeNoExpand(t *testing.T) {
	workspace := t.TempDir()
	src := filepath.Join(workspace, "literal.template")
	if err := os.WriteFile(src, []byte("IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nPRICE=\\$5.00\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tgt := &localExecStreamTarget{}
	job := pipeline.Job{
		ID: "f2", Name: "literal template", Type: "write_file",
		Config: map[string]any{"filePath": ".env", "contentFile": "literal.template", "expandVariables": false},
	}
	err := runWriteFile(context.Background(), tgt, "srv-1", job, workspace, []string{"PIPEWRIGHT_COMMIT_SHORT=abc1234"}, nil)
	if err != nil {
		t.Fatalf("runWriteFile: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\nPRICE=\\$5.00\n" {
		t.Fatalf("file content = %q", data)
	}
}

func TestRunWriteFileContentFileModeMissingSource(t *testing.T) {
	tgt := &localExecStreamTarget{}
	job := pipeline.Job{
		ID: "f3", Name: "missing", Type: "write_file",
		Config: map[string]any{"filePath": ".env", "contentFile": "does/not/exist"},
	}
	if err := runWriteFile(context.Background(), tgt, "srv-1", job, t.TempDir(), nil, nil); err == nil {
		t.Fatal("expected missing source file to fail")
	}
}
