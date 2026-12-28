package build

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"io"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/artifactstore"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

func TestPackageRuleMatch(t *testing.T) {
	tests := []struct {
		rule, name string
		want       bool
	}{
		{"docker-compose.yml", "docker-compose.yml", true},
		{"config/", "config/prod/app.yaml", true},
		{"dist/**", "dist/assets/app.js", true},
		{"config/**/*.json", "config/prod/app.json", true},
		{"config/**/*.json", "config/app.json", true},
		{"**/*.map", "dist/assets/app.js.map", true},
		{"**/*.map", "app.js.map", true},
		{"*.log", "tmp/build.log", true},
		{"regex:^deploy/[a-z]+\\.yaml$", "deploy/prod.yaml", true},
		{"regex:^deploy/[a-z]+\\.yaml$", "deploy/prod.json", false},
	}
	for _, tt := range tests {
		got, err := packageRuleMatch(tt.rule, tt.name)
		if err != nil {
			t.Fatalf("rule %q: %v", tt.rule, err)
		}
		if got != tt.want {
			t.Errorf("rule %q name %q = %t, want %t", tt.rule, tt.name, got, tt.want)
		}
	}
}

func TestPackageFileSelection(t *testing.T) {
	tests := []struct {
		name             string
		include, exclude []string
		want             bool
	}{
		{"config/prod/app.yaml", []string{"config/**"}, nil, true},
		{"config/local/app.yaml", []string{"config/**"}, []string{"config/local/**"}, false},
		{"nested/.env", []string{".env"}, nil, false},
		{"nested/debug.log", []string{"**/*"}, []string{"*.log"}, false},
		{"nested/app.yaml", []string{"**/*"}, []string{"regex:^nested/[a-z]+\\.yaml$"}, false},
	}
	for _, tt := range tests {
		got, err := packageFileSelected(tt.name, tt.include, tt.exclude)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if got != tt.want {
			t.Errorf("%s selected=%t, want %t", tt.name, got, tt.want)
		}
	}
}

func TestPackageFilesConfigRejectsUnsafeOrEmptyRules(t *testing.T) {
	for _, config := range []map[string]any{
		{},
		{"include": "# comment\n\n"},
		{"include": "../secret"},
		{"include": "/etc/passwd"},
		{"include": "dist/**", "exclude": "regex:["},
	} {
		job := pipeline.Job{Config: config}
		if _, _, err := packageFilesConfig(job); err == nil {
			t.Fatalf("accepted invalid config %#v", config)
		}
	}
}

func TestPackageFileRulesAcceptLinesAndJSON(t *testing.T) {
	lines, err := packageFileRules("docker-compose.yml\n# comment\n.env\n")
	if err != nil || len(lines) != 2 {
		t.Fatalf("lines=%v err=%v", lines, err)
	}
	values, err := packageFileRules(`["docker-compose.yml", ".env.runtime"]`)
	if err != nil || len(values) != 2 || values[1] != ".env.runtime" {
		t.Fatalf("values=%v err=%v", values, err)
	}
}

type packageRunner struct {
	files map[string]string
}

func (r *packageRunner) Exec(_ context.Context, _ string, cmd []string) (*target.ExecResult, error) {
	switch {
	case len(cmd) >= 5 && cmd[0] == "find":
		paths := make([]string, 0, len(r.files))
		for name := range r.files {
			paths = append(paths, "/workspace/"+name)
		}
		sort.Strings(paths)
		return &target.ExecResult{Stdout: strings.Join(paths, "\x00") + "\x00"}, nil
	case len(cmd) >= 5 && cmd[0] == "stat":
		name := strings.TrimPrefix(cmd[len(cmd)-1], "/workspace/")
		content, ok := r.files[name]
		if !ok {
			return &target.ExecResult{ExitCode: 1}, nil
		}
		return &target.ExecResult{Stdout: strconv.Itoa(len(content))}, nil
	default:
		return &target.ExecResult{ExitCode: 1}, nil
	}
}

func (r *packageRunner) Upload(context.Context, string, io.Reader, string) error { return nil }

func (r *packageRunner) ExecStreamWithExit(_ context.Context, _ string, cmd []string) (target.ExitStream, error) {
	name := strings.TrimPrefix(cmd[len(cmd)-1], "/workspace/")
	return &deploymentStream{strings.NewReader(r.files[name])}, nil
}

func TestPackageRemoteFilesEmitsDistTarGz(t *testing.T) {
	store, err := artifactstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	builder := &Builder{artStore: store}
	runner := &packageRunner{files: map[string]string{
		"docker-compose.yml":    "services: {}\n",
		".env":                  "APP_ENV=prod\n",
		".env.runtime":          "IMAGE_TAG=abc1234\n",
		"config/local.env":      "SECRET=excluded\n",
		"src/main.go":           "package main\n",
		"dist/assets/app.js":    "console.log('ok')\n",
		"dist/assets/app.map":   "source map\n",
		"node_modules/pkg/a.js": "dependency\n",
	}}
	job := pipeline.Job{ID: "package", Name: "打包部署文件", Type: packageFilesJobType, Config: map[string]any{
		"include": "docker-compose.yml\n.env\n.env.runtime\ndist/**",
		"exclude": "**/*.map\nnode_modules/**\nconfig/**",
	}}
	rep := &fakeReporter{}
	if err := builder.packageRemoteFiles(context.Background(), job, pipeline.Stage{ID: "prepare", Name: "准备"}, rep, runner, "runner", "/workspace"); err != nil {
		t.Fatal(err)
	}
	if len(rep.arts) != 1 {
		t.Fatalf("artifacts=%d", len(rep.arts))
	}
	artifact := rep.arts[0]
	if artifact.Type != run.ArtifactDist || artifact.Name != packageFilesName || artifact.Metadata["format"] != "tar.gz" {
		t.Fatalf("artifact=%#v", artifact)
	}
	if artifact.Metadata["sourceStageId"] != "prepare" || artifact.Metadata["sourceJobId"] != "package" || artifact.Metadata["declarationIndex"] != 0 {
		t.Fatalf("source metadata=%#v", artifact.Metadata)
	}
	if artifact.Metadata["workspacePath"] != packageFilesName {
		t.Fatalf("workspace path=%#v", artifact.Metadata["workspacePath"])
	}

	rc, err := store.Open(artifact.Reference)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	gz, err := gzip.NewReader(rc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	got := map[string]string{}
	for {
		header, nextErr := tr.Next()
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		content, readErr := io.ReadAll(tr)
		if readErr != nil {
			t.Fatal(readErr)
		}
		got[header.Name] = string(content)
	}
	want := map[string]string{
		"docker-compose.yml": "services: {}\n",
		".env":               "APP_ENV=prod\n",
		".env.runtime":       "IMAGE_TAG=abc1234\n",
		"dist/assets/app.js": "console.log('ok')\n",
	}
	if len(got) != len(want) {
		t.Fatalf("archive files=%v", got)
	}
	for name, content := range want {
		if got[name] != content {
			t.Errorf("%s=%q, want %q", name, got[name], content)
		}
	}
}

func TestPackageFilesOutputName(t *testing.T) {
	job := pipeline.Job{Config: map[string]any{}}
	name, err := packageFilesOutputName(job)
	if err != nil || name != "dist.tgz" {
		t.Fatalf("default output name=%q err=%v", name, err)
	}
	job.Config["outputName"] = "compose-release.tgz"
	name, err = packageFilesOutputName(job)
	if err != nil || name != "compose-release.tgz" {
		t.Fatalf("custom output name=%q err=%v", name, err)
	}
	for _, invalid := range []string{"", "../release.tgz", "nested/release.tgz", "release\x00.tgz"} {
		if invalid == "" {
			continue
		}
		job.Config["outputName"] = invalid
		if _, err := packageFilesOutputName(job); err == nil {
			t.Fatalf("accepted invalid output name %q", invalid)
		}
	}
}
