package build

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/artifactstore"
	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
	"github.com/huangchengsir/pipewright/internal/target"
)

type deploymentStream struct{ *strings.Reader }

func (s *deploymentStream) Close() error       { return nil }
func (s *deploymentStream) Wait() (int, error) { return 0, nil }

type deploymentRunner struct {
	sha            string
	files          map[string]string
	workspaceFiles map[string]string
	calls          [][]string
}

func (f *deploymentRunner) Exec(_ context.Context, _ string, cmd []string) (*target.ExecResult, error) {
	f.calls = append(f.calls, cmd)
	if cmd[3] == "rev-parse" {
		return &target.ExecResult{Stdout: f.sha + "\n"}, nil
	}
	if cmd[3] == "ls-tree" && f.files[cmd[6]] != "" {
		return &target.ExecResult{Stdout: "100644 blob abc\t" + cmd[6] + "\n"}, nil
	}
	return &target.ExecResult{ExitCode: 1}, nil
}
func (f *deploymentRunner) Upload(context.Context, string, io.Reader, string) error { return nil }
func (f *deploymentRunner) ExecStreamWithExit(_ context.Context, _ string, cmd []string) (target.ExitStream, error) {
	f.calls = append(f.calls, cmd)
	if len(cmd) >= 3 && cmd[0] == "cat" {
		return &deploymentStream{strings.NewReader(f.workspaceFiles[cmd[2]])}, nil
	}
	name := strings.TrimPrefix(cmd[4], f.sha+":")
	return &deploymentStream{strings.NewReader(f.files[name])}, nil
}

func TestDeploymentFilePathsRejectTraversal(t *testing.T) {
	for _, value := range []string{`["../secret"]`, `["/etc/passwd"]`, `[".git/config"]`, `["ok","ok"]`, `[]`, `["a\\b"]`} {
		if _, err := deploymentFilePaths(map[string]any{"deploymentFiles": value}); err == nil {
			t.Errorf("accepted %s", value)
		}
	}
}

func TestDeploymentFilePathNamesPreserveConfiguredFiles(t *testing.T) {
	files, err := deploymentFilePathNames(map[string]any{"deploymentFiles": `["docker-compose.yml", "test.env"]`}, "test")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || files[1].source != "test.env" || files[1].target != "test.env" {
		t.Fatalf("files: %#v", files)
	}
}

func TestRemoteDeploymentFilesRejectMismatchedCheckout(t *testing.T) {
	sha := strings.Repeat("a", 40)
	f := &deploymentRunner{sha: strings.Repeat("b", 40), files: map[string]string{"test.env": "tag\n"}}
	store, err := artifactstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := &Builder{artStore: store}
	job := pipeline.Job{Config: map[string]any{"deploymentFiles": `["docker-compose.yml"]`}}
	err = b.collectRemoteDeploymentFiles(context.Background(), &run.Run{ResolvedCommitSHA: sha, Trigger: run.Trigger{ResolvedEnvironment: "test"}}, job, pipeline.Stage{}, &fakeReporter{}, f, "runner", "/workspace", "test")
	if err == nil || len(f.calls) != 1 {
		t.Fatalf("mismatched checkout must fail before file reads: err=%v calls=%v", err, f.calls)
	}
}

func TestRemoteDeploymentFilesOnlyConfiguredCommittedFiles(t *testing.T) {
	sha := strings.Repeat("a", 40)
	f := &deploymentRunner{sha: sha, files: map[string]string{
		"docker-compose.yml": "services: {}\n", "test.env": "IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}\n", "secret.txt": "do not upload",
	}}
	store, err := artifactstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := &Builder{artStore: store}
	rep := &fakeReporter{}
	job := pipeline.Job{ID: "files", Config: map[string]any{"deploymentFiles": `["docker-compose.yml", "test.env"]`}}
	if err := b.collectRemoteDeploymentFiles(context.Background(), &run.Run{ResolvedCommitSHA: sha, Trigger: run.Trigger{ResolvedEnvironment: "test"}}, job, pipeline.Stage{ID: "prepare"}, rep, f, "runner", "/workspace", "test"); err != nil {
		t.Fatal(err)
	}
	if len(rep.arts) != 1 {
		t.Fatalf("artifacts: %#v", rep.arts)
	}
	a := rep.arts[0]
	if a.Metadata["sourceCommit"] != sha || a.Metadata["sourceJobId"] != "files" {
		t.Fatalf("metadata: %#v", a.Metadata)
	}
	rc, err := store.Open(a.Reference)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	z, err := gzip.NewReader(rc)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(z)
	got := map[string]string{}
	for {
		h, e := tr.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		data, e := io.ReadAll(tr)
		if e != nil {
			t.Fatal(e)
		}
		got[h.Name] = string(data)
	}
	if len(got) != 2 || got["test.env"] != "IMAGE_TAG=aaaaaaa\n" || got["docker-compose.yml"] != "services: {}\n" {
		t.Fatalf("unexpected bundle: %#v", got)
	}
	for _, cmd := range f.calls {
		if strings.Contains(strings.Join(cmd, " "), "secret.txt") {
			t.Fatalf("read unselected file: %v", cmd)
		}
	}
}

func TestRemoteDeploymentFilesPackageWriteFileGeneratedFile(t *testing.T) {
	sha := strings.Repeat("a", 40)
	f := &deploymentRunner{
		sha:            sha,
		files:          map[string]string{"docker-compose.yml": "services: {}\n"},
		workspaceFiles: map[string]string{"/workspace/.env.runtime": "ENV=staging\n"},
	}
	store, err := artifactstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := &Builder{artStore: store}
	rep := &fakeReporter{}
	job := pipeline.Job{
		ID: "env", Name: "Runtime env", Type: "write_file",
		Config: map[string]any{
			"filePath":        ".env.runtime",
			"commands":        "echo ENV=staging",
			"deploymentFiles": `["docker-compose.yml", ".env.runtime"]`,
		},
	}
	if err := b.collectRemoteDeploymentFiles(context.Background(), &run.Run{ResolvedCommitSHA: sha, Trigger: run.Trigger{ResolvedEnvironment: "test"}}, job, pipeline.Stage{ID: "prepare"}, rep, f, "runner", "/workspace", "test"); err != nil {
		t.Fatal(err)
	}
	if len(rep.arts) != 1 {
		t.Fatalf("artifacts: %#v", rep.arts)
	}
	rc, err := store.Open(rep.arts[0].Reference)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	z, err := gzip.NewReader(rc)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(z)
	got := map[string]string{}
	for {
		h, e := tr.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		data, e := io.ReadAll(tr)
		if e != nil {
			t.Fatal(e)
		}
		got[h.Name] = string(data)
	}
	if len(got) != 2 || got[".env.runtime"] != "ENV=staging\n" || got["docker-compose.yml"] != "services: {}\n" {
		t.Fatalf("unexpected bundle: %#v", got)
	}
	for _, cmd := range f.calls {
		joined := strings.Join(cmd, " ")
		if strings.Contains(joined, "ls-tree") && strings.Contains(joined, ".env.runtime") {
			t.Fatalf("generated write_file target must be read from workspace, not git: %v", cmd)
		}
		if strings.Contains(joined, "git") && strings.Contains(joined, "show") && strings.Contains(joined, ".env.runtime") {
			t.Fatalf("generated write_file target must not be read from git: %v", cmd)
		}
	}
}
