package dagrun

import (
	"context"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
)

type stubReporter struct {
	logs []string
}

func (s *stubReporter) Log(_ context.Context, _ string, line string) error {
	s.logs = append(s.logs, line)
	return nil
}
func (s *stubReporter) EmitArtifact(context.Context, run.Artifact) error { return nil }
func (s *stubReporter) JobRunning(context.Context, string) error          { return nil }
func (s *stubReporter) JobDone(context.Context, string, string) error     { return nil }
func (s *stubReporter) JobReporter(string) StageReporter                  { return s }

func TestStubStageExecutorRejectsWriteFile(t *testing.T) {
	rep := &stubReporter{}
	stage := pipeline.Stage{ID: "s", Name: "s", Jobs: []pipeline.Job{{ID: "wf", Name: "wf", Type: "write_file", Config: map[string]any{"filePath": ".env", "commands": "echo A=1"}}}}
	if err := StubStageExecutor(context.Background(), &run.Run{ID: "r"}, stage, rep); err == nil {
		t.Fatal("write_file must fail under the stub executor instead of reporting success")
	}
	if !strings.Contains(strings.Join(rep.logs, "\n"), "write_file") {
		t.Fatalf("missing explicit failure log: %v", rep.logs)
	}
}
