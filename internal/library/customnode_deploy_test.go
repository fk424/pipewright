package library

import (
	"context"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
)

func TestResolveDeployReferencePreservesPipelineArtifactSelector(t *testing.T) {
	ctx := context.Background()
	svc := NewCustomNodeService(testDB(t))
	_, err := svc.Create(ctx, CustomNodeInput{Name: "compose-deploy", NodeType: "deploy_ssh", Config: map[string]any{
		"artifactType": "dist", "restartCommand": "docker compose up -d", "artifactSource": "library-source",
	}})
	if err != nil {
		t.Fatal(err)
	}
	spec := pipeline.Spec{Stages: []pipeline.Stage{{Jobs: []pipeline.Job{{Type: "deploy_ssh", Config: map[string]any{
		"customNodeName": "compose-deploy", "artifactSource": "pipeline-source", "restartCommand": "false",
		"futureOption": "pipeline-value",
	}}}}}}
	if err := ResolveReferences(ctx, svc, &spec); err != nil {
		t.Fatal(err)
	}
	got := spec.Stages[0].Jobs[0].Config
	if got["artifactSource"] != "pipeline-source" || got["restartCommand"] != "false" || got["artifactType"] != "dist" || got["futureOption"] != "pipeline-value" {
		t.Fatalf("unexpected resolved config: %#v", got)
	}
}
