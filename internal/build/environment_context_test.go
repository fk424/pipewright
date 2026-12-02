package build

import (
	"context"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/run"
)

func TestScriptEnvironmentContext(t *testing.T) {
	for _, tc := range []struct {
		name, selected, resolved string
	}{
		{"manual choice", "prod", "prod"},
		{"manual branch mapping", "", "test"},
		{"automatic branch mapping", "", "prod"},
		{"unmatched", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &run.Run{Trigger: run.Trigger{
				ResolvedEnvironment: tc.resolved,
				Params: map[string]string{
					run.SelectedEnvironmentParamKey:   tc.selected,
					"PIPEWRIGHT_SELECTED_ENVIRONMENT": "spoofed",
					"PIPEWRIGHT_RESOLVED_ENVIRONMENT": "spoofed",
				},
			}}
			vars := scriptEnv(nil, tc.resolved, r.Trigger.Params, nil, []pipeline.BuildVar{{Key: "PIPEWRIGHT_RESOLVED_ENVIRONMENT", Value: "node"}})
			resolved := (&Builder{}).resolveBuildVars(context.Background(), appendSourceEnv(context.Background(), r, vars))
			got := make(map[string]string, len(resolved))
			for _, v := range resolved {
				got[v.Key] = v.Value
			}
			if got["PIPEWRIGHT_SELECTED_ENVIRONMENT"] != tc.selected || got["PIPEWRIGHT_RESOLVED_ENVIRONMENT"] != tc.resolved {
				t.Fatalf("script context = %v", got)
			}
			if _, ok := got[run.SelectedEnvironmentParamKey]; ok {
				t.Fatal("internal selection metadata leaked into script")
			}
		})
	}
}

func TestRunParamsExcludeInternalEnvironmentSelection(t *testing.T) {
	vars := runParamsAsEnv(map[string]string{run.SelectedEnvironmentParamKey: "prod", "VERSION": "1"})
	if len(vars) != 1 || vars[0].Key != "VERSION" || vars[0].Value != "1" {
		t.Fatalf("script params = %v", vars)
	}
}

func TestEnvironmentContextAtScriptDriver(t *testing.T) {
	drv := &recordingDriver{}
	b := newDAGTestBuilder(drv, &markerCloner{})
	r := &run.Run{ProjectID: "p1", Trigger: run.Trigger{
		Type: run.TriggerManual, ResolvedEnvironment: "prod",
		Params: map[string]string{run.SelectedEnvironmentParamKey: "prod", "PIPEWRIGHT_SELECTED_ENVIRONMENT": "fake"},
	}}
	if err := NewStageExecutor(b, nil)(context.Background(), r, scriptStage(scriptJob("cns", "fake", "echo ok")), &fakeReporter{}); err != nil {
		t.Fatal(err)
	}
	vars := envMap(t, drv.gotEnv)
	if vars["PIPEWRIGHT_SELECTED_ENVIRONMENT"] != "prod" || vars["PIPEWRIGHT_RESOLVED_ENVIRONMENT"] != "prod" {
		t.Fatalf("driver environment = %v", vars)
	}
	for _, item := range drv.gotEnv {
		if strings.HasPrefix(item, run.SelectedEnvironmentParamKey+"=") {
			t.Fatalf("internal metadata leaked to driver: %s", item)
		}
	}
}
