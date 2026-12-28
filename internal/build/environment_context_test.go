package build

import (
	"context"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/project"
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
	params := map[string]string{
		run.SelectedEnvironmentParamKey: "prod",
		"PIPEWRIGHT_RUN_ID":             "spoofed",
		"CI_COMMIT_SHA":                 "spoofed",
		"VERSION":                       "1",
	}
	vars := runParamsAsEnv(params)
	if len(vars) != 1 || vars[0].Key != "VERSION" || vars[0].Value != "1" {
		t.Fatalf("plain script params = %v", vars)
	}
	aliases := make(map[string]string)
	for _, v := range runParamAliases(params) {
		aliases[v.Key] = v.Value
	}
	want := map[string]string{
		"PW_PARAM_VERSION":           "1",
		"PW_PARAM_PIPEWRIGHT_RUN_ID": "spoofed",
		"PW_PARAM_CI_COMMIT_SHA":     "spoofed",
	}
	if len(aliases) != len(want) {
		t.Fatalf("legacy script params = %v, want %v", aliases, want)
	}
	for key, value := range want {
		if aliases[key] != value {
			t.Fatalf("legacy param %s = %q, want %q (all=%v)", key, aliases[key], value, aliases)
		}
	}
	if _, leaked := aliases[run.SelectedEnvironmentParamKey]; leaked || aliases["PW_PARAM_"+run.SelectedEnvironmentParamKey] != "" {
		t.Fatalf("internal selection metadata leaked into aliases: %v", aliases)
	}
}

func TestScriptSecretVarsUsePlainNamesAndKeepCredentialRefsAndLegacyAliases(t *testing.T) {
	settings := &pipeline.Settings{
		Build: pipeline.BuildConfig{Vars: []pipeline.BuildVar{
			{Key: "PUBLIC", Value: "project-value"},
			{Key: "TOKEN", Secret: true, CredentialID: "project-token"},
		}},
		Environments: []pipeline.Environment{{Name: "prod", EnvVars: []pipeline.BuildVar{
			{Key: "REGION", Value: "cn"},
			{Key: "PASSWORD", Secret: true, CredentialID: "environment-password"},
		}}},
	}
	vars := scriptEnv(settings, "prod", nil, nil, nil)
	got := make(map[string]pipeline.BuildVar, len(vars))
	for _, v := range vars {
		got[v.Key] = v
	}
	for _, key := range []string{"PUBLIC", "TOKEN", "REGION", "PASSWORD"} {
		if _, ok := got[key]; !ok {
			t.Fatalf("missing plain variable %s in %v", key, got)
		}
	}
	if got["PUBLIC"].Value != "project-value" || got["REGION"].Value != "cn" {
		t.Fatalf("plain vars = %#v %#v", got["PUBLIC"], got["REGION"])
	}
	if !got["TOKEN"].Secret || got["TOKEN"].CredentialID != "project-token" || got["TOKEN"].Value != "" {
		t.Fatalf("project secret must stay a credential reference: %#v", got["TOKEN"])
	}
	if !got["PASSWORD"].Secret || got["PASSWORD"].CredentialID != "environment-password" || got["PASSWORD"].Value != "" {
		t.Fatalf("environment secret must stay a credential reference: %#v", got["PASSWORD"])
	}
	// Legacy source-qualified aliases remain available for existing scripts.
	if got["PW_PROJ_VAR_PUBLIC"].Value != "project-value" || got["PW_ENV_VAR_REGION"].Value != "cn" {
		t.Fatalf("legacy plain aliases = %#v", got)
	}
	if got["PW_PROJ_VAR_TOKEN"].Value != "[REDACTED]" || got["PW_PROJ_VAR_SECRET_TOKEN"].Value != "true" {
		t.Fatalf("legacy project secret aliases = %#v %#v", got["PW_PROJ_VAR_TOKEN"], got["PW_PROJ_VAR_SECRET_TOKEN"])
	}
	if got["PW_ENV_VAR_PASSWORD"].Value != "[REDACTED]" || got["PW_ENV_VAR_SECRET_PASSWORD"].Value != "true" {
		t.Fatalf("legacy environment secret aliases = %#v %#v", got["PW_ENV_VAR_PASSWORD"], got["PW_ENV_VAR_SECRET_PASSWORD"])
	}
	if _, ok := got["PIPEWRIGHT_ENV_FILE"]; ok {
		t.Fatalf("unexpected env-file marker: %v", got)
	}
}

func TestMergedEnvironmentPrecedenceAndReservedFiltering(t *testing.T) {
	settings := &pipeline.Settings{
		Build: pipeline.BuildConfig{Vars: []pipeline.BuildVar{
			{Key: "PW_MYTEST", Value: "project"},
			{Key: "PUBLIC", Value: "project-public"},
			{Key: "SHARED", Value: "project-shared"},
			{Key: "PW_PARAM_VERSION", Value: "project-param-like"},
			{Key: "PIPEWRIGHT_RUN_ID", Value: "project-meta-like"},
		}},
		Environments: []pipeline.Environment{{Name: "prod", EnvVars: []pipeline.BuildVar{
			{Key: "PW_MYTEST", Value: "environment"},
			{Key: "SHARED", Value: "environment-shared"},
			{Key: "SECRET_TOKEN", Value: "secret-like"},
		}}},
	}
	r := &run.Run{ID: "real-run", ProjectID: "p1", Trigger: run.Trigger{
		ResolvedEnvironment: "prod",
		Params: map[string]string{
			"VERSION":           "1.2.3",
			"SHARED":            "param-shared",
			"PIPEWRIGHT_RUN_ID": "param-spoof",
			"CI_COMMIT_SHA":     "param-spoof",
		},
	}}
	proj := &project.Project{ID: "p1", Name: "project-name"}
	node := []pipeline.BuildVar{
		{Key: "PUBLIC", Value: "node-public"},
		{Key: "PW_PROJ_VAR_PUBLIC", Value: "node-spoof"},
		{Key: "SHARED", Value: "node-shared"},
		{Key: "PIPEWRIGHT_RUN_ID", Value: "node-spoof"},
	}
	vars := scriptEnvironment(context.Background(), r, proj, settings, []pipeline.BuildVar{
		{Key: "UPSTREAM_ONLY", Value: "upstream"},
		{Key: "SHARED", Value: "upstream-shared"},
	}, node)
	resolved := (&Builder{}).resolveBuildVars(context.Background(), vars)
	got := make(map[string]string, len(resolved))
	for _, v := range resolved {
		got[v.Key] = v.Value
	}
	want := map[string]string{
		// Plain unfiltered names with merged precedence.
		"PW_MYTEST":                       "environment",
		"PUBLIC":                          "node-public",
		"SHARED":                          "node-shared",
		"VERSION":                         "1.2.3",
		"SECRET_TOKEN":                    "secret-like",
		"UPSTREAM_ONLY":                   "upstream",
		"PIPEWRIGHT_RUN_ID":               "real-run",
		"PIPEWRIGHT_PROJECT_NAME":         "project-name",
		"PIPEWRIGHT_RESOLVED_ENVIRONMENT": "prod",
		// Legacy source-qualified aliases retained per source.
		"PW_PROJ_VAR_PW_MYTEST":         "project",
		"PW_PROJ_VAR_PUBLIC":            "project-public",
		"PW_PROJ_VAR_SHARED":            "project-shared",
		"PW_PROJ_VAR_PW_PARAM_VERSION":  "project-param-like",
		"PW_PROJ_VAR_PIPEWRIGHT_RUN_ID": "project-meta-like",
		"PW_ENV_VAR_PW_MYTEST":          "environment",
		"PW_ENV_VAR_SHARED":             "environment-shared",
		"PW_ENV_VAR_SECRET_TOKEN":       "secret-like",
		"PW_PARAM_VERSION":              "1.2.3",
		"PW_PARAM_SHARED":               "param-shared",
		"PW_PARAM_PIPEWRIGHT_RUN_ID":    "param-spoof",
		"PW_PARAM_CI_COMMIT_SHA":        "param-spoof",
	}
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("%s = %q, want %q (all=%v)", key, got[key], value, got)
		}
	}
	if _, ok := got["CI_COMMIT_SHA"]; ok {
		t.Fatalf("reserved CI_COMMIT_SHA leaked as a plain variable: %v", got)
	}
}

func TestNodeEnvVarsMergeMatrixWithScriptEnv(t *testing.T) {
	cfg := map[string]any{
		"__matrixEnv": map[string]string{"MATRIX_GO": "1.24", "SHARED": "matrix"},
		"env":         `{"SHARED":"node","NODE_ONLY":"yes"}`,
	}
	vars := nodeEnvVars(cfg)
	got := make(map[string]string, len(vars))
	for _, v := range vars {
		got[v.Key] = v.Value
	}
	if got["MATRIX_GO"] != "1.24" || got["SHARED"] != "node" || got["NODE_ONLY"] != "yes" {
		t.Fatalf("node env vars = %v", got)
	}
	mapCfg := map[string]any{"env": map[string]any{"NODE_ONLY": "map"}}
	if got := nodeEnvVars(mapCfg); len(got) != 1 || got[0].Key != "NODE_ONLY" || got[0].Value != "map" {
		t.Fatalf("map node env vars = %v", got)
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
