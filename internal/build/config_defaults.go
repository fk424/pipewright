package build

import (
	"log"
	"strings"

	"github.com/huangchengsir/pipewright/internal/pipeline"
	"github.com/huangchengsir/pipewright/internal/varname"
)

func selectedEnvironment(settings *pipeline.Settings, envName string) *pipeline.Environment {
	envName = strings.TrimSpace(envName)
	if settings == nil || envName == "" {
		return nil
	}
	for i := range settings.Environments {
		if settings.Environments[i].Name == envName {
			return &settings.Environments[i]
		}
	}
	return nil
}

func projectBuildVars(settings *pipeline.Settings, envName string) []pipeline.BuildVar {
	var vars []pipeline.BuildVar
	if settings != nil {
		vars = appendUserVars(vars, settings.Build.Vars...)
	}
	if env := selectedEnvironment(settings, envName); env != nil {
		vars = appendUserVars(vars, env.EnvVars...)
	}
	return vars
}

func scriptEnv(settings *pipeline.Settings, envName string, params map[string]string, upstream, node []pipeline.BuildVar) []pipeline.BuildVar {
	var vars []pipeline.BuildVar
	// Injection order (plain names): run parameters → upstream job outputs →
	// project variables → selected environment/credential variables → node env
	// → TARGET_ENV override → system metadata (appended by callers) →
	// PIPEWRIGHT_ENV. Later declarations win when resolveBuildVars deduplicates
	// keys.
	vars = appendUserVars(vars, runParamsAsEnv(params)...)
	vars = appendUserVars(vars, upstream...)
	projectVars, environmentVars := categorizedProjectVars(settings, envName)
	vars = appendUserVars(vars, projectVars...)
	vars = appendUserVars(vars, environmentVars...)
	vars = appendUserVars(vars, node...)
	// Retain the legacy source-qualified aliases alongside the plain names so
	// existing pipelines can keep reading PW_PROJ_VAR_*/PW_ENV_VAR_*/PW_PARAM_*.
	vars = appendLegacySourceAliases(vars, projectVars, environmentVars, params)
	// A value explicitly supplied for this run wins over inherited, project,
	// environment, and node declarations with the same key.
	if value, ok := params["TARGET_ENV"]; ok {
		vars = append(vars, pipeline.BuildVar{Key: "TARGET_ENV", Value: value})
		log.Printf("[run-params] phase=script-env environment=%s TARGET_ENV=%q len=%d", envName, value, len(value))
	} else {
		log.Printf("[run-params] phase=script-env environment=%s TARGET_ENV=absent", envName)
	}
	return append(vars, pipewrightEnvVar())
}

// appendLegacySourceAliases preserves the previous source-qualified namespaces.
// Secret aliases stay redacted with an explicit marker; the real value is only
// available through the plain environment variable after runtime resolution.
func appendLegacySourceAliases(dst []pipeline.BuildVar, projectVars, environmentVars []pipeline.BuildVar, params map[string]string) []pipeline.BuildVar {
	appendAliases := func(vars []pipeline.BuildVar, prefix, secretPrefix string) {
		for _, v := range vars {
			key := v.Key
			secret := v.Secret
			v.Key = prefix + key
			if secret {
				v.Value = "[REDACTED]"
				v.Secret = false
			}
			dst = append(dst, v)
			if secret {
				dst = append(dst, pipeline.BuildVar{Key: secretPrefix + key, Value: "true"})
			}
		}
	}
	appendAliases(projectVars, varname.ProjectVariablePrefix, varname.ProjectSecretPrefix)
	appendAliases(environmentVars, varname.EnvironmentVariablePrefix, varname.EnvironmentSecretPrefix)
	return append(dst, runParamAliases(params)...)
}

// appendUserVars keeps user variables as plain environment names, but never
// lets a custom key shadow a Pipewright/platform system metadata name or a
// generated legacy alias namespace.
func appendUserVars(dst []pipeline.BuildVar, src ...pipeline.BuildVar) []pipeline.BuildVar {
	for _, v := range src {
		if varname.IsReservedRawName(v.Key) {
			continue
		}
		dst = append(dst, v)
	}
	return dst
}

func categorizedProjectVars(settings *pipeline.Settings, envName string) (project, environment []pipeline.BuildVar) {
	if settings == nil {
		return nil, nil
	}
	project = append(project, settings.Build.Vars...)
	if env := selectedEnvironment(settings, envName); env != nil {
		environment = append(environment, env.EnvVars...)
	}
	return project, environment
}

func defaultBuildCache(settings *pipeline.Settings) pipeline.Cache {
	if settings == nil {
		return pipeline.Cache{}
	}
	return settings.Build.Cache
}

func deployServerIDs(jb pipeline.Job, settings *pipeline.Settings, envName string) []string {
	if serverID := cfgString(jb.Config, "serverId"); serverID != "" {
		return []string{serverID}
	}
	env := selectedEnvironment(settings, envName)
	if env == nil {
		return nil
	}
	var ids []string
	seen := make(map[string]bool, len(env.TargetServerIDs))
	for _, id := range env.TargetServerIDs {
		id = strings.TrimSpace(id)
		if id != "" && !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	return ids
}
