// Package varname centralizes the source-qualified namespaces Pipewright uses
// for variables exposed to scripts and the system-owned names user
// configuration cannot override.
package varname

import "strings"

const (
	ProjectVariablePrefix     = "PW_PROJ_VAR_"
	EnvironmentVariablePrefix = "PW_ENV_VAR_"
	ProjectSecretPrefix       = "PW_PROJ_VAR_SECRET_"
	EnvironmentSecretPrefix   = "PW_ENV_VAR_SECRET_"
	ParameterPrefix           = "PW_PARAM_"
)

// reservedPrefixes are environment namespaces owned by Pipewright at execution
// time. Custom keys are injected as plain names and keep their legacy
// source-qualified aliases (for example PW_PROJ_VAR_<key>) for compatibility,
// so a raw custom key cannot shadow those generated aliases.
var reservedPrefixes = []string{
	"PIPEWRIGHT_",
	"PW_PROJ_VAR_",
	"PW_ENV_VAR_",
	"PW_PARAM_",
	"CI_",
}

var reservedNames = map[string]struct{}{
	"PIPELINE_ID": {},
	"DATETIME":    {},
	"TIMESTAMP":   {},
}

// IsReservedRawName reports whether key is owned by Pipewright metadata or a
// generated source-alias namespace and must not be injected as a raw custom
// environment variable. The custom value remains available under its
// source-qualified alias (for example PW_PROJ_VAR_<key>).
func IsReservedRawName(key string) bool {
	upper := strings.ToUpper(strings.TrimSpace(key))
	if upper == "" {
		return false
	}
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}
	_, ok := reservedNames[upper]
	return ok
}
