package varname

import "testing"

func TestIsReservedRawName(t *testing.T) {
	for _, key := range []string{
		"PIPEWRIGHT_RUN_ID",
		"pipewright_custom",
		"PIPEWRIGHT_ENV",
		"PW_PROJ_VAR_PUBLIC",
		"PW_ENV_VAR_REGION",
		"PW_PROJ_VAR_SECRET_TOKEN",
		"PW_ENV_VAR_SECRET_PASSWORD",
		"PW_PARAM_VERSION",
		"CI_COMMIT_SHA",
		"PIPELINE_ID",
		"DATETIME",
		"TIMESTAMP",
	} {
		if !IsReservedRawName(key) {
			t.Fatalf("IsReservedRawName(%q) = false, want true", key)
		}
	}
	for _, key := range []string{
		"PW_MYTEST",
		"PIPEWRIGHT",
		"SECRET_TOKEN",
		"VERSION",
		"MY_SECRET_VALUE",
		"_PRIVATE",
		"",
	} {
		if IsReservedRawName(key) {
			t.Fatalf("IsReservedRawName(%q) = true, want false", key)
		}
	}
}
