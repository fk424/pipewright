package run

// SelectedEnvironmentParamKey is internal run metadata stored alongside params
// so that retries inherit the manual selection without changing the public DTO.
// It is never exposed as a user-supplied script parameter.
const SelectedEnvironmentParamKey = "__PIPEWRIGHT_SELECTED_ENVIRONMENT"
