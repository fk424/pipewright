// Package runneragent defines the framed protocol used by a Runner Agent.
// One JSON object is written per line so the transport can be SSH stdio now
// and a long-lived socket later without changing task semantics.
package runneragent

import "encoding/json"

type Frame struct {
	Type     string            `json:"type"`
	ID       string            `json:"id,omitempty"`
	Version  int               `json:"version,omitempty"`
	Command  []string          `json:"command,omitempty"`
	Dir      string            `json:"dir,omitempty"`
	Env      []string          `json:"env,omitempty"`
	Stream   string            `json:"stream,omitempty"`
	Data     string            `json:"data,omitempty"`
	ExitCode int               `json:"exitCode,omitempty"`
	Error    string            `json:"error,omitempty"`
}

const (
	Version = 1
	Hello   = "hello"
	Start   = "start"
	Log     = "log"
	Finish  = "finish"
	Cancel  = "cancel"
	Error   = "error"
)

func Encode(v any) ([]byte, error) { return json.Marshal(v) }
