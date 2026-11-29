// Package worker implements the opt-in Linux Docker worker.
package worker

import "io"

// Options holds local paths only. None can be supplied by an assignment.
type Options struct {
	PolicyPath   string
	ConfigPath   string
	TokenPath    string
	StatePath    string
	DockerSocket string
	Version      string
	Maintenance  bool
	Drain        bool
	Resume       bool
	Check        bool
	Log          io.Writer
}
