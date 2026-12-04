//go:build !linux

package metrics

import "context"

func AMDGPUs(context.Context, string) []GPU { return []GPU{} }
