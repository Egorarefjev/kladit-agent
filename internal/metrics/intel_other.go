//go:build !linux

package metrics

import "context"

func IntelGPUs(context.Context, string) []GPU { return []GPU{} }
