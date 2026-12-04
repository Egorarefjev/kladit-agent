//go:build !linux

package metrics

import "context"

func readAMDGPUs(context.Context, string) []GPU { return []GPU{} }
