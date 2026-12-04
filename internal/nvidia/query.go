// Package nvidia owns bounded execution of the local NVIDIA CSV queries.
// Callers interpret metrics and execution readiness independently.
package nvidia

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"time"
)

const queryOutputLimit = 64 << 10

// Do not embed bytes.Buffer: its promoted ReadFrom would let io.Copy bypass Write.
type queryOutput struct{ buffer bytes.Buffer }

func (b *queryOutput) Write(p []byte) (int, error) {
	if len(p) > queryOutputLimit-b.buffer.Len() {
		return 0, fmt.Errorf("NVIDIA query output exceeds its bound")
	}
	return b.buffer.Write(p)
}

// Query runs one fixed-format query without a shell. No command output is
// reflected in errors; stderr is discarded rather than retained in memory.
func Query(ctx context.Context, query string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "nvidia-smi", query, "--format=csv,noheader,nounits")
	cmd.WaitDelay = 250 * time.Millisecond
	var out queryOutput
	cmd.Stdout = &out
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("NVIDIA query failed")
	}
	return out.buffer.Bytes(), nil
}
