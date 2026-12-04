package nvidia

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestQueryBoundsAndFailures(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
[ "$#" -eq 2 ] && [ "$1" = '--query-gpu=uuid' ] && [ "$2" = '--format=csv,noheader,nounits' ] || exit 2
case "$NVIDIA_TEST_MODE" in
    output) exec /usr/bin/head -c "$NVIDIA_TEST_BYTES" /dev/zero ;;
    stderr) printf 'private-canary' >&2; exit 1 ;;
    wait) exec /bin/sleep 30 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	for _, size := range []int{0, queryOutputLimit, queryOutputLimit + 1} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Setenv("NVIDIA_TEST_MODE", "output")
			t.Setenv("NVIDIA_TEST_BYTES", strconv.Itoa(size))
			out, err := Query(context.Background(), "--query-gpu=uuid")
			if size <= queryOutputLimit {
				if err != nil || len(out) != size {
					t.Fatalf("Query returned %d bytes, %v; want %d bytes", len(out), err, size)
				}
			} else if err == nil || out != nil {
				t.Fatal("oversized query returned a usable prefix")
			}
		})
	}
	t.Setenv("NVIDIA_TEST_MODE", "stderr")
	if out, err := Query(context.Background(), "--query-gpu=uuid"); err == nil || out != nil || strings.Contains(err.Error(), "private-canary") {
		t.Fatal("failed command returned output or reflected stderr", err)
	}
	t.Setenv("NVIDIA_TEST_MODE", "wait")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if out, err := Query(ctx, "--query-gpu=uuid"); !errors.Is(err, context.DeadlineExceeded) || out != nil {
		t.Fatal("query lost the caller deadline", err)
	}
	if out, err := Query(context.Background(), "--query-gpu=uuid"); !errors.Is(err, context.DeadlineExceeded) || out != nil {
		t.Fatal("query did not enforce its own deadline", err)
	}
	t.Setenv("PATH", t.TempDir())
	if out, err := Query(context.Background(), "--query-gpu=uuid"); err == nil || out != nil {
		t.Fatal("missing command returned data")
	}
}
