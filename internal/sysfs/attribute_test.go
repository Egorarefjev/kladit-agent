package sysfs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadAttributeBoundariesAndFailures(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "attribute")
	for _, tt := range []struct{ name, content, want string }{
		{"trim", " \t0x8086\n", "0x8086"},
		{"empty", "", ""},
		{"at limit", strings.Repeat("x", 4096), strings.Repeat("x", 4096)},
		{"over limit", strings.Repeat("x", 4097), ""},
		{"limit before trimming", strings.Repeat(" ", 4096) + "x", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tt.content), 0600); err != nil {
				t.Fatal(err)
			}
			if got := ReadAttribute(path); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
	for _, path := range []string{root, filepath.Join(root, "missing")} {
		if got := ReadAttribute(path); got != "" {
			t.Fatalf("failed read returned %q", got)
		}
	}
}
