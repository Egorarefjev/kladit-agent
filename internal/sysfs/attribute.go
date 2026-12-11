// Package sysfs reads bounded text attributes from Linux sysfs.
package sysfs

import (
	"io"
	"os"
	"strings"
)

// ReadAttribute returns trimmed text, or an empty string on open/read failure
// or when the attribute exceeds 4096 bytes. Never return a truncated prefix.
func ReadAttribute(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 {
		return ""
	}
	return strings.TrimSpace(string(data))
}
