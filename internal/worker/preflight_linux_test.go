package worker

import "testing"

func TestDiskSpaceThreshold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		available uint64
		blockSize int64
		minimum   uint64
		want      bool
	}{
		{"exact GiB", 1 << 18, 4096, 1 << 30, true},
		{"one block short", (1 << 18) - 1, 4096, 1 << 30, false},
		{"partial block short", 1 << 18, 4096, (1 << 30) + 1, false},
		{"partial block rounded up", (1 << 18) + 1, 4096, (1 << 30) + 1, true},
		{"invalid block size", 1 << 18, 0, 1 << 30, false},
		{"negative block size", 1 << 18, -1, 1 << 30, false},
		{"large capacity without multiplication overflow", ^uint64(0), 4096, 1 << 30, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := enoughDiskSpace(tc.available, tc.blockSize, tc.minimum); got != tc.want {
				t.Fatalf("available blocks %d, block size %d, minimum bytes %d: got %v; want %v", tc.available, tc.blockSize, tc.minimum, got, tc.want)
			}
		})
	}
}
