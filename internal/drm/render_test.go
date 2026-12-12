package drm

import "testing"

func TestRenderDeviceValidation(t *testing.T) {
	for _, tt := range []struct {
		name string
		rdev uint64
		want bool
	}{
		{"renderD128", 226<<8 | 128, true},
		{"renderD0128", 226<<8 | 128, true},
		{"renderD256", 226<<8 | 1<<20, true}, // Linux dev_t splits minor bits.
		{"renderD127", 226<<8 | 127, false},
		{"renderD128", 225<<8 | 128, false},
		{"renderD128", 226<<8 | 129, false},
		{"renderD128", 226<<8 | 128 | 1<<32, false}, // Extended major bits.
		{"renderD128", 226<<8 | 128 | 1<<20, false}, // Extended minor bits.
		{"card128", 226<<8 | 128, false},
		{"renderD+128", 226<<8 | 128, false},
		{"renderD128/other", 226<<8 | 128, false},
		{"renderD128\n", 226<<8 | 128, false},
		{"renderD4294967296", 226<<8 | 128, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := MatchesRenderDevice(tt.name, tt.rdev); got != tt.want {
				t.Fatalf("name=%q rdev=%x: got %t, want %t", tt.name, tt.rdev, got, tt.want)
			}
		})
	}
}
