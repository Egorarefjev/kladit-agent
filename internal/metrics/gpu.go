package metrics

type GPU struct {
	Driver             string  `json:"driver,omitempty"`
	IdentityKind       string  `json:"identity_kind,omitempty"`
	MemoryKind         string  `json:"memory_kind,omitempty"`
	UUID               string  `json:"uuid,omitempty"`
	Index              uint64  `json:"index"`
	Name               string  `json:"name"`
	UtilizationPercent *uint64 `json:"utilization_percent"`
	VRAMTotalBytes     *uint64 `json:"vram_total_bytes"`
	VRAMUsedBytes      *uint64 `json:"vram_used_bytes"`
	TemperatureCelsius *uint64 `json:"temperature_celsius"`
}
