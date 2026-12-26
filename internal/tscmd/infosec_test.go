package tscmd

import (
	"testing"
)

// INFO timeseries carries tsstore's fields and the two admission counters
// (design 9.6).
func TestInfoSection(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustOK(t, c, "TS.ADD", "k", 1, 1)
	for _, f := range []string{"ts_collections", "ts_entities", "ts_cache_bytes", "ts_cache_hits", "ts_cache_misses",
		"ts_tail_bytes", "ts_tail_evictions", "ts_windows_open", "ts_head_rows", "ts_watermark_lag_ms", "ts_seal_passes",
		"ts_seal_rows", "ts_seal_parts", "ts_seal_last_ms", "ts_late_rows", "ts_retention_partitions",
		"ts_sweeper_parts_deleted", "ts_mrange_waits", "ts_mrange_unslotted"} {
		infoField(t, c, "timeseries", f)
	}
	if v := infoField(t, c, "timeseries", "ts_entities"); v != "1" {
		t.Fatalf("ts_entities %s", v)
	}
	// The section also shows in INFO and INFO everything.
	for _, section := range []string{"everything", "all"} {
		if v := infoField(t, c, section, "ts_mrange_unslotted"); v != "0" {
			t.Fatalf("INFO %s: ts_mrange_unslotted %s", section, v)
		}
	}
}
