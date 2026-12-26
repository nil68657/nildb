package tscmd

import (
	"strconv"
	"strings"
)

// info writes the "timeseries" INFO section (design 9.6): tsstore's
// counters, then the two TS.MRANGE admission counters this package keeps.
func (h *handlers) info(b *strings.Builder) {
	h.ts.Info(b)
	b.WriteString("ts_mrange_waits:")
	b.WriteString(strconv.FormatInt(h.adm.waits.Load(), 10))
	b.WriteString("\r\nts_mrange_unslotted:")
	b.WriteString(strconv.FormatInt(h.adm.unslotted.Load(), 10))
	b.WriteString("\r\n")
}
