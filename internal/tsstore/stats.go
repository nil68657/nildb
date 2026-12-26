package tsstore

import (
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// counters feed INFO timeseries.
type counters struct {
	sealPasses          atomic.Int64
	sealRows            atomic.Int64
	sealParts           atomic.Int64
	sealLastMS          atomic.Int64
	sealPeakBytes       atomic.Int64 // bytes the last pass held for one window or range
	sealSubpasses       atomic.Int64 // head reads of windows the budget split
	lateRows            atomic.Int64
	retentionPartitions atomic.Int64
	sweeperParts        atomic.Int64
}

// CollStats is NIL.TSADMIN STATS and DOC.STATS's timeseries sub-document.
type CollStats struct {
	Epoch                                                         uint32
	Entities, WindowsOpen, SealableWindows, Partitions            int
	HeadRows, TailBytes, Parts, HeaderBytes, BodyBytes, Watermark int64
}

// Stats reads parts, header and body bytes and partitions through r (a
// snapshot) and takes the epoch, entity, window, head-row, tail and
// watermark counts from memory. Byte counts are value bytes. Watermark is
// the largest ingested time in ms, 0 when nothing was ingested.
func (c *Collection) Stats(r store.Reader) (CollStats, error) {
	if r == nil {
		r = c.s.st
	}
	st := CollStats{Epoch: c.epoch.Load()}
	ents := c.entities()
	st.Entities = len(ents)
	for _, e := range ents {
		e.mu.Lock()
		st.TailBytes += int64(e.tailBytes)
		e.mu.Unlock()
	}
	c.wmu.Lock()
	for _, ws := range c.wins {
		if n := ws.rows(); n > 0 {
			st.WindowsOpen++
			st.HeadRows += n
		}
	}
	c.wmu.Unlock()
	k := c.s.knobs()
	st.SealableWindows = len(c.sealable(c.s.now().UnixMilli(), false, k.TSSealGrace.Milliseconds(), k.TSSealIdle.Milliseconds()))
	if wm := c.wm.Load(); wm > minTime {
		st.Watermark = wm
	}
	lo, hi := tagBounds(c.id, layout.TSChunk)
	it := r.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	var lastPart int64
	havePart := false
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, p, kind, _, _, _, ok := layout.SplitTSChunkKey(it.Key())
		if !ok {
			continue
		}
		if !havePart || p != lastPart {
			st.Partitions++
			lastPart, havePart = p, true
		}
		if kind == layout.ChunkHeader {
			st.Parts++
			st.HeaderBytes += int64(len(it.Value()))
		} else {
			st.BodyBytes += int64(len(it.Value()))
		}
	}
	return st, it.Err()
}

// tagBounds returns [lo, hi) of the collection's keys with record tag tag.
func tagBounds(coll uint32, tag byte) (lo, hi []byte) {
	lo = append(binary.BigEndian.AppendUint32(nil, coll), tag)
	hi = append(binary.BigEndian.AppendUint32(nil, coll), tag+1)
	return lo, hi
}

// Info writes the INFO timeseries body. tscmd adds the TS.MRANGE
// admission lines (ts_mrange_waits, ts_mrange_unslotted).
func (s *Store) Info(b *strings.Builder) {
	colls := s.collections()
	var entities, windows, headRows int64
	newest := minTime
	for _, c := range colls {
		c.emu.RLock()
		entities += int64(len(c.byVersion))
		c.emu.RUnlock()
		c.wmu.Lock()
		for _, ws := range c.wins {
			if n := ws.rows(); n > 0 {
				windows++
				headRows += n
			}
		}
		c.wmu.Unlock()
		newest = max(newest, c.wm.Load())
	}
	var lag int64
	if newest > minTime {
		lag = max(s.now().UnixMilli()-newest, 0)
	}
	for _, f := range []struct {
		name string
		v    int64
	}{
		{"ts_collections", int64(len(colls))},
		{"ts_entities", entities},
		{"ts_cache_bytes", s.cache.bytes.Load()},
		{"ts_cache_hits", s.cache.hits.Load()},
		{"ts_cache_misses", s.cache.misses.Load()},
		{"ts_tail_bytes", s.cache.tail.Load()},
		{"ts_tail_evictions", s.cache.evictions.Load()},
		{"ts_windows_open", windows},
		{"ts_head_rows", headRows},
		{"ts_watermark_lag_ms", lag},
		{"ts_seal_passes", s.stats.sealPasses.Load()},
		{"ts_seal_rows", s.stats.sealRows.Load()},
		{"ts_seal_parts", s.stats.sealParts.Load()},
		{"ts_seal_last_ms", s.stats.sealLastMS.Load()},
		{"ts_seal_peak_bytes", s.stats.sealPeakBytes.Load()},
		{"ts_seal_subpasses", s.stats.sealSubpasses.Load()},
		{"ts_late_rows", s.stats.lateRows.Load()},
		{"ts_retention_partitions", s.stats.retentionPartitions.Load()},
		{"ts_sweeper_parts_deleted", s.stats.sweeperParts.Load()},
	} {
		fmt.Fprintf(b, "%s:%d\r\n", f.name, f.v)
	}
}
