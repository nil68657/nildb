package tsstore

import (
	"slices"
)

// The window table (design 4.6): per window with unsealed head rows, the
// rows of each epoch, the time of the last write, whether a seal pass
// touched it before, and the entities with rows in it. Writers update it
// in their after-commit hooks; the sealer reads it to pick windows and
// clears what it sealed.

// sealable returns the windows a pass over c seals now, oldest first: a
// window whose end the watermark passed by the grace, a window idle for
// idleMS that ended before the watermark (the only rule for a window
// sealed before, which late rows dirtied), a window at or below the
// dropped-through mark (its rows are deleted, not sealed), and with
// includeOpen every window with head rows.
func (c *Collection) sealable(nowMS int64, includeOpen bool, graceMS, idleMS int64) []int64 {
	wm, x := c.wm.Load(), c.xmark.Load()
	c.wmu.Lock()
	defer c.wmu.Unlock()
	var out []int64
	for w, ws := range c.wins {
		if ws.rows() == 0 {
			continue
		}
		end := w + c.spanMS
		ok := includeOpen || end <= x ||
			!ws.sealed && wm >= end+graceMS ||
			nowMS-ws.lastWrite >= idleMS && end <= wm
		if ok {
			out = append(out, w)
		}
	}
	slices.Sort(out)
	return out
}

// beginSeal marks window w as sealed, and as possibly holding parts,
// before any of its parts commit, so a view that skips the part lookup of
// a fresh window (absorbedIn) never meets parts it did not look for.
func (c *Collection) beginSeal(w int64) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	ws := c.winLocked(w)
	ws.sealed, ws.mayParts = true, true
}

// finishWindow drops what a pass at epoch gen sealed (or deleted) in
// window w: the window table's rows of those epochs and the tail rows of
// every entity with rows there (design 4.6 step 6).
func (c *Collection) finishWindow(w int64, gen uint32) {
	c.sealSeq.Add(1)
	freed := 0
	c.wmu.Lock()
	ws := c.wins[w]
	if ws != nil {
		for g := range ws.gens {
			if g <= gen {
				delete(ws.gens, g)
			}
		}
		for e := range ws.ents {
			e.mu.Lock()
			keep := false
			if ew := e.wins[w]; ew != nil {
				keep = ew.dropThrough(gen)
				if !keep {
					delete(e.wins, w)
				}
			}
			freed += e.dropTailGensLocked(w, gen, keep)
			e.mu.Unlock()
			if !keep {
				delete(ws.ents, e)
			}
		}
	}
	c.wmu.Unlock()
	c.s.cache.grew(-freed)
}

// dropWindow forgets window w entirely (retention dropped its partition).
func (c *Collection) dropWindow(w int64) {
	c.sealSeq.Add(1)
	freed := 0
	c.wmu.Lock()
	if ws := c.wins[w]; ws != nil {
		for e := range ws.ents {
			e.mu.Lock()
			delete(e.wins, w)
			freed += e.dropTailWindowLocked(w)
			e.mu.Unlock()
		}
		delete(c.wins, w)
	}
	c.wmu.Unlock()
	c.s.cache.grew(-freed)
}

// noteMarker records that window w may have a delete marker in its head.
func (c *Collection) noteMarker(w int64) {
	c.wmu.Lock()
	c.noteMarkerLocked(w)
	c.wmu.Unlock()
}

// noteMarkerLocked is noteMarker for a caller that holds wmu.
func (c *Collection) noteMarkerLocked(w int64) {
	if c.markWins == nil {
		c.markWins = make(map[int64]struct{})
	}
	c.markWins[w] = struct{}{}
}

// mayHoldMarker reports whether a reader may find a delete marker in the
// head of window w.
func (c *Collection) mayHoldMarker(w int64) bool {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, ok := c.markWins[w]
	return ok
}

// headWindows returns the windows of the window table that hold rows.
func (c *Collection) headWindows() []int64 {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	var out []int64
	for w, ws := range c.wins {
		if ws.rows() > 0 {
			out = append(out, w)
		}
	}
	slices.Sort(out)
	return out
}
