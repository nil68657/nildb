package tsstore

import (
	"github.com/nil68657/nildb/internal/tscodec"
)

// Tails (design 4.5). An entity's tail holds, per window with unsealed
// head rows, those rows in commit order, encoded with the chunk codecs:
// a list of items, each one tscodec.Appender segment of rows of one
// epoch, or one delete marker. A segment closes when it is full (A10),
// when the epoch changes and when a marker arrives, so a marker's place
// in the list says which rows it hides. Commit order equals (cmdseq, row)
// order for the rows of one entity: TS.* writers hold the key's lock,
// DOC.INSERT writers the entity's LockDoc stripe and DOC.DELETE the
// collection's exclusive lock, and each takes its cmdseq under that lock.
//
// The tail is a read cache of committed rows. It fills only in
// after-commit hooks, and no reader relies on it for durability.

type tailWin struct {
	items      []tailItem
	incomplete bool // rows of this window were evicted or never loaded
}

type tailItem struct {
	gen      uint32
	app      *tscodec.Appender // nil for a marker
	from, to int64             // marker
}

func (t *tailWin) bytes() int {
	n := 0
	for _, it := range t.items {
		if it.app != nil {
			n += it.app.Bytes() + 32
		} else {
			n += 32
		}
	}
	return n
}

// tailWinLocked returns e's tail window w, creating it. A window the
// entity has no unsealed rows in yet starts complete. The caller holds
// e.mu.
func (e *Entity) tailWinLocked(w int64) *tailWin {
	t := e.tail[w]
	if t == nil {
		t = &tailWin{}
		e.tail[w] = t
	}
	return t
}

// appendSampleLocked adds one committed sample to the tail and returns
// the bytes the tail grew by.
func (e *Entity) appendSampleLocked(w int64, gen uint32, ts int64, vals []tscodec.FieldValue, capBytes int) int {
	t := e.tailWinLocked(w)
	if t.incomplete {
		return 0
	}
	d := 0
	if n := len(t.items); n == 0 || t.items[n-1].app == nil || t.items[n-1].gen != gen || t.items[n-1].app.Full(capBytes) {
		t.items = append(t.items, tailItem{gen: gen, app: tscodec.NewAppender()})
		d += 32
	}
	it := &t.items[len(t.items)-1]
	before := it.app.Bytes()
	it.app.Add(ts, vals)
	d += it.app.Bytes() - before
	e.tailBytes += d
	return d
}

// appendMarkerLocked adds one committed delete marker to the tail.
func (e *Entity) appendMarkerLocked(w int64, gen uint32, from, to int64) int {
	t := e.tailWinLocked(w)
	if t.incomplete {
		return 0
	}
	t.items = append(t.items, tailItem{gen: gen, from: from, to: to})
	e.tailBytes += 32
	return 32
}

// dropTailLocked evicts every tail row of e, marking its windows
// incomplete, and returns the bytes freed.
func (e *Entity) dropTailLocked() int {
	freed := e.tailBytes
	for w, t := range e.tail {
		if !t.incomplete {
			t.incomplete = true
			e.incomplete++
		}
		t.items = nil
		e.tail[w] = t
	}
	e.tailBytes = 0
	return freed
}

// dropTailGensLocked removes the tail rows of window w with epochs up to
// gen (a seal absorbed them) and returns the bytes freed. When no row of
// the window is left unsealed (keep false), the window leaves the tail
// and its incompleteness with it.
func (e *Entity) dropTailGensLocked(w int64, gen uint32, keep bool) int {
	t := e.tail[w]
	if t == nil {
		return 0
	}
	before := t.bytes()
	out := t.items[:0]
	for _, it := range t.items {
		if it.gen > gen {
			out = append(out, it)
		}
	}
	clear(t.items[len(out):])
	t.items = out
	freed := before - t.bytes()
	if !keep {
		if t.incomplete {
			e.incomplete--
		}
		delete(e.tail, w)
		freed = before
	}
	e.tailBytes -= freed
	return freed
}

// dropTailWindowLocked removes window w from the tail entirely
// (retention).
func (e *Entity) dropTailWindowLocked(w int64) int {
	t := e.tail[w]
	if t == nil {
		return 0
	}
	freed := t.bytes()
	if t.incomplete {
		e.incomplete--
	}
	delete(e.tail, w)
	e.tailBytes -= freed
	return freed
}

// copyItem is one tail item decoded for a view.
type copyItem struct {
	gen      uint32
	blk      *tscodec.Block // nil for a marker
	from, to int64
}

// entCopy is what an OLTP view copied of one entity.
type entCopy struct {
	ok      bool // the tail was complete
	wins    map[int64][]copyItem
	hasLast bool
	lastTS  int64
	attrs   *Attrs
	floor   int64
}

// copyLocked decodes e's tail windows in [wlo, whi] for a view. ok is
// false when a window in range is incomplete.
func (e *Entity) copyLocked(wlo, whi int64, fields []uint32) (*entCopy, error) {
	cp := &entCopy{ok: true, hasLast: e.hasLast, lastTS: e.lastTS, attrs: e.Attrs.clone(), floor: e.Floor, wins: make(map[int64][]copyItem)}
	for w, t := range e.tail {
		if w < wlo || w > whi {
			continue
		}
		if t.incomplete {
			cp.ok = false
			return cp, nil
		}
		items := make([]copyItem, 0, len(t.items))
		for _, it := range t.items {
			if it.app == nil {
				items = append(items, copyItem{gen: it.gen, from: it.from, to: it.to})
				continue
			}
			b := new(tscodec.Block)
			if err := it.app.Decode(fields, b); err != nil {
				return nil, err
			}
			items = append(items, copyItem{gen: it.gen, blk: b})
		}
		cp.wins[w] = items
	}
	return cp, nil
}

// copyItemsToRows turns copied tail items into unsealed rows in commit
// order (design 3.5: the order of (cmdseq, row)).
func copyItemsToRows(items []copyItem, fields map[uint32]bool) []urow {
	n := 0
	for _, it := range items {
		if it.blk != nil {
			n += it.blk.N
		} else {
			n++
		}
	}
	rows := make([]urow, 0, n)
	for _, it := range items {
		if it.blk == nil {
			rows = append(rows, urow{ts: it.from, gen: it.gen, kind: tscodec.RowDelete, to: it.to})
			continue
		}
		b := it.blk
		for r := range b.N {
			vals := make([]tscodec.FieldValue, 0, len(b.Cols))
			for ci := range b.Cols {
				col := &b.Cols[ci]
				if !col.Has(r) || (fields != nil && !fields[col.Field]) {
					continue
				}
				vals = append(vals, tscodec.FieldValue{Field: col.Field, V: b.Value(ci, r)})
			}
			rows = append(rows, urow{ts: b.Time[r], gen: it.gen, kind: tscodec.RowSample, vals: vals})
		}
	}
	return rows
}
