package tscmd

import (
	"github.com/nil68657/nildb/internal/resp"
)

// Replies differ by protocol in three places (design section 9.3): a
// sample value is a simple string in RESP2 and a double in RESP3, labels
// are [[name, value], ...] in RESP2 and a map in RESP3, and the multi-key
// reads are arrays of entries in RESP2 and maps keyed by name in RESP3.
// A handler builds a tree of nodes and returns it through reply, whose
// stream picks the shape for the protocol the reply is written in, so a
// reply queued in EXEC follows the connection's protocol too.

// node is one element of a reply tree.
type node interface{ emit(w *resp.Writer) }

type (
	intNode    int64
	bulkNode   []byte // a bulk string; nil writes an empty string
	strNode    string // a bulk string
	statusNode string
	nullNode   struct{}
	valueNode  float64 // a sample value
	arrNode    []node
	setNode    []node // a set in RESP3, an array in RESP2
	mapNode    []node // keys and values alternate; a flat array in RESP2
	pairsNode  []node // names and values alternate; [[n, v], ...] in RESP2
	protoNode  struct{ r2, r3 node }
)

func (n intNode) emit(w *resp.Writer)    { w.Int(int64(n)) }
func (n bulkNode) emit(w *resp.Writer)   { w.Bulk(n) }
func (n strNode) emit(w *resp.Writer)    { w.Str(string(n)) }
func (n statusNode) emit(w *resp.Writer) { w.Status(string(n)) }
func (nullNode) emit(w *resp.Writer)     { w.Null() }

// emit writes a value as FormatDouble's simple string in RESP2 and as a
// RESP3 double.
func (n valueNode) emit(w *resp.Writer) {
	if w.Proto() == 3 {
		w.Double(float64(n))
		return
	}
	var buf [40]byte
	w.Status(string(appendDouble(buf[:0], float64(n))))
}

func (n arrNode) emit(w *resp.Writer) {
	w.ArrayHeader(len(n))
	for _, c := range n {
		c.emit(w)
	}
}

func (n setNode) emit(w *resp.Writer) {
	w.SetHeader(len(n))
	for _, c := range n {
		c.emit(w)
	}
}

func (n mapNode) emit(w *resp.Writer) {
	w.MapHeader(len(n) / 2)
	for _, c := range n {
		c.emit(w)
	}
}

func (n pairsNode) emit(w *resp.Writer) {
	if w.Proto() == 3 {
		mapNode(n).emit(w)
		return
	}
	w.ArrayHeader(len(n) / 2)
	for i := 0; i+1 < len(n); i += 2 {
		w.ArrayHeader(2)
		n[i].emit(w)
		n[i+1].emit(w)
	}
}

func (n protoNode) emit(w *resp.Writer) {
	if w.Proto() == 3 {
		n.r3.emit(w)
		return
	}
	n.r2.emit(w)
}

// rows are samples, or aggregated buckets, in reply order: row i is ts[i]
// followed by width values starting at v[i*width].
type rows struct {
	ts    []int64
	v     []float64
	width int
}

func (r *rows) len() int { return len(r.ts) }

func (r *rows) add(ts int64, vals ...float64) {
	r.ts = append(r.ts, ts)
	r.v = append(r.v, vals...)
}

// emit writes [[ts, v1, ...], ...].
func (r *rows) emit(w *resp.Writer) {
	w.ArrayHeader(len(r.ts))
	for i, ts := range r.ts {
		w.ArrayHeader(1 + r.width)
		w.Int(ts)
		for _, v := range r.v[i*r.width : (i+1)*r.width] {
			valueNode(v).emit(w)
		}
	}
}

// sampleNode is TS.GET's [ts, value], or [] for a series with no sample.
type sampleNode struct {
	ts  int64
	v   float64
	has bool
}

func (n sampleNode) emit(w *resp.Writer) {
	if !n.has {
		w.ArrayHeader(0)
		return
	}
	w.ArrayHeader(2)
	w.Int(n.ts)
	valueNode(n.v).emit(w)
}

// reply returns n as a reply that is encoded when the connection writes
// it. Every value in n must already be read: the stream runs after the
// handler has returned and released its view.
func reply(n node) resp.Reply {
	return resp.Stream(func(w *resp.Writer) { n.emit(w) })
}
