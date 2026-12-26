package query

import (
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
)

// Index against rowscan (design section 7.1). cmd/tsbench W5 measured these
// on RocksDB on 2026-10-21 (the W6.1 benchmark run, results in
// bench/results/2026-10-20-rocksdb.md), over 200,000 flushed documents with
// an index on a field half of them match, each the median of 5 runs on the
// OLTP read path: a rowscan read 200,000 documents in 51.2 ms, DOC.FIND HINT
// fetched 100,000 matches through the index in 109.0 ms, and a covered
// $count read 100,000 index entries in 28.3 ms. They replace L1's 1470,
// 405 and 280 ns. The other engines' W5 numbers are in their results
// files; the constants stay RocksDB's.
const (
	costIndexFetchNS = 1090 // per matched document, index then MultiGet
	costRowscanNS    = 256  // per document scanned
	costCoveredNS    = 283  // per index entry, no fetch
)

// costMinDocs is the smallest collection the check acts on. Below it the
// slower plan costs at most 10,000 × 1.09 µs = 10.9 ms, and the estimate
// rests on a handful of 4 KiB blocks or B+ tree leaves, so its share is
// too coarse to act on.
const costMinDocs = 10_000

// costCheck returns a rowscan in place of sp when sp reads a btree index
// for so many documents that the rowscan is cheaper: est × 1090 ns against
// total × 256 ns, which turns at a selectivity of about 23%. The check is
// skipped for a covered plan, a hinted index, the _id index (its ranges are
// already a rowscan of part of the collection), an index that provides the
// order a $sort or a streaming $group needs (keepOrder), and an estimate
// that fell back to the document count because ApproxSizes reported 0
// (data still in memtables, design A27). The rowscan applies the filter to
// every row; it provides sort only when sort is on _id.
func (e *Engine) costCheck(coll *catalog.Collection, sp *srcPlan, sort doc.SortSpec, keepOrder bool, o Options) *srcPlan {
	c := sp.cand
	switch {
	case !o.allows(rewriteCost), c == nil, c.ix == nil, sp.hinted, sp.covered, keepOrder, !sp.sized:
		return sp
	case sp.total < costMinDocs, sp.est*costIndexFetchNS <= sp.total*costRowscanNS:
		return sp
	}
	ok, rev := sortOrder(idKeys, nil, false, sort)
	return e.rowscan(coll, ok, rev, o)
}
