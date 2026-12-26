package tscmd

import (
	"bytes"

	"github.com/nil68657/nildb/internal/tsstore"
)

// Label filters and label selection (design sections 9.3 and 5.8).
// tsstore parses the filter grammar and matches labels byte-exact
// (decision A15); this file turns its errors into replies and writes the
// labels a multi-key read reports.

// parseFilter parses FILTER expressions. Errors come back as replies:
// "TSDB: failed parsing labels" (N) for a bad expression and "TSDB:
// please provide at least one matcher" when no l=v or l=(...) is present.
func parseFilter(exprs [][]byte) ([]tsstore.Matcher, error) {
	m, err := tsstore.ParseFilter(exprs)
	if err != nil {
		return nil, &replyErr{r: storeErr(err)}
	}
	return m, nil
}

// labelSel is a multi-key read's label choice: WITHLABELS reports every
// label, SELECTED_LABELS the named ones, and neither an empty list.
type labelSel struct {
	all   bool
	names [][]byte // SELECTED_LABELS, in the order given
}

// node returns the labels of one series as the reply reports them. A
// selected name the series lacks reports nil (L6 F23). Names compare
// byte-exact, where RedisTimeSeries' source ignores ASCII case
// (provisional row P8).
func (s labelSel) node(labels []tsstore.Label) pairsNode {
	switch {
	case s.all:
		out := make(pairsNode, 0, 2*len(labels))
		for _, l := range labels {
			out = append(out, bulkNode(l.Name), bulkNode(l.Value))
		}
		return out
	case s.names != nil:
		out := make(pairsNode, 0, 2*len(s.names))
		for _, name := range s.names {
			var v node = nullNode{}
			for _, l := range labels {
				if bytes.Equal(l.Name, name) {
					v = bulkNode(l.Value)
					break
				}
			}
			out = append(out, bulkNode(name), v)
		}
		return out
	}
	return pairsNode{}
}

// labelValue returns the value of the label called name.
func labelValue(labels []tsstore.Label, name []byte) ([]byte, bool) {
	for _, l := range labels {
		if bytes.Equal(l.Name, name) {
			return l.Value, true
		}
	}
	return nil, false
}
