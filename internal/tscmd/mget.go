package tscmd

import (
	"bytes"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.MGET [LATEST] [WITHLABELS | SELECTED_LABELS l ...] FILTER expr ...
//
// RESP2 replies [[key, labels, [ts, value]], ...] and RESP3 a map from key
// to [labels, [ts, value]]; a series with no sample reports []. Series
// come in label-index order of entity versions (design 5.8 step 5).

type mgetArgs struct {
	latest bool
	labels labelSel
	filter [][]byte
}

func parseMget(args [][]byte) (mgetArgs, error) {
	var a mgetArgs
	for i := 1; i < len(args); {
		switch {
		case kw(args[i], "LATEST"):
			a.latest = true
			i++
		case kw(args[i], "WITHLABELS"):
			if a.labels.names != nil {
				return a, fail(errLabelChoice)
			}
			a.labels.all = true
			i++
		case kw(args[i], "SELECTED_LABELS"):
			if a.labels.all {
				return a, fail(errLabelChoice)
			}
			j := i + 1
			for ; j < len(args) && !mrangeKeyword(args[j]); j++ {
				a.labels.names = append(a.labels.names, args[j])
			}
			if j == i+1 {
				return a, &replyErr{r: resp.ErrSyntax}
			}
			i = j
		case kw(args[i], "FILTER"):
			j := i + 1
			for ; j < len(args) && bytes.IndexByte(args[j], '=') >= 0; j++ {
				a.filter = append(a.filter, args[j])
			}
			if j == i+1 {
				return a, fail(errMissingFilter)
			}
			i = j
		default:
			return a, &replyErr{r: resp.ErrSyntax}
		}
	}
	if a.filter == nil {
		return a, fail(errMissingFilter)
	}
	return a, nil
}

// multiReader is the reader label queries go through: the transaction's
// inside EXEC, the live store otherwise.
func multiReader(c *command.Ctx) store.Reader {
	if c.InExec {
		return c.Reader()
	}
	return nil
}

// labelsOf returns e's labels as the command sees them.
func labelsOf(c *command.Ctx, e *tsstore.Entity) []tsstore.Label {
	if ov, ok := stateOverlay(c); ok {
		if oe := ov.ents[ovKey{e.Coll, e.Version}]; oe != nil && oe.attrs != nil {
			return oe.attrs.Labels
		}
	}
	if a := e.Attributes(); a != nil {
		return a.Labels
	}
	return nil
}

// stateOverlay returns c's transaction overlay without creating one.
func stateOverlay(c *command.Ctx) (*txnOverlay, bool) {
	if c.State == nil {
		return nil, false
	}
	ov, ok := c.State.Value(ovSlot{}).(*txnOverlay)
	return ov, ok
}

func (h *handlers) mget(c *command.Ctx, args [][]byte) resp.Reply {
	a, err := parseMget(args)
	if err != nil {
		return toReply(err)
	}
	f, err := parseFilter(a.filter)
	if err != nil {
		return toReply(err)
	}
	coll, err := h.readColl(c.DB)
	if err != nil {
		return toReply(err)
	}
	if coll == nil {
		return reply(protoNode{r2: arrNode{}, r3: mapNode{}})
	}
	refs, err := coll.Query(multiReader(c), c.DB, f, c.NowMS())
	if err != nil {
		return toReply(err)
	}
	var view *tsstore.View
	if c.InExec || a.latest {
		if view, err = readView(c, coll, tsstore.ReadOpts{}); err != nil {
			return toReply(err)
		}
		defer view.Close()
	}
	r2 := make(arrNode, 0, len(refs))
	r3 := make(mapNode, 0, 2*len(refs))
	for _, ref := range refs {
		s, err := lastSample(c, coll, ref.Entity, a.latest, view)
		if err != nil {
			return toReply(err)
		}
		labels := a.labels.node(labelsOf(c, ref.Entity))
		r2 = append(r2, arrNode{bulkNode(ref.Key), labels, s})
		r3 = append(r3, bulkNode(ref.Key), arrNode{labels, s})
	}
	return reply(protoNode{r2: r2, r3: r3})
}
