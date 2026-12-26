package query

import (
	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// switchExpr is $switch: {branches: [{case, then}, ...], default}. The
// first branch whose case is true gives the result; with no such branch
// the default does, and without a default the evaluation fails with code
// 40066, as MongoDB documents. The SQL translator always passes default:
// null.
type switchExpr struct {
	cases, thens []Expr
	dflt         Expr // nil when absent
}

func compileSwitch(arg bson.RawValue, cc *compileCtx) (Expr, error) {
	if arg.Type != bson.TypeEmbeddedDocument {
		return nil, exprErr(doc.CodeFailedToParse, "$switch requires an object as an argument, found: %s", typeName(arg.Type))
	}
	var e switchExpr
	sawBranches := false
	it := iterDoc(arg.Value)
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch name := string(f.name); name {
		case "branches":
			sawBranches = true
			if f.typ != bson.TypeArray {
				return nil, exprErr(doc.CodeFailedToParse, "$switch expected an array for 'branches', found: %s", typeName(f.typ))
			}
			for _, b := range arrayValues(f.val) {
				if b.Type != bson.TypeEmbeddedDocument {
					return nil, exprErr(doc.CodeFailedToParse, "$switch expected each branch to be an object, found: %s", typeName(b.Type))
				}
				var c, t Expr
				bit := iterDoc(b.Value)
				for bf, ok := bit.next(); ok; bf, ok = bit.next() {
					ex, err := compileExpr(bf.value(), cc)
					if err != nil {
						return nil, err
					}
					switch string(bf.name) {
					case "case":
						c = ex
					case "then":
						t = ex
					default:
						return nil, exprErr(doc.CodeFailedToParse, "$switch found an unknown argument to a branch: %s", bf.name)
					}
				}
				switch {
				case c == nil:
					return nil, exprErr(doc.CodeFailedToParse, "$switch requires each branch have a 'case' expression")
				case t == nil:
					return nil, exprErr(doc.CodeFailedToParse, "$switch requires each branch have a 'then' expression.")
				}
				e.cases = append(e.cases, c)
				e.thens = append(e.thens, t)
			}
		case "default":
			ex, err := compileExpr(f.value(), cc)
			if err != nil {
				return nil, err
			}
			e.dflt = ex
		default:
			return nil, exprErr(doc.CodeFailedToParse, "$switch found an unknown argument: %s", name)
		}
	}
	if it.bad {
		return nil, exprErr(doc.CodeBadValue, "malformed BSON document")
	}
	if !sawBranches || len(e.cases) == 0 {
		return nil, exprErr(doc.CodeFailedToParse, "$switch requires at least one branch.")
	}
	return e, nil
}

func (e switchExpr) eval(root bson.Raw) (bson.RawValue, error) {
	for i, c := range e.cases {
		v, err := c.eval(root)
		if err != nil {
			return bson.RawValue{}, err
		}
		if truthy(v) {
			return e.thens[i].eval(root)
		}
	}
	if e.dflt == nil {
		return bson.RawValue{}, exprErr(40066, "$switch could not find a matching branch for an input, and no default was specified.")
	}
	return e.dflt.eval(root)
}
