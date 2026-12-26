package sqlfront

// tokKind is the lexical class of a token.
type tokKind uint8

const (
	tokEOF     tokKind = iota
	tokIllegal         // bytes SQLite does not tokenize, an unterminated quote, a parameter
	tokWord            // an identifier or a keyword
	tokQuoted          // "x", [x] or `x`: always an identifier
	tokString          // 'x'
	tokBlob            // X'0A'
	tokInt             // 12, 0x1F, 1_000
	tokReal            // 1.5, .5, 1e3
	tokPunct           // operators and punctuation
)

// kwClass says where SQLite lets a keyword stand for a name. The classes
// were measured on sqlite3 3.53.4 by trying each of the 147 keywords after
// AS, as an alias without AS, as a column and as a function name.
type kwClass uint8

const (
	kwNone     kwClass = iota // not a keyword
	kwReserved                // never a name
	kwSoft                    // a name wherever a name fits, an alias without AS included
	kwNoAlias                 // a name after AS and as a table, column or function name, never an alias without AS
)

type token struct {
	kind  tokKind
	pos   int    // byte offset of the first byte
	end   int    // byte offset after the last byte
	text  string // the source bytes
	val   string // tokWord: the text in ASCII upper case; tokQuoted, tokString: the unquoted value
	kw    kwClass
	quote byte // tokQuoted, tokString: the opening quote character
}

// isKw reports whether t is the keyword kw, given in upper case.
func (t token) isKw(kw string) bool {
	return t.kind == tokWord && t.kw != kwNone && t.val == kw
}

// isWord reports whether t is the bare word w, given in upper case, that
// is not a keyword (TRUE, FALSE).
func (t token) isWord(w string) bool {
	return t.kind == tokWord && t.kw == kwNone && t.val == w
}

func (t token) isPunct(s string) bool {
	return t.kind == tokPunct && t.text == s
}

// isName reports whether t can be a table, column or function name, or
// the name after AS.
func (t token) isName() bool {
	switch t.kind {
	case tokQuoted:
		return true
	case tokWord:
		return t.kw != kwReserved
	}
	return false
}

// isBareAlias reports whether t can be an alias written without AS:
// SELECT a year, FROM orders o, SELECT a 'my alias'.
func (t token) isBareAlias() bool {
	switch t.kind {
	case tokQuoted, tokString:
		return true
	case tokWord:
		return t.kw == kwNone || t.kw == kwSoft
	}
	return false
}

// startsSelect reports whether t opens a SELECT inside parentheses, which
// makes the parenthesised text a subquery.
func (t token) startsSelect() bool {
	return t.isKw("SELECT") || t.isKw("WITH") || t.isKw("VALUES")
}

// keywords maps every SQLite keyword (https://www.sqlite.org/lang_keywords.html)
// to its class.
var keywords = func() map[string]kwClass {
	m := map[string]kwClass{}
	for _, k := range []string{
		"ADD", "ALL", "ALTER", "AND", "AS", "AUTOINCREMENT", "BETWEEN", "CASE",
		"CHECK", "COLLATE", "COMMIT", "CONSTRAINT", "CREATE", "DEFAULT",
		"DEFERRABLE", "DELETE", "DISTINCT", "DROP", "ELSE", "ESCAPE", "EXCEPT",
		"EXISTS", "FOREIGN", "FROM", "GROUP", "HAVING", "IN", "INDEX", "INSERT",
		"INTERSECT", "INTO", "IS", "ISNULL", "JOIN", "LIMIT", "NOT", "NOTHING",
		"NOTNULL", "NULL", "ON", "OR", "ORDER", "PRIMARY", "REFERENCES",
		"RETURNING", "SELECT", "SET", "TABLE", "THEN", "TO", "TRANSACTION",
		"UNION", "UNIQUE", "UPDATE", "USING", "VALUES", "WHEN", "WHERE",
	} {
		m[k] = kwReserved
	}
	for _, k := range []string{
		"ABORT", "ACTION", "AFTER", "ALWAYS", "ANALYZE", "ASC", "ATTACH",
		"BEFORE", "BEGIN", "BY", "CASCADE", "CAST", "COLUMN", "CONFLICT",
		"CURRENT", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
		"DATABASE", "DEFERRED", "DESC", "DETACH", "DO", "EACH", "END", "EXCLUDE",
		"EXCLUSIVE", "EXPLAIN", "FAIL", "FILTER", "FIRST", "FOLLOWING", "FOR",
		"GENERATED", "GROUPS", "IF", "IGNORE", "IMMEDIATE", "INITIALLY",
		"INSTEAD", "KEY", "LAST", "MATERIALIZED", "NO", "NULLS", "OF", "OFFSET",
		"OTHERS", "OVER", "PARTITION", "PLAN", "PRAGMA", "PRECEDING", "QUERY",
		"RAISE", "RANGE", "RECURSIVE", "REINDEX", "RELEASE", "RENAME", "REPLACE",
		"RESTRICT", "ROLLBACK", "ROW", "ROWS", "SAVEPOINT", "TEMP", "TEMPORARY",
		"TIES", "TRIGGER", "UNBOUNDED", "VACUUM", "VIEW", "VIRTUAL", "WINDOW",
		"WITH", "WITHOUT",
	} {
		m[k] = kwSoft
	}
	for _, k := range []string{
		"CROSS", "FULL", "INDEXED", "INNER", "LEFT", "NATURAL", "OUTER", "RIGHT",
		"GLOB", "LIKE", "MATCH", "REGEXP",
	} {
		m[k] = kwNoAlias
	}
	return m
}()

// joinWords are the keywords that may open a join before JOIN.
var joinWords = map[string]bool{
	"CROSS": true, "FULL": true, "INNER": true, "LEFT": true,
	"NATURAL": true, "OUTER": true, "RIGHT": true,
}

func (t token) isJoinWord() bool {
	return t.kind == tokWord && t.kw == kwNoAlias && joinWords[t.val]
}
