package sqlfront

import "strings"

// lex splits src into tokens, ending with one tokEOF whose pos is
// len(src). It never fails: bytes SQLite would not tokenize become a
// tokIllegal token, and the parser reports a syntax error if it reaches
// one. Whitespace is SQLite's (space, \t, \n, \f, \r); comments are
// "--" to the end of the line and "/* */", where an unterminated block
// comment runs to the end of the input as it does in SQLite.
func lex(src string) []token {
	var toks []token
	i := 0
	for {
		i = skipSpace(src, i)
		if i >= len(src) {
			return append(toks, token{kind: tokEOF, pos: len(src), end: len(src)})
		}
		t := scan(src, i)
		toks = append(toks, t)
		i = t.end
	}
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\f' || c == '\r'
}

func skipSpace(src string, i int) int {
	for i < len(src) {
		switch {
		case isSpace(src[i]):
			i++
		case strings.HasPrefix(src[i:], "--"):
			j := strings.IndexByte(src[i:], '\n')
			if j < 0 {
				return len(src)
			}
			i += j + 1
		case strings.HasPrefix(src[i:], "/*"):
			j := strings.Index(src[i+2:], "*/")
			if j < 0 {
				return len(src)
			}
			i += 2 + j + 2
		default:
			return i
		}
	}
	return i
}

// Identifiers follow SQLite's tokenizer: a letter, '_' or any byte from
// 0x80 starts one, and digits and '$' may follow.
func isIdentStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= 0x80
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || isDigit(c) || c == '$'
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func isHex(c byte) bool {
	return isDigit(c) || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

// at returns src[i], or 0 past the end.
func at(src string, i int) byte {
	if i < len(src) {
		return src[i]
	}
	return 0
}

// asciiUpper upper-cases ASCII letters only, as SQLite's keyword match does.
func asciiUpper(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'a' && c <= 'z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] >= 'a' && b[j] <= 'z' {
					b[j] -= 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

func scan(src string, i int) token {
	c := src[i]
	switch {
	case c == '\'':
		return scanQuoted(src, i, '\'', tokString)
	case c == '"' || c == '`':
		return scanQuoted(src, i, c, tokQuoted)
	case c == '[':
		j := strings.IndexByte(src[i+1:], ']')
		if j < 0 {
			return illegal(src, i, len(src))
		}
		end := i + 1 + j + 1
		return token{kind: tokQuoted, pos: i, end: end, text: src[i:end], val: src[i+1 : end-1], quote: '['}
	case (c == 'x' || c == 'X') && at(src, i+1) == '\'':
		return scanBlob(src, i)
	case isIdentStart(c):
		j := i + 1
		for j < len(src) && isIdentChar(src[j]) {
			j++
		}
		text := src[i:j]
		up := asciiUpper(text)
		return token{kind: tokWord, pos: i, end: j, text: text, val: up, kw: keywords[up]}
	case isDigit(c) || c == '.' && isDigit(at(src, i+1)):
		return scanNumber(src, i)
	}
	return scanPunct(src, i)
}

func illegal(src string, pos, end int) token {
	return token{kind: tokIllegal, pos: pos, end: end, text: src[pos:end]}
}

// scanQuoted reads a token quoted with q in which a doubled q stands for
// one q.
func scanQuoted(src string, i int, q byte, kind tokKind) token {
	var b strings.Builder
	j := i + 1
	for j < len(src) {
		if src[j] == q {
			if at(src, j+1) == q {
				b.WriteByte(q)
				j += 2
				continue
			}
			return token{kind: kind, pos: i, end: j + 1, text: src[i : j+1], val: b.String(), quote: q}
		}
		b.WriteByte(src[j])
		j++
	}
	return illegal(src, i, len(src))
}

// scanBlob reads X'...', which SQLite accepts only with an even number of
// hex digits.
func scanBlob(src string, i int) token {
	j := i + 2
	for j < len(src) && isHex(src[j]) {
		j++
	}
	if at(src, j) != '\'' || (j-i-2)%2 != 0 {
		for j < len(src) && src[j] != '\'' {
			j++
		}
		if j < len(src) {
			j++
		}
		return illegal(src, i, j)
	}
	return token{kind: tokBlob, pos: i, end: j + 1, text: src[i : j+1]}
}

// scanDigits advances over digits accepted by ok, and over '_' separators
// that sit between two such digits (SQLite 3.46 and later).
func scanDigits(src string, i int, ok func(byte) bool) int {
	for i < len(src) {
		c := src[i]
		if ok(c) || c == '_' && i > 0 && ok(src[i-1]) && ok(at(src, i+1)) {
			i++
			continue
		}
		break
	}
	return i
}

// scanNumber reads an integer, a real or a 0x hex integer. A number
// followed by identifier characters (12abc, 1__0) is one illegal token, as
// in SQLite.
func scanNumber(src string, i int) token {
	start := i
	kind := tokInt
	if src[i] == '0' && (at(src, i+1) == 'x' || at(src, i+1) == 'X') && isHex(at(src, i+2)) {
		i = scanDigits(src, i+2, isHex)
	} else {
		i = scanDigits(src, i, isDigit)
		if at(src, i) == '.' {
			kind = tokReal
			i = scanDigits(src, i+1, isDigit)
		}
		if e := at(src, i); (e == 'e' || e == 'E') &&
			(isDigit(at(src, i+1)) || (at(src, i+1) == '+' || at(src, i+1) == '-') && isDigit(at(src, i+2))) {
			kind = tokReal
			i = scanDigits(src, i+2, isDigit)
		}
	}
	if i < len(src) && isIdentChar(src[i]) {
		for i < len(src) && isIdentChar(src[i]) {
			i++
		}
		return illegal(src, start, i)
	}
	return token{kind: kind, pos: start, end: i, text: src[start:i]}
}

// puncts lists the multi-byte operators longest first, then the single
// bytes SQLite tokenizes as operators. The parser accepts only some of them
// and reports a syntax error on the rest (<<, &, ->, ...).
var puncts = []string{
	"->>", "||", "==", "<=", "<>", "<<", ">=", ">>", "!=", "->",
	"(", ")", ";", "+", "-", "*", "/", "%", "=", "<", ">", ",", "&", "|", "~", ".",
}

func scanPunct(src string, i int) token {
	for _, p := range puncts {
		if strings.HasPrefix(src[i:], p) {
			return token{kind: tokPunct, pos: i, end: i + len(p), text: p}
		}
	}
	// Parameters (?1, :name, @name, $name) and stray bytes. A parameter
	// keeps its name in the token so the error quotes all of it.
	j := i + 1
	switch src[i] {
	case '?':
		for j < len(src) && isDigit(src[j]) {
			j++
		}
	case ':', '@', '$', '#':
		for j < len(src) && isIdentChar(src[j]) {
			j++
		}
	}
	return illegal(src, i, j)
}
