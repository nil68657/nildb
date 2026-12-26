package sqlfront

import (
	"fmt"
	"strings"
	"testing"
)

// showToken renders a token as kind:text, with the unquoted value after
// "=" when it differs from the text.
func showToken(t token) string {
	kinds := map[tokKind]string{
		tokEOF: "eof", tokIllegal: "illegal", tokWord: "word", tokQuoted: "quoted",
		tokString: "string", tokBlob: "blob", tokInt: "int", tokReal: "real", tokPunct: "punct",
	}
	s := kinds[t.kind] + ":" + t.text
	if (t.kind == tokQuoted || t.kind == tokString) && t.val != t.text {
		s += "=" + t.val
	}
	if t.kind == tokWord && t.kw != kwNone {
		s += fmt.Sprintf("/kw%d", t.kw)
	}
	return s
}

func lexString(src string) string {
	var parts []string
	for _, t := range lex(src) {
		if t.kind == tokEOF {
			break
		}
		parts = append(parts, showToken(t))
	}
	return strings.Join(parts, " ")
}

func TestLexTokens(t *testing.T) {
	for _, c := range []struct{ src, want string }{
		{"", ""},
		{"SELECT a FROM t", "word:SELECT/kw1 word:a word:FROM/kw1 word:t"},
		{"select Year, count", "word:select/kw1 word:Year punct:, word:count"},
		{"key replace left like", "word:key/kw2 word:replace/kw2 word:left/kw3 word:like/kw3"},
		{"_a1$ b$c", "word:_a1$ word:b$c"},
		{"città naïve", "word:città word:naïve"},
		{`"a b" "x""y" [a b] ` + "`c``d`", `quoted:"a b"=a b quoted:"x""y"=x"y quoted:[a b]=a b quoted:` + "`c``d`=c`d"},
		{"'it''s' ''", "string:'it''s'=it's string:''="},
		{"12 1_000 0x1F 0X1_f 9223372036854775808", "int:12 int:1_000 int:0x1F int:0X1_f int:9223372036854775808"},
		{"1.5 .5 5. 1e3 1E+3 1e-3 1.e5 1e1_0", "real:1.5 real:.5 real:5. real:1e3 real:1E+3 real:1e-3 real:1.e5 real:1e1_0"},
		{"x'0a' X'' x'0'", "blob:x'0a' blob:X'' illegal:x'0'"},
		{"12abc 1__0 1_ 0x 1e", "illegal:12abc illegal:1__0 illegal:1_ illegal:0x illegal:1e"},
		{"a||b==c<=d<>e!=f>=g<<h>>i->j->>k", "word:a punct:|| word:b punct:== word:c punct:<= word:d punct:<> word:e punct:!= word:f punct:>= word:g punct:<< word:h punct:>> word:i punct:-> word:j punct:->> word:k"},
		{"( ) ; + - * / % = < > , & | ~ .", "punct:( punct:) punct:; punct:+ punct:- punct:* punct:/ punct:% punct:= punct:< punct:> punct:, punct:& punct:| punct:~ punct:."},
		{"? ?12 :x @y $z #w ! \x00", "illegal:? illegal:?12 illegal::x illegal:@y illegal:$z illegal:#w illegal:! illegal:\x00"},
		{"a -- comment\nb /* c */ c /* open", "word:a word:b word:c"},
		{"a--b", "word:a"},
		{"a-b", "word:a punct:- word:b"},
		{"'open", "illegal:'open"},
		{`"open`, `illegal:"open`},
		{"[open", "illegal:[open"},
		{"t.c t.5", "word:t punct:. word:c word:t real:.5"},
	} {
		if got := lexString(c.src); got != c.want {
			t.Errorf("lex(%q)\n got %s\nwant %s", c.src, got, c.want)
		}
	}
}

func TestLexPositions(t *testing.T) {
	src := "SELECT  \"a\" /* x */, 'b''c'\n-- d\nFROM [t]"
	toks := lex(src)
	want := []struct {
		text     string
		pos, end int
	}{
		{"SELECT", 0, 6}, {`"a"`, 8, 11}, {",", 19, 20}, {"'b''c'", 21, 27}, {"FROM", 33, 37}, {"[t]", 38, 41}, {"", 41, 41},
	}
	if len(toks) != len(want) {
		t.Fatalf("got %d tokens, want %d", len(toks), len(want))
	}
	for i, w := range want {
		g := toks[i]
		if g.text != w.text || g.pos != w.pos || g.end != w.end || src[g.pos:g.end] != g.text {
			t.Errorf("token %d: got %q [%d,%d), want %q [%d,%d)", i, g.text, g.pos, g.end, w.text, w.pos, w.end)
		}
	}
	if last := toks[len(toks)-1]; last.kind != tokEOF {
		t.Errorf("last token kind %d, want EOF", last.kind)
	}
}

func TestLexKeywordCase(t *testing.T) {
	for _, s := range []string{"select", "SELECT", "SeLeCt"} {
		tok := lex(s)[0]
		if !tok.isKw("SELECT") || tok.text != s {
			t.Errorf("%q: isKw(SELECT) false or text changed to %q", s, tok.text)
		}
	}
	// Only ASCII letters fold: a word with a non-ASCII letter is not a keyword.
	if tok := lex("selecté")[0]; tok.kw != kwNone {
		t.Errorf("selecté is a keyword")
	}
}

// TestKeywordTable checks the class counts measured on sqlite3 3.53.4:
// 58 reserved, 77 usable as any name, 12 usable as a name but not as a
// bare alias, 147 in all (https://www.sqlite.org/lang_keywords.html).
func TestKeywordTable(t *testing.T) {
	counts := map[kwClass]int{}
	for k, c := range keywords {
		if k != asciiUpper(k) {
			t.Errorf("keyword %q not upper case", k)
		}
		counts[c]++
	}
	if len(keywords) != 147 || counts[kwReserved] != 58 || counts[kwSoft] != 77 || counts[kwNoAlias] != 12 {
		t.Errorf("got %d keywords: %d reserved, %d soft, %d no-alias", len(keywords), counts[kwReserved], counts[kwSoft], counts[kwNoAlias])
	}
	for _, k := range []string{"YEAR", "MONTH", "COUNT", "DATE", "TIME", "VALUE", "TRUE", "FALSE", "ROWID", "IIF"} {
		if _, ok := keywords[k]; ok {
			t.Errorf("%s is listed as a keyword; SQLite reads it as a plain name", k)
		}
	}
}

func TestAsciiUpper(t *testing.T) {
	for in, want := range map[string]string{"": "", "abc": "ABC", "ABC": "ABC", "aBc_1$": "ABC_1$", "città": "CITTà"} {
		if got := asciiUpper(in); got != want {
			t.Errorf("asciiUpper(%q) = %q, want %q", in, got, want)
		}
	}
}
