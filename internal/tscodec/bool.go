package tscodec

// EncBool layout: one bit per present row, LSB first, ceil(present/8)
// bytes. Bit j of byte k is the value of present row 8k+j.

// boolEnc encodes bools one at a time.
type boolEnc struct {
	n int
	b []byte
}

func (e *boolEnc) reset() {
	e.n = 0
	e.b = e.b[:0]
}

func (e *boolEnc) add(v bool) {
	if e.n%8 == 0 {
		e.b = append(e.b, 0)
	}
	if v {
		e.b[len(e.b)-1] |= 1 << (e.n % 8)
	}
	e.n++
}

func (e *boolEnc) size() int { return len(e.b) }

func (e *boolEnc) appendTo(dst []byte) []byte { return append(dst, e.b...) }

// checkBools reports whether src is the EncBool form of n values.
func checkBools(src []byte, n int) bool { return n >= 0 && len(src) == (n+7)/8 }

// boolAt returns value i of EncBool bytes src.
func boolAt(src []byte, i int) bool { return src[i>>3]&(1<<(i&7)) != 0 }
