package json

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

func writeValue(v Value) string { return writeValueSized(v, 0) }

// writeValueSized is writeValue with the text's likely length, when the caller knows it: the
// buffer is then allocated once instead of grown to size.
func writeValueSized(v Value, sizeHint int) string {
	var b strings.Builder
	b.Grow(sizeHint)
	appendValue(&b, v)
	return b.String()
}

func appendValue(b *strings.Builder, v Value) {
	switch t := v.(type) {
	case StringValue:
		appendString(b, t.V)
	case NumberValue:
		b.WriteString(strconv.FormatFloat(t.V, 'g', -1, 64))
	case IntValue:
		b.WriteString(strconv.FormatInt(t.V, 10))
	case BoolValue:
		if t.V {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case NullValue:
		b.WriteString("null")
	case ArrayValue:
		b.WriteByte('[')
		for i, e := range t.Elements {
			if i > 0 {
				b.WriteByte(',')
			}
			appendValue(b, e)
		}
		b.WriteByte(']')
	case ObjectValue:
		b.WriteByte('{')
		for i, k := range t.Keys {
			if i > 0 {
				b.WriteByte(',')
			}
			appendString(b, k)
			b.WriteByte(':')
			appendValue(b, t.Fields[k])
		}
		b.WriteByte('}')
	}
}

func appendString(b *strings.Builder, s string) {
	b.WriteByte('"')
	// Printable ASCII other than the quote and the backslash is written as it stands, a run at a
	// time: most of most documents. Anything else goes a character at a time, as before.
	run := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c >= 0x20 && c < utf8.RuneSelf && c != '"' && c != '\\' {
			i++
			continue
		}
		b.WriteString(s[run:i])
		if c >= utf8.RuneSelf {
			// Invalid UTF-8 becomes U+FFFD, one per bad byte, as ranging over the string gives.
			r, size := utf8.DecodeRuneInString(s[i:])
			b.WriteRune(r)
			i += size
			run = i
			continue
		}
		switch c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteString(fmt.Sprintf(`\u%04x`, c))
		}
		i++
		run = i
	}
	b.WriteString(s[run:])
	b.WriteByte('"')
}
