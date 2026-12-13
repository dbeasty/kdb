package json

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// appendStringReference is the writer as it was: one character at a time.
func appendStringReference(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, c := range s {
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
			if c < 0x20 {
				b.WriteString(fmt.Sprintf(`\u%04x`, c))
			} else {
				b.WriteRune(c)
			}
		}
	}
	b.WriteByte('"')
}

// randomText draws from everything the writer treats specially: plain ASCII, the two escaped
// printables, control characters, DEL, multi-byte characters, and bytes that are not UTF-8.
func randomText(rng *rand.Rand) string {
	pieces := []string{"a", "field", " ", `"`, `\`, "/", "\b", "\f", "\n", "\r", "\t", "\x00", "\x01", "\x1f", "\x7f",
		"é", "日本", "😀", " ", "�", "\xff", "\xc3", "\xe2\x82", "\xed\xa0\x80", `A`, `\n`}
	var b strings.Builder
	for n := rng.Intn(12); n > 0; n-- {
		b.WriteString(pieces[rng.Intn(len(pieces))])
	}
	return b.String()
}

// The text written for a string is byte for byte what writing it a character at a time gave -
// it is hashed, so "equivalent JSON" would not be enough.
func TestAppendStringMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 200_000; i++ {
		s := randomText(rng)
		var got, want strings.Builder
		appendString(&got, s)
		appendStringReference(&want, s)
		if got.String() != want.String() {
			t.Fatalf("%q written as %q, want %q", s, got.String(), want.String())
		}
	}
}

// A string that is written and parsed back is the string written, and a text parsed and written
// is the canonical text: for strings with and without escapes, at every position in a document.
func TestStringsRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for i := 0; i < 100_000; i++ {
		// What the writer does to invalid UTF-8 (U+FFFD) is applied first, so the round trip
		// is exact from here on.
		s := strings.ToValidUTF8(randomText(rng), "�")
		doc := newObject(map[string]Value{s: StringValue{V: s}, "n": IntValue{V: 1}}, []string{s, "n"})
		if s == "n" {
			continue
		}
		text := ToJSONString(doc)
		back, err := ParseValue(text)
		if err != nil {
			t.Fatalf("%q: written as %s, which does not parse: %v", s, text, err)
		}
		o := back.(ObjectValue)
		if len(o.Keys) != 2 || o.Keys[0] != s || o.Fields[s] != (StringValue{V: s}) {
			t.Fatalf("%q came back as key %q value %v", s, o.Keys[0], o.Fields[s])
		}
		if again := ToJSONString(back); again != text {
			t.Fatalf("canonical text changed on a second pass: %s then %s", text, again)
		}
	}
}

// Escapes the writer never produces are still read: \/ and \uXXXX, alone, repeated, and after a
// run of plain text.
func TestParseStringEscapesAfterPlainText(t *testing.T) {
	cases := map[string]string{
		`"plain"`:                      "plain",
		`""`:                           "",
		`"a\/b"`:                       "a/b",
		`"A"`:                          "A",
		`"long plain text then \n"`:    "long plain text then \n",
		`"\\"`:                         `\`,
		`"\""`:                         `"`,
		`"a\"b\"c"`:                    `a"b"c`,
		`"x\\\"y"`:                     `x\"y`,
		`"tail\\"`:                     `tail\`,
		`"😀 after"`:                    "😀 after",
		`"before 😀"`:                   "before 😀",
		`"raw` + "\x01" + `control"`:   "raw\x01control",
		`"not utf8 ` + "\xff" + ` ok"`: "not utf8 \xff ok",
	}
	for text, want := range cases {
		v, err := ParseValue(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if got := v.(StringValue).V; got != want {
			t.Fatalf("%s parsed as %q, want %q", text, got, want)
		}
	}
	for _, bad := range []string{`"`, `"abc`, `"abc\`, `"abc\"`, `"\x"`, `"a\u12"`} {
		if _, err := ParseValue(bad); err == nil {
			t.Fatalf("%s parsed without error", bad)
		}
	}
}

// A parsed string does not hold its document's text in memory.
func TestParsedStringIsACopy(t *testing.T) {
	doc := `{"k":"` + strings.Repeat("v", 64) + `"}`
	v, err := ParseValue(doc)
	if err != nil {
		t.Fatal(err)
	}
	got := v.(ObjectValue).Fields["k"].(StringValue).V
	at := strings.Index(doc, "vvv")
	if unsafeStringData(got) == unsafeStringData(doc[at:]) {
		t.Fatal("the parsed value shares the document's bytes")
	}
}
