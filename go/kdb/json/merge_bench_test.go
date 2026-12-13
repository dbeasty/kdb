package json

import (
	"strconv"
	"strings"
	"testing"
)

// benchDoc is the shape the read/write comparison uses: ten 100-byte string fields, ~1 KB.
func benchDoc() string {
	var b strings.Builder
	b.WriteByte('{')
	for f := 0; f < 10; f++ {
		if f > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`"field` + strconv.Itoa(f) + `":"` + strings.Repeat(string(rune('a'+f)), 100) + `"`)
	}
	b.WriteByte('}')
	return b.String()
}

// One field of a 1 KB document replaced: what every Upsert of the comparison's update cell does.
func BenchmarkMergeOneFieldInto1KB(b *testing.B) {
	base := benchDoc()
	patch := `{"field3":"` + strings.Repeat("z", 100) + `"}`
	b.ReportAllocs()
	b.SetBytes(int64(len(base)))
	for i := 0; i < b.N; i++ {
		if _, err := Merge(base, patch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParse1KB(b *testing.B) {
	base := benchDoc()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseValue(base); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWrite1KB(b *testing.B) {
	v, _ := ParseValue(benchDoc())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = ToJSONString(v)
	}
}
