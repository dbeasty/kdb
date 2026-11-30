package document

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
)

// Golden values for document values (docs/kdb-document-value-and-batch-get-design.md §2). Kotlin's
// DocumentValueGoldenTest reproduces each from the same inputs: valueDocID, `{"b":"x"}` and the
// value bytes 00 01 02 ff.
var (
	valueDocID = codec.UUID{MSB: 0x6f9619ff8b86d011, LSB: -0x4bd2ff30b0369b01} // 6f9619ff-8b86-d011-b42d-00cf4fc964ff
	valueBytes = []byte{0, 1, 2, 0xff}
)

const (
	// DocumentBody {id, json, value} as the codec writes it.
	valueBodyGolden = "26010f6f9619ff8b86d011b42d00cf4fc964ff0209097b2262223a2278227d030e0104000102ff"
	// Its content hash: SHA-256 of the bytes above.
	valueHashGolden = "52d172068fdaa24fc338947d63cd0af6cc9a4d9e0bf7862e779d4845e0d90cdc"
	// The same document without a value hashes exactly as before values existed.
	noValueHashGolden = "340b166b16ccd581802d54c98ab567b766ecd60487d79ca9441bdc4f1f5b93af"
	// A commit holding a write with a value and a write without one.
	valueCommitGolden     = "df01010a0101000000000000000000000000000000000000000000000000000000000000000209086170702f64617461030f00000000000000050000000000000000040500401e18240a0600050f00000000000000060000000000000000060a030026010f6f9619ff8b86d011b42d00cf4fc964ff0209097b2262223a2278227d030e0104000102ff001c010f000000000000000100000000000000020209077b2261223a317d0112010f00000000000000030000000000000000070fcd000000000000000000000000000000000000000000000000000000000000000909016d"
	valueCommitGoldenHash = "fc294854cec9156b2df0217d743834d554bac7cbe7ae0dc5782cff23d34db0eb"
)

func valueDoc() Document {
	return Document{ID: valueDocID, JSON: `{"b":"x"}`, Value: valueBytes}
}

func TestContentHasherMatchesContentHashWithValue(t *testing.T) {
	var h ContentHasher
	for _, d := range []Document{
		valueDoc(),
		{ID: valueDocID, JSON: `{}`, Value: []byte{7}},
		{ID: valueDocID, JSON: `{"pad":"` + strings.Repeat("p", 300) + `"}`, Value: bytes.Repeat([]byte{9}, 70000)},
		{ID: codec.UUID{}, JSON: `{}`, Value: []byte{0}},
	} {
		want, err := d.ContentHash()
		if err != nil {
			t.Fatal(err)
		}
		if got := h.HashDocument(d); got != want {
			t.Fatalf("HashDocument %x, ContentHash %x (value %d bytes)", got.Bytes, want.Bytes, len(d.Value))
		}
		if got := h.HashBytes(d.ID, []byte(d.JSON), d.Value); got != want {
			t.Fatalf("HashBytes %x, ContentHash %x", got.Bytes, want.Bytes)
		}
	}
}

// TestValueChangesHashAndEmptyIsAbsent: a value is covered by the hash - so a precondition on the
// hash covers it - and an empty value is no value at all.
func TestValueChangesHashAndEmptyIsAbsent(t *testing.T) {
	d := valueDoc()
	with, _ := d.ContentHash()
	without, _ := Document{ID: d.ID, JSON: d.JSON}.ContentHash()
	empty, _ := Document{ID: d.ID, JSON: d.JSON, Value: []byte{}}.ContentHash()
	other, _ := Document{ID: d.ID, JSON: d.JSON, Value: []byte{0, 1, 2, 0xfe}}.ContentHash()
	if with == without || with == other {
		t.Fatal("the value does not change the content hash")
	}
	if empty != without {
		t.Fatal("an empty value hashes apart from no value")
	}
	// Not content-addressed on its own: the same value under another id is another hash.
	moved, _ := Document{ID: codec.UUID{MSB: 1}, JSON: d.JSON, Value: d.Value}.ContentHash()
	if moved == with {
		t.Fatal("two documents with the same value share a hash")
	}
}

func TestDocumentBodyWithValueRoundTrip(t *testing.T) {
	d := valueDoc()
	b, err := codec.EncodeBytes(d.ToDocumentBodyValue(), DocumentBodyType, WireRegistry())
	if err != nil {
		t.Fatal(err)
	}
	v, err := codec.DecodeBytes(b, DocumentBodyType, WireRegistry())
	if err != nil {
		t.Fatal(err)
	}
	back, err := FromDocumentBodyValue(v)
	if err != nil || back.ID != d.ID || back.JSON != d.JSON || !bytes.Equal(back.Value, d.Value) {
		t.Fatalf("round trip: %+v %v", back, err)
	}
}

func valueCommit(t *testing.T) Commit {
	t.Helper()
	ops := []Op{
		WriteOp{DocID: valueDocID, Patch: `{"b":"x"}`, Value: valueBytes},
		WriteOp{DocID: codec.UUID{MSB: 1, LSB: 2}, Patch: `{"a":1}`},
		DeleteOp{DocID: codec.UUID{MSB: 3}},
	}
	c, err := BuildCommit([]codec.Hash{{Bytes: [32]byte{1}}}, "app/data", codec.UUID{MSB: 5}, codec.TimestampFromEpochMicros(1700000000000000),
		codec.UUID{MSB: 6}, ops, codec.Hash{Bytes: [32]byte{0xcd}}, nil, "m")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestCommitWithValueDirectMatchesGeneric: the direct commit codec writes and reads the value field
// exactly as the generic codec does, so a commit's hash does not depend on which encoded it.
func TestCommitWithValueDirectMatchesGeneric(t *testing.T) {
	c := valueCommit(t)
	generic, err := codec.EncodeBytes(c.ToCommitPayloadValue(), CommitPayloadType, WireRegistry())
	if err != nil {
		t.Fatal(err)
	}
	direct, err := c.AppendPayloadBytes(nil)
	if err != nil || !bytes.Equal(direct, generic) {
		t.Fatalf("direct encoding differs from generic (err %v)\n direct  %x\n generic %x", err, direct, generic)
	}
	if got := (codec.Hash{Bytes: sha256.Sum256(generic)}); got != c.Hash {
		t.Fatalf("hash %x, generic encoding hashes to %x", c.Hash.Bytes, got.Bytes)
	}
	back, err := FromPayloadBytes(generic)
	if err != nil || back.Hash != c.Hash {
		t.Fatalf("decode: %v", err)
	}
	w := back.Operations[0].(WriteOp)
	if !bytes.Equal(w.Value, valueBytes) || back.Operations[1].(WriteOp).Value != nil {
		t.Fatalf("decoded values %x / %x", w.Value, back.Operations[1].(WriteOp).Value)
	}
	if w.ValueMode != ValueKeep {
		t.Fatal("a decoded op carries a request-side value mode")
	}
}

func TestScanCommitWritesSeesValue(t *testing.T) {
	c := valueCommit(t)
	payload, err := c.ToPayloadBytes()
	if err != nil {
		t.Fatal(err)
	}
	type seen struct{ patch, value string }
	var got []seen
	if err := ScanAllCommitWrites(payload, func(_ codec.UUID, patch, value []byte) bool {
		got = append(got, seen{string(patch), hex.EncodeToString(value)})
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != (seen{`{"b":"x"}`, "000102ff"}) || got[1] != (seen{`{"a":1}`, ""}) {
		t.Fatalf("scanned %+v", got)
	}
}

func TestMergeKeepsValueAndRebaseTreatsItAsAField(t *testing.T) {
	d := valueDoc()
	m, err := d.Merge(`{"c":1}`)
	if err != nil || !bytes.Equal(m.Value, d.Value) {
		t.Fatalf("merge dropped the value: %+v %v", m, err)
	}
	before := Document{ID: d.ID, JSON: `{"b":"x"}`, Value: []byte{1}}
	onto := Document{ID: d.ID, JSON: `{"b":"x","z":2}`, Value: []byte{2}}
	// The branch changed the value: it wins.
	after := Document{ID: d.ID, JSON: `{"b":"x"}`, Value: []byte{3}}
	r, err := after.RebasedOnto(&before, &onto)
	if err != nil || !bytes.Equal(r.Value, []byte{3}) || r.JSON != `{"b":"x","z":2}` {
		t.Fatalf("changed value: %+v %v", r, err)
	}
	// The branch left the value alone: onto keeps its own.
	after = Document{ID: d.ID, JSON: `{"b":"y"}`, Value: []byte{1}}
	if r, _ = after.RebasedOnto(&before, &onto); !bytes.Equal(r.Value, []byte{2}) || r.JSON != `{"b":"y","z":2}` {
		t.Fatalf("unchanged value: %+v", r)
	}
	// The branch cleared it: cleared.
	after = Document{ID: d.ID, JSON: `{"b":"x"}`}
	if r, _ = after.RebasedOnto(&before, &onto); r.Value != nil {
		t.Fatalf("cleared value: %+v", r)
	}
}

// storedBodyGolden is valueDoc's stored body (EncodeBody): 0x00, uvarint(len json), json, value.
const storedBodyGolden = "00097b2262223a2278227d000102ff"

func TestStoredBodyFraming(t *testing.T) {
	d := valueDoc()
	if got := hex.EncodeToString(EncodeBody(d)); got != storedBodyGolden {
		t.Fatalf("EncodeBody = %s, want %s", got, storedBodyGolden)
	}
	if got := string(EncodeBody(Document{ID: d.ID, JSON: d.JSON})); got != d.JSON {
		t.Fatalf("a body without a value is not its JSON alone: %q", got)
	}
	for _, doc := range []Document{d, {ID: d.ID, JSON: `{}`}, {ID: d.ID, JSON: ` {"a":1}`, Value: bytes.Repeat([]byte{1}, 300)}} {
		raw := EncodeBody(doc)
		if BodyLen(len(doc.JSON), len(doc.Value)) != len(raw) {
			t.Fatalf("BodyLen %d, encoded %d", BodyLen(len(doc.JSON), len(doc.Value)), len(raw))
		}
		back, err := DecodeBody(doc.ID, raw)
		if err != nil || back.JSON != doc.JSON || !bytes.Equal(back.Value, doc.Value) {
			t.Fatalf("DecodeBody: %+v %v", back, err)
		}
		js, v := SplitBodyString(string(raw))
		if js != doc.JSON || !bytes.Equal(v, doc.Value) {
			t.Fatalf("SplitBodyString: %q %x", js, v)
		}
	}
	for _, bad := range [][]byte{{0}, {0, 5, '{', '}'}, {0, 2, '{', '}'}} {
		if _, err := DecodeBody(d.ID, bad); err == nil {
			t.Fatalf("malformed body %x decoded", bad)
		}
	}
}

func TestDocumentValueGoldens(t *testing.T) {
	d := valueDoc()
	body, err := codec.EncodeBytes(d.ToDocumentBodyValue(), DocumentBodyType, WireRegistry())
	if err != nil {
		t.Fatal(err)
	}
	h, _ := d.ContentHash()
	nh, _ := Document{ID: d.ID, JSON: d.JSON}.ContentHash()
	c := valueCommit(t)
	payload, _ := c.ToPayloadBytes()
	got := map[string][2]string{
		"valueBodyGolden":       {hex.EncodeToString(body), valueBodyGolden},
		"valueHashGolden":       {h.Hex(), valueHashGolden},
		"noValueHashGolden":     {nh.Hex(), noValueHashGolden},
		"valueCommitGolden":     {hex.EncodeToString(payload), valueCommitGolden},
		"valueCommitGoldenHash": {c.Hash.Hex(), valueCommitGoldenHash},
	}
	for name, g := range got {
		if g[0] != g[1] {
			t.Errorf("%s = %q, want %q", name, g[0], g[1])
		}
	}
}
