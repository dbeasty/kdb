package document

import (
	"encoding/binary"
	"errors"

	"github.com/limidus/kdb/go/kdb/codec"
)

// A stored body is a document version's bytes as a store keeps them, keyed by content hash: the
// blob store under history=none, a large frame's version filed by value, a packed checkpoint, a
// snapshot page. Before document values existed a body was the JSON text alone, and a body without
// a value still is - byte for byte, so nothing already on disk changes. A body with a value is
//
//	0x00 || uvarint(len(json)) || json || value
//
// A JSON object never starts with a 0x00 byte (it starts with '{', after optional whitespace), so
// readers tell the two forms apart without a version field. Go and Kotlin read and write the same
// bytes (Kotlin: KdbDocumentBody).
const bodyValueMarker = 0x00

// ErrBadBody reports stored body bytes that are neither form.
var ErrBadBody = errors.New("document: malformed stored body")

// AppendBody appends the stored body of (json, value) to dst.
func AppendBody[T string | []byte](dst []byte, json T, value []byte) []byte {
	if len(value) == 0 {
		return append(dst, json...)
	}
	dst = append(dst, bodyValueMarker)
	dst = binary.AppendUvarint(dst, uint64(len(json)))
	dst = append(dst, json...)
	return append(dst, value...)
}

// EncodeBody returns d's stored body, a new slice.
func EncodeBody(d Document) []byte {
	n := len(d.JSON)
	if len(d.Value) > 0 {
		n += 1 + binary.MaxVarintLen64 + len(d.Value)
	}
	return AppendBody(make([]byte, 0, n), d.JSON, d.Value)
}

// BodyLen is len(EncodeBody) without encoding.
func BodyLen(jsonLen, valueLen int) int {
	if valueLen == 0 {
		return jsonLen
	}
	return 1 + uvarintLen(uint64(jsonLen)) + jsonLen + valueLen
}

// SplitBody splits stored body bytes into the JSON and the value, both aliasing raw. value is nil
// for a body without one.
func SplitBody(raw []byte) (json, value []byte, err error) {
	if len(raw) == 0 || raw[0] != bodyValueMarker {
		return raw, nil, nil
	}
	n, k := binary.Uvarint(raw[1:])
	if k <= 0 || n > uint64(len(raw)-1-k) {
		return nil, nil, ErrBadBody
	}
	start := 1 + k
	json = raw[start : start+int(n)]
	value = raw[start+int(n):]
	if len(value) == 0 {
		return nil, nil, ErrBadBody // a framed body always has a value
	}
	return json, value, nil
}

// DecodeBody is SplitBody into a Document with id, copying out of raw.
func DecodeBody(id codec.UUID, raw []byte) (Document, error) {
	json, value, err := SplitBody(raw)
	if err != nil {
		return Document{}, err
	}
	d := Document{ID: id, JSON: string(json)}
	if value != nil {
		d.Value = append([]byte(nil), value...)
	}
	return d, nil
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// SplitBodyString is SplitBody for a body held as a string: json is a substring of s (no copy),
// value a copy. A body that will not split is returned whole as json, as a raw read always has.
func SplitBodyString(s string) (json string, value []byte) {
	if len(s) == 0 || s[0] != bodyValueMarker {
		return s, nil
	}
	n, k := binary.Uvarint([]byte(s[1:min(len(s), 1+binary.MaxVarintLen64)]))
	if k <= 0 || n > uint64(len(s)-1-k) || uint64(len(s)-1-k) == n {
		return s, nil
	}
	start := 1 + k
	return s[start : start+int(n)], []byte(s[start+int(n):])
}
