package wire_test

import (
	"encoding/hex"
	"reflect"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/wire"
)

// documentBatchSamples are ported to Kotlin (DocumentBatchWireTest.kt) with documentBatchGoldenFrames:
// every implementation must decode each frame to the same message and encode it to the same bytes.
func documentBatchSamples(t *testing.T) []wire.Message {
	a := mustUUID(t, "6f9619ff-8b86-d011-b42d-00cf4fc964ff")
	b := mustUUID(t, "0b6f3c1e-2a4d-4e8f-9a1b-3c5d7e9f1a2b")
	// An id with the version and variant bits of no UUID version: ids are 16 opaque bytes.
	c := mustUUID(t, "ffffffff-ffff-ffff-ffff-ffffffffffff")
	// The all-zero id is a list element like any other and must not be dropped as "unset".
	z := mustUUID(t, "00000000-0000-0000-0000-000000000000")
	return []wire.Message{
		wire.DocumentGetBatchMessage{H: testHeader(1, wire.MsgDocumentGetBatch), Namespace: "vault/items",
			IDs: []codec.UUID{a, b, c, z}, MinCommit: repeatHex(3).Hex()},
		wire.DocumentGetBatchResultMessage{H: testHeader(1, wire.MsgDocumentGetBatchResult), Namespace: "vault/items",
			CommitHex: repeatHex(4).Hex(), Entries: []wire.DocumentGetBatchEntry{
				{ID: a, Present: true, ContentHash: repeatHex(7), JSON: `{"b":"x"}`},
				{ID: b},
				{ID: c, Present: true, ContentHash: repeatHex(8), JSON: `{}`},
				{ID: z},
			}},
		wire.DocumentGetBatchMessage{H: testHeader(2, wire.MsgDocumentGetBatch), Namespace: "vault/items",
			IDs: []codec.UUID{a, a}, HashesOnly: true},
		wire.DocumentGetBatchResultMessage{H: testHeader(2, wire.MsgDocumentGetBatchResult), Namespace: "vault/items",
			CommitHex: repeatHex(4).Hex(), Entries: []wire.DocumentGetBatchEntry{
				{ID: a, Present: true, ContentHash: repeatHex(7)},
				{ID: a, Present: true, ContentHash: repeatHex(7)},
			}},
		wire.DocumentGetBatchMessage{H: testHeader(3, wire.MsgDocumentGetBatch), Namespace: "vault/items"},
		wire.DocumentGetBatchResultMessage{H: testHeader(3, wire.MsgDocumentGetBatchResult), Namespace: "vault/items",
			Error: "batch of 257 ids exceeds 256", ErrorCode: wire.ErrorCodeResourceExhausted, RetryAfterMs: 0},
		wire.DocumentGetBatchResultMessage{H: testHeader(4, wire.MsgDocumentGetBatchResult), Namespace: "vault/items",
			Error: "busy", ErrorCode: wire.ErrorCodeBusy, RetryAfterMs: 50},
		// A batch naming a namespace the server does not hold.
		wire.DocumentGetBatchResultMessage{H: testHeader(6, wire.MsgDocumentGetBatchResult), Namespace: "vault/never",
			Error: "kdb server: unknown namespace: vault/never", ErrorCode: wire.ErrorCodeNamespaceNotFound},
		// A document value (WireFeatureDocValues) as raw bytes, field 5 of the entry.
		wire.DocumentGetBatchResultMessage{H: testHeader(5, wire.MsgDocumentGetBatchResult), Namespace: "vault/items",
			CommitHex: repeatHex(4).Hex(), Entries: []wire.DocumentGetBatchEntry{
				{ID: a, Present: true, ContentHash: repeatHex(9), JSON: `{"b":"x"}`, Value: []byte{0, 1, 2, 0xff}},
			}},
	}
}

var documentBatchGoldenFrames = []string{
	"a40000005800010001000000020a0b7661756c742f6974656d7312106f9619ff8b86d011b42d00cf4fc964ff12100b6f3c1e2a4d4e8f9a1b3c5d7e9f1a2b1210ffffffffffffffffffffffffffffffff1210000000000000000000000000000000001a4030333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033",
	"030100005900010001000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a410a106f9619ff8b86d011b42d00cf4fc964ff10011a20070707070707070707070707070707070707070707070707070707070707070722097b2262223a2278227d1a120a100b6f3c1e2a4d4e8f9a1b3c5d7e9f1a2b1a3a0a10ffffffffffffffffffffffffffffffff10011a20080808080808080808080808080808080808080808080808080808080808080822027b7d1a120a1000000000000000000000000000000000",
	"400000005800010002000000020a0b7661756c742f6974656d7312106f9619ff8b86d011b42d00cf4fc964ff12106f9619ff8b86d011b42d00cf4fc964ff2001",
	"cc0000005900010002000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a360a106f9619ff8b86d011b42d00cf4fc964ff10011a2007070707070707070707070707070707070707070707070707070707070707071a360a106f9619ff8b86d011b42d00cf4fc964ff10011a200707070707070707070707070707070707070707070707070707070707070707",
	"1a0000005800010003000000020a0b7661756c742f6974656d73",
	"4c0000005900010003000000020a0b7661756c742f6974656d73221c6261746368206f6620323537206964732065786365656473203235362a125245534f555243455f455848415553544544",
	"280000005900010004000000020a0b7661756c742f6974656d732204627573792a04425553593032",
	"5b0000005900010006000000020a0b7661756c742f6e65766572222a6b6462207365727665723a20756e6b6e6f776e206e616d6573706163653a207661756c742f6e657665722a134e414d4553504143455f4e4f545f464f554e44",
	"a50000005900010005000000020a0b7661756c742f6974656d731240303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430341a470a106f9619ff8b86d011b42d00cf4fc964ff10011a20090909090909090909090909090909090909090909090909090909090909090922097b2262223a2278227d2a04000102ff",
}

func TestDocumentBatchMessagesRoundTrip(t *testing.T) {
	for _, msg := range documentBatchSamples(t) {
		// Always binary, whatever the codec negotiated.
		for _, c := range []*wire.DefaultCodec{wire.NewCodec(wire.EncodingJSON), wire.NewCodec(wire.EncodingJSON).WithWireFeatures(wire.SupportedWireFeatures)} {
			frame, err := c.Encode(msg)
			if err != nil {
				t.Fatalf("%T: %v", msg, err)
			}
			if frame[wire.FrameHeaderSize] != 2 {
				t.Fatalf("%T: tag %d, want binary", msg, frame[wire.FrameHeaderSize])
			}
			back, err := c.Decode(frame)
			if err != nil {
				t.Fatalf("%T: decode: %v", msg, err)
			}
			if !reflect.DeepEqual(withoutLength(back), msg) {
				t.Fatalf("%T:\n got %+v\nwant %+v", msg, back, msg)
			}
		}
	}
}

func TestDocumentBatchMessageGoldenFrames(t *testing.T) {
	samples := documentBatchSamples(t)
	var got []string
	for _, msg := range samples {
		frame, err := wire.NewCodec(wire.EncodingJSON).Encode(msg)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, hex.EncodeToString(frame))
	}
	if len(documentBatchGoldenFrames) != len(samples) {
		t.Fatalf("%d samples, %d golden frames; frames now:\n%s", len(samples), len(documentBatchGoldenFrames), strings.Join(got, "\n"))
	}
	for i, msg := range samples {
		if got[i] != documentBatchGoldenFrames[i] {
			t.Errorf("%s: frame\n %s\nwant\n %s", msg.Header().MessageType, got[i], documentBatchGoldenFrames[i])
		}
	}
}

func TestDocumentBatchWireNames(t *testing.T) {
	for code, name := range map[uint16]string{0x58: "DOCUMENT_GET_BATCH", 0x59: "DOCUMENT_GET_BATCH_RESULT"} {
		mt, ok := wire.MessageTypeFromCode(code)
		if !ok || mt.String() != name {
			t.Errorf("%#x: %v %q", code, ok, mt.String())
		}
	}
	if !strings.Contains(strings.Join(wire.NegotiateWireFeatures(wire.SupportedWireFeatures), ","), wire.WireFeatureDocGetBatch) {
		t.Errorf("%s is not negotiated", wire.WireFeatureDocGetBatch)
	}
}
