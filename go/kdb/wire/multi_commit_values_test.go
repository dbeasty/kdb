package wire_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"reflect"
	"testing"

	"github.com/limidus/kdb/go/kdb/wire"
)

func multiValuesMessage() wire.TxCommitMultiMessage {
	return wire.TxCommitMultiMessage{
		H:         wire.Header{MessageType: wire.MsgTxCommitMulti, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: 7},
		SessionID: "s",
		Parts: []wire.TxCommitMultiPart{
			{Namespace: "a", TransactionBytes: []byte("{}"), OpValues: []wire.TxOpValue{{OpIndex: 0, Value: []byte{0, 0xff}}, {OpIndex: 2, Value: []byte{7}}}},
			{Namespace: "b", TransactionBytes: []byte("{}")},
			{Namespace: "c", TransactionBytes: []byte("{}"), OpValues: []wire.TxOpValue{{OpIndex: 1, Value: []byte("v")}}},
		},
	}
}

// txCommitMultiValuesFrame pins TX_COMMIT_MULTI field 3, the raw op values side channel: each
// entry is {1 part index, 2 op index, 3 value}, written after every part (field 2), part by part.
// Only Go speaks TX_COMMIT_MULTI; a second implementation pins this same hex.
const txCommitMultiValuesFrame = "410000002300010007000000020a0173" +
	"12070a016112027b7d" + "12070a016212027b7d" + "12070a016312027b7d" + // parts a, b, c
	"1a041a0200ff" + // part 0 op 0 (zero ints are omitted, as in TX_COMMIT field 4)
	"1a0510021a0107" + // part 0 op 2
	"1a07080210011a0176" // part 2 op 1

func TestTxCommitMultiOpValuesGoldenFrame(t *testing.T) {
	msg := multiValuesMessage()
	frame, err := binCodec().Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := hex.DecodeString(txCommitMultiValuesFrame)
	if !bytes.Equal(frame, want) {
		t.Fatalf("frame:\n got %x\nwant %x", frame, want)
	}
	back, err := wire.NewCodec(wire.EncodingJSON).Decode(frame)
	if err != nil {
		t.Fatal(err)
	}
	m := back.(wire.TxCommitMultiMessage)
	m.H.PayloadLength = 0
	if !reflect.DeepEqual(m, msg) {
		t.Fatalf("decoded %+v, want %+v", m, msg)
	}
}

// A reader attaches values to parts by index wherever they sit in the body, and refuses one that
// names no part rather than dropping it (which would commit that write with its value empty).
func TestTxCommitMultiOpValuesDecodeOrderAndBadPart(t *testing.T) {
	frame := func(body []byte) []byte {
		h := wire.Header{MessageType: wire.MsgTxCommitMulti, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: 1}
		out, err := binCodec().Encode(wire.TxCommitMultiMessage{H: h})
		if err != nil {
			t.Fatal(err)
		}
		// The empty message's frame, its body swapped for this one and the length field moved by
		// the difference (whatever the length field counts, the body is part of it).
		oldBody := len(out) - wire.FrameHeaderSize - 1
		head := append([]byte{}, out[:wire.FrameHeaderSize+1]...) // the header and the body's tag
		n := binary.LittleEndian.Uint32(head[:4])
		binary.LittleEndian.PutUint32(head[:4], n+uint32(len(body)-oldBody))
		return append(head, body...)
	}
	part := func(ns string) []byte { return []byte{0x12, 7, 0x0a, 1, ns[0], 0x12, 2, '{', '}'} }
	value := func(p, op byte, v byte) []byte { return []byte{0x1a, 7, 0x08, p, 0x10, op, 0x1a, 1, v} }

	// The value for part 1 comes first.
	body := append(append(value(1, 0, 9), part("a")...), part("b")...)
	msg, err := wire.NewCodec(wire.EncodingJSON).Decode(frame(body))
	if err != nil {
		t.Fatal(err)
	}
	m := msg.(wire.TxCommitMultiMessage)
	if len(m.Parts) != 2 || m.Parts[0].OpValues != nil || !reflect.DeepEqual(m.Parts[1].OpValues, []wire.TxOpValue{{OpIndex: 0, Value: []byte{9}}}) {
		t.Fatalf("parts: %+v", m.Parts)
	}

	// Part 2 of 2 does not exist.
	body = append(part("a"), value(2, 0, 9)...)
	if _, err := wire.NewCodec(wire.EncodingJSON).Decode(frame(body)); err == nil {
		t.Fatal("decoded an op value naming a missing part")
	}
}

// Values in a part have no JSON envelope form: a JSON frame would lose them, so it is refused.
func TestTxCommitMultiOpValuesRefusedInJSON(t *testing.T) {
	if _, err := wire.NewCodec(wire.EncodingJSON).Encode(multiValuesMessage()); err == nil {
		t.Fatal("a JSON codec encoded TX_COMMIT_MULTI op values")
	}
	msg := multiValuesMessage()
	for i := range msg.Parts {
		msg.Parts[i].OpValues = nil
	}
	if _, err := wire.NewCodec(wire.EncodingJSON).Encode(msg); err != nil {
		t.Fatalf("a multi commit without op values: %v", err)
	}
}

// binCodec encodes TX_COMMIT_MULTI as a binary body, which takes binary-frames-2.
func binCodec() *wire.DefaultCodec {
	return wire.NewCodec(wire.EncodingJSON).WithWireFeatures([]string{wire.WireFeatureBinary, wire.WireFeatureBinary2})
}
