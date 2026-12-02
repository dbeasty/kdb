package wire_test

import (
	"bytes"
	"encoding/hex"
	"reflect"
	"testing"

	"github.com/limidus/kdb/go/kdb/wire"
)

// documentValueFrames are the document-value wire fields (WireFeatureDocValues) as frames: binary
// bodies for Upsert's value and valueMode (5, 6), DocumentGetResult's value (8) and TxCommit's raw
// op values (4), and the JSON envelope forms of the first three. Kotlin pins the same hex in
// kdb-wire's DocumentValueWireTest.kt: change both together.
var documentValueFrames = []struct {
	binary bool
	hex    string
}{
	{true, "530000001600010015000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a097b2262223a2278227d2a04000102ff3203736574"},
	{true, "480000001600010016000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a027b7d3205636c656172"},
	{true, "520000001500010017000000020a086170702f64617461122436663936313966662d386238362d643031312d623432642d3030636634666339363466661a097b2262223a2278227d220261624204000102ff"},
	{true, "2b0000001100010018000000020a086170702f646174611201731a027b7d2204120200ff22050803120107"},
	{false, "ab0000001600010015000000017b226b696e64223a22757073657274222c22757073657274223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b5c22625c223a5c22785c227d222c2276616c7565223a22414145432f773d3d222c2276616c75654d6f6465223a22736574227d7d"},
	{false, "8f0000001600010016000000017b226b696e64223a22757073657274222c22757073657274223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b7d222c2276616c75654d6f6465223a22636c656172227d7d"},
	{false, "c00000001500010017000000017b226b696e64223a22646f63756d656e74476574526573756c74222c22646f63756d656e74476574526573756c74223a7b226e616d657370616365223a226170702f64617461222c22646f634964223a2236663936313966662d386238362d643031312d623432642d303063663466633936346666222c226a736f6e223a227b5c22625c223a5c22785c227d222c2276616c7565223a22414145432f773d3d222c22636f6d6d6974486578223a226162227d7d"},
}

func documentValueMessages() []wire.Message {
	h := func(tp wire.MessageType, c int) wire.Header {
		return wire.Header{MessageType: tp, ProtocolVersion: wire.KdbWireProtocolVersion, CorrelationID: c}
	}
	js := `{"b":"x"}`
	id := "6f9619ff-8b86-d011-b42d-00cf4fc964ff"
	upsertSet := wire.UpsertMessage{H: h(wire.MsgUpsert, 21), Namespace: "app/data", DocID: id, JSON: js, Value: []byte{0, 1, 2, 0xff}, ValueMode: "set"}
	upsertClear := wire.UpsertMessage{H: h(wire.MsgUpsert, 22), Namespace: "app/data", DocID: id, JSON: `{}`, ValueMode: "clear"}
	got := wire.DocumentGetResultMessage{H: h(wire.MsgDocumentGetResult, 23), Namespace: "app/data", DocID: id, JSON: &js, Value: []byte{0, 1, 2, 0xff}, CommitHex: "ab"}
	commit := wire.TxCommitMessage{H: h(wire.MsgTxCommit, 24), Namespace: "app/data", SessionID: "s", TransactionBytes: []byte("{}"),
		OpValues: []wire.TxOpValue{{OpIndex: 0, Value: []byte{0, 0xff}}, {OpIndex: 3, Value: []byte{7}}}}
	return []wire.Message{upsertSet, upsertClear, got, commit, upsertSet, upsertClear, got}
}

func TestDocumentValueFramesMatchKotlin(t *testing.T) {
	bin := wire.NewCodec(wire.EncodingJSON).WithWireFeatures([]string{wire.WireFeatureBinary})
	plain := wire.NewCodec(wire.EncodingJSON)
	for i, msg := range documentValueMessages() {
		c := plain
		if documentValueFrames[i].binary {
			c = bin
		}
		frame, err := c.Encode(msg)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := hex.DecodeString(documentValueFrames[i].hex)
		if !bytes.Equal(frame, want) {
			t.Fatalf("frame %d (%T):\n got %x\nwant %x", i, msg, frame, want)
		}
		back, err := plain.Decode(want)
		if err != nil {
			t.Fatal(err)
		}
		// Decoding sets the payload length the encoder left zero.
		wantMsg := msg
		switch m := back.(type) {
		case wire.UpsertMessage:
			m.H.PayloadLength = 0
			back = m
		case wire.DocumentGetResultMessage:
			m.H.PayloadLength = 0
			back = m
		case wire.TxCommitMessage:
			m.H.PayloadLength = 0
			back = m
		}
		if !reflect.DeepEqual(back, wantMsg) {
			t.Fatalf("frame %d decoded to %+v, want %+v", i, back, wantMsg)
		}
	}
}
