package wire_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

func TestTransactionCodecRoundTrip(t *testing.T) {
	docID, err := codec.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	deleteID, err := codec.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	authorID, err := codec.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	txID, err := codec.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	base := repeatHex(0xab)
	tx := document.Transaction{
		ID:          txID,
		BaseVersion: base,
		Operations: []document.Op{
			document.WriteOp{DocID: docID, Patch: `{"v":"hello"}`},
			document.DeleteOp{DocID: deleteID},
		},
		Timestamp:    codec.TimestampNow(),
		AuthorNodeID: authorID,
	}

	encoded, err := wire.EncodeTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := wire.DecodeTransaction(encoded)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.ID != tx.ID {
		t.Fatalf("id: got %v want %v", decoded.ID, tx.ID)
	}
	if decoded.BaseVersion != tx.BaseVersion {
		t.Fatalf("baseVersion: got %v want %v", decoded.BaseVersion, tx.BaseVersion)
	}
	if decoded.AuthorNodeID != tx.AuthorNodeID {
		t.Fatalf("authorNodeId: got %v want %v", decoded.AuthorNodeID, tx.AuthorNodeID)
	}
	if decoded.Timestamp.EpochMicros() != tx.Timestamp.EpochMicros() {
		t.Fatalf("timestamp: got %v want %v", decoded.Timestamp, tx.Timestamp)
	}
	if len(decoded.Operations) != 2 {
		t.Fatalf("operations: %+v", decoded.Operations)
	}
	write, ok := decoded.Operations[0].(document.WriteOp)
	if !ok || write.DocID != docID || write.Patch != `{"v":"hello"}` {
		t.Fatalf("write op: %+v", decoded.Operations[0])
	}
	del, ok := decoded.Operations[1].(document.DeleteOp)
	if !ok || del.DocID != deleteID {
		t.Fatalf("delete op: %+v", decoded.Operations[1])
	}
}

// transactionValueGolden is a transaction whose write carries a document value, as Go encodes it;
// kdb-wire's TransactionValueParityTest decodes the same bytes in Kotlin.
const transactionValueGolden = `{"id":"00000000-0000-0001-0000-000000000002","baseVersionHex":"0303030303030303030303030303030303030303030303030303030303030303","timestampMicros":1700000000000000,"authorNodeId":"00000000-0000-0003-0000-000000000004","operations":[{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{\"b\":\"x\"}","value":"AAEC/w==","valueMode":"set"},{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}","valueMode":"clear"},{"kind":"write","docId":"6f9619ff-8b86-d011-b42d-00cf4fc964ff","patch":"{}"}]}`

func TestTransactionCodecCarriesDocumentValue(t *testing.T) {
	doc, _ := codec.UUIDFromString("6f9619ff-8b86-d011-b42d-00cf4fc964ff")
	base, _ := codec.HashFromHex(strings.Repeat("03", 32))
	tx := document.Transaction{
		ID: codec.UUID{MSB: 1, LSB: 2}, BaseVersion: base, Timestamp: codec.TimestampFromEpochMicros(1700000000000000),
		AuthorNodeID: codec.UUID{MSB: 3, LSB: 4},
		Operations: []document.Op{
			document.WriteOp{DocID: doc, Patch: `{"b":"x"}`, Value: []byte{0, 1, 2, 0xff}, ValueMode: document.ValueSet},
			document.WriteOp{DocID: doc, Patch: `{}`, ValueMode: document.ValueClear},
			document.WriteOp{DocID: doc, Patch: `{}`},
		},
	}
	b, err := wire.EncodeTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != transactionValueGolden {
		t.Fatalf("encoded\n %s\nwant\n %s", b, transactionValueGolden)
	}
	back, err := wire.DecodeTransaction(b)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range tx.Operations {
		got := back.Operations[i].(document.WriteOp)
		w := want.(document.WriteOp)
		if !bytes.Equal(got.Value, w.Value) || got.ValueMode != w.ValueMode || got.Patch != w.Patch {
			t.Fatalf("op %d: %+v, want %+v", i, got, w)
		}
	}
	if _, err := wire.DecodeTransaction([]byte(strings.Replace(transactionValueGolden, `"clear"`, `"merge"`, 1))); err == nil {
		t.Fatal("an unknown value mode decoded")
	}
}
