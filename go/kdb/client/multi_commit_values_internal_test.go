package client

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/wire"
)

// A cross-namespace commit puts set values beside their part only when the server reads
// TX_COMMIT_MULTI field 3. A server that acked doc-values before that field existed would skip it
// and commit the writes with their values empty, so to it the values stay inline as base64.
func TestMultiCommitPartsSendRawValuesOnlyToAServerThatReadsThem(t *testing.T) {
	secret := []byte{0, 0xfe, 'p', 'w'}
	txs := []Transaction{
		{Namespace: "a", Writes: []DocWrite{
			{DocID: "6f9619ff-8b86-d011-b42d-00cf4fc964ff", JSON: []byte(`{}`)},
			{DocID: "7f9619ff-8b86-d011-b42d-00cf4fc964ff", JSON: []byte(`{}`), Value: secret},
		}},
		{Namespace: "b", Writes: []DocWrite{{DocID: "8f9619ff-8b86-d011-b42d-00cf4fc964ff", JSON: []byte(`{}`), ClearValue: true}}},
	}
	base := []string{wire.WireFeatureBinary, wire.WireFeatureBinary2, wire.WireFeatureDocValues}
	inline := base64.StdEncoding.EncodeToString(secret)

	raw, err := (&Client{features: append(base, wire.WireFeatureMultiOpValues)}).multiCommitParts(txs)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw[0].OpValues) != 1 || raw[0].OpValues[0].OpIndex != 1 || !bytes.Equal(raw[0].OpValues[0].Value, secret) || raw[1].OpValues != nil {
		t.Fatalf("raw op values: %+v / %+v", raw[0].OpValues, raw[1].OpValues)
	}
	if bytes.Contains(raw[0].TransactionBytes, []byte(inline)) {
		t.Fatalf("value sent raw and inline: %s", raw[0].TransactionBytes)
	}
	tx, err := wire.DecodeTransaction(raw[0].TransactionBytes)
	if err != nil {
		t.Fatal(err)
	}
	if w := tx.Operations[1].(document.WriteOp); w.ValueMode != document.ValueSet || len(w.Value) != 0 {
		t.Fatalf("the write a raw value names: %+v", w)
	}
	if w := tx.Operations[0].(document.WriteOp); w.ValueMode != document.ValueKeep {
		t.Fatalf("a write without a value: %+v", w)
	}
	if tx, _ := wire.DecodeTransaction(raw[1].TransactionBytes); tx.Operations[0].(document.WriteOp).ValueMode != document.ValueClear {
		t.Fatal("a clear did not survive")
	}

	old, err := (&Client{features: base}).multiCommitParts(txs)
	if err != nil {
		t.Fatal(err)
	}
	if old[0].OpValues != nil || !bytes.Contains(old[0].TransactionBytes, []byte(inline)) {
		t.Fatalf("without multi-op-values: op values %+v, transaction %s", old[0].OpValues, old[0].TransactionBytes)
	}

	// No doc-values at all: a value write is refused before anything is sent.
	if _, err := (&Client{features: []string{wire.WireFeatureBinary}}).multiCommitParts(txs); err == nil {
		t.Fatal("a value went to a server without doc-values")
	}
}
