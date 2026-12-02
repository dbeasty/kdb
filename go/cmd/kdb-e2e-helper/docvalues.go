package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strings"

	"github.com/limidus/kdb/go/kdb/client"
)

// Document-value commands: the passwordjar-shaped flows (JSON plus a small opaque value per
// record, compare-and-set over both, batch reads) driven against real services.
//
// Every command prints one JSON object on stdout and exits 0 when the server answered, even with
// a refusal: {"ok":false,"error":"precondition"|"value_too_large"|"not_found"|"other",...}. A
// non-zero exit means the helper itself failed (bad flags, no connection).
var valueCommands = map[string]bool{
	"vput": true, "vget": true, "vbatch": true, "vload": true,
}

type valueFlags struct {
	cf                     commonFlags
	docID, jsonBody, mode  string
	valueHex, valueFile    string
	expect, ids            string
	clearValue, hashesOnly bool
	count, valueBytes      int
	seed                   int64
	prefix                 string
}

func runValues(cmd string, args []string) error {
	fs := flag.NewFlagSet("kdb-e2e-helper "+cmd, flag.ExitOnError)
	var f valueFlags
	f.cf.register(fs)
	fs.StringVar(&f.docID, "doc-id", "", "document id (32 hex chars)")
	fs.StringVar(&f.jsonBody, "json", "{}", "document JSON")
	fs.StringVar(&f.mode, "mode", "upsert", "vput: upsert | create | replace-if")
	fs.StringVar(&f.valueHex, "value-hex", "", "vput: the value, hex encoded (empty keeps the stored value)")
	fs.StringVar(&f.valueFile, "value-file", "", "vput: read the value from this file (one argument is capped at 128 KiB on Linux)")
	fs.BoolVar(&f.clearValue, "clear-value", false, "vput: remove the value")
	fs.StringVar(&f.expect, "expect", "", "vput replace-if: the expected content hash")
	fs.StringVar(&f.ids, "ids", "", "vbatch: comma-separated document ids")
	fs.BoolVar(&f.hashesOnly, "hashes-only", false, "vbatch: hashes without bodies")
	fs.IntVar(&f.count, "count", 100, "vload: documents to write")
	fs.IntVar(&f.valueBytes, "value-bytes", 3072, "vload: value size")
	fs.Int64Var(&f.seed, "seed", 1, "vload: random seed (values and ids)")
	fs.StringVar(&f.prefix, "prefix", "", "vload: 8-hex-char id prefix (default from seed)")
	_ = fs.Parse(args)
	if f.cf.addr == "" || f.cf.namespace == "" {
		return fmt.Errorf("--addr and --namespace are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), f.cf.timeout)
	defer cancel()
	cl, err := f.cf.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()

	var out map[string]any
	switch cmd {
	case "vput":
		out, err = vput(ctx, cl, f)
	case "vget":
		out, err = vget(ctx, cl, f)
	case "vbatch":
		out, err = vbatch(ctx, cl, f)
	case "vload":
		out, err = vload(ctx, cl, f)
	}
	if err != nil {
		out = refusal(err)
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

// refusal turns a server answer that refused the request into the JSON the tests match on.
func refusal(err error) map[string]any {
	var pre *client.PreconditionError
	var tooLarge *client.ValueTooLargeError
	switch {
	case errors.As(err, &pre):
		return map[string]any{"ok": false, "error": "precondition", "actual": pre.ActualHash, "message": err.Error()}
	case errors.As(err, &tooLarge):
		return map[string]any{"ok": false, "error": "value_too_large", "message": err.Error()}
	case errors.Is(err, client.ErrNotFound):
		return map[string]any{"ok": false, "error": "not_found"}
	default:
		return map[string]any{"ok": false, "error": "other", "message": err.Error()}
	}
}

func (f valueFlags) write() (client.DocWrite, error) {
	w := client.DocWrite{DocID: f.docID, JSON: []byte(f.jsonBody), ClearValue: f.clearValue}
	if f.valueHex != "" {
		v, err := hex.DecodeString(f.valueHex)
		if err != nil {
			return w, fmt.Errorf("--value-hex: %w", err)
		}
		w.Value = v
	}
	if f.valueFile != "" {
		v, err := os.ReadFile(f.valueFile)
		if err != nil {
			return w, err
		}
		w.Value = v
	}
	return w, nil
}

func vput(ctx context.Context, cl *client.Client, f valueFlags) (map[string]any, error) {
	w, err := f.write()
	if err != nil {
		return nil, err
	}
	var commit string
	switch f.mode {
	case "upsert":
		commit, err = cl.UpsertDocument(ctx, f.cf.namespace, w)
	case "create":
		commit, err = cl.PutDocumentIfAbsent(ctx, f.cf.namespace, w)
	case "replace-if":
		commit, err = cl.ReplaceDocumentIf(ctx, f.cf.namespace, w, f.expect)
	default:
		return nil, fmt.Errorf("unknown --mode %q", f.mode)
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "commit": commit}, nil
}

func vget(ctx context.Context, cl *client.Client, f valueFlags) (map[string]any, error) {
	doc, commit, err := cl.GetDocument(ctx, f.cf.namespace, f.docID)
	if errors.Is(err, client.ErrNotFound) {
		return map[string]any{"ok": true, "present": false, "commit": commit}, nil
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"ok": true, "present": true, "commit": commit, "hash": doc.ContentHash,
		"json": json.RawMessage(doc.JSON), "value_hex": hex.EncodeToString(doc.Value),
	}, nil
}

func vbatch(ctx context.Context, cl *client.Client, f valueFlags) (map[string]any, error) {
	ids := strings.Split(f.ids, ",")
	docs, commit, err := cl.GetBatch(ctx, f.cf.namespace, ids, client.BatchOptions{HashesOnly: f.hashesOnly})
	if err != nil {
		return nil, err
	}
	entries := make([]map[string]any, len(docs))
	for i, d := range docs {
		e := map[string]any{"id": d.ID, "present": d.Present, "hash": d.ContentHash}
		if d.JSON != nil {
			e["json"] = json.RawMessage(d.JSON)
		}
		if d.Value != nil {
			e["value_hex"] = hex.EncodeToString(d.Value)
		}
		entries[i] = e
	}
	return map[string]any{"ok": true, "commit": commit, "docs": entries}, nil
}

// vload creates --count records with random values (incompressible, like ciphertext) and ids
// with every bit random, as an HMAC would make them, then prints {id: value hex} so a test can
// check that a replica holds exactly these bytes.
func vload(ctx context.Context, cl *client.Client, f valueFlags) (map[string]any, error) {
	rng := rand.New(rand.NewSource(f.seed))
	written := make(map[string]string, f.count)
	var commit string
	for i := 0; i < f.count; i++ {
		id := make([]byte, 16)
		rng.Read(id)
		if f.prefix != "" {
			p, err := hex.DecodeString(f.prefix)
			if err != nil || len(p) != 4 {
				return nil, fmt.Errorf("--prefix must be 8 hex chars")
			}
			copy(id, p)
		}
		value := make([]byte, f.valueBytes)
		rng.Read(value)
		docID := hex.EncodeToString(id)
		var err error
		commit, err = cl.UpsertDocument(ctx, f.cf.namespace, client.DocWrite{
			DocID: docID, JSON: []byte(fmt.Sprintf(`{"n":%d,"seed":%d}`, i, f.seed)), Value: value,
		})
		if err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
		written[docID] = hex.EncodeToString(value)
	}
	return map[string]any{"ok": true, "commit": commit, "docs": written}, nil
}
