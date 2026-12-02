/**
 * Document values and batch get: the codec against go/cmd/kdb-tsfixtures' doc-values.json (the
 * Go encoder's bytes), and the client's value operations against a fake server.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { Client } from "../src/client.ts";
import { KdbError, KdbUnsupportedError, KdbValueTooLargeError } from "../src/errors.ts";
import { base64ToBytes, bytesToBase64 } from "../src/wire/bytes.ts";
import { WIRE_FEATURE_DOC_GET_BATCH, WIRE_FEATURE_DOC_VALUES } from "../src/wire/document-batch.ts";
import { decodeMessage, encodeMessage } from "../src/wire/envelope.ts";
import { FRAME_HEADER_SIZE } from "../src/wire/frame.ts";
import { contentHash, encodeDocumentBody } from "../src/wire/hash.ts";
import type { MessageKind, TransactionDto } from "../src/wire/messages.ts";
import { FakeServer, HEAD_ONE, sessionAck, sqlOk, type Request } from "./fake-server.ts";
import { bytesToHex, hexToBytes } from "./golden.ts";

interface ValueFrame {
  name: string;
  kind: string;
  typeCode: number;
  correlationId: number;
  frameHex: string;
  envelopeJson?: string;
  payload?: Record<string, unknown>;
}

const golden = JSON.parse(
  readFileSync(join(dirname(fileURLToPath(import.meta.url)), "golden", "doc-values.json"), "utf8"),
) as {
  hashes: Array<{ name: string; docId: string; json: string; valueHex: string; encodedHex: string; contentHash: string }>;
  frames: ValueFrame[];
  transactions: Array<{ name: string; json: string }>;
};

/** A decoded payload in the fixtures' shape: values base64, transactionBytes a number array. */
function normalize(v: unknown, key = ""): unknown {
  if (v instanceof Uint8Array) {
    if (key === "transactionBytes") return Array.from(v);
    return bytesToBase64(v);
  }
  if (Array.isArray(v)) return v.map((x) => normalize(x));
  if (v !== null && typeof v === "object") {
    return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, normalize(x, k)]));
  }
  return v;
}

function expected(f: ValueFrame): Record<string, unknown> {
  if (f.payload) return f.payload;
  const envelope = JSON.parse(f.envelopeJson!) as Record<string, Record<string, unknown>>;
  return envelope[f.kind]!;
}

describe("document values: Go goldens", () => {
  it("hashes a document with its value as Go does", async () => {
    for (const h of golden.hashes) {
      const value = hexToBytes(h.valueHex);
      assert.equal(bytesToHex(encodeDocumentBody(h.docId, h.json, value)), h.encodedHex, h.name);
      assert.equal(await contentHash(h.docId, h.json, value), h.contentHash, h.name);
    }
    // No value and an empty value hash alike, and as before values existed.
    const none = golden.hashes.find((h) => h.name === "noValue")!;
    assert.equal(await contentHash(none.docId, none.json), none.contentHash);
    assert.equal(await contentHash(none.docId, none.json, new Uint8Array(0)), none.contentHash);
  });

  it("decodes each Go value and batch frame", () => {
    for (const f of golden.frames) {
      const frame = hexToBytes(f.frameHex);
      assert.equal(frame[FRAME_HEADER_SIZE], 2, f.name);
      const message = decodeMessage(frame);
      assert.equal(message.kind, f.kind, f.name);
      assert.equal(message.correlationId, f.correlationId, f.name);
      const got = normalize(message.payload) as Record<string, unknown>;
      for (const [key, want] of Object.entries(expected(f))) {
        assert.deepEqual(got[key] ?? null, want ?? null, `${f.name}.${key}`);
      }
    }
  });

  it("encodes each one to the Go frame byte for byte", () => {
    const features = new Set(["binary-frames", "binary-frames-2", WIRE_FEATURE_DOC_GET_BATCH, WIRE_FEATURE_DOC_VALUES]);
    for (const f of golden.frames) {
      const frame = encodeMessage(f.kind as MessageKind, f.correlationId, expected(f), undefined, features);
      assert.equal(bytesToHex(frame), f.frameHex, f.name);
    }
  });

  it("carries a value as base64 in the JSON envelope, as Go does", () => {
    for (const f of golden.frames.filter((x) => x.envelopeJson)) {
      const payload = expected(f);
      // From the client's own form: the value as bytes.
      const raw = typeof payload.value === "string" ? { ...payload, value: base64ToBytes(payload.value) } : payload;
      const frame = encodeMessage(f.kind as MessageKind, f.correlationId, raw);
      const body = new TextDecoder().decode(frame.subarray(FRAME_HEADER_SIZE + 1));
      assert.deepEqual(JSON.parse(body), JSON.parse(f.envelopeJson!), f.name);
    }
  });

  it("refuses TX_COMMIT op values in a JSON envelope", () => {
    const f = golden.frames.find((x) => x.name === "txCommitOpValues")!;
    assert.throws(() => encodeMessage("txCommit", 1, f.payload), /no JSON form/);
  });
});

// --- the client against a fake server ----------------------------------------------------------

const NS = "app/vault";
const DOC = "6f9619ff-8b86-d011-b42d-00cf4fc964ff";

function sample(n: number): Uint8Array {
  return Uint8Array.from({ length: n }, (_, i) => (i * 7) & 0xff);
}

class ValueServer {
  features = ["binary-frames", "binary-frames-2", WIRE_FEATURE_DOC_GET_BATCH, WIRE_FEATURE_DOC_VALUES];
  /** The stored document: JSON text and value. */
  json = `{"name":"ada"}`;
  value: Uint8Array | null = sample(300);
  readonly server = new FakeServer((r) => this.#respond(r));

  async client(): Promise<Client> {
    const client = new Client(this.server);
    await client.handshake({ skipVersionCheck: true });
    return client;
  }

  requests(kind: MessageKind): Request[] {
    return this.server.requests.filter((r) => r.kind === kind);
  }

  async #respond(r: Request): Promise<{ kind: MessageKind; payload: unknown } | undefined> {
    const p = r.payload;
    switch (r.kind) {
      case "handshake":
        return {
          kind: "handshakeAck",
          payload: { accepted: true, negotiatedEncoding: "JSON", protocolVersion: 1, remoteHeads: {}, wireFeatures: this.features },
        };
      case "sessionBegin":
        return sessionAck(NS);
      case "documentGet":
        return {
          kind: "documentGetResult",
          payload: { namespace: NS, docId: p.docId, json: this.json, commitHex: HEAD_ONE, ...(this.value ? { value: this.value } : {}) },
        };
      case "upsert":
        if ((p.value as Uint8Array | undefined)?.length === 999) {
          return { kind: "upsertResult", payload: { namespace: NS, commitHex: "", error: "value of 999 bytes over 998", errorCode: "VALUE_TOO_LARGE" } };
        }
        return { kind: "upsertResult", payload: { namespace: NS, commitHex: HEAD_ONE } };
      case "txCommit":
        return sqlOk(NS);
      case "documentGetBatch": {
        const ids = p.ids as string[];
        const hash = await contentHash(DOC, this.json, this.value);
        return {
          kind: "documentGetBatchResult",
          payload: {
            namespace: NS,
            commitHex: HEAD_ONE,
            entries: ids.map((id) =>
              id === DOC
                ? { id, present: true, contentHash: hash, json: p.hashesOnly ? "" : this.json, value: p.hashesOnly ? undefined : this.value }
                : { id, present: false },
            ),
          },
        };
      }
      default:
        return undefined;
    }
  }
}

function txOf(r: Request): TransactionDto {
  return JSON.parse(new TextDecoder().decode(r.payload.transactionBytes as Uint8Array)) as TransactionDto;
}

describe("document values: client", () => {
  it("offers doc-values and doc-get-batch in the handshake", async () => {
    const s = new ValueServer();
    const client = await s.client();
    const offered = s.server.requests[0]!.payload.wireFeatures as string[];
    assert.ok(offered.includes(WIRE_FEATURE_DOC_VALUES));
    assert.ok(offered.includes(WIRE_FEATURE_DOC_GET_BATCH));
    assert.ok(client.wireFeatures.includes(WIRE_FEATURE_DOC_VALUES));
  });

  it("reads a document with its value and a hash covering both", async () => {
    const s = new ValueServer();
    const client = await s.client();
    const doc = await client.getDocument(NS, DOC);
    assert.deepEqual(doc.value, s.value);
    assert.deepEqual(doc.body, { name: "ada" });
    assert.equal(doc.json, s.json);
    assert.equal(doc.contentHash, await contentHash(DOC, s.json, s.value));
    assert.notEqual(doc.contentHash, await contentHash(DOC, s.json));
    assert.equal(doc.commit, HEAD_ONE);
    // getWithHash covers the value too, so replaceIf (which keeps it) can match.
    assert.equal((await client.getWithHash(NS, DOC)).contentHash, doc.contentHash);

    s.value = null;
    assert.equal((await client.getDocument(NS, DOC)).value, null);
  });

  it("sets, clears and keeps a value through upsertDocument", async () => {
    const s = new ValueServer();
    const client = await s.client();
    const v = sample(64);
    await client.upsertDocument(NS, { docId: DOC, body: { a: 1 }, value: v });
    await client.upsertDocument(NS, { docId: DOC, body: { a: 2 }, clearValue: true });
    await client.upsertDocument(NS, { docId: DOC, body: { a: 3 } });
    const [set, clear, keep] = s.requests("upsert");
    assert.deepEqual(set!.payload.value, v);
    assert.equal(set!.payload.valueMode, "set");
    assert.equal(clear!.payload.valueMode, "clear");
    assert.equal(clear!.payload.value, undefined);
    assert.equal(keep!.payload.valueMode, undefined);
    await assert.rejects(
      client.upsertDocument(NS, { docId: DOC, body: {}, value: v, clearValue: true }),
      (e: unknown) => e instanceof KdbError && /both sets and clears/.test(e.message),
    );
  });

  it("throws KdbValueTooLargeError for VALUE_TOO_LARGE", async () => {
    const s = new ValueServer();
    const client = await s.client();
    await assert.rejects(
      client.upsertDocument(NS, { docId: DOC, body: {}, value: sample(999) }),
      (e: unknown) => e instanceof KdbValueTooLargeError && e.code === "VALUE_TOO_LARGE",
    );
  });

  it("sends a transaction's set values through the TX_COMMIT side channel", async () => {
    const s = new ValueServer();
    const client = await s.client();
    const v = sample(500);
    const other = "00000000-0000-0000-0000-000000000001";
    await client.commit({
      namespace: NS,
      baseVersion: HEAD_ONE,
      writes: [
        { docId: DOC, body: { n: 1 }, value: v },
        { docId: other, body: { n: 2 }, clearValue: true },
        { docId: other, body: { n: 3 } },
      ],
    });
    const [commit] = s.requests("txCommit");
    assert.deepEqual(commit!.payload.opValues, [{ opIndex: 0, value: v }]);
    const ops = txOf(commit!).operations;
    assert.deepEqual(ops.map((o) => [o.value, o.valueMode]), [[undefined, "set"], [undefined, "clear"], [undefined, undefined]]);

    // The op's JSON is Go's, key for key: replaceDocumentIf's write is the side-channel fixture.
    await client.replaceDocumentIf(NS, { docId: DOC, body: { n: 1 }, value: v }, "11".repeat(32));
    const want = JSON.parse(golden.transactions.find((t) => t.name === "replaceSetValueSideChannel")!.json) as TransactionDto;
    const got = txOf(s.requests("txCommit")[1]!);
    assert.equal(JSON.stringify(got.operations), JSON.stringify(want.operations));
    assert.deepEqual(got.preconditions, [{ opIndex: 0, kind: "EXPECT_CONTENT_HASH", contentHashHex: "11".repeat(32) }]);
    assert.deepEqual(s.requests("txCommit")[1]!.payload.opValues, [{ opIndex: 0, value: v }]);

    await client.putDocumentIfAbsent(NS, { docId: DOC, body: { n: 1 }, clearValue: true });
    const put = txOf(s.requests("txCommit")[2]!);
    assert.equal(put.operations[0]!.valueMode, "clear");
    assert.deepEqual(put.preconditions, [{ opIndex: 0, kind: "EXPECT_ABSENT" }]);
    assert.equal(s.requests("txCommit")[2]!.payload.opValues, undefined);
  });

  it("reads a batch with values, hashes and absences", async () => {
    const s = new ValueServer();
    const client = await s.client();
    const missing = "00000000-0000-0000-0000-000000000000";
    const { documents, commit } = await client.getBatch(NS, [DOC, missing, DOC.toUpperCase()]);
    assert.equal(commit, HEAD_ONE);
    assert.equal(documents.length, 3);
    assert.deepEqual(documents[0]!.value, s.value);
    assert.equal(documents[0]!.json, s.json);
    assert.equal(documents[0]!.contentHash, await contentHash(DOC, s.json, s.value));
    assert.deepEqual(documents[1], { docId: missing, present: false, contentHash: "", json: null, value: null });
    assert.equal(documents[2]!.docId, DOC.toUpperCase());

    const hashes = await client.getBatch(NS, [DOC], { hashesOnly: true });
    assert.equal(hashes.documents[0]!.json, null);
    assert.equal(hashes.documents[0]!.value, null);
    assert.equal(hashes.documents[0]!.contentHash, documents[0]!.contentHash);
    assert.equal(s.requests("documentGetBatch")[1]!.payload.hashesOnly, true);

    await assert.rejects(client.getBatch(NS, Array.from({ length: 257 }, () => DOC)), /exceeds 256/);
  });

  it("refuses value operations on a connection without doc-values", async () => {
    const s = new ValueServer();
    s.features = ["binary-frames"];
    const client = await s.client();
    await assert.rejects(client.getDocument(NS, DOC), KdbUnsupportedError);
    await assert.rejects(client.getBatch(NS, [DOC]), KdbUnsupportedError);
    await assert.rejects(client.upsertDocument(NS, { docId: DOC, body: {}, value: sample(4) }), KdbUnsupportedError);
    await assert.rejects(
      client.commit({ namespace: NS, baseVersion: HEAD_ONE, writes: [{ docId: DOC, body: {}, clearValue: true }] }),
      KdbUnsupportedError,
    );
    // A write that keeps the value needs nothing new.
    await client.upsertDocument(NS, { docId: DOC, body: {} });
    assert.equal(s.requests("upsert").length, 1);
  });
});
