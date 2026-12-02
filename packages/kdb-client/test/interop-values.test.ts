/**
 * Live interop for document values and batch get: the TypeScript client against a real
 * kdb-service with values turned on (`--document-value-max-kb 64`), over TCP with binary frames -
 * the setup passwordjar runs against.
 *
 * The server is the binary KDB_SERVICE_BIN names, or one built from this checkout's go/ module
 * into a temporary directory (never go/bin, which may hold another checkout's stale build).
 * Skipped when neither is possible (no Go toolchain).
 *
 * Every case carries its own timeout: building the server and its first write take far longer
 * than a unit test's.
 */

import assert from "node:assert/strict";
import { execFile, execFileSync, spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, before, describe, it } from "node:test";
import { promisify } from "node:util";

import {
  connect,
  contentHash,
  KdbPreconditionError,
  KdbValueTooLargeError,
  WIRE_FEATURE_BINARY,
  WIRE_FEATURE_DOC_GET_BATCH,
  WIRE_FEATURE_DOC_VALUES,
  type Client,
} from "../src/index.ts";
import { KdbNotFoundError } from "../src/errors.ts";
import { randomUuid } from "../src/wire/uuid.ts";

const goDir = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "go");
const NS = "vault/items";
const TIMEOUT = { timeout: 30_000 };

function goAvailable(): boolean {
  try {
    execFileSync("go", ["version"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
}

const enabled = process.env["KDB_SERVICE_BIN"] !== undefined || goAvailable();

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const port = (srv.address() as { port: number }).port;
      srv.close(() => resolve(port));
    });
  });
}

function bytes(n: number, seed = 0): Uint8Array {
  return Uint8Array.from({ length: n }, (_, i) => (i * 7 + seed) & 0xff);
}

describe("live document values against kdb-service", { skip: enabled ? false : "no kdb-service and no go toolchain" }, () => {
  let dir = "";
  let server: ChildProcess | undefined;
  let stderr = "";
  let client: Client;

  before(async () => {
    dir = mkdtempSync(join(tmpdir(), "kdb-ts-values-"));
    let bin = process.env["KDB_SERVICE_BIN"];
    if (!bin) {
      bin = join(dir, "kdb-service");
      await promisify(execFile)("go", ["build", "-o", bin, "./cmd/kdb-service"], { cwd: goDir });
    }
    const port = await freePort();
    server = spawn(
      bin,
      [
        "--data-dir", join(dir, "data"),
        "--namespace", NS,
        "--sql-addr", `tcp://127.0.0.1:${port}?bind=true`,
        "--peer-addr", "",
        "--stream-addr", "",
        "--admin-addr", "",
        "--control-addr", "",
        "--document-value-max-kb", "64",
      ],
      { stdio: ["ignore", "ignore", "pipe"] },
    );
    server.stderr!.on("data", (chunk: Buffer) => {
      stderr += chunk.toString();
    });
    const deadline = Date.now() + 30_000;
    for (;;) {
      try {
        client = await connect(`tcp://127.0.0.1:${port}`, { requestTimeoutMs: 15_000, connectTimeoutMs: 1_000 });
        return;
      } catch (error) {
        if (server.exitCode !== null) throw new Error(`kdb-service exited (${server.exitCode})\n${stderr}`);
        if (Date.now() > deadline) throw new Error(`kdb-service did not accept a connection: ${String(error)}\n${stderr}`);
        await new Promise((r) => setTimeout(r, 100));
      }
    }
  }, { timeout: 300_000 });

  after(async () => {
    await client?.close().catch(() => undefined);
    server?.kill("SIGTERM");
    if (server && server.exitCode === null) await new Promise((r) => server!.once("exit", r));
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it("agrees binary frames, doc-get-batch and doc-values", TIMEOUT, () => {
    for (const f of [WIRE_FEATURE_BINARY, WIRE_FEATURE_DOC_GET_BATCH, WIRE_FEATURE_DOC_VALUES]) {
      assert.ok(client.wireFeatures.includes(f), `${f} not agreed: ${client.wireFeatures}`);
    }
  });

  it("sets, keeps and clears a value through upsertDocument", TIMEOUT, async () => {
    const id = randomUuid();
    const v = bytes(4096);
    await client.upsertDocument(NS, { docId: id, body: { a: 1 }, value: v });
    let doc = await client.getDocument(NS, id);
    assert.deepEqual(doc.body, { a: 1 });
    assert.deepEqual(doc.value, v);

    // Keep: the JSON merges, the value stays.
    await client.upsertDocument(NS, { docId: id, body: { b: 2 } });
    doc = await client.getDocument(NS, id);
    assert.deepEqual(doc.body, { a: 1, b: 2 });
    assert.deepEqual(doc.value, v);
    // The plain read ignores the value; the plain hash covers it.
    assert.deepEqual((await client.get(NS, id)).body, { a: 1, b: 2 });
    assert.equal((await client.getWithHash(NS, id)).contentHash, doc.contentHash);

    await client.upsertDocument(NS, { docId: id, body: {}, clearValue: true });
    doc = await client.getDocument(NS, id);
    assert.equal(doc.value, null);
    assert.equal(doc.contentHash, await contentHash(id, doc.json));
  });

  it("guards a value with putDocumentIfAbsent and replaceDocumentIf", TIMEOUT, async () => {
    const id = randomUuid();
    const v1 = bytes(1000, 1);
    await client.putDocumentIfAbsent(NS, { docId: id, body: { v: 1 }, value: v1 });
    await assert.rejects(client.putDocumentIfAbsent(NS, { docId: id, body: { v: 9 } }), KdbPreconditionError);

    const read = await client.getDocument(NS, id);
    assert.deepEqual(read.value, v1);
    // The server's hash of what it stores is the one this client computed: a replace on it lands.
    const v2 = bytes(2000, 2);
    await client.replaceDocumentIf(NS, { docId: id, body: { v: 2 }, value: v2 }, read.contentHash);
    const now = await client.getDocument(NS, id);
    assert.deepEqual(now.body, { v: 2 });
    assert.deepEqual(now.value, v2);

    // The stale hash no longer matches - not even with the same JSON: the value is in the hash.
    await assert.rejects(
      client.replaceDocumentIf(NS, { docId: id, body: { v: 2 } }, read.contentHash),
      KdbPreconditionError,
    );
    // A replace without a value request keeps the value.
    await client.replaceDocumentIf(NS, { docId: id, body: { v: 3 } }, now.contentHash);
    assert.deepEqual((await client.getDocument(NS, id)).value, v2);
  });

  it("commits values in a transaction through the side channel", TIMEOUT, async () => {
    const a = randomUuid();
    const b = randomUuid();
    await client.upsertDocument(NS, { docId: b, body: { b: 0 }, value: bytes(10) });
    const head = await client.putJSON(NS, randomUuid(), {});
    const va = bytes(60 * 1024, 3);
    await client.commit({
      namespace: NS,
      baseVersion: head,
      writes: [
        { docId: a, body: { a: 1 }, value: va },
        { docId: b, body: { b: 1 }, clearValue: true },
      ],
    });
    assert.deepEqual((await client.getDocument(NS, a)).value, va);
    const gotB = await client.getDocument(NS, b);
    assert.deepEqual(gotB.body, { b: 1 });
    assert.equal(gotB.value, null);
  });

  it("reads values in a batch, with hashes that match getDocument", TIMEOUT, async () => {
    const a = randomUuid();
    const missing = randomUuid();
    const v = bytes(777, 4);
    await client.upsertDocument(NS, { docId: a, body: { x: 1 }, value: v });
    const single = await client.getDocument(NS, a);
    const { documents, commit } = await client.getBatch(NS, [a, missing, a]);
    assert.match(commit, /^[0-9a-f]{64}$/);
    assert.deepEqual(documents[0]!.value, v);
    assert.deepEqual(JSON.parse(documents[0]!.json!), { x: 1 });
    assert.equal(documents[0]!.contentHash, single.contentHash);
    assert.equal(documents[1]!.present, false);
    assert.deepEqual(documents[2]!.value, v);

    const hashes = await client.getBatch(NS, [a], { hashesOnly: true });
    assert.equal(hashes.documents[0]!.value, null);
    assert.equal(hashes.documents[0]!.contentHash, single.contentHash);
  });

  it("refuses a value over the namespace cap with KdbValueTooLargeError", TIMEOUT, async () => {
    const id = randomUuid();
    await assert.rejects(
      client.upsertDocument(NS, { docId: id, body: {}, value: bytes(64 * 1024 + 1) }),
      (e: unknown) => e instanceof KdbValueTooLargeError && e.code === "VALUE_TOO_LARGE",
    );
    await assert.rejects(
      client.putDocumentIfAbsent(NS, { docId: id, body: {}, value: bytes(64 * 1024 + 1) }),
      KdbValueTooLargeError,
    );
    // Never truncated, never written.
    await assert.rejects(client.getDocument(NS, id), KdbNotFoundError);
    // Exactly the cap is fine.
    await client.upsertDocument(NS, { docId: id, body: {}, value: bytes(64 * 1024) });
    assert.equal((await client.getDocument(NS, id)).value!.length, 64 * 1024);
  });
});
