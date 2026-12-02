/**
 * Batch point reads (DOCUMENT_GET_BATCH 0x58 -> DOCUMENT_GET_BATCH_RESULT 0x59), matching
 * go/kdb/wire/document_batch_ops.go, and the wire features for document values.
 *
 * Like the attachment messages these are ALWAYS binary bodies (tag 2) and have no JSON envelope
 * form: ids travel as their 16 raw bytes, content hashes as their 32, a value as raw bytes. A
 * client sends them only to a server that acked WIRE_FEATURE_DOC_GET_BATCH.
 */

import { malformed, Reader, valueBytes, Writer } from "./binary.ts";
import { fromHex, toHex } from "./bytes.ts";
import { KdbProtocolError } from "../errors.ts";
import { MSG, type MessageKind } from "./messages.ts";
import { uuidFromBytes, uuidToBytes } from "./uuid.ts";

/** The peer serves DOCUMENT_GET_BATCH. Only meaningful with WIRE_FEATURE_BINARY. */
export const WIRE_FEATURE_DOC_GET_BATCH = "doc-get-batch";
/**
 * The peer reads and writes document values: Upsert's value/valueMode, DocumentGetResult's and a
 * batch entry's value, a transaction write's value and valueMode, and TxCommit's raw op values.
 * Only meaningful with WIRE_FEATURE_BINARY. A server acks it whether or not a namespace has values
 * on; a write of one to a namespace without is refused with VALUE_TOO_LARGE.
 */
export const WIRE_FEATURE_DOC_VALUES = "doc-values";

/** The most ids one batch may carry; more is refused with RESOURCE_EXHAUSTED. */
export const MAX_DOCUMENT_GET_BATCH_IDS = 256;

export interface DocumentGetBatchDto {
  namespace: string;
  ids: string[];
  /** Serve only once main contains this commit (the single get's session token). */
  minCommit?: string;
  /** Content hashes only, no bodies. */
  hashesOnly?: boolean;
}

export interface DocumentGetBatchEntryDto {
  id: string;
  present: boolean;
  /** Lowercase hex; "" when absent. */
  contentHash: string;
  /** "" when absent or hashes-only. */
  json: string;
  /** The document's value; empty for none, or when absent or hashes-only. */
  value: Uint8Array;
}

export interface DocumentGetBatchResultDto {
  namespace: string;
  commitHex: string;
  entries: DocumentGetBatchEntryDto[];
  error: string;
  errorCode: string;
  retryAfterMs: number;
}

const KIND_BY_TYPE_CODE: ReadonlyMap<number, MessageKind> = new Map<number, MessageKind>([
  [MSG.DOCUMENT_GET_BATCH, "documentGetBatch"],
  [MSG.DOCUMENT_GET_BATCH_RESULT, "documentGetBatchResult"],
]);

type Dto = Record<string, unknown>;

/** A list UUID: its 16 bytes even when all zero (the zero id is a document id like any other). */
function listUuid(w: Writer, field: number, id: string): void {
  w.bytesField(field, uuidToBytes(id));
}

/** Encodes a batch message's binary body; undefined for any other kind. */
export function encodeDocumentBatchBody(kind: MessageKind, payload: unknown): Uint8Array | undefined {
  const p = (payload ?? {}) as Dto;
  const w = new Writer();
  switch (kind) {
    case "documentGetBatch":
      w.string(1, p.namespace as string | undefined);
      for (const id of (p.ids as string[] | undefined) ?? []) listUuid(w, 2, id);
      w.string(3, p.minCommit as string | undefined);
      w.bool(4, p.hashesOnly === true);
      break;
    case "documentGetBatchResult":
      w.string(1, p.namespace as string | undefined);
      w.string(2, p.commitHex as string | undefined);
      for (const e of (p.entries as Dto[] | undefined) ?? []) {
        const sub = new Writer();
        listUuid(sub, 1, e.id as string);
        sub.bool(2, e.present === true);
        if (e.present === true && typeof e.contentHash === "string" && e.contentHash !== "") {
          const h = fromHex(e.contentHash);
          if (h.length !== 32) throw new KdbProtocolError(`kdb: content hash is not 32 bytes: ${e.contentHash}`);
          if (!h.every((x) => x === 0)) sub.bytesField(3, h);
        }
        sub.string(4, e.json as string | undefined);
        sub.bytes(5, valueBytes(e.value));
        w.bytesField(3, sub.finish());
      }
      w.string(4, p.error as string | undefined);
      w.string(5, p.errorCode as string | undefined);
      w.int(6, p.retryAfterMs as number | undefined);
      break;
    default:
      return undefined;
  }
  return w.finish();
}

function readUuid(r: Reader, wt: number): string {
  const b = r.bytes(wt);
  if (b.length !== 16) throw malformed("a UUID field is not 16 bytes");
  return uuidFromBytes(b);
}

function readEntry(b: Uint8Array): DocumentGetBatchEntryDto {
  const r = new Reader(b);
  const e: DocumentGetBatchEntryDto = { id: "", present: false, contentHash: "", json: "", value: new Uint8Array(0) };
  while (!r.done) {
    const { field, wireType } = r.next();
    switch (field) {
      case 1:
        e.id = readUuid(r, wireType);
        break;
      case 2:
        e.present = r.int(wireType) !== 0;
        break;
      case 3: {
        const h = r.bytes(wireType);
        if (h.length !== 32) throw malformed("a hash field is not 32 bytes");
        e.contentHash = toHex(h);
        break;
      }
      case 4:
        e.json = r.string(wireType);
        break;
      case 5:
        e.value = new Uint8Array(r.bytes(wireType));
        break;
      default:
        r.skip(wireType);
    }
  }
  return e;
}

/**
 * Decodes a batch message's binary body into its DTO, every field present (absent ones at their
 * zero value). Undefined for a type code that is not a batch message.
 */
export function decodeDocumentBatchBody(
  typeCode: number,
  body: Uint8Array,
): { kind: MessageKind; payload: Dto } | undefined {
  const kind = KIND_BY_TYPE_CODE.get(typeCode);
  if (kind === undefined) return undefined;
  const r = new Reader(body);
  if (kind === "documentGetBatch") {
    const p: DocumentGetBatchDto & Dto = { namespace: "", ids: [], minCommit: "", hashesOnly: false };
    while (!r.done) {
      const { field, wireType } = r.next();
      if (field === 1) p.namespace = r.string(wireType);
      else if (field === 2) p.ids.push(readUuid(r, wireType));
      else if (field === 3) p.minCommit = r.string(wireType);
      else if (field === 4) p.hashesOnly = r.int(wireType) !== 0;
      else r.skip(wireType);
    }
    return { kind, payload: p };
  }
  const p: DocumentGetBatchResultDto & Dto = {
    namespace: "", commitHex: "", entries: [], error: "", errorCode: "", retryAfterMs: 0,
  };
  while (!r.done) {
    const { field, wireType } = r.next();
    switch (field) {
      case 1:
        p.namespace = r.string(wireType);
        break;
      case 2:
        p.commitHex = r.string(wireType);
        break;
      case 3:
        p.entries.push(readEntry(r.bytes(wireType)));
        break;
      case 4:
        p.error = r.string(wireType);
        break;
      case 5:
        p.errorCode = r.string(wireType);
        break;
      case 6:
        p.retryAfterMs = r.int(wireType);
        break;
      default:
        r.skip(wireType);
    }
  }
  return { kind, payload: p };
}
