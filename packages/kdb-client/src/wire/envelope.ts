/**
 * The payload envelope: `{"kind": "<name>", "<name>": {...}}`.
 *
 * Matches `payloadEnvelope` in go/kdb/wire/payload_dto.go, where the `kind` string and the key
 * holding the payload are always the same name.
 */

import { KdbProtocolError } from "../errors.ts";
import { decodeAttachmentBody, encodeAttachmentBody } from "./attachments.ts";
import { decodeDocumentBatchBody, encodeDocumentBatchBody } from "./document-batch.ts";
import {
  decodeBinaryBody,
  ENCODING_BINARY,
  ENCODING_BINARY_ZSTD,
  encodeBinaryBody,
  hasBinaryForm,
  WIRE_FEATURE_BINARY,
  zstdDecompress,
} from "./binary.ts";
import {
  decodeFrameBody,
  ENCODING_JSON,
  encodeFrame,
  encodeFrameBody,
  type FrameHeader,
  parseEnvelope,
} from "./frame.ts";
import { type MessageKind, TYPE_CODE_BY_KIND } from "./messages.ts";
import { bytesToBase64 } from "./bytes.ts";

export interface WireMessage<K extends MessageKind = MessageKind, P = unknown> {
  kind: K;
  payload: P;
  correlationId: number;
  header?: FrameHeader;
}

const CORE_BINARY: ReadonlySet<string> = new Set([WIRE_FEATURE_BINARY]);

/**
 * Builds a frame carrying one message. `features` are the wire features the handshake agreed
 * (`true` is WIRE_FEATURE_BINARY alone): a kind they give a binary form goes out as a binary
 * body; every other kind, and every message on a JSON connection, as the JSON envelope.
 */
export function encodeMessage(
  kind: MessageKind,
  correlationId: number,
  payload: unknown,
  maxFrameBytes?: number,
  features: boolean | ReadonlySet<string> = false,
): Uint8Array {
  const options: { maxFrameBytes?: number } = {};
  if (maxFrameBytes !== undefined) options.maxFrameBytes = maxFrameBytes;
  // Attachment and batch-get messages are always binary bodies: they have no JSON form at all.
  const attachmentBody = encodeAttachmentBody(kind, payload) ?? encodeDocumentBatchBody(kind, payload);
  if (attachmentBody !== undefined) {
    return encodeFrameBody(TYPE_CODE_BY_KIND[kind], correlationId, ENCODING_BINARY, attachmentBody, options);
  }
  const agreed = features === true ? CORE_BINARY : features === false ? undefined : features;
  if (agreed !== undefined && hasBinaryForm(kind, agreed)) {
    const body = encodeBinaryBody(kind, payload);
    if (body !== undefined) {
      return encodeFrameBody(TYPE_CODE_BY_KIND[kind], correlationId, ENCODING_BINARY, body, options);
    }
  }
  const envelope: Record<string, unknown> = { kind, [kind]: jsonPayload(kind, payload) };
  return encodeFrame(TYPE_CODE_BY_KIND[kind], correlationId, envelope, options);
}

/**
 * The payload as the JSON envelope carries it: a document value as base64 (Go's encoding/json
 * form for []byte), never a Uint8Array, which JSON.stringify would write as an object.
 */
function jsonPayload(kind: MessageKind, payload: unknown): unknown {
  if (payload === null || typeof payload !== "object") return payload;
  const p = payload as Record<string, unknown>;
  if (kind === "txCommit" && Array.isArray(p.opValues) && p.opValues.length > 0) {
    // Binary bodies only: in JSON a write's value travels inside the transaction.
    throw new KdbProtocolError("kdb: TX_COMMIT op values have no JSON form; put the values in the transaction");
  }
  if (!(p.value instanceof Uint8Array)) return payload;
  return { ...p, value: p.value.length > 0 ? bytesToBase64(p.value) : undefined };
}

/**
 * Parses a frame into a message.
 *
 * Dispatch is on the envelope's `kind`, never on the header's type code - see
 * TYPE_CODE_BY_KIND's note on handshakeAck sharing 0x01 with handshake.
 */
export function decodeMessage(frame: Uint8Array, maxFrameBytes?: number): WireMessage {
  const decoded = decodeFrameBody(frame, maxFrameBytes);
  const { header, encodingTag } = decoded;
  let body = decoded.body;
  if (encodingTag === ENCODING_BINARY_ZSTD) {
    if (zstdDecompress === null) {
      throw new KdbProtocolError("kdb: a zstd frame arrived, but this runtime has no zstd decoder");
    }
    try {
      body = zstdDecompress(body);
    } catch (cause) {
      throw new KdbProtocolError("kdb: invalid zstd frame body", { cause });
    }
  }
  if (encodingTag === ENCODING_BINARY || encodingTag === ENCODING_BINARY_ZSTD) {
    // A binary body has no `kind`: it is the header's type code, which is unambiguous here
    // because the handshake and its ack - the one pair sharing a code - never go binary.
    const { kind, payload } =
      decodeAttachmentBody(header.typeCode, body) ??
      decodeDocumentBatchBody(header.typeCode, body) ??
      decodeBinaryBody(header.typeCode, body);
    return { kind, payload, correlationId: header.correlationId, header };
  }
  if (encodingTag !== ENCODING_JSON) {
    throw new KdbProtocolError(
      `kdb: unsupported payload encoding tag 0x${encodingTag.toString(16)} ` +
        "(this client reads JSON and binary frames only)",
    );
  }
  const envelope = parseEnvelope(body);
  const kind = envelope["kind"];
  if (typeof kind !== "string" || kind === "") {
    throw new KdbProtocolError("kdb: payload envelope has no `kind`");
  }
  const payload = envelope[kind];
  if (payload === undefined) {
    throw new KdbProtocolError(`kdb: envelope of kind "${kind}" carries no "${kind}" payload`);
  }
  return {
    kind: kind as MessageKind,
    payload,
    correlationId: header.correlationId,
    header,
  };
}

/**
 * True for the kinds this client can act on.
 *
 * Peer-sync, stream and DAG messages (0x02-0x0D, 0x18) belong to a peer's vocabulary, not a
 * client's. One arriving here is not a protocol violation worth tearing the connection down
 * for - the server may legitimately broadcast to a connection it also serves SQL on - so an
 * unknown kind is dropped with a warning rather than thrown.
 */
export function isClientKind(kind: string): kind is MessageKind {
  return Object.hasOwn(TYPE_CODE_BY_KIND, kind);
}
