// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Actual Budget's sync wire format — the protobuf messages the loot-core sync
// client speaks to a sync target (see packages/crdt/src/proto/sync.proto in this
// fork). The SolidSyncBackend speaks the SAME wire format, so the loot-core
// sync code (encoder.ts / index.ts `_fullSync`) does not change: the backend is a
// drop-in replacement for the HTTP `/sync` POST against the upstream sync-server.
//
// We re-declare the protobuf schema here (rather than importing `@actual-app/crdt`)
// so this package is BUILDABLE WITHOUT the Actual monorepo — it carries the exact
// same proto3 message shapes (byte-compatible). The schema must stay in lock-step
// with packages/crdt/src/proto/sync.proto; the round-trip test in
// `wire.test.ts` is the drift guard (a fixture encoded by these schemas decodes to
// the expected field values).
//
// CRDT-FIDELITY NOTE (a documented risk — see README/REPORT): this is a
// reverse-engineered re-declaration of Actual's wire format. The append-log model
// it drives is correct against the sync-simple.js server semantics studied in this
// fork, but a future Actual protocol bump (a new field, a changed envelope) would
// require updating this schema in lock-step. The drift guard (wire.test.ts) catches
// a SHAPE change; a SEMANTIC change in the merkle/HLC protocol is the open risk.

// ---------------------------------------------------------------------------
// proto3 binary codec for exactly the three sync messages — hand-written so we
// need no codegen step and no @actual-app/crdt build (`ignore-scripts=true`
// friendly). Field numbers MUST match sync.proto exactly.
// ---------------------------------------------------------------------------

/**
 * `MessageEnvelope` — one CRDT message: an HLC `timestamp` string keying an
 * (opaque, possibly app-encrypted) `content` byte blob. This is the unit the
 * append-log stores. We NEVER decode `content` — it is opaque to the backend
 * (it may be an encrypted `EncryptedData` blob; only the Actual client holds the
 * key). The backend keys, dedups, orders and projects-pointers by `timestamp`.
 */
export interface MessageEnvelope {
  timestamp: string;
  isEncrypted: boolean;
  content: Uint8Array;
}

/**
 * Which `MessageEnvelope` fields were ACTUALLY present on the wire — distinct from
 * the proto3-defaulted values. A permissive proto reader silently fills missing
 * fields with their proto3 defaults (`''`, `false`, empty bytes), which makes a
 * VALID-PROTOBUF TRUNCATION (a body containing only field 1) indistinguishable from
 * a complete message at the value level. Tracking presence lets a security-critical
 * caller (the sync backend's `readMessage`) REJECT such a truncation fail-closed
 * rather than trusting a defaulted field. `true` ⇒ the field's tag was seen on the
 * wire; `false` ⇒ it was absent (and the corresponding value is the proto3 default).
 */
export interface EnvelopeFieldPresence {
  timestamp: boolean;
  isEncrypted: boolean;
  content: boolean;
}

/** A decoded envelope plus which of its fields were genuinely present on the wire. */
export interface DecodedEnvelope {
  envelope: MessageEnvelope;
  present: EnvelopeFieldPresence;
}

/** `SyncRequest` — the client's push: messages since `since`, for a `fileId`/`groupId`. */
export interface SyncRequest {
  messages: MessageEnvelope[];
  fileId: string;
  groupId: string;
  keyId: string;
  since: string;
}

/** `SyncResponse` — the server's reply: messages the client is missing + the merkle trie JSON. */
export interface SyncResponse {
  messages: MessageEnvelope[];
  merkle: string;
}

// proto3 wire types used here: VARINT(0) for bool, LEN(2) for string/bytes/message.

const WIRE_VARINT = 0;
const WIRE_LEN = 2;

function tag(fieldNo: number, wireType: number): number {
  return (fieldNo << 3) | wireType;
}

function encodeVarint(value: number): Uint8Array {
  // Non-negative integers only (field tags + lengths + bool).
  if (value < 0 || !Number.isInteger(value)) {
    throw new RangeError(`encodeVarint: expected a non-negative integer, got ${value}`);
  }
  const out: number[] = [];
  let v = value;
  do {
    let byte = v & 0x7f;
    v = Math.floor(v / 128);
    if (v > 0) byte |= 0x80;
    out.push(byte);
  } while (v > 0);
  return Uint8Array.from(out);
}

class Reader {
  private pos = 0;
  constructor(private readonly buf: Uint8Array) {}

  get eof(): boolean {
    return this.pos >= this.buf.length;
  }

  readVarint(): number {
    let result = 0;
    let shift = 1;
    for (;;) {
      if (this.pos >= this.buf.length) {
        throw new RangeError('proto: truncated varint');
      }
      const byte = this.buf[this.pos++]!;
      result += (byte & 0x7f) * shift;
      if ((byte & 0x80) === 0) break;
      shift *= 128;
      if (shift > 2 ** 53) {
        throw new RangeError('proto: varint overflows safe integer range');
      }
    }
    return result;
  }

  readBytes(): Uint8Array {
    const len = this.readVarint();
    if (this.pos + len > this.buf.length) {
      throw new RangeError('proto: truncated length-delimited field');
    }
    const slice = this.buf.slice(this.pos, this.pos + len);
    this.pos += len;
    return slice;
  }

  readString(): string {
    return new TextDecoder().decode(this.readBytes());
  }

  skip(wireType: number): void {
    switch (wireType) {
      case WIRE_VARINT:
        this.readVarint();
        break;
      case WIRE_LEN:
        this.readBytes();
        break;
      default:
        throw new RangeError(`proto: unsupported wire type ${wireType}`);
    }
  }
}

function concat(parts: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const p of parts) total += p.length;
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.length;
  }
  return out;
}

function lenField(fieldNo: number, body: Uint8Array): Uint8Array {
  return concat([encodeVarint(tag(fieldNo, WIRE_LEN)), encodeVarint(body.length), body]);
}

function stringField(fieldNo: number, value: string): Uint8Array {
  if (value.length === 0) return new Uint8Array(0); // proto3 default — omit.
  return lenField(fieldNo, new TextEncoder().encode(value));
}

function bytesField(fieldNo: number, value: Uint8Array): Uint8Array {
  if (value.length === 0) return new Uint8Array(0);
  return lenField(fieldNo, value);
}

function boolField(fieldNo: number, value: boolean): Uint8Array {
  if (!value) return new Uint8Array(0); // proto3 default — omit.
  return concat([encodeVarint(tag(fieldNo, WIRE_VARINT)), encodeVarint(1)]);
}

// ---- MessageEnvelope { timestamp=1 string, isEncrypted=2 bool, content=3 bytes } ----

export function encodeEnvelope(env: MessageEnvelope): Uint8Array {
  return concat([
    stringField(1, env.timestamp),
    boolField(2, env.isEncrypted),
    bytesField(3, env.content),
  ]);
}

/**
 * Decode a `MessageEnvelope` AND record which fields were actually present on the
 * wire. The proto reader is permissive (a missing field defaults rather than
 * throwing), so the `present` flags are the ONLY reliable way to distinguish a
 * complete message from a valid-protobuf TRUNCATION exactly at a field boundary —
 * e.g. a body carrying only field 1 decodes to a defaulted-empty content/flag.
 * Security-critical readers MUST consult `present` (see `syncBackend.readMessage`)
 * rather than trusting the defaulted values.
 *
 * A field tag that appears MORE THAN ONCE keeps proto's last-wins value semantics
 * but still records presence as `true` (it was on the wire). A field truncated
 * MID-value still throws via the `Reader` (that is a different, already-rejected
 * class of corruption).
 */
export function decodeEnvelopeWithPresence(buf: Uint8Array): DecodedEnvelope {
  const r = new Reader(buf);
  const envelope: MessageEnvelope = {
    timestamp: '',
    isEncrypted: false,
    content: new Uint8Array(0),
  };
  const present: EnvelopeFieldPresence = {
    timestamp: false,
    isEncrypted: false,
    content: false,
  };
  while (!r.eof) {
    const t = r.readVarint();
    const fieldNo = t >> 3;
    const wireType = t & 0x7;
    switch (fieldNo) {
      case 1:
        envelope.timestamp = r.readString();
        present.timestamp = true;
        break;
      case 2:
        envelope.isEncrypted = r.readVarint() !== 0;
        present.isEncrypted = true;
        break;
      case 3:
        envelope.content = r.readBytes();
        present.content = true;
        break;
      default:
        r.skip(wireType);
    }
  }
  return { envelope, present };
}

/**
 * Decode a `MessageEnvelope`, applying proto3 defaults to any absent field. This is
 * the value-only view used by the wire codec / `SyncRequest`/`SyncResponse` decoders
 * where proto3 default semantics are correct. To reject a valid-protobuf truncation
 * fail-closed (a stored CRDT message must carry all three fields), use
 * `decodeEnvelopeWithPresence` and check the `present` flags — `decodeEnvelope`
 * alone CANNOT tell a truncation from a complete message.
 */
export function decodeEnvelope(buf: Uint8Array): MessageEnvelope {
  return decodeEnvelopeWithPresence(buf).envelope;
}

// ---- SyncRequest { messages=1 repeated, fileId=2, groupId=3, keyId=5, since=6 } ----

export function encodeSyncRequest(req: SyncRequest): Uint8Array {
  const parts: Uint8Array[] = [];
  for (const m of req.messages) parts.push(lenField(1, encodeEnvelope(m)));
  parts.push(stringField(2, req.fileId));
  parts.push(stringField(3, req.groupId));
  parts.push(stringField(5, req.keyId));
  parts.push(stringField(6, req.since));
  return concat(parts);
}

export function decodeSyncRequest(buf: Uint8Array): SyncRequest {
  const r = new Reader(buf);
  const req: SyncRequest = { messages: [], fileId: '', groupId: '', keyId: '', since: '' };
  while (!r.eof) {
    const t = r.readVarint();
    const fieldNo = t >> 3;
    const wireType = t & 0x7;
    switch (fieldNo) {
      case 1:
        req.messages.push(decodeEnvelope(r.readBytes()));
        break;
      case 2:
        req.fileId = r.readString();
        break;
      case 3:
        req.groupId = r.readString();
        break;
      case 5:
        req.keyId = r.readString();
        break;
      case 6:
        req.since = r.readString();
        break;
      default:
        r.skip(wireType);
    }
  }
  return req;
}

// ---- SyncResponse { messages=1 repeated, merkle=2 string } ----

export function encodeSyncResponse(res: SyncResponse): Uint8Array {
  const parts: Uint8Array[] = [];
  for (const m of res.messages) parts.push(lenField(1, encodeEnvelope(m)));
  parts.push(stringField(2, res.merkle));
  return concat(parts);
}

export function decodeSyncResponse(buf: Uint8Array): SyncResponse {
  const r = new Reader(buf);
  const res: SyncResponse = { messages: [], merkle: '' };
  while (!r.eof) {
    const t = r.readVarint();
    const fieldNo = t >> 3;
    const wireType = t & 0x7;
    switch (fieldNo) {
      case 1:
        res.messages.push(decodeEnvelope(r.readBytes()));
        break;
      case 2:
        res.merkle = r.readString();
        break;
      default:
        r.skip(wireType);
    }
  }
  return res;
}

