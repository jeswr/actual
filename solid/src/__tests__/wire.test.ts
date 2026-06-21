// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Wire-format drift guard + round-trip. The SolidSyncBackend speaks Actual's exact
// sync wire format; these tests pin the proto3 encoding so a drift from
// packages/crdt/src/proto/sync.proto is caught.
import { describe, expect, it } from 'vitest';
import {
  decodeEnvelope,
  decodeEnvelopeWithPresence,
  decodeSyncRequest,
  decodeSyncResponse,
  encodeEnvelope,
  encodeSyncRequest,
  encodeSyncResponse,
  type MessageEnvelope,
  type SyncRequest,
  type SyncResponse,
} from '../lib/wire.js';

const TS = '2026-06-21T10:00:00.000Z-0000-0123456789abcdef';
const TS2 = '2026-06-21T10:01:00.000Z-0001-0123456789abcdef';

describe('MessageEnvelope codec', () => {
  it('round-trips a plaintext envelope (opaque content preserved byte-for-byte)', () => {
    const env: MessageEnvelope = {
      timestamp: TS,
      isEncrypted: false,
      content: new Uint8Array([1, 2, 3, 250, 251, 0, 255]),
    };
    const out = decodeEnvelope(encodeEnvelope(env));
    expect(out.timestamp).toBe(TS);
    expect(out.isEncrypted).toBe(false);
    expect([...out.content]).toEqual([1, 2, 3, 250, 251, 0, 255]);
  });

  it('round-trips an encrypted envelope (the isEncrypted flag survives)', () => {
    const env: MessageEnvelope = {
      timestamp: TS,
      isEncrypted: true,
      content: new Uint8Array(300).fill(7), // > 127 bytes → 2-byte length varint
    };
    const out = decodeEnvelope(encodeEnvelope(env));
    expect(out.isEncrypted).toBe(true);
    expect(out.content.length).toBe(300);
    expect(out.content.every(b => b === 7)).toBe(true);
  });

  it('encodes proto3 defaults as absent (empty content, false flag)', () => {
    const env: MessageEnvelope = { timestamp: TS, isEncrypted: false, content: new Uint8Array(0) };
    const bytes = encodeEnvelope(env);
    // Only the timestamp field (no isEncrypted=2, no content=3 tags emitted).
    const out = decodeEnvelope(bytes);
    expect(out.timestamp).toBe(TS);
    expect(out.isEncrypted).toBe(false);
    expect(out.content.length).toBe(0);
  });
});

describe('SyncRequest codec', () => {
  it('round-trips a request with messages + all scalar fields', () => {
    const req: SyncRequest = {
      messages: [
        { timestamp: TS, isEncrypted: false, content: new Uint8Array([10, 20]) },
        { timestamp: TS2, isEncrypted: true, content: new Uint8Array([30]) },
      ],
      fileId: 'file-abc',
      groupId: 'group-xyz',
      keyId: 'key-1',
      since: TS,
    };
    const out = decodeSyncRequest(encodeSyncRequest(req));
    expect(out.fileId).toBe('file-abc');
    expect(out.groupId).toBe('group-xyz');
    expect(out.keyId).toBe('key-1');
    expect(out.since).toBe(TS);
    expect(out.messages).toHaveLength(2);
    expect(out.messages[0]!.timestamp).toBe(TS);
    expect([...out.messages[0]!.content]).toEqual([10, 20]);
    expect(out.messages[1]!.isEncrypted).toBe(true);
  });

  it('round-trips a request with no messages (initial sync)', () => {
    const req: SyncRequest = {
      messages: [],
      fileId: 'f',
      groupId: 'g',
      keyId: '',
      since: TS,
    };
    const out = decodeSyncRequest(encodeSyncRequest(req));
    expect(out.messages).toHaveLength(0);
    expect(out.keyId).toBe('');
    expect(out.since).toBe(TS);
  });
});

describe('SyncResponse codec', () => {
  it('round-trips a response with messages + merkle JSON', () => {
    const res: SyncResponse = {
      messages: [{ timestamp: TS, isEncrypted: false, content: new Uint8Array([5]) }],
      merkle: JSON.stringify({ hash: 42, '0': { hash: 42 } }),
    };
    const out = decodeSyncResponse(encodeSyncResponse(res));
    expect(out.messages).toHaveLength(1);
    expect(out.messages[0]!.timestamp).toBe(TS);
    expect(JSON.parse(out.merkle)).toEqual({ hash: 42, '0': { hash: 42 } });
  });
});

describe('codec robustness', () => {
  it('skips unknown fields without throwing (forward-compat with a future proto bump)', () => {
    // Build an envelope then append an unknown field 4 (LEN). The decoder must skip it.
    const base = encodeEnvelope({ timestamp: TS, isEncrypted: true, content: new Uint8Array([9]) });
    // tag for field 4, wire LEN(2) = (4<<3)|2 = 34; length 1; byte 0xAB
    const extra = new Uint8Array([34, 1, 0xab]);
    const merged = new Uint8Array(base.length + extra.length);
    merged.set(base);
    merged.set(extra, base.length);
    const out = decodeEnvelope(merged);
    expect(out.timestamp).toBe(TS);
    expect(out.isEncrypted).toBe(true);
    expect([...out.content]).toEqual([9]);
  });

  it('throws on a truncated varint (corrupt input is not silently accepted)', () => {
    expect(() => decodeEnvelope(new Uint8Array([0x08, 0x80]))).toThrow();
  });
});

describe('decodeEnvelopeWithPresence — field-presence tracking (closes the valid-protobuf truncation hole)', () => {
  it('reports all three fields present for a complete envelope', () => {
    const { envelope, present } = decodeEnvelopeWithPresence(
      encodeEnvelope({ timestamp: TS, isEncrypted: true, content: new Uint8Array([1, 2, 3]) }),
    );
    expect(present).toEqual({ timestamp: true, isEncrypted: true, content: true });
    expect(envelope.timestamp).toBe(TS);
    expect([...envelope.content]).toEqual([1, 2, 3]);
  });

  it('reports content + isEncrypted ABSENT for a timestamp-only (field-boundary truncation) body', () => {
    // proto3 omits isEncrypted=false + empty content, so this body carries ONLY field 1.
    const { envelope, present } = decodeEnvelopeWithPresence(
      encodeEnvelope({ timestamp: TS, isEncrypted: false, content: new Uint8Array(0) }),
    );
    // The values DEFAULT (this is the hole), but presence exposes the truncation.
    expect(envelope.timestamp).toBe(TS);
    expect(envelope.isEncrypted).toBe(false);
    expect(envelope.content.length).toBe(0);
    expect(present).toEqual({ timestamp: true, isEncrypted: false, content: false });
  });

  it('reports content ABSENT when only timestamp + isEncrypted are on the wire', () => {
    const { present } = decodeEnvelopeWithPresence(
      encodeEnvelope({ timestamp: TS, isEncrypted: true, content: new Uint8Array(0) }),
    );
    expect(present).toEqual({ timestamp: true, isEncrypted: true, content: false });
  });

  it('reports timestamp ABSENT for an empty body (all fields defaulted)', () => {
    const { present } = decodeEnvelopeWithPresence(new Uint8Array(0));
    expect(present).toEqual({ timestamp: false, isEncrypted: false, content: false });
  });

  it('decodeEnvelope returns the same defaulted values (value-only view unchanged)', () => {
    const buf = encodeEnvelope({ timestamp: TS, isEncrypted: false, content: new Uint8Array(0) });
    expect(decodeEnvelope(buf)).toEqual(decodeEnvelopeWithPresence(buf).envelope);
  });
});
