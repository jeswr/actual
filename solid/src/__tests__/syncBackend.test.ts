// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// SolidSyncBackend — the security-critical core. Tests the CRDT batch round-trip to
// the pod append-log + snapshot, the since-window semantics (mirroring upstream
// sync-simple.js), append-only dedup, the merkle in the response, and the
// fail-closed owner-only ACL writer (ordering, refusal, positive validation).
import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';
import { describe, expect, it } from 'vitest';
import * as merkle from '../lib/merkle.js';
import { SolidSyncBackend, SYNC_SPEC_VERSION } from '../lib/syncBackend.js';
import {
  decodeEnvelope,
  encodeEnvelope,
  encodeSyncRequest,
  type MessageEnvelope,
  type SyncRequest,
} from '../lib/wire.js';
import { FakePod } from './fakePod.js';

const { namedNode } = DataFactory;
const BASE = 'https://alice.pod/';
const WEBID = 'https://alice.pod/profile/card#me';
const FILE = 'file1';
const LOG = `${BASE}actual-sync/${FILE}/log/`;
const SNAP = `${BASE}actual-sync/${FILE}/snapshot`;
const ACL_NS = 'http://www.w3.org/ns/auth/acl#';
const RDF_TYPE = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type';

const ts = (iso: string, counter = 0) =>
  `${iso}-${counter.toString(16).toUpperCase().padStart(4, '0')}-0123456789abcdef`;

const env = (timestamp: string, content: number[], isEncrypted = false): MessageEnvelope => ({
  timestamp,
  isEncrypted,
  content: new Uint8Array(content),
});

function backend(pod: FakePod): SolidSyncBackend {
  return new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: pod.fetch });
}

describe('SolidSyncBackend — construction guards', () => {
  it('requires a trailing slash on base', () => {
    expect(() => new SolidSyncBackend({ base: 'https://alice.pod', fileId: FILE, webId: WEBID })).toThrow();
  });
  it('requires a path-safe fileId', () => {
    expect(() => new SolidSyncBackend({ base: BASE, fileId: 'a/b', webId: WEBID })).toThrow();
    expect(() => new SolidSyncBackend({ base: BASE, fileId: '', webId: WEBID })).toThrow();
  });
  it('requires a webId (owner-only ACLs need it)', () => {
    expect(() => new SolidSyncBackend({ base: BASE, fileId: FILE, webId: '' })).toThrow();
  });
  it('exposes the syncLog + snapshot pointers for the projection', () => {
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID });
    expect(be.pointers).toEqual({ syncLog: LOG, snapshot: SNAP });
  });
});

describe('SolidSyncBackend — CRDT batch round-trip + since window', () => {
  it('appends incoming messages to the pod log (opaque content preserved byte-for-byte, in the envelope body)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [9, 8, 7, 255, 0]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));

    // High #1: the stored RESOURCE BODY is the full proto envelope (not bare
    // content), so the opaque content + flag round-trip through a generic LDP
    // server. Decode the body and confirm the content is preserved byte-for-byte.
    const stored = pod.resources.get(`${LOG}${encodeURIComponent(m.timestamp)}`);
    expect(stored).toBeDefined();
    const decoded = decodeEnvelope(stored!.body);
    expect([...decoded.content]).toEqual([9, 8, 7, 255, 0]);
    expect(decoded.isEncrypted).toBe(false);
  });

  it('persists the isEncrypted flag across the round trip', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const enc = env(ts('2026-06-21T10:00:00.000Z', 0), [1, 2], true);
    await be.syncBatch([enc], ts('2026-06-21T09:00:00.000Z'));
    // A second client syncing from before should get the message back, flag intact.
    const { newMessages } = await be.syncBatch([], ts('2026-06-21T09:30:00.000Z'));
    expect(newMessages).toHaveLength(1);
    expect(newMessages[0]!.isEncrypted).toBe(true);
    expect([...newMessages[0]!.content]).toEqual([1, 2]);
  });

  it('returns stored messages with timestamp > since (the read window), and NOT <= since', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const early = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);
    const late = env(ts('2026-06-21T12:00:00.000Z', 0), [2]);
    // Seed both via a first sync.
    await be.syncBatch([early, late], ts('2026-06-21T09:00:00.000Z'));

    // Now a client whose `since` is between them should receive ONLY the late one.
    const { newMessages } = await be.syncBatch([], ts('2026-06-21T11:00:00.000Z'));
    expect(newMessages.map(m => m.timestamp)).toEqual([late.timestamp]);
  });

  it('does NOT return messages the client just pushed (since is at/after them)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const pushed = env(ts('2026-06-21T10:00:00.000Z', 0), [42]);
    // The client's clock is at the message; it syncs with since == just after.
    const { newMessages } = await be.syncBatch([pushed], pushed.timestamp);
    expect(newMessages).toHaveLength(0);
  });

  it('two clients converge: client B receives client A\'s message', async () => {
    const pod = new FakePod();
    const beA = backend(pod);
    const beB = backend(pod);
    const aMsg = env(ts('2026-06-21T10:00:00.000Z', 0), [11, 22]);
    await beA.syncBatch([aMsg], ts('2026-06-21T09:00:00.000Z'));
    const { newMessages } = await beB.syncBatch([], ts('2026-06-21T09:00:00.000Z'));
    expect(newMessages.map(m => m.timestamp)).toContain(aMsg.timestamp);
  });
});

describe('SolidSyncBackend — append-only dedup', () => {
  it('a re-pushed message is a no-op (INSERT OR IGNORE by timestamp), not duplicated or overwritten', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [1, 1, 1]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));
    // Re-push the SAME timestamp with DIFFERENT content — must NOT overwrite (append-only).
    const tamper = env(m.timestamp, [9, 9, 9]);
    await be.syncBatch([tamper], ts('2026-06-21T09:30:00.000Z'));
    const stored = pod.resources.get(`${LOG}${encodeURIComponent(m.timestamp)}`);
    // The stored body is the original envelope — decode it and confirm the original
    // content survived (the re-push was a create-only no-op, not an overwrite).
    expect([...decodeEnvelope(stored!.body).content]).toEqual([1, 1, 1]); // original preserved.
  });
});

describe('SolidSyncBackend — merkle in the response', () => {
  it('returns a merkle trie consistent with merkle.build over the stored timestamps', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const b = ts('2026-06-21T11:00:00.000Z', 1);
    const res = await be.syncRequest({
      messages: [env(a, [1]), env(b, [2])],
      fileId: FILE,
      groupId: 'g',
      keyId: '',
      since: ts('2026-06-21T09:00:00.000Z'),
    });
    const expected = merkle.prune(merkle.build([a, b]));
    expect(JSON.parse(res.merkle).hash).toBe(expected.hash);
  });

  it('handleSync round-trips the wire bytes (binary in / binary out)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const req: SyncRequest = {
      messages: [env(a, [7, 7])],
      fileId: FILE,
      groupId: 'g',
      keyId: '',
      since: ts('2026-06-21T09:00:00.000Z'),
    };
    const out = await be.handleSync(encodeSyncRequest(req));
    expect(out).toBeInstanceOf(Uint8Array);
    expect(out.length).toBeGreaterThan(0);
  });

  it('requires `since` (mirrors the upstream 422 since-required)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    await expect(
      be.syncRequest({ messages: [], fileId: FILE, groupId: 'g', keyId: '', since: '' }),
    ).rejects.toThrow(/since/);
  });
});

describe('SolidSyncBackend — fail-closed owner-only ACL', () => {
  it('establishes an owner-only container ACL BEFORE writing any message (ordering)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));

    const logAclIdx = pod.putLog.indexOf(`${LOG}.acl`);
    const msgIdx = pod.putLog.indexOf(`${LOG}${encodeURIComponent(m.timestamp)}`);
    expect(logAclIdx).toBeGreaterThanOrEqual(0);
    expect(msgIdx).toBeGreaterThanOrEqual(0);
    // The log container's .acl is written before the first message body.
    expect(logAclIdx).toBeLessThan(msgIdx);
  });

  it('writes a CORRECT owner-only ACL: owner R/W/C on accessTo AND default, no agentClass', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    await be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z'));

    const aclBody = new TextDecoder().decode(pod.resources.get(`${LOG}.acl`)!.body);
    const ds = await parseRdf(aclBody, 'text/turtle', { baseIRI: `${LOG}.acl` });
    // No agentClass grant anywhere (no public / authenticated access).
    expect(ds.match(null, namedNode(`${ACL_NS}agentClass`), null).size).toBe(0);
    // Owner is the ONLY agent.
    for (const q of ds.match(null, namedNode(`${ACL_NS}agent`), null)) {
      expect(q.object.value).toBe(WEBID);
    }
    // accessTo + default both present on the container, with R/W/C.
    const authz = [...ds.match(null, namedNode(RDF_TYPE), namedNode(`${ACL_NS}Authorization`))][0]!.subject;
    expect(ds.match(authz, namedNode(`${ACL_NS}accessTo`), namedNode(LOG)).size).toBe(1);
    expect(ds.match(authz, namedNode(`${ACL_NS}default`), namedNode(LOG)).size).toBe(1);
    for (const mode of ['Read', 'Write', 'Control']) {
      expect(ds.match(authz, namedNode(`${ACL_NS}mode`), namedNode(`${ACL_NS}${mode}`)).size).toBe(1);
    }
  });

  it('REFUSES to write any message if the container ACL cannot be established (fail-closed)', async () => {
    // 403 on every .acl PUT, and the container is NOT already owner-private → must throw.
    const pod = new FakePod({ aclPutStatus: 403 });
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/owner-only ACL/);
    // No message body was written.
    expect(pod.resources.has(`${LOG}${encodeURIComponent(ts('2026-06-21T10:00:00.000Z', 0))}`)).toBe(false);
  });

  it('accepts a 405 .acl PUT ONLY when the existing container ACL is positively owner-private', async () => {
    const pod = new FakePod({ aclPutStatus: 405 });
    // Seed a positively-valid owner-only container ACL for each path level.
    for (const c of [`${BASE}actual-sync/`, `${BASE}actual-sync/${FILE}/`, LOG]) {
      pod.seed(
        `${c}.acl`,
        ownerOnlyTurtle(c, WEBID),
        'text/turtle',
      );
    }
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).resolves.toBeDefined();
  });

  it('REFUSES (fail-closed) on a 405 .acl PUT when the existing ACL grants a foreign agent', async () => {
    const pod = new FakePod({ aclPutStatus: 405 });
    for (const c of [`${BASE}actual-sync/`, `${BASE}actual-sync/${FILE}/`, LOG]) {
      pod.seed(`${c}.acl`, ownerOnlyTurtleWithExtraAgent(c, WEBID, 'https://eve.example/card#me'), 'text/turtle');
    }
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/owner-only ACL/);
  });

  it('REFUSES (fail-closed) on a 405 .acl PUT when the existing ACL grants a public agentClass', async () => {
    const pod = new FakePod({ aclPutStatus: 405 });
    for (const c of [`${BASE}actual-sync/`, `${BASE}actual-sync/${FILE}/`, LOG]) {
      pod.seed(`${c}.acl`, ownerOnlyTurtleWithAgentClass(c, WEBID), 'text/turtle');
    }
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/owner-only ACL/);
  });

  it('REFUSES (fail-closed) on a 405 when accessTo owner-coverage is present but default is missing', async () => {
    const pod = new FakePod({ aclPutStatus: 405 });
    for (const c of [`${BASE}actual-sync/`, `${BASE}actual-sync/${FILE}/`, LOG]) {
      pod.seed(`${c}.acl`, ownerAccessToOnly(c, WEBID), 'text/turtle');
    }
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/owner-only ACL/);
  });

  it('throws (does not silently drop a mutation) on a non-412 message PUT failure', async () => {
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);
    const pod = new FakePod({ failPut: { [`${LOG}${encodeURIComponent(m.timestamp)}`]: 500 } });
    const be = backend(pod);
    await expect(be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/CRDT message/);
  });
});

// ===========================================================================
// DATA-INTEGRITY round 2 — the four roborev findings.
// ===========================================================================

describe('SolidSyncBackend — High #1: isEncrypted survives a generic header-dropping server', () => {
  it('round-trips isEncrypted=true with NO reliance on a custom request header (envelope-in-body)', async () => {
    // The DEFAULT FakePod models a generic Solid/LDP server that does NOT persist
    // arbitrary custom request headers as resource metadata.
    const pod = new FakePod();
    expect(pod).toBeDefined();
    const writer = backend(pod);
    const enc = env(ts('2026-06-21T10:00:00.000Z', 0), [0xde, 0xad, 0xbe, 0xef], true);
    await writer.syncBatch([enc], ts('2026-06-21T09:00:00.000Z'));

    // The stored resource carries NO x-actual-encrypted header (the server dropped
    // it) — proving the flag CANNOT have ridden on a header.
    const stored = pod.resources.get(`${LOG}${encodeURIComponent(enc.timestamp)}`)!;
    expect(stored.headers['x-actual-encrypted']).toBeUndefined();
    // Yet the flag is recoverable from the BODY (the proto envelope).
    expect(decodeEnvelope(stored.body).isEncrypted).toBe(true);

    // And a FRESH backend (no in-memory state) reads it back with the flag intact.
    const reader = backend(pod);
    const { newMessages } = await reader.syncBatch([], ts('2026-06-21T09:30:00.000Z'));
    expect(newMessages).toHaveLength(1);
    expect(newMessages[0]!.isEncrypted).toBe(true);
    expect([...newMessages[0]!.content]).toEqual([0xde, 0xad, 0xbe, 0xef]);
  });

  it('round-trips isEncrypted=false the same way (the flag is always the body, never a header)', async () => {
    const pod = new FakePod();
    const writer = backend(pod);
    const plain = env(ts('2026-06-21T10:00:00.000Z', 0), [1, 2, 3], false);
    await writer.syncBatch([plain], ts('2026-06-21T09:00:00.000Z'));
    const reader = backend(pod);
    const { newMessages } = await reader.syncBatch([], ts('2026-06-21T09:30:00.000Z'));
    expect(newMessages[0]!.isEncrypted).toBe(false);
  });
});

describe('SolidSyncBackend — High #2: a partial/failed read ABORTS, never collapses to empty', () => {
  it('a listing fetch (network) error ABORTS the sync and does NOT rewrite the snapshot', async () => {
    // Seed a pre-existing snapshot we can assert is untouched, plus the containers
    // + valid owner-only ACLs so establishment passes and we isolate the listing.
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const ORIGINAL_SNAPSHOT = '{"hash":424242}';
    pod.seed(SNAP, ORIGINAL_SNAPSHOT, 'application/json');

    // Throw on the step-1 listing GET of the log container (the 2nd GET on it: the
    // 1st is createContainer's existence-probe, which succeeds since the container is
    // seeded). A transport failure must NOT become "empty".
    let logGets = 0;
    const failingFetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'GET' && url === LOG) {
        logGets += 1;
        if (logGets === 2) throw new TypeError('network error listing the log');
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingFetch });
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/incomplete view/);
    // The snapshot was NOT overwritten with an empty/partial view.
    expect(new TextDecoder().decode(pod.resources.get(SNAP)!.body)).toBe(ORIGINAL_SNAPSHOT);
  });

  it('a non-OK (non-404) listing response ABORTS and does NOT rewrite the snapshot', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const ORIGINAL_SNAPSHOT = '{"hash":99}';
    pod.seed(SNAP, ORIGINAL_SNAPSHOT, 'application/json');

    let logGets = 0;
    const failingFetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'GET' && url === LOG) {
        logGets += 1;
        // The 2nd log GET is the step-1 listing (the 1st is createContainer's probe).
        if (logGets === 2) return Promise.resolve(new Response('boom', { status: 503 }));
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingFetch });
    await expect(
      be.syncBatch([], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/incomplete view/);
    expect(new TextDecoder().decode(pod.resources.get(SNAP)!.body)).toBe(ORIGINAL_SNAPSHOT);
  });

  it('a malformed (unparseable) listing body ABORTS, never reads as an empty log', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const ORIGINAL_SNAPSHOT = '{"hash":7}';
    pod.seed(SNAP, ORIGINAL_SNAPSHOT, 'application/json');

    let logGets = 0;
    const failingFetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'GET' && url === LOG) {
        logGets += 1;
        // The 2nd log GET is the step-1 listing (the 1st is createContainer's probe).
        if (logGets === 2) {
          // Not valid Turtle — parseRdf must reject, and we must NOT treat it as empty.
          return Promise.resolve(
            new Response('<<< this is not turtle at all @@@', {
              status: 200,
              headers: { 'content-type': 'text/turtle' },
            }),
          );
        }
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingFetch });
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/incomplete view/);
    expect(new TextDecoder().decode(pod.resources.get(SNAP)!.body)).toBe(ORIGINAL_SNAPSHOT);
  });

  it('a per-message read 5xx ABORTS the sync (a stored message is never dropped from the returned set)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    // Seed a message via a first sync, then a second client reads it back.
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [5, 5]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));

    // Now fail the GET of that stored message resource with a 5xx.
    const msgUrl = `${LOG}${encodeURIComponent(m.timestamp)}`;
    const failingPod = new FakePod({ failGet: { [msgUrl]: 502 } });
    // Carry over the already-stored state (containers, acls, the message, snapshot).
    for (const [k, v] of pod.resources) failingPod.resources.set(k, v);
    const reader = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingPod.fetch });
    await expect(reader.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/incomplete view/);
  });

  it('a GENUINE 404 listing is a legitimately empty log (no throw)', async () => {
    // An empty pod: no containers, no log. The backend creates the containers, then
    // the listing of the freshly-created (empty) log returns members = [] (a 200 with
    // no ldp:contains), which is a legitimately empty log — NOT an error.
    const pod = new FakePod();
    const be = backend(pod);
    const { trie, newMessages } = await be.syncBatch([], ts('2026-06-21T09:00:00.000Z'));
    expect(newMessages).toEqual([]);
    expect(trie).toBeDefined(); // an empty trie, written without throwing.
  });

  it('a missing-container (404) probe before creation does not throw (empty-pod first sync)', async () => {
    // Belt-and-braces: confirm the 404 on the log container during createContainer's
    // probe is handled as "create it", not as a fatal error.
    const pod = new FakePod();
    const be = backend(pod);
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).resolves.toBeDefined();
  });
});

describe('SolidSyncBackend — High #3: the snapshot includes CONCURRENT appends (re-list before trie)', () => {
  it('a message appended by ANOTHER client between the initial listing and the snapshot IS in the recomputed trie', async () => {
    const pod = new FakePod();
    // The concurrent message another client appends mid-request.
    const concurrent = env(ts('2026-06-21T11:30:00.000Z', 9), [7, 7, 7]);
    const concurrentUrl = `${LOG}${encodeURIComponent(concurrent.timestamp)}`;

    // This request's own incoming message.
    const ours = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);

    // Wrap the pod fetch and inject the concurrent client's append the MOMENT this
    // request completes its OWN append (the PUT of `ours`). That instant is AFTER
    // step-1's listing was taken (so the concurrent message was NOT in `stored`) and
    // BEFORE any trie computation. Triggering on the append PUT — which occurs in
    // BOTH the buggy and fixed code paths — makes this test fail against the OLD
    // "build the trie from the stale step-1 listing" behavior and pass only once the
    // backend re-lists before computing the trie (High #3).
    const ourUrl = `${LOG}${encodeURIComponent(ours.timestamp)}`;
    const racingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      const out = await pod.fetch(input, init);
      if (method === 'PUT' && url === ourUrl && out.ok) {
        // Our append just landed → another client appends concurrently, NOW.
        pod.seedRaw(concurrentUrl, encodeEnvelope(concurrent));
      }
      return out;
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: racingFetch });
    const { trie } = await be.syncBatch([ours], ts('2026-06-21T09:00:00.000Z'));

    // The persisted snapshot + returned trie must reflect BOTH our message AND the
    // concurrent one — i.e. it equals merkle.build over both timestamps. If the trie
    // had been computed from the stale step-1 listing + only our write, the
    // concurrent message would be MISSING (the High #3 data-loss bug).
    const expected = merkle.prune(merkle.build([ours.timestamp, concurrent.timestamp].sort()));
    expect(trie.hash).toBe(expected.hash);
    const persisted = JSON.parse(new TextDecoder().decode(pod.resources.get(SNAP)!.body));
    expect(persisted.hash).toBe(expected.hash);

    // Sanity: a trie that OMITTED the concurrent message would have a different hash.
    const ourOnly = merkle.prune(merkle.build([ours.timestamp]));
    expect(trie.hash).not.toBe(ourOnly.hash);
  });
});

describe('SolidSyncBackend — Medium #4: containers are created (in order, each ACL-secured) on an empty pod', () => {
  it('creates actual-sync/ → {fileId}/ → log/ (parent before child) BEFORE the first message/snapshot write', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));

    const HOME = `${BASE}actual-sync/`;
    const FILEC = `${BASE}actual-sync/${FILE}/`;

    // Each container exists.
    expect(pod.resources.has(HOME)).toBe(true);
    expect(pod.resources.has(FILEC)).toBe(true);
    expect(pod.resources.has(LOG)).toBe(true);

    // Containers were CREATED (PUT) in parent→child order, each followed by its ACL.
    const order = pod.putLog;
    const i = (u: string) => order.indexOf(u);
    expect(i(HOME)).toBeGreaterThanOrEqual(0);
    expect(i(FILEC)).toBeGreaterThanOrEqual(0);
    expect(i(LOG)).toBeGreaterThanOrEqual(0);
    // parent created before child.
    expect(i(HOME)).toBeLessThan(i(FILEC));
    expect(i(FILEC)).toBeLessThan(i(LOG));
    // each container created before ITS .acl is written, and its .acl before children.
    expect(i(HOME)).toBeLessThan(i(`${HOME}.acl`));
    expect(i(FILEC)).toBeLessThan(i(`${FILEC}.acl`));
    expect(i(LOG)).toBeLessThan(i(`${LOG}.acl`));
    // the home .acl is in place before the file container body is created
    // (so the child container inherits owner-only access during its create→acl window).
    expect(i(`${HOME}.acl`)).toBeLessThan(i(FILEC));
    expect(i(`${FILEC}.acl`)).toBeLessThan(i(LOG));
    // every container + its ACL precede the first message body AND the snapshot.
    const msgIdx = i(`${LOG}${encodeURIComponent(m.timestamp)}`);
    const snapIdx = i(SNAP);
    expect(i(`${LOG}.acl`)).toBeLessThan(msgIdx);
    expect(i(`${LOG}.acl`)).toBeLessThan(snapIdx);
  });

  it('aborts (fail-closed) if a container cannot be created — no message body is written', async () => {
    // Fail the file-container PUT — establishment must throw and write no content.
    const FILEC = `${BASE}actual-sync/${FILE}/`;
    const pod = new FakePod({ failPut: { [FILEC]: 500 } });
    const be = backend(pod);
    await expect(
      be.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z')),
    ).rejects.toThrow(/create container/);
    expect(pod.resources.has(`${LOG}${encodeURIComponent(ts('2026-06-21T10:00:00.000Z', 0))}`)).toBe(false);
    expect(pod.resources.has(SNAP)).toBe(false);
  });
});

// ===========================================================================
// DATA-INTEGRITY round 3 — the roborev High + Medium + the round-2 residual.
// ===========================================================================

describe('SolidSyncBackend — round-4: a message read is FAIL-CLOSED + envelope-validated (no legacy fallback)', () => {
  // Round-3 added a LEGACY (bare-content + `x-actual-encrypted` header) read fallback
  // on a `decodeEnvelope` failure. That was a REGRESSION: a TRUNCATED/CORRUPT canonical
  // envelope was silently accepted + migrated instead of failing closed, and opaque
  // bytes that HAPPEN to proto-decode were returned as canonical. The round-1 legacy
  // format was never deployed (no pod holds it), so the fallback solved a non-problem
  // and only added corruption-acceptance risk. Round-4 REMOVES it: a decode failure
  // throws, and a decoded envelope whose timestamp ≠ the path timestamp throws.

  // A high-entropy opaque blob that genuinely FAILS decodeEnvelope (truncated varint /
  // truncated length-delimited field) — see the wire codec.
  const CORRUPT_BODY = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x9a, 0x4c];

  it('a CORRUPT/undecodable message body ABORTS the sync (fail-closed) and does NOT rewrite the snapshot', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const corruptTs = ts('2026-06-21T10:00:00.000Z', 0);
    const corruptUrl = `${LOG}${encodeURIComponent(corruptTs)}`;
    // Seed a body that decodeEnvelope cannot parse (models a truncated/corrupt write).
    pod.seedRaw(corruptUrl, new Uint8Array(CORRUPT_BODY));
    // No snapshot exists yet — if the sync (wrongly) completed it would CREATE one.
    expect(pod.resources.has(SNAP)).toBe(false);

    const be = backend(pod);
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/corrupt data/);
    // Fail-closed: the snapshot was NOT written from the partial/corrupt read.
    expect(pod.resources.has(SNAP)).toBe(false);
  });

  it('a decodable envelope whose timestamp ≠ the path timestamp ABORTS (fail-closed) and does NOT rewrite the snapshot', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const pathTs = ts('2026-06-21T10:00:00.000Z', 0);
    const pathUrl = `${LOG}${encodeURIComponent(pathTs)}`;
    // A WELL-FORMED envelope, but for a DIFFERENT timestamp than the path it sits at —
    // models a body that "decodes" but is corrupt / not this resource's envelope.
    const wrongTs = ts('2026-06-21T10:00:00.000Z', 99);
    pod.seedRaw(pathUrl, encodeEnvelope({ timestamp: wrongTs, isEncrypted: false, content: new Uint8Array([1, 2, 3]) }));
    expect(pod.resources.has(SNAP)).toBe(false);

    const be = backend(pod);
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/corrupt data/);
    expect(pod.resources.has(SNAP)).toBe(false);
  });

  it('a well-formed envelope at the MATCHING path reads correctly (timestamp + content + isEncrypted from the body)', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const goodTs = ts('2026-06-21T10:00:00.000Z', 0);
    const goodUrl = `${LOG}${encodeURIComponent(goodTs)}`;
    const content = [9, 8, 7, 6];
    // The canonical body: a full envelope whose timestamp matches the resource path,
    // with isEncrypted carried IN the body (never a header).
    pod.seedRaw(goodUrl, encodeEnvelope({ timestamp: goodTs, isEncrypted: true, content: new Uint8Array(content) }));

    const be = backend(pod);
    const { newMessages } = await be.syncBatch([], ts('2026-06-21T09:00:00.000Z'));
    expect(newMessages).toHaveLength(1);
    expect(newMessages[0]!.timestamp).toBe(goodTs);
    expect(newMessages[0]!.isEncrypted).toBe(true); // read from the envelope body.
    expect([...newMessages[0]!.content]).toEqual(content);
  });
});

describe('SolidSyncBackend — round-3 Medium: container creation is CREATE-ONLY (If-None-Match) + race-idempotent', () => {
  it('sends If-None-Match: * on the container-create PUT (lose the race, never clobber)', async () => {
    const pod = new FakePod();
    const HOME = `${BASE}actual-sync/`;
    // Capture the headers of the container-create PUT.
    let createHadIfNoneMatch: string | null = 'MISSING';
    const observingFetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT' && url === HOME) {
        createHadIfNoneMatch = new Headers(init?.headers as HeadersInit).get('if-none-match');
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: observingFetch });
    await be.syncBatch([], ts('2026-06-21T09:00:00.000Z'));
    expect(createHadIfNoneMatch).toBe('*');
  });

  it('a concurrent create (the create PUT loses the race with 412) is treated as success after a re-probe', async () => {
    const pod = new FakePod();
    const HOME = `${BASE}actual-sync/`;
    // Model the race: the existence PROBE (1st GET) sees 404, but by the time WE PUT,
    // another client created it → our If-None-Match:* PUT returns 412; the re-probe
    // (a later GET) then sees it exists (200). The container must NOT be treated fatal.
    let homeGets = 0;
    const racingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url === HOME && method === 'GET') {
        homeGets += 1;
        if (homeGets === 1) {
          // The first probe: still absent (we lose the race AFTER this).
          return new Response('not found', { status: 404 });
        }
        // Any later GET (the re-probe): the concurrent client created it.
        return new Response('@prefix ldp: <http://www.w3.org/ns/ldp#> .\n<' + HOME + '> a ldp:Container .\n', {
          status: 200,
          headers: { 'content-type': 'text/turtle' },
        });
      }
      if (url === HOME && method === 'PUT') {
        // Our create-only PUT lost the race — the concurrent client got there first.
        return new Response('precondition failed', { status: 412 });
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: racingFetch });
    // Must NOT throw — the 412 is the append-only race won by another client, and the
    // re-probe confirms the container exists, so creation succeeds.
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).resolves.toBeDefined();
  });

  it('a 409 Conflict on create is also treated as already-exists (after a confirming re-probe)', async () => {
    const pod = new FakePod();
    const HOME = `${BASE}actual-sync/`;
    let homeGets = 0;
    const racingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url === HOME && method === 'GET') {
        homeGets += 1;
        if (homeGets === 1) return new Response('not found', { status: 404 });
        return new Response('@prefix ldp: <http://www.w3.org/ns/ldp#> .\n<' + HOME + '> a ldp:Container .\n', {
          status: 200,
          headers: { 'content-type': 'text/turtle' },
        });
      }
      if (url === HOME && method === 'PUT') return new Response('conflict', { status: 409 });
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: racingFetch });
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).resolves.toBeDefined();
  });

  it('FAILS CLOSED on a 412 whose re-probe does NOT confirm the container exists', async () => {
    const pod = new FakePod();
    const HOME = `${BASE}actual-sync/`;
    // A 412 on create BUT the re-probe still says 404 (a genuine inconsistency) → throw.
    const failingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url === HOME && method === 'GET') return new Response('not found', { status: 404 });
      if (url === HOME && method === 'PUT') return new Response('precondition failed', { status: 412 });
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingFetch });
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/re-probe did not confirm/);
  });
});

describe('SolidSyncBackend — round-3 residual: the snapshot write is CAS-guarded (re-read + recompute + retry)', () => {
  it('writes the first snapshot create-only (If-None-Match: *) and an update with If-Match: <etag>', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const headersByAttempt: { method: string; ifNoneMatch: string | null; ifMatch: string | null }[] = [];
    const observingFetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT' && url === SNAP) {
        const h = new Headers(init?.headers as HeadersInit);
        headersByAttempt.push({ method, ifNoneMatch: h.get('if-none-match'), ifMatch: h.get('if-match') });
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const beObs = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: observingFetch });

    // First sync → first snapshot create.
    await beObs.syncBatch([env(ts('2026-06-21T10:00:00.000Z', 0), [1])], ts('2026-06-21T09:00:00.000Z'));
    // Second sync → snapshot UPDATE (the snapshot now exists).
    await beObs.syncBatch([env(ts('2026-06-21T11:00:00.000Z', 0), [2])], ts('2026-06-21T09:00:00.000Z'));
    void be;

    expect(headersByAttempt[0]).toEqual({ method: 'PUT', ifNoneMatch: '*', ifMatch: null });
    expect(headersByAttempt[1]!.ifMatch).toMatch(/^"etag-/); // an If-Match against the read ETag.
    expect(headersByAttempt[1]!.ifNoneMatch).toBeNull();
  });

  it('a concurrent snapshot update (first PUT 412) triggers a re-read + re-list + recompute + retry that succeeds', async () => {
    const pod = new FakePod();
    // Seed an existing snapshot (so the path is the If-Match update path, not first-create).
    seedContainersAndAcls(pod);
    pod.seed(SNAP, '{"hash":1}', 'application/json');

    // The concurrent message another client appends — it must end up in the FINAL,
    // retried snapshot (the recompute on retry incorporates it).
    const concurrent = env(ts('2026-06-21T12:00:00.000Z', 9), [7, 7, 7]);
    const concurrentUrl = `${LOG}${encodeURIComponent(concurrent.timestamp)}`;
    const ours = env(ts('2026-06-21T10:00:00.000Z', 0), [1]);

    // Fail ONLY the FIRST snapshot PUT with a 412 (a concurrent writer updated the
    // snapshot between our HEAD and our PUT) AND, at that same instant, inject the
    // concurrent client's append. The retry must re-read the (new) ETag, RE-LIST the
    // log (now including `concurrent`), recompute, and succeed.
    let snapPuts = 0;
    const racingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT' && url === SNAP) {
        snapPuts += 1;
        if (snapPuts === 1) {
          // A concurrent writer just updated the snapshot AND appended a message.
          pod.seedRaw(concurrentUrl, encodeEnvelope(concurrent));
          // Bump the snapshot so our captured ETag is now stale (model the concurrent update).
          pod.seed(SNAP, '{"hash":2}', 'application/json');
          return new Response('precondition failed', { status: 412 });
        }
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;

    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: racingFetch });
    const { trie } = await be.syncBatch([ours], ts('2026-06-21T09:00:00.000Z'));

    // We retried at least once.
    expect(snapPuts).toBeGreaterThanOrEqual(2);
    // The FINAL snapshot reflects BOTH our message AND the concurrently-appended one —
    // i.e. the recompute on retry RE-LISTED and incorporated the concurrent message.
    const expected = merkle.prune(merkle.build([ours.timestamp, concurrent.timestamp].sort()));
    expect(trie.hash).toBe(expected.hash);
    const persisted = JSON.parse(new TextDecoder().decode(pod.resources.get(SNAP)!.body));
    expect(persisted.hash).toBe(expected.hash);
    // Sanity: a trie that OMITTED the concurrent message would differ.
    const ourOnly = merkle.prune(merkle.build([ours.timestamp]));
    expect(trie.hash).not.toBe(ourOnly.hash);
  });

  it('FAILS after the bounded retries are exhausted (persistent 412)', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    pod.seed(SNAP, '{"hash":1}', 'application/json');
    // Every snapshot PUT returns 412 (a relentless concurrent writer) → after the
    // bounded retries, the sync fails loudly rather than silently giving up.
    const alwaysConflict = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT' && url === SNAP) return new Response('precondition failed', { status: 412 });
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: alwaysConflict });
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/concurrent-update retries/);
  });

  it('a non-412 snapshot PUT failure throws immediately (no CAS retry on a genuine error)', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    pod.seed(SNAP, '{"hash":1}', 'application/json');
    let snapPuts = 0;
    const failingFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
      const method = (init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT' && url === SNAP) {
        snapPuts += 1;
        return new Response('boom', { status: 500 });
      }
      return pod.fetch(input, init);
    }) as typeof globalThis.fetch;
    const be = new SolidSyncBackend({ base: BASE, fileId: FILE, webId: WEBID, fetch: failingFetch });
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/failed to write snapshot/);
    expect(snapPuts).toBe(1); // exactly one attempt — no retry on a non-412.
  });
});

// ===========================================================================
// DATA-INTEGRITY round 5 — the valid-protobuf-TRUNCATION hole (roborev High).
// ===========================================================================

describe('SolidSyncBackend — round-5: a valid-protobuf TRUNCATION at a field boundary is rejected (fail-closed)', () => {
  // The round-4 timestamp check accepts a body containing ONLY field 1 (timestamp):
  // the permissive proto reader DEFAULTS the missing isEncrypted (false) + content
  // (empty), so it decodes to {timestamp, isEncrypted:false, content:<empty>}, passes
  // `decoded.timestamp === path`, and is accepted as an empty/plaintext message → the
  // snapshot can be rewritten from corrupt data. Round-5 tracks FIELD PRESENCE and
  // requires NON-EMPTY content, so a field-boundary truncation throws.

  it('a timestamp-ONLY protobuf body (no content) ABORTS the sync and does NOT rewrite the snapshot', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const truncTs = ts('2026-06-21T10:00:00.000Z', 0);
    const truncUrl = `${LOG}${encodeURIComponent(truncTs)}`;
    // A VALID protobuf carrying ONLY field 1 — isEncrypted=false + empty content are
    // proto3 defaults, so encodeEnvelope emits NO field 2 / field 3 tags. This is the
    // exact field-boundary truncation: it decodes (no throw) to a defaulted envelope
    // whose timestamp matches the path, so the round-4 check alone would ACCEPT it.
    pod.seedRaw(truncUrl, encodeEnvelope({ timestamp: truncTs, isEncrypted: false, content: new Uint8Array(0) }));
    // No snapshot exists yet — if the sync (wrongly) completed it would CREATE one.
    expect(pod.resources.has(SNAP)).toBe(false);

    const be = backend(pod);
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/corrupt data/);
    // Fail-closed: the snapshot was NOT written from the truncated read.
    expect(pod.resources.has(SNAP)).toBe(false);
  });

  it('a body with timestamp + isEncrypted but EMPTY/absent content ABORTS (fail-closed)', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const truncTs = ts('2026-06-21T10:00:00.000Z', 0);
    const truncUrl = `${LOG}${encodeURIComponent(truncTs)}`;
    // timestamp (field 1) + isEncrypted=true (field 2) present, content absent (proto3
    // default — empty). A truncation that lost only the content field still decodes to
    // a complete-looking envelope; non-empty-content validation must reject it.
    pod.seedRaw(truncUrl, encodeEnvelope({ timestamp: truncTs, isEncrypted: true, content: new Uint8Array(0) }));
    expect(pod.resources.has(SNAP)).toBe(false);

    const be = backend(pod);
    await expect(be.syncBatch([], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(/corrupt data/);
    expect(pod.resources.has(SNAP)).toBe(false);
  });

  it('a COMPLETE valid envelope (timestamp + non-empty content) at the matching path reads correctly', async () => {
    const pod = new FakePod();
    seedContainersAndAcls(pod);
    const goodTs = ts('2026-06-21T10:00:00.000Z', 0);
    const goodUrl = `${LOG}${encodeURIComponent(goodTs)}`;
    const content = [4, 3, 2, 1];
    // A canonical envelope: all required fields present, non-empty content.
    pod.seedRaw(goodUrl, encodeEnvelope({ timestamp: goodTs, isEncrypted: false, content: new Uint8Array(content) }));

    const be = backend(pod);
    const { newMessages } = await be.syncBatch([], ts('2026-06-21T09:00:00.000Z'));
    expect(newMessages).toHaveLength(1);
    expect(newMessages[0]!.timestamp).toBe(goodTs);
    expect([...newMessages[0]!.content]).toEqual(content);
    expect(newMessages[0]!.isEncrypted).toBe(false);
  });
});

// ===========================================================================
// DATA-INTEGRITY round 6 — WRITE/READ symmetry (the poison-message hole, roborev Medium).
// ===========================================================================

describe('SolidSyncBackend — round-6: appendMessage enforces the SAME non-empty invariant as readMessage (no poison messages)', () => {
  // Round-5 made readMessage REJECT an empty/absent-content stored body as corrupt, but
  // appendMessage still accepted ANY envelope and encodeEnvelope OMITS empty fields. So a
  // caller could successfully WRITE an empty-content message; afterwards every read with a
  // `since` before that timestamp fails PERMANENTLY as "corrupt data" — a poison message
  // that bricks the sync. Round-6 enforces the non-empty invariant on the WRITE path too:
  // anything appendMessage persists, readMessage will accept (write/read symmetry).

  it('REJECTS an empty-content envelope on append — nothing is persisted (no poison message)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const poisonTs = ts('2026-06-21T10:00:00.000Z', 0);
    const poisonUrl = `${LOG}${encodeURIComponent(poisonTs)}`;
    // An envelope with empty content — encodeEnvelope omits field 3, so the stored body
    // would later be rejected as corrupt on read. The write path must refuse it first.
    const poison = env(poisonTs, [], false);

    await expect(be.syncBatch([poison], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(
      /corrupt message/,
    );
    // FAIL-CLOSED: the resource was NEVER PUT (no body persisted, no PUT issued at all),
    // so no poison message exists to brick a later read.
    expect(pod.resources.has(poisonUrl)).toBe(false);
    expect(pod.putLog).not.toContain(poisonUrl);
    // And the snapshot was not written from a request that should have aborted.
    expect(pod.resources.has(SNAP)).toBe(false);
  });

  it('REJECTS an empty-timestamp envelope on append — nothing is persisted', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    // An envelope with non-empty content but an EMPTY timestamp — a real CRDT message is
    // keyed by its HLC timestamp, so this is corrupt; mirror the read side's timestamp
    // check. (An empty timestamp encodes to the log-container URL itself, so we assert
    // the throw fired BEFORE any message PUT rather than on a colliding URL.)
    const noTs = env('', [1, 2, 3], false);
    const putsBefore = pod.putLog.length;

    await expect(be.syncBatch([noTs], ts('2026-06-21T09:00:00.000Z'))).rejects.toThrow(
      /corrupt message/,
    );
    // The empty-timestamp envelope was rejected before its PUT: the only writes that
    // happened are container/ACL setup (which precede the append), and no snapshot was
    // written (the request aborted), so the message never reached the pod.
    expect(pod.putLog.length).toBeGreaterThan(putsBefore); // containers/ACLs were set up...
    expect(pod.resources.has(SNAP)).toBe(false); // ...but the message-append phase aborted.
  });

  it('write/read SYMMETRY: a normal non-empty message persists and round-trips through readMessage', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const goodTs = ts('2026-06-21T10:00:00.000Z', 0);
    const goodUrl = `${LOG}${encodeURIComponent(goodTs)}`;
    const content = [9, 8, 7, 6];
    const good = env(goodTs, content, true);

    // The write succeeds + persists the canonical envelope.
    await be.syncBatch([good], ts('2026-06-21T09:00:00.000Z'));
    expect(pod.resources.has(goodUrl)).toBe(true);

    // A fresh backend reads it back via the SAME path readMessage validates — symmetry
    // holds: anything appendMessage persisted, readMessage accepts (no "corrupt data").
    const reader = backend(pod);
    const { newMessages } = await reader.syncBatch([], ts('2026-06-21T09:30:00.000Z'));
    expect(newMessages).toHaveLength(1);
    expect(newMessages[0]!.timestamp).toBe(goodTs);
    expect([...newMessages[0]!.content]).toEqual(content);
    expect(newMessages[0]!.isEncrypted).toBe(true);
  });
});

describe('SYNC_SPEC_VERSION', () => {
  it('is a stable, versioned IRI', () => {
    expect(SYNC_SPEC_VERSION).toMatch(/^https:\/\/w3id\.org\/jeswr\/.+\/1\.0\.0$/);
  });
});

/** Seed the three sync containers + valid owner-only ACLs (an already-provisioned pod). */
function seedContainersAndAcls(pod: FakePod): void {
  const HOME = `${BASE}actual-sync/`;
  const FILEC = `${BASE}actual-sync/${FILE}/`;
  for (const c of [HOME, FILEC, LOG]) {
    pod.seed(c, '@prefix ldp: <http://www.w3.org/ns/ldp#> .\n<' + c + '> a ldp:Container .\n');
    pod.seed(`${c}.acl`, ownerOnlyTurtle(c, WEBID), 'text/turtle');
  }
}

// --- ACL fixture builders for the existing-ACL scenarios ---

function ownerOnlyTurtle(container: string, webId: string): string {
  return `@prefix acl: <${ACL_NS}> .
<#owner> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:default <${container}> ;
  acl:agent <${webId}> ;
  acl:mode acl:Read, acl:Write, acl:Control .
`;
}

function ownerOnlyTurtleWithExtraAgent(container: string, webId: string, other: string): string {
  return `@prefix acl: <${ACL_NS}> .
<#owner> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:default <${container}> ;
  acl:agent <${webId}> ;
  acl:mode acl:Read, acl:Write, acl:Control .
<#shared> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:agent <${other}> ;
  acl:mode acl:Read .
`;
}

function ownerOnlyTurtleWithAgentClass(container: string, webId: string): string {
  return `@prefix acl: <${ACL_NS}> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
<#owner> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:default <${container}> ;
  acl:agent <${webId}> ;
  acl:mode acl:Read, acl:Write, acl:Control .
<#public> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:agentClass foaf:Agent ;
  acl:mode acl:Read .
`;
}

function ownerAccessToOnly(container: string, webId: string): string {
  return `@prefix acl: <${ACL_NS}> .
<#owner> a acl:Authorization ;
  acl:accessTo <${container}> ;
  acl:agent <${webId}> ;
  acl:mode acl:Read, acl:Write, acl:Control .
`;
}
