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
import { encodeSyncRequest, type MessageEnvelope, type SyncRequest } from '../lib/wire.js';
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
  it('appends incoming messages to the pod log (opaque content preserved byte-for-byte)', async () => {
    const pod = new FakePod();
    const be = backend(pod);
    const m = env(ts('2026-06-21T10:00:00.000Z', 0), [9, 8, 7, 255, 0]);
    await be.syncBatch([m], ts('2026-06-21T09:00:00.000Z'));

    const stored = pod.resources.get(`${LOG}${encodeURIComponent(m.timestamp)}`);
    expect(stored).toBeDefined();
    expect([...stored!.body]).toEqual([9, 8, 7, 255, 0]);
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
    expect([...stored!.body]).toEqual([1, 1, 1]); // original preserved.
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

describe('SYNC_SPEC_VERSION', () => {
  it('is a stable, versioned IRI', () => {
    expect(SYNC_SPEC_VERSION).toMatch(/^https:\/\/w3id\.org\/jeswr\/.+\/1\.0\.0$/);
  });
});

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
