// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// SolidSyncBackend — the Solid pod replacement for Actual Budget's sync-server
// `/sync` target. It implements the EXACT semantics of the upstream
// `packages/sync-server/src/sync-simple.js` `sync(messages, since, groupId)`
// function, but persists the CRDT message log to a Solid pod instead of a
// per-group SQLite file:
//
//   upstream sync-simple.js                  →  SolidSyncBackend (this file)
//   ----------------------------------------    ----------------------------------------
//   messages_binary(timestamp PK, content)   →  append-only LDP container of one
//                                                opaque resource PER message, named
//                                                by its HLC timestamp (the PK ⇒ the
//                                                resource path ⇒ dedup is free).
//   messages_merkles (single row, JSON trie) →  a single `snapshot` resource holding
//                                                JSON.stringify(trie).
//   SELECT ... WHERE timestamp > since        →  list the container, keep resources
//                                                whose timestamp string > since.
//   INSERT OR IGNORE                          →  PUT with `If-None-Match: *` (create
//                                                only; an existing timestamp is a
//                                                no-op — the append-only invariant).
//   sync() returns { trie, newMessages }      →  syncBatch() returns { trie, newMessages }.
//
// THE LOCAL DB IS UNTOUCHED. loot-core keeps its absurd-sql DB + CRDT message log
// exactly as-is; this backend only stands in for the network sync target. The CRDT
// message `content` bytes are OPAQUE here — they may be an app-encrypted
// `EncryptedData` blob (only the Actual client holds the key); the backend keys,
// dedups, orders and points-at them by timestamp, and NEVER decodes them. (The RDF
// projection — projection.ts — is a SEPARATE, read-only view derived from the
// client's local DB, NOT from these opaque bytes.)
//
// Owner-private + fail-closed: the sync container and the snapshot resource are
// secured with an owner-only WAC ACL BEFORE any message is written (see
// `ensureContainerAcl`). Financial data is never world-readable, even momentarily.

import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';

import { ownerOnlyAcl, ownerOnlyContainerAcl } from './acl.js';
import * as merkle from './merkle.js';
import {
  decodeSyncRequest,
  encodeSyncResponse,
  type MessageEnvelope,
  type SyncRequest,
  type SyncResponse,
} from './wire.js';

const { namedNode } = DataFactory;

const TURTLE = 'text/turtle';
const OCTET = 'application/octet-stream';
const LDP_CONTAINS = 'http://www.w3.org/ns/ldp#contains';

/** The model spec version this backend's append-only-CRDT sync substrate implements. */
export const SYNC_SPEC_VERSION =
  'https://w3id.org/jeswr/sectors/finance/sync/actual-crdt-append-log/1.0.0' as const;

export interface SolidSyncBackendConfig {
  /**
   * The pod base under which the sync home lives, ending in `/`
   * (e.g. `https://alice.pod/`). The sync home is `${base}actual-sync/`.
   */
  base: string;
  /** The Actual budget file id (becomes the per-file sub-container name). */
  fileId: string;
  /** The owner's WebID — written into the owner-only ACLs. */
  webId: string;
  /** An authenticated `fetch` (a DPoP-authed Solid fetch). Defaults to `globalThis.fetch`. */
  fetch?: typeof globalThis.fetch;
}

/** A timestamp string (the resource name) escaped to a safe, reversible path segment. */
function encodeSegment(timestamp: string): string {
  // HLC timestamps contain `:` and `.` (from the ISO date). Encode the WHOLE
  // segment so it round-trips exactly. `encodeURIComponent` is reversible and
  // never produces `/`, `..`, or a scheme — so it cannot traverse outside the
  // container (path-injection guard).
  return encodeURIComponent(timestamp);
}

function decodeSegment(segment: string): string {
  return decodeURIComponent(segment);
}

export class SolidSyncBackend {
  private readonly home: string; // `${base}actual-sync/`
  private readonly fileContainer: string; // `${base}actual-sync/${fileId}/`
  private readonly logContainer: string; // `${fileContainer}log/`
  private readonly snapshotUrl: string; // `${fileContainer}snapshot`
  private readonly webId: string;
  private readonly fetchFn: typeof globalThis.fetch;
  private aclReady: Promise<void> | undefined;

  constructor(config: SolidSyncBackendConfig) {
    if (!config.base.endsWith('/')) {
      throw new Error('SolidSyncBackend: base URL must end with a trailing slash');
    }
    if (!config.fileId || /[/?#]/.test(config.fileId)) {
      throw new Error('SolidSyncBackend: fileId must be a non-empty path-safe id');
    }
    if (!config.webId) {
      throw new Error('SolidSyncBackend: webId is required (owner-only ACLs need it)');
    }
    this.home = `${config.base}actual-sync/`;
    this.fileContainer = `${this.home}${encodeURIComponent(config.fileId)}/`;
    this.logContainer = `${this.fileContainer}log/`;
    this.snapshotUrl = `${this.fileContainer}snapshot`;
    this.webId = config.webId;
    this.fetchFn = config.fetch ?? globalThis.fetch.bind(globalThis);
  }

  /** The pod resource IRIs this backend uses (for the projection's fin:syncLog / fin:snapshot pointers). */
  get pointers(): { syncLog: string; snapshot: string } {
    return { syncLog: this.logContainer, snapshot: this.snapshotUrl };
  }

  /**
   * THE protocol entry point — the binary-in / binary-out drop-in for the upstream
   * `POST /sync`. Takes the wire `SyncRequest` bytes loot-core's `encoder.encode`
   * produced (via `postBinary`), and returns the wire `SyncResponse` bytes
   * loot-core's `encoder.decode` expects. Wire the loot-core `postBinary` seam to
   * call this instead of HTTP and sync targets a pod with NO change to loot-core.
   */
  async handleSync(requestBytes: Uint8Array): Promise<Uint8Array> {
    const req = decodeSyncRequest(requestBytes);
    const res = await this.syncRequest(req);
    return encodeSyncResponse(res);
  }

  /** Typed form of `handleSync`. */
  async syncRequest(req: SyncRequest): Promise<SyncResponse> {
    if (!req.since) {
      // Matches the upstream 422 `since-required` — `since` drives the read window.
      throw new Error('SolidSyncBackend: `since` is required in a SyncRequest');
    }
    const { trie, newMessages } = await this.syncBatch(req.messages, req.since);
    return { messages: newMessages, merkle: JSON.stringify(trie) };
  }

  /**
   * The core sync algorithm, mirroring sync-simple.js `sync()`:
   *   1. read the messages already in the pod with `timestamp > since` (to RETURN);
   *   2. append the incoming messages (create-only, dedup by timestamp);
   *   3. recompute + persist the merkle trie over ALL stored timestamps.
   * Returns `{ trie, newMessages }` — newMessages are what the CLIENT is missing.
   *
   * Ordering matters and matches upstream: the read of `newMessages` is taken
   * BEFORE the incoming append, so a client never gets back the very messages it
   * just pushed (they are <= the client's own clock, and `> since` excludes them by
   * construction since the client's `since` is at/after them).
   */
  async syncBatch(
    incoming: MessageEnvelope[],
    since: string,
  ): Promise<{ trie: merkle.TrieNode; newMessages: MessageEnvelope[] }> {
    // 0. Fail-closed: the sync home + log container must be owner-private first.
    await this.ensureContainerAcl();

    // 1. The messages the client is missing: stored messages with timestamp > since.
    const stored = await this.listLogTimestamps();
    const missingTimestamps = stored.filter(ts => ts > since).sort();
    const newMessages: MessageEnvelope[] = [];
    for (const ts of missingTimestamps) {
      const env = await this.readMessage(ts);
      if (env) newMessages.push(env);
    }

    // 2. Append the incoming messages (create-only — append-only dedup).
    const allTimestamps = new Set(stored);
    for (const env of incoming) {
      const created = await this.appendMessage(env);
      if (created) allTimestamps.add(env.timestamp);
    }

    // 3. Recompute the merkle trie over EVERY stored timestamp (post-append) and
    //    persist it as the snapshot. Pruned exactly as upstream (prune to 2).
    const trie = merkle.prune(merkle.build([...allTimestamps].sort()));
    await this.writeSnapshot(trie);

    return { trie, newMessages };
  }

  // --------------------------------------------------------------------------
  // Pod I/O
  // --------------------------------------------------------------------------

  /** List the HLC timestamps of the stored message resources (the log container's members). */
  private async listLogTimestamps(): Promise<string[]> {
    let res: Response;
    try {
      res = await this.fetchFn(this.logContainer, {
        method: 'GET',
        headers: { accept: TURTLE },
      });
    } catch {
      return [];
    }
    if (res.status === 404) return []; // no log yet → empty.
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: failed to list log container ${this.logContainer} ` +
          `(${res.status} ${res.statusText})`,
      );
    }
    const body = await res.text();
    return this.parseContainmentTimestamps(body);
  }

  /**
   * Parse the `ldp:contains` member IRIs from a Turtle container listing and map
   * each back to its HLC timestamp. Parses via `@jeswr/fetch-rdf`'s `parseRdf` (the
   * suite parse seam — never a regex over RDF). Falls back to nothing on a parse
   * failure (treated as empty).
   */
  private async parseContainmentTimestamps(turtle: string): Promise<string[]> {
    let dataset;
    try {
      dataset = await parseRdf(turtle, TURTLE, { baseIRI: this.logContainer });
    } catch {
      return [];
    }
    const timestamps: string[] = [];
    for (const q of dataset.match(null, namedNode(LDP_CONTAINS), null)) {
      if (q.object.termType !== 'NamedNode') continue;
      const child = q.object.value;
      if (child.endsWith('.acl') || child.endsWith('/')) continue;
      if (!child.startsWith(this.logContainer)) continue;
      const seg = child.slice(this.logContainer.length);
      if (!seg || seg.includes('/')) continue;
      try {
        timestamps.push(decodeSegment(seg));
      } catch {
        // Not one of our resources (un-decodable) — skip.
      }
    }
    return timestamps;
  }

  /** Read one stored message resource back into a MessageEnvelope (opaque content). */
  private async readMessage(timestamp: string): Promise<MessageEnvelope | undefined> {
    const url = `${this.logContainer}${encodeSegment(timestamp)}`;
    let res: Response;
    try {
      res = await this.fetchFn(url, { method: 'GET', headers: { accept: OCTET } });
    } catch {
      return undefined;
    }
    if (res.status === 404) return undefined;
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: failed to read message ${url} (${res.status} ${res.statusText})`,
      );
    }
    const content = new Uint8Array(await res.arrayBuffer());
    const isEncrypted = res.headers.get('x-actual-encrypted') === '1';
    return { timestamp, isEncrypted, content };
  }

  /**
   * Append one message — create-only (`If-None-Match: *`). Returns true if it was
   * newly created, false if a resource with that timestamp already existed (the
   * append-only/`INSERT OR IGNORE` no-op). FAIL-CLOSED: any non-2xx that is NOT the
   * expected "already exists" (412) throws — we never silently drop a mutation.
   *
   * The opaque content is stored as `application/octet-stream`; the `isEncrypted`
   * flag rides on a custom header so the round-trip preserves the envelope exactly.
   */
  private async appendMessage(env: MessageEnvelope): Promise<boolean> {
    const url = `${this.logContainer}${encodeSegment(env.timestamp)}`;
    const res = await this.fetchFn(url, {
      method: 'PUT',
      headers: {
        'content-type': OCTET,
        'if-none-match': '*',
        'x-actual-encrypted': env.isEncrypted ? '1' : '0',
      },
      // A copy so the caller's buffer is never aliased by the fetch impl.
      body: env.content.slice(),
    });
    if (res.ok) {
      // The resource INHERITS the log container's owner-only `acl:default`, but we
      // also write an explicit per-resource ACL (fail-closed) for defence in depth.
      await this.putAcl(url);
      return true;
    }
    if (res.status === 412) {
      // Precondition failed: a resource with this timestamp already exists — the
      // append-only dedup no-op (same as `INSERT OR IGNORE` ignoring a dup PK).
      return false;
    }
    throw new Error(
      `SolidSyncBackend: refusing to drop a CRDT message — failed to append ${url} ` +
        `(${res.status} ${res.statusText}).`,
    );
  }

  /** Persist the merkle trie as the snapshot resource (owner-only). */
  private async writeSnapshot(trie: merkle.TrieNode): Promise<void> {
    const res = await this.fetchFn(this.snapshotUrl, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(trie),
    });
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: failed to write snapshot ${this.snapshotUrl} ` +
          `(${res.status} ${res.statusText}).`,
      );
    }
    await this.putAcl(this.snapshotUrl);
  }

  // --------------------------------------------------------------------------
  // Fail-closed owner-only ACL establishment (the proven Linkding/Elk pattern)
  // --------------------------------------------------------------------------

  /** Establish the sync home + log container owner-only ACLs once (memoised, fail-closed). */
  async ensureContainerAcl(): Promise<void> {
    if (!this.aclReady) {
      this.aclReady = this.establishContainerAcls().catch(err => {
        this.aclReady = undefined; // don't cache a transient failure.
        throw err;
      });
    }
    return this.aclReady;
  }

  private async establishContainerAcls(): Promise<void> {
    // Secure every container on the path so no level is ever world-readable.
    await this.establishContainerAcl(this.home);
    await this.establishContainerAcl(this.fileContainer);
    await this.establishContainerAcl(this.logContainer);
  }

  private async establishContainerAcl(containerUrl: string): Promise<void> {
    const aclUrl = `${containerUrl}.acl`;
    const acl = await ownerOnlyContainerAcl(containerUrl, this.webId);
    const res = await this.fetchFn(aclUrl, {
      method: 'PUT',
      headers: { 'content-type': TURTLE },
      body: acl,
    });
    if (res.ok) return;
    if (res.status === 405 && (await this.containerIsAlreadyOwnerPrivate(aclUrl, containerUrl))) {
      return;
    }
    throw new Error(
      `SolidSyncBackend: refusing to store financial sync data — could not establish ` +
        `an owner-only ACL on ${containerUrl} (${res.status} ${res.statusText} on ${aclUrl}).`,
    );
  }

  /**
   * POSITIVELY confirm an EXISTING container `.acl` is owner-only — a fail-CLOSED
   * positive proof, NOT a negative "no public grant" heuristic. Returns true ONLY
   * if the parsed `.acl`:
   *   1. has an Authorization granting the owner R+W+C with `acl:accessTo <container>`; AND
   *   2. has an Authorization granting the owner R+W+C with `acl:default <container>`
   *      (the clause every child resource inherits — validated independently of (1),
   *      since WAC validly splits accessTo/default across two owner-only authzs); AND
   *   3. contains NO `acl:agentClass` grant and NO `acl:agent` other than the owner.
   * Anything not positively proven owner-only returns false (fail closed).
   */
  private async containerIsAlreadyOwnerPrivate(
    aclUrl: string,
    containerUrl: string,
  ): Promise<boolean> {
    let body: string;
    try {
      const res = await this.fetchFn(aclUrl, { method: 'GET', headers: { accept: TURTLE } });
      if (!res.ok) return false;
      body = await res.text();
    } catch {
      return false;
    }
    let dataset;
    try {
      dataset = await parseRdf(body, TURTLE, { baseIRI: aclUrl });
    } catch {
      return false;
    }

    const ns = 'http://www.w3.org/ns/auth/acl#';
    const RDF_TYPE = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type';
    const AUTHORIZATION = `${ns}Authorization`;
    const ACCESS_TO = `${ns}accessTo`;
    const DEFAULT = `${ns}default`;
    const AGENT = `${ns}agent`;
    const AGENT_CLASS = `${ns}agentClass`;
    const MODE = `${ns}mode`;
    const READ = `${ns}Read`;
    const WRITE = `${ns}Write`;
    const CONTROL = `${ns}Control`;

    // (3) FOREIGN-GRANT GUARD (fail-fast): any agentClass grant, or any agent that
    //     is not the owner, disqualifies the whole document.
    if (dataset.match(null, namedNode(AGENT_CLASS), null).size > 0) {
      return false;
    }
    for (const q of dataset.match(null, namedNode(AGENT), null)) {
      if (q.object.value !== this.webId) return false;
    }

    // (1)+(2) POSITIVE PROOF, validated INDEPENDENTLY.
    const ownerHasFullControlOver = (target: string): boolean => {
      for (const q of dataset.match(null, namedNode(RDF_TYPE), namedNode(AUTHORIZATION))) {
        const authz = q.subject;
        const has = (predicateIri: string, objectIri: string): boolean =>
          dataset.match(authz, namedNode(predicateIri), namedNode(objectIri)).size > 0;
        if (
          has(target, containerUrl) &&
          has(AGENT, this.webId) &&
          has(MODE, READ) &&
          has(MODE, WRITE) &&
          has(MODE, CONTROL)
        ) {
          return true;
        }
      }
      return false;
    };
    return ownerHasFullControlOver(ACCESS_TO) && ownerHasFullControlOver(DEFAULT);
  }

  /**
   * Write a resource's own owner-only ACL — FAIL-CLOSED. A non-2xx is NOT silently
   * swallowed; the only accepted exception is 405 (no writable per-resource `.acl`),
   * acceptable ONLY because the resource already inherits the container's owner-only
   * `acl:default` established fail-closed before any body was written.
   */
  private async putAcl(resourceUrl: string): Promise<void> {
    const aclUrl = `${resourceUrl}.acl`;
    const acl = await ownerOnlyAcl(resourceUrl, this.webId);
    const res = await this.fetchFn(aclUrl, {
      method: 'PUT',
      headers: { 'content-type': TURTLE },
      body: acl,
    });
    if (res.ok) return;
    if (res.status === 405) return; // fixed-policy .acl — inherited default secures it.
    throw new Error(
      `SolidSyncBackend: refusing to leave ${resourceUrl} without its owner-only ACL ` +
        `(${res.status} ${res.statusText} on ${aclUrl}).`,
    );
  }
}
