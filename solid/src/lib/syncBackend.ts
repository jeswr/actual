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
// Owner-private + fail-closed: every container on the sync path is CREATED and
// secured with an owner-only WAC ACL (parent before child) BEFORE any message is
// written (see `ensureContainersAndAcl`). Financial data is never world-readable,
// even momentarily.

import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';

import { ownerOnlyAcl, ownerOnlyContainerAcl } from './acl.js';
import * as merkle from './merkle.js';
import {
  decodeEnvelope,
  decodeSyncRequest,
  encodeEnvelope,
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

/** Render an unknown thrown value for an error message (kept off the hot path). */
function describeError(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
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
   *   3. RE-LIST the log (so the snapshot reflects any CONCURRENT appends by other
   *      clients), then recompute + persist the merkle trie over ALL stored
   *      timestamps.
   * Returns `{ trie, newMessages }` — newMessages are what the CLIENT is missing.
   *
   * Ordering matters and matches upstream: the read of `newMessages` is taken
   * BEFORE the incoming append, so a client never gets back the very messages it
   * just pushed (they are <= the client's own clock, and `> since` excludes them by
   * construction since the client's `since` is at/after them).
   *
   * DATA-INTEGRITY (High #2): a partial/failed READ (a listing error, a per-message
   * read error, an RDF/body parse error) THROWS and ABORTS the whole sync WITHOUT
   * rewriting the snapshot. It must never collapse to an empty/incomplete view and
   * overwrite the merkle snapshot — that would tell other clients the pod holds
   * FEWER messages than it does (silent CRDT data loss). Only a genuine 404 (the log
   * truly absent) is an empty log.
   */
  async syncBatch(
    incoming: MessageEnvelope[],
    since: string,
  ): Promise<{ trie: merkle.TrieNode; newMessages: MessageEnvelope[] }> {
    // 0. Fail-closed: the sync home + log container must exist + be owner-private first.
    await this.ensureContainersAndAcl();

    // 1. The messages the client is missing: stored messages with timestamp > since.
    //    A failure here THROWS (does NOT degrade to "empty") so we never write a
    //    snapshot from an incomplete read.
    const stored = await this.listLogTimestamps();
    const missingTimestamps = stored.filter(ts => ts > since).sort();
    const newMessages: MessageEnvelope[] = [];
    for (const ts of missingTimestamps) {
      // A non-404 read failure throws (data loss guard); a real 404 is undefined
      // (the resource was concurrently removed) and is simply skipped — the listing
      // said it existed but it does not, which is not an incomplete-read collapse.
      const env = await this.readMessage(ts);
      if (env) newMessages.push(env);
    }

    // 2. Append the incoming messages (create-only — append-only dedup).
    for (const env of incoming) {
      await this.appendMessage(env);
    }

    // 3. RE-LIST after all appends complete + before computing the trie, so the
    //    snapshot reflects ALL resources currently in the log — including any
    //    appended CONCURRENTLY by another client between step 1's listing and now
    //    (High #3). Computing the trie from step-1's stale listing + only this
    //    request's writes would omit those concurrent messages and persist a
    //    snapshot that matches a client's INCOMPLETE local state → missed messages.
    //
    //    ROUND-3 residual — write the snapshot under OPTIMISTIC CONCURRENCY (CAS).
    //    The re-list above only NARROWS the merkle race; it does not close it: two
    //    concurrent syncs can each re-list, each compute a trie, and the slower PUT
    //    (last-writer-wins) can CLOBBER the other's snapshot with a STALE trie. So we
    //    capture the snapshot's ETag, PUT with `If-Match: <etag>` (or `If-None-Match:
    //    *` for the first create), and on 412 (a concurrent snapshot update landed)
    //    RE-READ the ETag + RE-LIST + RECOMPUTE the trie + retry, bounded, so the
    //    persisted snapshot always reflects the latest log including the concurrent
    //    update.
    const trie = await this.writeSnapshotWithCas();

    return { trie, newMessages };
  }

  // --------------------------------------------------------------------------
  // Pod I/O
  // --------------------------------------------------------------------------

  /**
   * List the HLC timestamps of the stored message resources (the log container's
   * members). FAIL-LOUD (High #2): a fetch/network error, a non-OK non-404 response,
   * or an RDF parse failure THROWS so the caller aborts the sync without rewriting
   * the snapshot from an incomplete view. ONLY a genuine 404 (the log truly absent)
   * is an empty log.
   */
  private async listLogTimestamps(): Promise<string[]> {
    let res: Response;
    try {
      res = await this.fetchFn(this.logContainer, {
        method: 'GET',
        headers: { accept: TURTLE },
      });
    } catch (cause) {
      // A transport-level failure must NOT collapse to "empty log" — abort.
      throw new Error(
        `SolidSyncBackend: refusing to sync from an incomplete view — failed to ` +
          `fetch the log container ${this.logContainer}: ${describeError(cause)}`,
        { cause },
      );
    }
    if (res.status === 404) return []; // no log yet → empty.
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: refusing to sync from an incomplete view — failed to list ` +
          `log container ${this.logContainer} (${res.status} ${res.statusText})`,
      );
    }
    const body = await res.text();
    return this.parseContainmentTimestamps(body);
  }

  /**
   * Parse the `ldp:contains` member IRIs from a Turtle container listing and map
   * each back to its HLC timestamp. Parses via `@jeswr/fetch-rdf`'s `parseRdf` (the
   * suite parse seam — never a regex over RDF). A parse failure THROWS (High #2): a
   * malformed/truncated listing must NOT be read as an empty log, or the snapshot
   * would be rewritten omitting every existing message (silent CRDT data loss).
   */
  private async parseContainmentTimestamps(turtle: string): Promise<string[]> {
    let dataset;
    try {
      dataset = await parseRdf(turtle, TURTLE, { baseIRI: this.logContainer });
    } catch (cause) {
      throw new Error(
        `SolidSyncBackend: refusing to sync from an incomplete view — failed to ` +
          `parse the log container listing for ${this.logContainer}: ${describeError(cause)}`,
        { cause },
      );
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

  /**
   * Read one stored message resource back into a MessageEnvelope.
   *
   * High #1: the resource BODY is the full proto `MessageEnvelope` (timestamp +
   * isEncrypted + opaque content), so the `isEncrypted` flag survives a round-trip
   * through a GENERIC Solid/LDP server that does NOT persist custom request headers.
   * We parse it back from the body via `decodeEnvelope` and NEVER read any custom
   * header. (The stored timestamp is authoritative — keyed by the resource path —
   * so we keep `timestamp` from the path, not the decoded body.)
   *
   * High #2: a fetch/network error, or a non-OK non-404 response THROWS so the sync
   * aborts without rewriting the snapshot from a partial/incorrect read. A genuine
   * 404 returns undefined (the listing named a resource that no longer exists — a
   * concurrent delete, not an incomplete read).
   *
   * LEGACY READ COMPATIBILITY (round-3 High): round-1 stored a message as the BARE
   * opaque `content` bytes with the encrypted flag on the `x-actual-encrypted`
   * RESPONSE header; round-2 changed the stored body to a serialized envelope. A
   * resource written by the OLD format does NOT `decodeEnvelope` cleanly, so requiring
   * the envelope would make `decodeEnvelope` throw → the sync ABORT FOREVER for such a
   * pod. So: try `decodeEnvelope(bytes)`; on a decode FAILURE, fall back to the LEGACY
   * format — treat the body as the bare `content` and read `isEncrypted` from the
   * `x-actual-encrypted` response header. After a successful legacy read, best-effort
   * MIGRATE the resource to the envelope format (a create-... wait, the resource
   * already exists, so an UNCONDITIONAL re-PUT of the envelope) so subsequent reads use
   * the canonical body; the migration is NON-FATAL (a failed rewrite still returns the
   * value just read). (This fork was never deployed, so real legacy pods are unlikely,
   * but the abort-forever behaviour must not exist.)
   */
  private async readMessage(timestamp: string): Promise<MessageEnvelope | undefined> {
    const url = `${this.logContainer}${encodeSegment(timestamp)}`;
    let res: Response;
    try {
      res = await this.fetchFn(url, { method: 'GET', headers: { accept: OCTET } });
    } catch (cause) {
      throw new Error(
        `SolidSyncBackend: refusing to sync from an incomplete view — failed to ` +
          `fetch message ${url}: ${describeError(cause)}`,
        { cause },
      );
    }
    if (res.status === 404) return undefined;
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: refusing to sync from an incomplete view — failed to read ` +
          `message ${url} (${res.status} ${res.statusText})`,
      );
    }
    const bytes = new Uint8Array(await res.arrayBuffer());
    let decoded: MessageEnvelope;
    try {
      decoded = decodeEnvelope(bytes);
    } catch {
      // LEGACY format (round-1): bare content body + `x-actual-encrypted` header.
      const isEncrypted = (res.headers.get('x-actual-encrypted') ?? '').toLowerCase() === 'true';
      const legacy: MessageEnvelope = { timestamp, isEncrypted, content: bytes };
      // Best-effort migrate the resource to the envelope format (non-fatal).
      await this.migrateLegacyMessage(url, legacy);
      return legacy;
    }
    // The resource path is authoritative for the timestamp (it is the dedup key);
    // carry isEncrypted + content from the decoded envelope body.
    return { timestamp, isEncrypted: decoded.isEncrypted, content: decoded.content };
  }

  /**
   * Best-effort migrate a legacy (bare-content) message resource to the canonical
   * envelope body so subsequent reads decode cleanly. The resource ALREADY exists,
   * so this is an UNCONDITIONAL overwrite-with-the-same-logical-message PUT (no
   * `If-None-Match`) of the envelope — content + flag are unchanged, only the
   * encoding. NON-FATAL: a failed migration (network/permission) is swallowed; the
   * value read from the legacy body is still returned, so a read-only/legacy pod
   * keeps syncing. We never throw from here (a migration failure must not abort sync).
   */
  private async migrateLegacyMessage(url: string, env: MessageEnvelope): Promise<void> {
    try {
      await this.fetchFn(url, {
        method: 'PUT',
        headers: { 'content-type': OCTET },
        body: encodeEnvelope(env).slice(),
      });
    } catch {
      // Migration is best-effort — swallow so a legacy read still succeeds.
    }
  }

  /**
   * Append one message — create-only (`If-None-Match: *`). Returns true if it was
   * newly created, false if a resource with that timestamp already existed (the
   * append-only/`INSERT OR IGNORE` no-op). FAIL-CLOSED: any non-2xx that is NOT the
   * expected "already exists" (412) throws — we never silently drop a mutation.
   *
   * High #1: the RESOURCE BODY is the full proto `MessageEnvelope` (timestamp +
   * isEncrypted + opaque content), NOT just the bare content with the flag on a
   * custom header. Generic Solid/LDP servers do NOT persist arbitrary request
   * headers as resource metadata, so a header-carried `isEncrypted` would be LOST
   * on round-trip and an encrypted message would read back as `isEncrypted=false`,
   * breaking Actual's decoder. Persisting the flag IN the body makes the round-trip
   * exact on any compliant server. The message `content` stays opaque (the proto
   * carries it as bytes; we never decode it).
   */
  private async appendMessage(env: MessageEnvelope): Promise<boolean> {
    const url = `${this.logContainer}${encodeSegment(env.timestamp)}`;
    const res = await this.fetchFn(url, {
      method: 'PUT',
      headers: {
        'content-type': OCTET,
        'if-none-match': '*',
      },
      // The serialized envelope (timestamp + isEncrypted + opaque content) is the
      // body — so isEncrypted survives without relying on any custom header.
      body: encodeEnvelope(env).slice(),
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

  /** How many times a CAS snapshot write re-reads + recomputes on a concurrent update. */
  private static readonly SNAPSHOT_CAS_RETRIES = 3;

  /**
   * Persist the merkle trie as the snapshot resource (owner-only) under OPTIMISTIC
   * CONCURRENCY (round-3 residual). Reads the current snapshot's ETag, recomputes the
   * trie from a fresh log listing, and PUTs with `If-Match: <etag>` (or
   * `If-None-Match: *` when the snapshot does not yet exist). On a 412 (a concurrent
   * sync updated the snapshot between our read and our write) it RE-READS the ETag,
   * RE-LISTS the log, RECOMPUTES the trie, and retries, up to a bounded number of
   * times before failing — so the persisted snapshot always reflects the latest log,
   * never a stale clobber. Returns the trie actually persisted.
   *
   * The trie is recomputed from a fresh listing on EVERY attempt (not just the first)
   * so a retry incorporates any messages the concurrent writer added — this is what
   * closes the merkle race the step-1/step-3 re-list only narrowed.
   */
  private async writeSnapshotWithCas(): Promise<merkle.TrieNode> {
    let lastStatus = 0;
    let lastText = '';
    for (let attempt = 0; attempt <= SolidSyncBackend.SNAPSHOT_CAS_RETRIES; attempt += 1) {
      // Capture the current snapshot ETag (undefined ⇒ snapshot absent ⇒ first create).
      const etag = await this.readSnapshotEtag();
      // Recompute the trie from a FRESH log listing on every attempt (a retry must
      // see the concurrent writer's appends). A listing failure THROWS (High #2 —
      // never write a snapshot from an incomplete view).
      const finalTimestamps = await this.listLogTimestamps();
      const trie = merkle.prune(merkle.build([...new Set(finalTimestamps)].sort()));

      const headers: Record<string, string> = { 'content-type': 'application/json' };
      // CAS guard: match the version we read, or create-only if it was absent.
      headers[etag === undefined ? 'if-none-match' : 'if-match'] = etag ?? '*';

      const res = await this.fetchFn(this.snapshotUrl, {
        method: 'PUT',
        headers,
        body: JSON.stringify(trie),
      });
      if (res.ok) {
        await this.putAcl(this.snapshotUrl);
        return trie;
      }
      // 412 ⇒ a concurrent snapshot update (our read was stale). Re-read + recompute
      // + retry. Any other non-2xx is a genuine failure → throw immediately.
      if (res.status !== 412) {
        throw new Error(
          `SolidSyncBackend: failed to write snapshot ${this.snapshotUrl} ` +
            `(${res.status} ${res.statusText}).`,
        );
      }
      lastStatus = res.status;
      lastText = res.statusText;
    }
    throw new Error(
      `SolidSyncBackend: failed to write snapshot ${this.snapshotUrl} after ` +
        `${SolidSyncBackend.SNAPSHOT_CAS_RETRIES} concurrent-update retries ` +
        `(last: ${lastStatus} ${lastText}).`,
    );
  }

  /**
   * Read the snapshot resource's ETag for the CAS guard. Returns the ETag string on a
   * 200, or `undefined` when the snapshot does NOT yet exist (404) — the first-create
   * case (an `If-None-Match: *` write). A transport error, a non-OK non-404 response,
   * or a 200 with NO ETag header THROWS: we must never fall back to an unconditional
   * (clobbering) PUT, which would defeat the CAS guard (fail-closed on an
   * un-versionable snapshot).
   */
  private async readSnapshotEtag(): Promise<string | undefined> {
    let res: Response;
    try {
      res = await this.fetchFn(this.snapshotUrl, { method: 'HEAD' });
    } catch (cause) {
      throw new Error(
        `SolidSyncBackend: refusing to write the snapshot without a CAS guard — ` +
          `failed to read the snapshot ETag at ${this.snapshotUrl}: ${describeError(cause)}`,
        { cause },
      );
    }
    if (res.status === 404) return undefined;
    if (!res.ok) {
      throw new Error(
        `SolidSyncBackend: refusing to write the snapshot without a CAS guard — ` +
          `failed to read the snapshot ETag at ${this.snapshotUrl} ` +
          `(${res.status} ${res.statusText}).`,
      );
    }
    const etag = res.headers.get('etag');
    if (!etag) {
      throw new Error(
        `SolidSyncBackend: refusing to write the snapshot without a CAS guard — ` +
          `the existing snapshot at ${this.snapshotUrl} returned no ETag.`,
      );
    }
    return etag;
  }

  // --------------------------------------------------------------------------
  // Fail-closed container creation + owner-only ACL establishment
  // (the proven Linkding/Elk pattern, extended to CREATE the containers — Medium #4)
  // --------------------------------------------------------------------------

  /**
   * Ensure every container on the sync path EXISTS and is owner-private, once
   * (memoised, fail-closed). Medium #4: a generic Solid/LDP server requires a
   * resource's parent containers to exist before it accepts a child write, so the
   * FIRST sync to an EMPTY pod must create `actual-sync/` → `{fileId}/` → `log/`
   * explicitly. Each container is created THEN ACL-secured, parent before child, so
   * a child container created inside an already-owner-private parent inherits
   * owner-only access during its own create→acl window — never world-readable.
   */
  async ensureContainersAndAcl(): Promise<void> {
    if (!this.aclReady) {
      this.aclReady = this.establishContainers().catch(err => {
        this.aclReady = undefined; // don't cache a transient failure.
        throw err;
      });
    }
    return this.aclReady;
  }

  private async establishContainers(): Promise<void> {
    // Parent → child: create each container, then secure its owner-only ACL, before
    // any private content (or child container) is created inside it.
    for (const containerUrl of [this.home, this.fileContainer, this.logContainer]) {
      await this.createContainer(containerUrl);
      await this.establishContainerAcl(containerUrl);
    }
  }

  /**
   * Create an LDP container (idempotent + CREATE-ONLY) — Medium #4 + round-3 Medium.
   * If it already exists (a GET succeeds) it is left untouched; otherwise it is
   * created with a CREATE-ONLY PUT (`If-None-Match: *`) carrying the
   * `Link: rel=type ldp:BasicContainer` typing header.
   *
   * ROUND-3 Medium — CREATE-ONLY (no GET-then-PUT race): two concurrent first-syncs
   * both see a 404 on the probe; without `If-None-Match` both then PUT, the second
   * OVERWRITING/conflicting with the first's freshly-created container. So the create
   * PUT is `If-None-Match: *`, and an "already exists" response (412 Precondition
   * Failed / 409 Conflict — another client won the race) is treated as SUCCESS only
   * AFTER re-probing that the container genuinely exists now (a GET 200). FAIL-CLOSED
   * on any genuine error (a 412/409 whose re-probe does NOT confirm existence, or any
   * other non-2xx, throws) — we never write private content into a container we could
   * not confirm exists.
   */
  private async createContainer(containerUrl: string): Promise<void> {
    // Already present? Leave it (idempotent — and avoids clobbering members).
    let head: Response;
    try {
      head = await this.fetchFn(containerUrl, { method: 'GET', headers: { accept: TURTLE } });
    } catch (cause) {
      throw new Error(
        `SolidSyncBackend: refusing to store financial sync data — could not probe ` +
          `container ${containerUrl}: ${describeError(cause)}`,
        { cause },
      );
    }
    if (head.ok) return;
    if (head.status !== 404) {
      throw new Error(
        `SolidSyncBackend: refusing to store financial sync data — could not probe ` +
          `container ${containerUrl} (${head.status} ${head.statusText}).`,
      );
    }
    const res = await this.fetchFn(containerUrl, {
      method: 'PUT',
      headers: {
        'content-type': TURTLE,
        // CREATE-ONLY: lose the race rather than clobber a concurrent first-sync's
        // container. 412/409 below means another client created it first.
        'if-none-match': '*',
        link: '<http://www.w3.org/ns/ldp#BasicContainer>; rel="type"',
      },
      body: '',
    });
    if (res.ok) return;
    if (res.status === 412 || res.status === 409) {
      // Another client created the container concurrently. Treat as success ONLY
      // after re-probing that it genuinely exists now (fail-closed otherwise).
      if (await this.containerExists(containerUrl)) return;
      throw new Error(
        `SolidSyncBackend: refusing to store financial sync data — create of ` +
          `container ${containerUrl} reported already-exists (${res.status} ` +
          `${res.statusText}) but a re-probe did not confirm it exists.`,
      );
    }
    throw new Error(
      `SolidSyncBackend: refusing to store financial sync data — could not create ` +
        `container ${containerUrl} (${res.status} ${res.statusText}).`,
    );
  }

  /** Re-probe whether a container exists (a GET 200). Any non-200/error → false (fail-closed). */
  private async containerExists(containerUrl: string): Promise<boolean> {
    try {
      const res = await this.fetchFn(containerUrl, { method: 'GET', headers: { accept: TURTLE } });
      return res.ok;
    } catch {
      return false;
    }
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
