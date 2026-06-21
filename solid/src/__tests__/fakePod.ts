// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// A minimal in-memory Solid/LDP pod for unit tests — no network. Supports the
// subset the backend uses: GET/HEAD/PUT/POST/DELETE of resources, container
// listing (ldp:contains as Turtle), `If-None-Match: *` create-only semantics, ACL
// storage, container creation, and configurable failure injection (to drive the
// fail-closed ACL + data-integrity tests).
//
// CRITICAL FIDELITY DETAIL (data-integrity round 2): a generic Solid/LDP server
// does NOT persist arbitrary custom request headers (e.g. `x-actual-encrypted`) as
// resource metadata. By DEFAULT this fake pod therefore DROPS custom `x-*` request
// headers on write and does NOT echo them on read — so a test that relies on a
// custom header surviving a round-trip will (correctly) fail unless the flag is
// carried IN the resource body. Set `persistCustomHeaders: true` only to model a
// (non-generic) server that does persist them.

interface StoredResource {
  body: Uint8Array;
  contentType: string;
  headers: Record<string, string>;
  isContainer?: boolean;
  /** A monotonic version, bumped on every write, so the ETag changes per update (CAS). */
  version: number;
}

export interface FakePodOptions {
  /** URLs (or `.acl` URLs) whose PUT should return this status (e.g. {url: status}). */
  failPut?: Record<string, number>;
  /** URLs whose GET should return this status (e.g. a 5xx on a message read or listing). */
  failGet?: Record<string, number>;
  /** URLs whose GET should throw a network error (fetch rejects). */
  networkErrorGet?: Set<string>;
  /** If set, ALL `.acl` PUTs return this status (e.g. 403 to test fail-closed). */
  aclPutStatus?: number;
  /**
   * If true, custom `x-*` request headers are persisted + echoed back on read.
   * DEFAULT false — a generic Solid/LDP server does NOT persist arbitrary headers,
   * which is the whole point of High #1 (the flag must ride in the BODY).
   */
  persistCustomHeaders?: boolean;
  /**
   * A hook invoked on EVERY request (after it is logged), before it is served. Used
   * to inject a concurrent mutation between two of the backend's own requests (the
   * High #3 concurrent-append race). Receives the method + url; may be async.
   */
  onRequest?: (method: string, url: string) => void | Promise<void>;
}

export class FakePod {
  readonly resources = new Map<string, StoredResource>();
  readonly putLog: string[] = [];
  readonly requestLog: { method: string; url: string }[] = [];
  private readonly opts: FakePodOptions;

  constructor(opts: FakePodOptions = {}) {
    this.opts = opts;
  }

  /** Pre-seed a resource (used to set up an existing-ACL scenario). */
  seed(url: string, body: string, contentType = 'text/turtle'): void {
    this.resources.set(url, {
      body: new TextEncoder().encode(body),
      contentType,
      headers: {},
      version: 1,
    });
  }

  /** Directly insert a raw message resource (bypasses the backend) — for the concurrent-append race. */
  seedRaw(url: string, body: Uint8Array, contentType = 'application/octet-stream'): void {
    this.resources.set(url, { body, contentType, headers: {}, version: 1 });
  }

  /**
   * Directly insert a raw resource WITH response headers — used to seed a LEGACY
   * (round-1 format) message: bare opaque `content` bytes + an `x-actual-encrypted`
   * RESPONSE header (echoed on GET). The headers are echoed on read regardless of
   * `persistCustomHeaders` (this models a server that DID persist the round-1 header).
   */
  seedRawWithHeaders(
    url: string,
    body: Uint8Array,
    headers: Record<string, string>,
    contentType = 'application/octet-stream',
  ): void {
    this.resources.set(url, { body, contentType, headers, version: 1 });
  }

  get fetch(): typeof globalThis.fetch {
    return ((input: RequestInfo | URL, init?: RequestInit) => this.handle(input, init)) as typeof globalThis.fetch;
  }

  private async handle(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
    const method = (init?.method ?? 'GET').toUpperCase();
    const headers = new Headers(init?.headers as HeadersInit);

    this.requestLog.push({ method, url });
    if (this.opts.onRequest) await this.opts.onRequest(method, url);

    if (method === 'GET' || method === 'HEAD') return this.get(url, method);
    if (method === 'PUT') return this.put(url, init, headers);
    if (method === 'POST') return this.post(url, init, headers);
    if (method === 'DELETE') {
      this.resources.delete(url);
      return new Response(null, { status: 205 });
    }
    return new Response('method not allowed', { status: 405 });
  }

  private get(url: string, method: string): Response {
    if (this.opts.networkErrorGet?.has(url)) {
      // Model a transport-level failure (DNS/connection reset) — fetch rejects.
      throw new TypeError(`network error fetching ${url}`);
    }
    const failStatus = this.opts.failGet?.[url];
    if (failStatus != null) {
      return new Response('injected GET failure', { status: failStatus });
    }
    // Container listing: a URL ending in `/`.
    if (url.endsWith('/')) {
      if (!this.resources.has(url)) return new Response('not found', { status: 404 });
      const members = [...this.resources.keys()].filter(
        k => k.startsWith(url) && k !== url && !k.slice(url.length).includes('/') && !k.endsWith('.acl'),
      );
      const ttl = this.containerTurtle(url, members);
      return new Response(method === 'HEAD' ? null : ttl, {
        status: 200,
        headers: { 'content-type': 'text/turtle' },
      });
    }
    const r = this.resources.get(url);
    if (!r) return new Response('not found', { status: 404 });
    return new Response(method === 'HEAD' ? null : r.body, {
      status: 200,
      headers: { 'content-type': r.contentType, ...r.headers, etag: this.etagFor(url, r) },
    });
  }

  /** A version-aware ETag so a write changes the ETag (drives realistic CAS). */
  private etagFor(url: string, r: StoredResource): string {
    return `"etag-${url}-v${r.version}"`;
  }

  private async put(url: string, init: RequestInit | undefined, headers: Headers): Promise<Response> {
    this.putLog.push(url);
    const isAcl = url.endsWith('.acl');

    // Injected failures.
    if (isAcl && this.opts.aclPutStatus != null) {
      return new Response('acl put forbidden', { status: this.opts.aclPutStatus });
    }
    const failStatus = this.opts.failPut?.[url];
    if (failStatus != null) {
      return new Response('injected failure', { status: failStatus });
    }

    const existing = this.resources.get(url);

    // `If-None-Match: *` create-only — 412 if it already exists.
    if (headers.get('if-none-match') === '*' && existing) {
      return new Response('precondition failed', { status: 412 });
    }

    // `If-Match: <etag>` optimistic-concurrency guard (the snapshot CAS). A mismatch
    // (the resource changed since the client read its ETag) → 412; an If-Match on a
    // missing resource → 412 (nothing to match).
    const ifMatch = headers.get('if-match');
    if (ifMatch != null && ifMatch !== '*') {
      if (!existing || this.etagFor(url, existing) !== ifMatch) {
        return new Response('precondition failed', { status: 412 });
      }
    }

    const body = toBytes(init?.body);

    // A generic LDP server does NOT persist arbitrary custom request headers as
    // resource metadata; only model that when explicitly asked to.
    const extra: Record<string, string> = {};
    if (this.opts.persistCustomHeaders) {
      headers.forEach((value, key) => {
        if (key.toLowerCase().startsWith('x-')) extra[key] = value;
      });
    }

    const version = (existing?.version ?? 0) + 1;
    this.resources.set(url, {
      body,
      contentType: headers.get('content-type') ?? 'application/octet-stream',
      headers: extra,
      isContainer: url.endsWith('/'),
      version,
    });
    return new Response(null, {
      status: existing ? 200 : 201,
      headers: { etag: this.etagFor(url, this.resources.get(url)!) },
    });
  }

  private async post(url: string, init: RequestInit | undefined, headers: Headers): Promise<Response> {
    // LDP container creation via POST + Slug + Link rel=type ldp:Container. The
    // backend uses PUT-on-the-container-URL for creation, so POST is a convenience
    // path retained for completeness; record it in the put log for ordering asserts.
    this.putLog.push(url);
    const slug = headers.get('slug') ?? `gen-${this.resources.size}`;
    const child = url.endsWith('/') ? `${url}${slug}/` : `${url}/${slug}/`;
    this.resources.set(child, {
      body: toBytes(init?.body),
      contentType: headers.get('content-type') ?? 'text/turtle',
      headers: {},
      isContainer: true,
      version: 1,
    });
    return new Response(null, { status: 201, headers: { location: child } });
  }

  private containerTurtle(container: string, members: string[]): string {
    const prefix = '@prefix ldp: <http://www.w3.org/ns/ldp#> .';
    if (members.length === 0) {
      return `${prefix}\n<${container}> a ldp:Container .\n`;
    }
    const contains = members.map(m => `    <${m}>`).join(',\n');
    return `${prefix}\n<${container}> a ldp:Container ;\n  ldp:contains\n${contains} .\n`;
  }
}

function toBytes(bodyInit: BodyInit | null | undefined): Uint8Array {
  if (bodyInit instanceof Uint8Array) return bodyInit;
  if (typeof bodyInit === 'string') return new TextEncoder().encode(bodyInit);
  if (bodyInit == null) return new Uint8Array(0);
  if (bodyInit instanceof ArrayBuffer) return new Uint8Array(bodyInit);
  return new TextEncoder().encode(String(bodyInit));
}
