// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// A minimal in-memory Solid/LDP pod for unit tests — no network. Supports the
// subset the backend uses: GET/PUT/DELETE of resources, container listing
// (ldp:contains as Turtle), `If-None-Match: *` create-only semantics, ACL storage,
// and configurable failure injection (to drive the fail-closed ACL tests).

interface StoredResource {
  body: Uint8Array;
  contentType: string;
  headers: Record<string, string>;
}

export interface FakePodOptions {
  /** URLs (or `.acl` URLs) whose PUT should return this status (e.g. {url: status}). */
  failPut?: Record<string, number>;
  /** If set, ALL `.acl` PUTs return this status (e.g. 403 to test fail-closed). */
  aclPutStatus?: number;
}

export class FakePod {
  readonly resources = new Map<string, StoredResource>();
  readonly putLog: string[] = [];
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
    });
  }

  get fetch(): typeof globalThis.fetch {
    return ((input: RequestInfo | URL, init?: RequestInit) => this.handle(input, init)) as typeof globalThis.fetch;
  }

  private async handle(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : (input as Request).url;
    const method = (init?.method ?? 'GET').toUpperCase();
    const headers = new Headers(init?.headers as HeadersInit);

    if (method === 'GET') return this.get(url);
    if (method === 'PUT') return this.put(url, init, headers);
    if (method === 'DELETE') {
      this.resources.delete(url);
      return new Response(null, { status: 205 });
    }
    return new Response('method not allowed', { status: 405 });
  }

  private get(url: string): Response {
    // Container listing: a URL ending in `/`.
    if (url.endsWith('/')) {
      const members = [...this.resources.keys()].filter(
        k => k.startsWith(url) && k !== url && !k.slice(url.length).includes('/') && !k.endsWith('.acl'),
      );
      const ttl = this.containerTurtle(url, members);
      return new Response(ttl, { status: 200, headers: { 'content-type': 'text/turtle' } });
    }
    const r = this.resources.get(url);
    if (!r) return new Response('not found', { status: 404 });
    return new Response(r.body, {
      status: 200,
      headers: { 'content-type': r.contentType, ...r.headers, etag: `"etag-${url}"` },
    });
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

    // `If-None-Match: *` create-only — 412 if it already exists.
    if (headers.get('if-none-match') === '*' && this.resources.has(url)) {
      return new Response('precondition failed', { status: 412 });
    }

    const bodyInit = init?.body;
    let body: Uint8Array;
    if (bodyInit instanceof Uint8Array) body = bodyInit;
    else if (typeof bodyInit === 'string') body = new TextEncoder().encode(bodyInit);
    else if (bodyInit == null) body = new Uint8Array(0);
    else body = new TextEncoder().encode(String(bodyInit));

    const extra: Record<string, string> = {};
    const enc = headers.get('x-actual-encrypted');
    if (enc != null) extra['x-actual-encrypted'] = enc;

    this.resources.set(url, {
      body,
      contentType: headers.get('content-type') ?? 'application/octet-stream',
      headers: extra,
    });
    return new Response(null, { status: 201, headers: { etag: `"etag-${url}"` } });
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
