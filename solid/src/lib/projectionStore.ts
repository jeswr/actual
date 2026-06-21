// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Writes the read-only finance# RDF projection to the pod, OWNER-ONLY + fail-closed
// (financial data is never world-readable, even momentarily). Reuses the same ACL
// pattern as the sync backend: establish the container owner-only ACL (with
// acl:default) BEFORE writing the body, write the body, then write the resource's
// own owner-only `.acl` (fail-closed). The projection is a single Turtle document.

import { ownerOnlyAcl, ownerOnlyContainerAcl } from './acl.js';
import { projectToTurtle, type ProjectionInput } from './projection.js';

const TURTLE = 'text/turtle';

export interface ProjectionStoreConfig {
  /** The projection container, ending in `/`, e.g. `https://alice.pod/finance/`. */
  container: string;
  /** The owner's WebID — written into the owner-only ACLs. */
  webId: string;
  /** An authenticated `fetch` (a DPoP-authed Solid fetch). Defaults to globalThis.fetch. */
  fetch?: typeof globalThis.fetch;
}

export class ProjectionStore {
  private readonly container: string;
  private readonly projectionUrl: string;
  private readonly webId: string;
  private readonly fetchFn: typeof globalThis.fetch;
  private aclReady: Promise<void> | undefined;

  constructor(config: ProjectionStoreConfig) {
    if (!config.container.endsWith('/')) {
      throw new Error('ProjectionStore: container URL must end with a trailing slash');
    }
    if (!config.webId) {
      throw new Error('ProjectionStore: webId is required (owner-only ACLs need it)');
    }
    this.container = config.container;
    this.projectionUrl = `${config.container}finance.ttl`;
    this.webId = config.webId;
    this.fetchFn = config.fetch ?? globalThis.fetch.bind(globalThis);
  }

  /** The IRI the projection document is written to. */
  get url(): string {
    return this.projectionUrl;
  }

  /**
   * (Re)write the whole projection — FAIL-CLOSED owner-only:
   *   1. ensure the container has an owner-only ACL (with acl:default) so the body
   *      inherits owner-only access during the write→acl window;
   *   2. write the projection BODY;
   *   3. PUT the resource's own owner-only `.acl` (fail-closed; 405 is acceptable
   *      ONLY because of the inherited container default).
   */
  async publish(input: ProjectionInput): Promise<void> {
    await this.ensureContainerAcl();
    const ttl = await projectToTurtle(input, { container: this.container });
    const res = await this.fetchFn(this.projectionUrl, {
      method: 'PUT',
      headers: { 'content-type': TURTLE },
      body: ttl,
    });
    if (!res.ok) {
      throw new Error(
        `ProjectionStore: failed to write projection ${this.projectionUrl} ` +
          `(${res.status} ${res.statusText}).`,
      );
    }
    await this.putAcl(this.projectionUrl);
  }

  /** Establish the projection container owner-only ACL once (memoised, fail-closed). */
  async ensureContainerAcl(): Promise<void> {
    if (!this.aclReady) {
      this.aclReady = this.establishContainerAcl().catch(err => {
        this.aclReady = undefined;
        throw err;
      });
    }
    return this.aclReady;
  }

  private async establishContainerAcl(): Promise<void> {
    const aclUrl = `${this.container}.acl`;
    const acl = await ownerOnlyContainerAcl(this.container, this.webId);
    const res = await this.fetchFn(aclUrl, {
      method: 'PUT',
      headers: { 'content-type': TURTLE },
      body: acl,
    });
    if (res.ok) return;
    throw new Error(
      `ProjectionStore: refusing to write financial data — could not establish an ` +
        `owner-only ACL on ${this.container} (${res.status} ${res.statusText} on ${aclUrl}).`,
    );
  }

  /** Write the resource's own owner-only ACL — FAIL-CLOSED (405 acceptable per inherited default). */
  private async putAcl(resourceUrl: string): Promise<void> {
    const aclUrl = `${resourceUrl}.acl`;
    const acl = await ownerOnlyAcl(resourceUrl, this.webId);
    const res = await this.fetchFn(aclUrl, {
      method: 'PUT',
      headers: { 'content-type': TURTLE },
      body: acl,
    });
    if (res.ok) return;
    if (res.status === 405) return;
    throw new Error(
      `ProjectionStore: refusing to leave ${resourceUrl} without its owner-only ACL ` +
        `(${res.status} ${res.statusText} on ${aclUrl}).`,
    );
  }
}
