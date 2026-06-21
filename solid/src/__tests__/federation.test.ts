// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Federation artifacts: the clientid.jsonld fedapp:App block (origin-aware), the
// fedreg:Membership, and — the new piece — the fedreg:StorageDescription
// advertising the append-only-CRDT-sync spec version (acceptsSpec). Runs the actual
// gen-federation script in a temp dir and parses/queries the output.
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import {
  acceptsSpec,
  parseStorage,
  verifyMembershipDataset,
} from '@jeswr/federation-registry';
import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { SYNC_SPEC_VERSION } from '../lib/syncBackend.js';

const { namedNode } = DataFactory;
const execFileAsync = promisify(execFile);
const HERE = dirname(fileURLToPath(import.meta.url));
const SOLID_DIR = join(HERE, '..', '..');
const GEN = join(SOLID_DIR, 'scripts', 'gen-federation.mjs');

const ORIGIN = 'https://actual.example.com';
const STORAGE = 'https://alice.pod/';
const ASSERTED_BY = 'https://jeswr.example/profile/card#me';

let publicDir: string;
let clientId: Record<string, unknown>;
let membershipTtl: string;
let storageTtl: string;

beforeAll(async () => {
  publicDir = await mkdtemp(join(tmpdir(), 'actual-solid-fed-'));
  await execFileAsync('node', [GEN], {
    env: {
      ...process.env,
      ORIGIN,
      STORAGE,
      ASSERTED_BY,
    },
    cwd: SOLID_DIR,
  });
  // The script writes into solid/public; read from there.
  const out = join(SOLID_DIR, 'public');
  clientId = JSON.parse(await readFile(join(out, 'clientid.jsonld'), 'utf8'));
  membershipTtl = await readFile(join(out, 'federation-membership.ttl'), 'utf8');
  storageTtl = await readFile(join(out, 'storage-description.ttl'), 'utf8');
}, 60_000);

afterAll(async () => {
  if (publicDir) await rm(publicDir, { recursive: true, force: true });
});

describe('clientid.jsonld', () => {
  it('client_id equals the served URL byte-for-byte (origin-aware)', () => {
    expect(clientId.client_id).toBe(`${ORIGIN}/clientid.jsonld`);
  });
  it('redirect_uris + client_uri are on the same origin', () => {
    expect(clientId.client_uri).toBe(`${ORIGIN}/`);
    expect(clientId.redirect_uris).toEqual([`${ORIGIN}/callback.html`]);
  });
  it('carries a fedapp:App block with the finance sector', () => {
    expect(clientId['@type']).toBe('App');
    expect(clientId.sector).toBe('https://w3id.org/jeswr/sectors/finance#sector');
  });
  it('declares the finance classes it produces', () => {
    expect(clientId.produces).toContain('https://w3id.org/jeswr/sectors/finance#Budget');
    expect(clientId.produces).toContain('https://w3id.org/jeswr/sectors/finance#Transaction');
  });
  it('uses token_endpoint_auth_method=none + the refresh_token grant (public app, silent restore)', () => {
    expect(clientId.token_endpoint_auth_method).toBe('none');
    expect(clientId.grant_types).toContain('refresh_token');
  });
});

describe('federation-membership.ttl', () => {
  it('parses as a valid fedreg:Membership(status:Active) for this app', async () => {
    const ds = await parseRdf(membershipTtl, 'text/turtle', {
      baseIRI: `${ORIGIN}/federation-membership.ttl`,
    });
    const result = verifyMembershipDataset(ds);
    expect(result.valid).toBe(true);
  });
  it('points at the clientid as the app', async () => {
    const ds = await parseRdf(membershipTtl, 'text/turtle', {
      baseIRI: `${ORIGIN}/federation-membership.ttl`,
    });
    const FEDREG = 'https://w3id.org/jeswr/fedreg#';
    const appQuads = [...ds.match(null, namedNode(`${FEDREG}app`), null)];
    expect(appQuads.some(q => q.object.value === `${ORIGIN}/clientid.jsonld`)).toBe(true);
  });
});

describe('storage-description.ttl (the StorageDescription for the async-sync substrate)', () => {
  it('parses as a valid fedreg:StorageDescription', async () => {
    const result = await parseStorage(`${STORAGE}finance/storage-description#it`, {
      body: storageTtl,
      baseIRI: `${STORAGE}finance/storage-description`,
    });
    expect(result.valid).toBe(true);
  });

  it('advertises acceptsSpec == SolidSyncBackend.SYNC_SPEC_VERSION (exact-IRI match)', async () => {
    const result = await parseStorage(`${STORAGE}finance/storage-description#it`, {
      body: storageTtl,
      baseIRI: `${STORAGE}finance/storage-description`,
    });
    expect(result.valid).toBe(true);
    expect(result.storage).toBeDefined();
    if (!result.storage) return;
    expect(acceptsSpec(result.storage, SYNC_SPEC_VERSION)).toBe(true);
    // A different (incompatible) version must NOT be accepted (no loose prefix match).
    expect(acceptsSpec(result.storage, `${SYNC_SPEC_VERSION}-other`)).toBe(false);
  });

  it('supports the finance sector', async () => {
    const result = await parseStorage(`${STORAGE}finance/storage-description#it`, {
      body: storageTtl,
      baseIRI: `${STORAGE}finance/storage-description`,
    });
    expect(result.valid).toBe(true);
    expect(result.storage).toBeDefined();
    if (!result.storage) return;
    expect(result.storage.supportsSector).toContain('https://w3id.org/jeswr/sectors/finance#sector');
  });
});
