#!/usr/bin/env node
// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
/**
 * Generate the deploy-origin-specific federation artifacts for the Actual Budget
 * Solid integration:
 *   - public/clientid.jsonld          — the Solid Client Identifier Document, whose
 *     URL MUST equal `client_id` byte-for-byte (the solid-client-id rule), carrying
 *     an inline `fedapp:App` self-description block with sector = finance.
 *   - public/federation-membership.ttl — a `fedreg:Membership(status:Active)` record
 *     (buildMembership from @jeswr/federation-registry).
 *   - public/storage-description.ttl   — a `fedreg:StorageDescription` advertising
 *     the append-only-CRDT-sync spec version this integration accepts
 *     (`fedreg:acceptsSpec`). THE FIRST real use of StorageDescription for an
 *     ASYNC-SYNC substrate: an app asks acceptsSpec(...) before writing, so the app
 *     and the storage can migrate the sync wire format on independent clocks.
 *
 * Usage:
 *   ORIGIN=https://actual.example.com \
 *   ASSERTED_BY=https://jeswr.solidcommunity.net/profile/card#me \
 *   STORAGE=https://alice.pod/ \
 *   node scripts/gen-federation.mjs
 *
 * ORIGIN     defaults to http://localhost:5006 (Actual's dev port) so a local run works.
 * ASSERTED_BY (the registry authority's WebID) defaults to a clearly-marked
 *   PLACEHOLDER — the maintainer's WebID is a `needs:user` input; the run flags it.
 * STORAGE    (the pod root the StorageDescription is about) defaults to a placeholder.
 */
import { mkdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { buildMembership, describeStorage } from '@jeswr/federation-registry';

const HERE = dirname(fileURLToPath(import.meta.url));
const PUBLIC = join(HERE, '..', 'public');

const ORIGIN = (process.env.ORIGIN ?? 'http://localhost:5006').replace(/\/$/, '');
const PLACEHOLDER_WEBID = 'https://w3id.org/jeswr/PLACEHOLDER-maintainer-webid#me';
const ASSERTED_BY = process.env.ASSERTED_BY ?? PLACEHOLDER_WEBID;
const PLACEHOLDER_STORAGE = 'https://w3id.org/jeswr/PLACEHOLDER-pod-root/';
const STORAGE = (process.env.STORAGE ?? PLACEHOLDER_STORAGE).replace(/([^/])$/, '$1/');

const CLIENT_ID = `${ORIGIN}/clientid.jsonld`;
const SECTOR = 'https://w3id.org/jeswr/sectors/finance#sector';
const BUDGET_CLASS = 'https://w3id.org/jeswr/sectors/finance#Budget';
const TRANSACTION_CLASS = 'https://w3id.org/jeswr/sectors/finance#Transaction';
const ACCOUNT_CLASS = 'https://w3id.org/jeswr/sectors/finance#FinancialAccount';
// The append-only-CRDT-sync spec version this integration accepts (== SolidSyncBackend.SYNC_SPEC_VERSION).
const SYNC_SPEC_VERSION =
  'https://w3id.org/jeswr/sectors/finance/sync/actual-crdt-append-log/1.0.0';

const clientIdDoc = {
  '@context': [
    'https://www.w3.org/ns/solid/oidc-context.jsonld',
    {
      fedapp: 'https://w3id.org/jeswr/fed#',
      sector: { '@id': 'fedapp:sector', '@type': '@id' },
      produces: { '@id': 'fedapp:produces', '@type': '@id' },
      access: 'fedapp:access',
      App: 'fedapp:App',
    },
  ],
  client_id: CLIENT_ID,
  client_name: 'Actual Budget (pod-synced)',
  client_uri: `${ORIGIN}/`,
  logo_uri: `${ORIGIN}/logo.png`,
  redirect_uris: [`${ORIGIN}/callback.html`],
  scope: 'openid webid offline_access',
  grant_types: ['authorization_code', 'refresh_token'],
  response_types: ['code'],
  token_endpoint_auth_method: 'none',
  '@type': 'App',
  sector: SECTOR,
  access: ['Read', 'Write'],
  produces: [BUDGET_CLASS, TRANSACTION_CLASS, ACCOUNT_CLASS],
};

const membership = buildMembership({
  id: `${ORIGIN}/federation-membership.ttl#membership`,
  app: CLIENT_ID,
  status: 'Active',
  assertedBy: ASSERTED_BY,
});

const storage = describeStorage({
  id: `${STORAGE}finance/storage-description#it`,
  storage: STORAGE,
  acceptsSpec: [SYNC_SPEC_VERSION],
  supportsSector: [SECTOR],
});

await mkdir(PUBLIC, { recursive: true });
await writeFile(
  join(PUBLIC, 'clientid.jsonld'),
  `${JSON.stringify(clientIdDoc, null, 2)}\n`,
);
await writeFile(join(PUBLIC, 'federation-membership.ttl'), await membership.toString());
await writeFile(join(PUBLIC, 'storage-description.ttl'), await storage.toString());

console.log(`Generated federation artifacts for origin ${ORIGIN}`);
console.log(`  client_id      = ${CLIENT_ID}`);
console.log(`  sector         = ${SECTOR}`);
console.log(`  syncSpecVersion= ${SYNC_SPEC_VERSION}`);
console.log(`  storage        = ${STORAGE}`);
console.log(`  assertedBy     = ${ASSERTED_BY}`);
if (ASSERTED_BY === PLACEHOLDER_WEBID) {
  console.log('  ⚠ assertedBy is a PLACEHOLDER — set ASSERTED_BY=<maintainer WebID> before go-live (needs:user).');
}
if (STORAGE === PLACEHOLDER_STORAGE) {
  console.log('  ⚠ STORAGE is a PLACEHOLDER — set STORAGE=<pod root> for the real StorageDescription.');
}
