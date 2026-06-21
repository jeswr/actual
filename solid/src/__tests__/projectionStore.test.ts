// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// The projection store: owner-only, fail-closed publication of the finance# RDF
// projection.
import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';
import { describe, expect, it } from 'vitest';
import { ProjectionStore } from '../lib/projectionStore.js';
import type { ProjectionInput } from '../lib/projection.js';
import { FakePod } from './fakePod.js';

const { namedNode } = DataFactory;
const CONTAINER = 'https://alice.pod/finance/';
const WEBID = 'https://alice.pod/profile/card#me';
const ACL_NS = 'http://www.w3.org/ns/auth/acl#';
const FIN = 'https://w3id.org/jeswr/sectors/finance#';
const RDF_TYPE = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type';

const input = (): ProjectionInput => ({
  currency: 'USD',
  accounts: [{ id: 'a1', name: 'Checking' }],
  payees: [],
  categoryGroups: [],
  categories: [],
  transactions: [{ id: 't1', accountId: 'a1', amount: -500, date: '2026-06-21' }],
});

function store(pod: FakePod): ProjectionStore {
  return new ProjectionStore({ container: CONTAINER, webId: WEBID, fetch: pod.fetch });
}

describe('ProjectionStore', () => {
  it('writes the projection body and its owner-only ACL', async () => {
    const pod = new FakePod();
    const s = store(pod);
    await s.publish(input());
    expect(pod.resources.has(`${CONTAINER}finance.ttl`)).toBe(true);
    const ds = await parseRdf(
      new TextDecoder().decode(pod.resources.get(`${CONTAINER}finance.ttl`)!.body),
      'text/turtle',
      { baseIRI: CONTAINER },
    );
    expect(ds.match(null, namedNode(RDF_TYPE), namedNode(`${FIN}FinancialAccount`)).size).toBe(1);
  });

  it('establishes the container ACL BEFORE writing the body (ordering)', async () => {
    const pod = new FakePod();
    await store(pod).publish(input());
    const aclIdx = pod.putLog.indexOf(`${CONTAINER}.acl`);
    const bodyIdx = pod.putLog.indexOf(`${CONTAINER}finance.ttl`);
    expect(aclIdx).toBeGreaterThanOrEqual(0);
    expect(aclIdx).toBeLessThan(bodyIdx);
  });

  it('the container ACL is owner-only (no agentClass, owner is the only agent)', async () => {
    const pod = new FakePod();
    await store(pod).publish(input());
    const acl = new TextDecoder().decode(pod.resources.get(`${CONTAINER}.acl`)!.body);
    const ds = await parseRdf(acl, 'text/turtle', { baseIRI: `${CONTAINER}.acl` });
    expect(ds.match(null, namedNode(`${ACL_NS}agentClass`), null).size).toBe(0);
    for (const q of ds.match(null, namedNode(`${ACL_NS}agent`), null)) {
      expect(q.object.value).toBe(WEBID);
    }
  });

  it('REFUSES to write the projection if the container ACL cannot be established (fail-closed)', async () => {
    const pod = new FakePod({ aclPutStatus: 403 });
    await expect(store(pod).publish(input())).rejects.toThrow(/owner-only ACL/);
    expect(pod.resources.has(`${CONTAINER}finance.ttl`)).toBe(false);
  });

  it('requires a trailing-slash container + a webId', () => {
    expect(() => new ProjectionStore({ container: 'https://alice.pod/finance', webId: WEBID })).toThrow();
    expect(() => new ProjectionStore({ container: CONTAINER, webId: '' })).toThrow();
  });
});
