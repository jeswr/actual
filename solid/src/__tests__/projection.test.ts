// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// The read-only finance# RDF projection. Parses the emitted Turtle back with the
// suite parser and asserts the exact fin: IRIs / shapes (a regex over the string
// would not prove the RDF is well-formed).
import { parseRdf } from '@jeswr/fetch-rdf';
import { DataFactory } from 'n3';
import { describe, expect, it } from 'vitest';
import { buildQuads, projectToTurtle, type ProjectionInput } from '../lib/projection.js';

const { namedNode } = DataFactory;
const CONTAINER = 'https://alice.pod/finance/';
const FIN = 'https://w3id.org/jeswr/sectors/finance#';
const SKOS = 'http://www.w3.org/2004/02/skos/core#';
const RDF_TYPE = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type';
const XSD = 'http://www.w3.org/2001/XMLSchema#';

const sample = (): ProjectionInput => ({
  currency: 'GBP',
  accounts: [{ id: 'acc1', name: 'Current Account' }],
  payees: [{ id: 'pay1', name: 'Acme Groceries' }],
  categoryGroups: [{ id: 'grp1', name: 'Food' }],
  categories: [{ id: 'cat1', name: 'Groceries', groupId: 'grp1' }],
  transactions: [
    {
      id: 'tx1',
      accountId: 'acc1',
      amount: -1250, // -£12.50
      date: '2026-06-21',
      payeeId: 'pay1',
      categoryId: 'cat1',
      notes: 'weekly shop',
    },
  ],
  budget: {
    month: '2026-06',
    allocations: [{ categoryId: 'cat1', allocated: 40000 }], // £400.00
  },
  syncLog: 'https://alice.pod/actual-sync/file1/log/',
  snapshot: 'https://alice.pod/actual-sync/file1/snapshot',
});

async function parse(ttl: string) {
  return parseRdf(ttl, 'text/turtle', { baseIRI: CONTAINER });
}

describe('projectToTurtle', () => {
  it('emits parseable Turtle', async () => {
    const ttl = await projectToTurtle(sample(), { container: CONTAINER });
    const ds = await parse(ttl);
    expect(ds.size).toBeGreaterThan(0);
  });

  it('projects an account as fin:FinancialAccount with a label', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const acc = `${CONTAINER}account/acc1#it`;
    expect(ds.match(namedNode(acc), namedNode(RDF_TYPE), namedNode(`${FIN}FinancialAccount`)).size).toBe(1);
    expect(ds.match(namedNode(acc), namedNode('http://www.w3.org/2000/01/rdf-schema#label'), null).size).toBe(1);
  });

  it('projects a payee as fin:Payee (a Counterparty role)', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const payee = `${CONTAINER}payee/pay1#it`;
    expect(ds.match(namedNode(payee), namedNode(RDF_TYPE), namedNode(`${FIN}Payee`)).size).toBe(1);
  });

  it('projects categories as skos:Concept with skos:broader to the group', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const cat = `${CONTAINER}category/cat1#it`;
    const grp = `${CONTAINER}category-group/grp1#it`;
    expect(ds.match(namedNode(cat), namedNode(RDF_TYPE), namedNode(`${SKOS}Concept`)).size).toBe(1);
    expect(ds.match(namedNode(cat), namedNode(`${SKOS}broader`), namedNode(grp)).size).toBe(1);
  });

  it('projects a transaction with a fin:MonetaryAmount (correct decimal + currency)', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const tx = `${CONTAINER}transaction/tx1#it`;
    expect(ds.match(namedNode(tx), namedNode(RDF_TYPE), namedNode(`${FIN}Transaction`)).size).toBe(1);
    expect(ds.match(namedNode(tx), namedNode(`${FIN}debitAccount`), namedNode(`${CONTAINER}account/acc1#it`)).size).toBe(1);
    expect(ds.match(namedNode(tx), namedNode(`${FIN}hasCounterparty`), namedNode(`${CONTAINER}payee/pay1#it`)).size).toBe(1);
    expect(ds.match(namedNode(tx), namedNode(`${FIN}inCategory`), namedNode(`${CONTAINER}category/cat1#it`)).size).toBe(1);

    const amtIri = `${tx}-amount`;
    expect(ds.match(namedNode(amtIri), namedNode(RDF_TYPE), namedNode(`${FIN}MonetaryAmount`)).size).toBe(1);
    const amtVal = [...ds.match(namedNode(amtIri), namedNode(`${FIN}amount`), null)][0];
    expect(amtVal?.object.value).toBe('-12.50');
    expect(amtVal?.object.termType).toBe('Literal');
    const cur = [...ds.match(namedNode(amtIri), namedNode(`${FIN}currency`), null)][0];
    expect(cur?.object.value).toBe('GBP');
  });

  it('projects fin:postingTime as an xsd:dateTime', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const tx = `${CONTAINER}transaction/tx1#it`;
    const pt = [...ds.match(namedNode(tx), namedNode(`${FIN}postingTime`), null)][0];
    expect(pt?.object.value).toBe('2026-06-21T00:00:00.000Z');
    expect((pt?.object as { datatype?: { value: string } }).datatype?.value).toBe(`${XSD}dateTime`);
  });

  it('projects a fin:Budget aggregating fin:BudgetCategory envelopes with fin:allocated', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const budget = `${CONTAINER}budget#it`;
    expect(ds.match(namedNode(budget), namedNode(RDF_TYPE), namedNode(`${FIN}Budget`)).size).toBe(1);
    const env = `${budget}-cat-cat1`;
    expect(ds.match(namedNode(budget), namedNode(`${FIN}hasCategory`), namedNode(env)).size).toBe(1);
    expect(ds.match(namedNode(env), namedNode(RDF_TYPE), namedNode(`${FIN}BudgetCategory`)).size).toBe(1);
    expect(ds.match(namedNode(env), namedNode(`${FIN}categoryConcept`), namedNode(`${CONTAINER}category/cat1#it`)).size).toBe(1);
    const allocIri = `${env}-allocated`;
    const alloc = [...ds.match(namedNode(allocIri), namedNode(`${FIN}amount`), null)][0];
    expect(alloc?.object.value).toBe('400.00');
  });

  it('wires the CRDT-sync pointer pair (fin:syncLog + fin:snapshot) onto the budget', async () => {
    const ds = await parse(await projectToTurtle(sample(), { container: CONTAINER }));
    const budget = `${CONTAINER}budget#it`;
    expect(ds.match(namedNode(budget), namedNode(`${FIN}syncLog`), namedNode('https://alice.pod/actual-sync/file1/log/')).size).toBe(1);
    expect(ds.match(namedNode(budget), namedNode(`${FIN}snapshot`), namedNode('https://alice.pod/actual-sync/file1/snapshot')).size).toBe(1);
  });

  it('rejects a non-trailing-slash container', async () => {
    await expect(projectToTurtle(sample(), { container: 'https://alice.pod/finance' })).rejects.toThrow();
  });

  it('rejects a non-ISO-4217 currency', async () => {
    await expect(projectToTurtle({ ...sample(), currency: 'pounds' }, { container: CONTAINER })).rejects.toThrow();
  });

  it('rejects a non-integer monetary amount (no float drift in money)', () => {
    const bad = sample();
    bad.transactions[0]!.amount = 12.5;
    expect(() => buildQuads(bad, { container: CONTAINER })).toThrow();
  });

  it('omits the budget block entirely when no budget is given', async () => {
    const noBudget = { ...sample(), budget: undefined };
    const ds = await parse(await projectToTurtle(noBudget, { container: CONTAINER }));
    expect(ds.match(null, namedNode(RDF_TYPE), namedNode(`${FIN}Budget`)).size).toBe(0);
  });
});
