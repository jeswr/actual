// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Read-only RDF projection of Actual's local budget data to a Solid pod, for
// CROSS-APP visibility (the Pod Manager finance view, other suite apps). This is a
// PROJECTION — a derived, read-only view of the data that lives authoritatively in
// the local absurd-sql DB / CRDT log. The CRDT message log (syncBackend.ts) is the
// SOURCE OF TRUTH; this RDF is regenerated FROM the local data, never read back to
// drive Actual. (So a stale projection is only ever a cosmetic cross-app lag, never
// data loss.)
//
// Uses the already-merged `sectors/finance#` vocab (solid-federation-vocab main):
//   fin:FinancialAccount, fin:Transaction, fin:Payee (a Counterparty RoleMixin),
//   fin:MonetaryAmount (fin:amount + fin:currency), fin:hasMonetaryAmount,
//   fin:Budget, fin:BudgetCategory, fin:hasCategory, fin:allocated,
//   fin:categoryConcept (a skos:Concept), fin:inCategory, fin:postingTime,
//   fin:syncLog, fin:snapshot.
//
// Serialised with n3.Writer (the suite serialise seam) — NEVER hand-built triples.
// The projection container + each resource are written owner-only / fail-closed by
// the ProjectionStore (which composes the same ACL writer as the sync backend).

import { DataFactory, type Quad, Writer } from 'n3';

const { namedNode, literal, quad } = DataFactory;

// --- namespaces ---
const FIN = 'https://w3id.org/jeswr/sectors/finance#';
const CORE = 'https://w3id.org/jeswr/core#';
const RDF = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#';
const RDFS = 'http://www.w3.org/2000/01/rdf-schema#';
const SKOS = 'http://www.w3.org/2004/02/skos/core#';
const XSD = 'http://www.w3.org/2001/XMLSchema#';

const RDF_TYPE = `${RDF}type`;

// --- the input model: plain objects the caller derives from the local Actual DB ---

export interface AccountInput {
  id: string;
  name: string;
  /** Actual's `offbudget` flag (0/1). Off-budget accounts are still projected. */
  offbudget?: boolean;
  closed?: boolean;
}

export interface PayeeInput {
  id: string;
  name: string;
}

/** A skos:Concept category (Actual's categories form a group→category hierarchy). */
export interface CategoryInput {
  id: string;
  name: string;
  /** The id of the parent category GROUP (→ skos:broader), if any. */
  groupId?: string;
}

export interface CategoryGroupInput {
  id: string;
  name: string;
}

export interface TransactionInput {
  id: string;
  accountId: string;
  /** Integer minor units (Actual stores cents/pence as integers). */
  amount: number;
  /** ISO date `YYYY-MM-DD` (Actual's transaction date) or a full dateTime. */
  date: string;
  payeeId?: string;
  categoryId?: string;
  notes?: string;
}

/** A budget-month allocation for a category (Actual's `zero_budget_months` / envelope). */
export interface BudgetAllocationInput {
  categoryId: string;
  /** Integer minor units allocated to the envelope for the period. */
  allocated: number;
}

export interface BudgetInput {
  /** The budget period this projection covers, e.g. `2026-06` (Actual budget month). */
  month: string;
  allocations: BudgetAllocationInput[];
}

export interface ProjectionInput {
  /** ISO 4217 currency code for all monetary amounts (Actual is single-currency per file). */
  currency: string;
  accounts: AccountInput[];
  payees: PayeeInput[];
  categoryGroups: CategoryGroupInput[];
  categories: CategoryInput[];
  transactions: TransactionInput[];
  budget?: BudgetInput;
  /** The sync container IRI (fin:syncLog) — wire from SolidSyncBackend.pointers. */
  syncLog?: string;
  /** The snapshot resource IRI (fin:snapshot) — wire from SolidSyncBackend.pointers. */
  snapshot?: string;
}

/** Where the projection's resources live in the pod. */
export interface ProjectionLayout {
  /** The projection container, ending in `/`, e.g. `https://alice.pod/finance/`. */
  container: string;
}

/** Deterministic, collision-free per-entity IRIs under the projection container. */
function iris(container: string) {
  const seg = (kind: string, id: string) =>
    `${container}${kind}/${encodeURIComponent(id)}`;
  return {
    budgetDoc: `${container}budget`,
    budget: `${container}budget#it`,
    account: (id: string) => `${seg('account', id)}#it`,
    accountDoc: (id: string) => seg('account', id),
    payee: (id: string) => `${seg('payee', id)}#it`,
    payeeDoc: (id: string) => seg('payee', id),
    category: (id: string) => `${seg('category', id)}#it`,
    categoryDoc: (id: string) => seg('category', id),
    categoryGroup: (id: string) => `${seg('category-group', id)}#it`,
    transaction: (id: string) => `${seg('transaction', id)}#it`,
    transactionDoc: (id: string) => seg('transaction', id),
    amount: (subjectIri: string) => `${subjectIri}-amount`,
  };
}

/** Convert Actual's integer minor units to a decimal string for fin:amount. */
function minorToDecimal(minor: number): string {
  if (!Number.isInteger(minor)) {
    throw new Error(`projection: monetary amount must be an integer minor-unit value, got ${minor}`);
  }
  const neg = minor < 0;
  const abs = Math.abs(minor);
  const whole = Math.floor(abs / 100);
  const cents = abs % 100;
  return `${neg ? '-' : ''}${whole}.${cents.toString().padStart(2, '0')}`;
}

function isIsoDateOnly(date: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(date);
}

/** Project a transaction date to an xsd:dateTime literal for fin:postingTime. */
function postingTimeLiteral(date: string) {
  // Actual transaction dates are date-only; project at start-of-day UTC.
  const value = isIsoDateOnly(date) ? `${date}T00:00:00Z` : date;
  const parsed = Date.parse(value);
  if (Number.isNaN(parsed)) {
    throw new Error(`projection: invalid transaction date ${date}`);
  }
  return literal(new Date(parsed).toISOString(), namedNode(`${XSD}dateTime`));
}

/**
 * Build a single Turtle document projecting the WHOLE budget file's data. (One
 * document keeps the cross-app read cheap — the Pod Manager reads one resource —
 * and matches the "projection regenerated as a whole" model.)
 *
 * Per-entity documents are also available via {@link projectEntities} for a store
 * that prefers one-resource-per-entity (per-resource WAC), mirroring the suite's
 * other forks; the single-document form is the default for a read-only projection.
 */
export async function projectToTurtle(
  input: ProjectionInput,
  layout: ProjectionLayout,
): Promise<string> {
  if (!layout.container.endsWith('/')) {
    throw new Error('projection: container URL must end with a trailing slash');
  }
  if (!/^[A-Z]{3}$/.test(input.currency)) {
    throw new Error(`projection: currency must be an ISO 4217 code, got ${input.currency}`);
  }
  const writer = new Writer({
    prefixes: { fin: FIN, core: CORE, skos: SKOS, rdfs: RDFS, xsd: XSD },
  });
  for (const q of buildQuads(input, layout)) writer.addQuad(q);
  return new Promise<string>((resolve, reject) => {
    writer.end((error, result: string) => (error ? reject(error) : resolve(result)));
  });
}

/** The quads of the projection (exposed for tests + per-entity stores). */
export function buildQuads(input: ProjectionInput, layout: ProjectionLayout): Quad[] {
  const i = iris(layout.container);
  const quads: Quad[] = [];
  const add = (s: string, p: string, o: ReturnType<typeof namedNode> | ReturnType<typeof literal>) =>
    quads.push(quad(namedNode(s), namedNode(p), o));

  // --- accounts (fin:FinancialAccount) ---
  for (const acc of input.accounts) {
    const s = i.account(acc.id);
    add(s, RDF_TYPE, namedNode(`${FIN}FinancialAccount`));
    add(s, `${RDFS}label`, literal(acc.name));
  }

  // --- payees (fin:Payee — a Counterparty RoleMixin) ---
  for (const p of input.payees) {
    const s = i.payee(p.id);
    add(s, RDF_TYPE, namedNode(`${FIN}Payee`));
    add(s, `${RDFS}label`, literal(p.name));
  }

  // --- category groups + categories (skos:Concept hierarchy) ---
  for (const g of input.categoryGroups) {
    const s = i.categoryGroup(g.id);
    add(s, RDF_TYPE, namedNode(`${SKOS}Concept`));
    add(s, `${SKOS}prefLabel`, literal(g.name));
  }
  for (const c of input.categories) {
    const s = i.category(c.id);
    add(s, RDF_TYPE, namedNode(`${SKOS}Concept`));
    add(s, `${SKOS}prefLabel`, literal(c.name));
    if (c.groupId) add(s, `${SKOS}broader`, namedNode(i.categoryGroup(c.groupId)));
  }

  // --- transactions (fin:Transaction + a fin:MonetaryAmount) ---
  for (const t of input.transactions) {
    const s = i.transaction(t.id);
    add(s, RDF_TYPE, namedNode(`${FIN}Transaction`));
    add(s, `${FIN}debitAccount`, namedNode(i.account(t.accountId)));
    add(s, `${FIN}postingTime`, postingTimeLiteral(t.date));
    if (t.notes) add(s, `${RDFS}comment`, literal(t.notes));
    if (t.payeeId) add(s, `${FIN}hasCounterparty`, namedNode(i.payee(t.payeeId)));
    if (t.categoryId) add(s, `${FIN}inCategory`, namedNode(i.category(t.categoryId)));
    // the monetary amount value object
    const amt = i.amount(s);
    add(s, `${FIN}hasMonetaryAmount`, namedNode(amt));
    add(amt, RDF_TYPE, namedNode(`${FIN}MonetaryAmount`));
    quads.push(
      quad(
        namedNode(amt),
        namedNode(`${FIN}amount`),
        literal(minorToDecimal(t.amount), namedNode(`${XSD}decimal`)),
      ),
    );
    add(amt, `${FIN}currency`, literal(input.currency));
  }

  // --- budget (fin:Budget aggregating fin:BudgetCategory envelopes) ---
  if (input.budget) {
    const b = i.budget;
    add(b, RDF_TYPE, namedNode(`${FIN}Budget`));
    add(b, `${RDFS}label`, literal(`Budget ${input.budget.month}`));
    for (const alloc of input.budget.allocations) {
      const env = `${b}-cat-${encodeURIComponent(alloc.categoryId)}`;
      add(b, `${FIN}hasCategory`, namedNode(env));
      add(env, RDF_TYPE, namedNode(`${FIN}BudgetCategory`));
      add(env, `${FIN}categoryConcept`, namedNode(i.category(alloc.categoryId)));
      const allocAmt = `${env}-allocated`;
      add(env, `${FIN}allocated`, namedNode(allocAmt));
      add(allocAmt, RDF_TYPE, namedNode(`${FIN}MonetaryAmount`));
      quads.push(
        quad(
          namedNode(allocAmt),
          namedNode(`${FIN}amount`),
          literal(minorToDecimal(alloc.allocated), namedNode(`${XSD}decimal`)),
        ),
      );
      add(allocAmt, `${FIN}currency`, literal(input.currency));
    }
    // CRDT-sync pointer pair — the Budget points at its append-log + snapshot.
    if (input.syncLog) add(b, `${FIN}syncLog`, namedNode(input.syncLog));
    if (input.snapshot) add(b, `${FIN}snapshot`, namedNode(input.snapshot));
  }

  return quads;
}
