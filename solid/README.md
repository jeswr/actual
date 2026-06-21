<!-- AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate -->
# actual-solid — a Solid pod-sync backend for Actual Budget

A fork addition that lets [Actual Budget](https://actualbudget.org) sync its data to
the user's **Solid pod** instead of (or alongside) the upstream sync-server, while
staying fully **local-first**. The local absurd-sql DB and the CRDT message log are
**untouched** — this package only replaces the network **sync target**.

It ships three things:

1. **`SolidSyncBackend`** — a drop-in replacement for the sync-server `/sync` target
   that reads/writes Actual's CRDT message **batches** to an append-only LDP
   container + a snapshot resource.
2. **A read-only finance# RDF projection** — projects accounts / transactions /
   categories / payees / budgets to the pod as RDF (the merged
   `https://w3id.org/jeswr/sectors/finance#` vocab) for **cross-app visibility**
   (e.g. the Pod Manager finance view). The CRDT log stays the **source of truth**;
   the RDF is a derived, read-only view.
3. **Federation registration** — a `clientid.jsonld` `fedapp:App` block, a
   `fedreg:Membership`, and a `fedreg:StorageDescription` advertising the
   append-only-CRDT-sync spec version (the first real use of `StorageDescription`
   for an **async-sync** substrate).

## How the CRDT batches map to pod resources

Actual's sync is an **append-only CRDT message log** keyed by a hybrid-logical-clock
(HLC) timestamp. The client encodes the messages it has produced since a `since`
timestamp into a protobuf `SyncRequest`, POSTs it, and the server returns the
messages the client is *missing* plus a **merkle trie** (so the client can
`merkle.diff` to find where the two logs diverge and re-request from there). The
upstream server (`packages/sync-server/src/sync-simple.js`) stores the log in a
per-group SQLite table `messages_binary(timestamp PK, is_encrypted, content)` and a
single `messages_merkles` JSON row.

`SolidSyncBackend` implements **the same semantics** against a pod:

| upstream sync-simple.js | SolidSyncBackend |
|---|---|
| `messages_binary(timestamp PK, content)` | an **append-only LDP container** (`{pod}actual-sync/{fileId}/log/`) of **one opaque resource per message**, named by its (URL-encoded) HLC timestamp — the timestamp *is* the resource path, so dedup is free |
| `messages_merkles` (one JSON trie row) | a single **`snapshot`** resource (`{pod}actual-sync/{fileId}/snapshot`) holding `JSON.stringify(trie)` |
| `SELECT … WHERE timestamp > since` | list the container, keep the members whose timestamp string `> since` |
| `INSERT OR IGNORE` | `PUT` with `If-None-Match: *` (create-only; an existing timestamp → 412 → a no-op, the append-only invariant) |
| `sync()` → `{ trie, newMessages }` | `syncBatch()` → `{ trie, newMessages }` |

The message `content` bytes are **OPAQUE** — they may be an app-encrypted
`EncryptedData` blob (only the Actual client holds the key). The backend keys,
dedups, orders and points-at messages by timestamp and **never decodes them**. The
RDF projection is a **separate**, read-only view derived from the client's *local*
data, not from these opaque bytes.

`handleSync(requestBytes) → responseBytes` is the binary-in / binary-out entry point:
wire loot-core's `postBinary` seam to call it and Actual syncs a pod with **no
change to loot-core**.

## Hardening (owner-private financial data, fail-closed)

- **Owner-only WAC ACL, fail-closed.** Every container on the sync path
  (`actual-sync/`, the file container, `log/`) and the projection container get an
  owner-only ACL (`acl:accessTo` + `acl:default`, owner R/W/C, **no** `agentClass`,
  no foreign agent) established **before** any body is written. If the ACL cannot be
  established the write **refuses** (throws) — never fail-open. A resource body is
  written first, then its `.acl`; `putAcl` throws on any non-2xx except a documented
  `405` (fixed-policy `.acl`, acceptable only because the inherited container
  `acl:default` already secures it). The single "existing ACL already owner-private"
  escape path validates **positively** (owner `accessTo`+`default`+R/W/C proven
  independently, any `agentClass` or foreign `agent` rejected).
- **Silent session restore.** Wire `@jeswr/solid-session-restore` (a dependency) for
  the refresh-grant restore and pass the restored DPoP-authed `fetch` into the
  stores' injectable `fetch` seam — no interactive popup on load.
- **`clientid.jsonld` is origin-aware** — `gen-federation.mjs` sets `client_id` to
  the served URL byte-for-byte (the solid-client-id rule).
- **Lockfile transport** — the GitHub-installed `@jeswr` deps are pinned with
  `git+https://github.com/…` (never `git+ssh://`) so `npm ci` resolves keyless.

## Scope / status

This is the **sync adapter + the read-only projection + federation registration**,
with **real tests** (CRDT batch round-trip to the pod append-log + snapshot, the
since-window + dedup semantics, the merkle-in-the-response, the fail-closed ACL
writer + ordering + positive validation, the finance# RDF projection, and the
federation artifacts incl. `StorageDescription`). 69 tests.

- **Actual's full monorepo build is OUT of scope.** This package is a self-contained
  `solid/` subfolder with its own `package.json` / lockfile and is NOT wired into
  Actual's yarn workspace. Integrating it as a selectable sync target inside the
  loot-core sync UI (a `postBinary`-seam toggle) is the follow-up that touches the
  Actual app proper.
- **Deploy is DEFERRED** (this is the heaviest fork) — `needs:user`.

## Follow-ups / risks

- **CRDT-protocol-fidelity (the open risk).** The wire format (`src/lib/wire.ts`)
  and the merkle trie (`src/lib/merkle.ts`) are **reverse-engineered** from this
  fork's `packages/crdt` + `packages/sync-server`. The append-log model is correct
  against the studied `sync-simple.js` semantics, and a drift guard
  (`wire.test.ts`) catches a **shape** change — but a future Actual protocol bump
  (a new envelope field, a changed merkle/HLC rule) would require updating the
  schema in lock-step. A live interop test against a real Actual client is the way
  to fully de-risk it (`needs:user` — a running Actual instance).
- **`fedreg:assertedBy`** in the generated membership is a clearly-marked
  PLACEHOLDER — the maintainer's WebID is a `needs:user` input (the gen script flags
  it).

## Usage (sketch)

```ts
import { SolidSyncBackend, ProjectionStore } from 'actual-solid';

const sync = new SolidSyncBackend({
  base: 'https://alice.pod/',
  fileId: budgetFileId,
  webId: 'https://alice.pod/profile/card#me',
  fetch: authedFetch, // the DPoP-authed Solid fetch (silent-restore adopted)
});

// In loot-core's postBinary seam, instead of HTTP:
const responseBytes = await sync.handleSync(requestBytes);

// Cross-app RDF projection (read-only), regenerated from the local DB:
const projection = new ProjectionStore({
  container: 'https://alice.pod/finance/',
  webId: 'https://alice.pod/profile/card#me',
  fetch: authedFetch,
});
await projection.publish({ currency: 'USD', accounts, payees, categoryGroups,
  categories, transactions, budget, ...sync.pointers });
```
