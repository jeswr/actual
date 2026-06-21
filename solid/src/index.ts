// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// actual-solid — a Solid pod-sync backend for Actual Budget.
//
// Public surface:
//   - SolidSyncBackend  : the pod replacement for the sync-server /sync target;
//                         reads/writes Actual's CRDT message batches to an
//                         append-only LDP container + a snapshot resource.
//   - SYNC_SPEC_VERSION : the append-only-CRDT-sync spec version this backend
//                         implements (advertised via fedreg:acceptsSpec /
//                         fedreg:StorageDescription).
//   - ProjectionStore   : writes the read-only finance# RDF projection (cross-app
//                         visibility) to the pod, owner-only + fail-closed.
//   - projectToTurtle   : the pure projection (local Actual data → fin: Turtle).
//   - ownerOnly* ACL helpers, the merkle trie, and the sync wire codec.
//
// See README.md for the design (how CRDT batches map to pod resources) and the
// CRDT-protocol-fidelity follow-up risk.

export { SolidSyncBackend, SYNC_SPEC_VERSION } from './lib/syncBackend.js';
export type { SolidSyncBackendConfig } from './lib/syncBackend.js';

export {
  ProjectionStore,
} from './lib/projectionStore.js';
export type { ProjectionStoreConfig } from './lib/projectionStore.js';

export {
  projectToTurtle,
  buildQuads,
} from './lib/projection.js';
export type {
  ProjectionInput,
  ProjectionLayout,
  AccountInput,
  PayeeInput,
  CategoryInput,
  CategoryGroupInput,
  TransactionInput,
  BudgetInput,
  BudgetAllocationInput,
} from './lib/projection.js';

export { ownerOnlyAcl, ownerOnlyContainerAcl } from './lib/acl.js';

export * as merkle from './lib/merkle.js';
export type { TrieNode } from './lib/merkle.js';

export {
  encodeSyncRequest,
  decodeSyncRequest,
  encodeSyncResponse,
  decodeSyncResponse,
  encodeEnvelope,
  decodeEnvelope,
  decodeEnvelopeWithPresence,
} from './lib/wire.js';
export type {
  SyncRequest,
  SyncResponse,
  MessageEnvelope,
  DecodedEnvelope,
  EnvelopeFieldPresence,
} from './lib/wire.js';
