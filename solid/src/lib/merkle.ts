// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// Actual Budget's merkle trie — ported faithfully from
// packages/crdt/src/crdt/merkle.ts in this fork. The trie is part of the sync
// protocol: the sync target returns `JSON.stringify(trie)` in the SyncResponse so
// the client can `merkle.diff(serverTrie, clientTrie)` to find the earliest
// divergent minute and re-request from there. The SolidSyncBackend must therefore
// maintain the SAME trie the upstream sync-simple.js server does, so loot-core's
// `_fullSync` converges identically.
//
// The only behavioural dependency on the HLC Timestamp is `hash()` (a murmurhash
// v3 of the timestamp string) and `millis()` (the epoch millis in its ISO prefix).
// We compute both directly from the timestamp STRING — no full Timestamp class
// needed server-side — via `hashTimestamp` / `millisOf` below. This is the same
// computation Actual's Timestamp performs (verified against the crdt source).

import murmurhash from 'murmurhash';

/** A node within Actual's trinary radix trie (keyed by base-3 minute digits). */
export type TrieNode = {
  '0'?: TrieNode;
  '1'?: TrieNode;
  '2'?: TrieNode;
  hash?: number;
};

type NumberTrieNodeKey = '0' | '1' | '2';

export function emptyTrie(): TrieNode {
  return { hash: 0 };
}

function isNumberTrieNodeKey(input: string): input is NumberTrieNodeKey {
  return input === '0' || input === '1' || input === '2';
}

export function getKeys(trie: TrieNode): NumberTrieNodeKey[] {
  return Object.keys(trie).filter(isNumberTrieNodeKey);
}

export function keyToTimestamp(key: string): number {
  // 16 is the length of the base-3 value of the current time in minutes; pad it.
  const fullkey = key + '0'.repeat(16 - key.length);
  return parseInt(fullkey, 3) * 1000 * 60;
}

/**
 * The hash Actual's `Timestamp.hash()` produces: murmurhash v3 over the FULL
 * fixed-length timestamp string (ISO-millis + counter + node). The trie XOR-folds
 * these, so it must be byte-identical to the upstream computation.
 */
export function hashTimestamp(timestampStr: string): number {
  return murmurhash.v3(timestampStr);
}

/** The epoch-millis component of an HLC timestamp string (its ISO date prefix). */
export function millisOf(timestampStr: string): number {
  const parts = timestampStr.split('-');
  if (parts.length !== 5) {
    throw new Error(`Invalid HLC timestamp (expected 5 dash-parts): ${timestampStr}`);
  }
  const millis = Date.parse(parts.slice(0, 3).join('-')).valueOf();
  if (Number.isNaN(millis) || millis < 0) {
    throw new Error(`Invalid HLC timestamp millis: ${timestampStr}`);
  }
  return millis;
}

/** Returns a NEW trie with the timestamp inserted (the upstream `insert` is immutable in effect). */
export function insert(trie: TrieNode, timestampStr: string): TrieNode {
  const hash = hashTimestamp(timestampStr);
  const key = Math.floor(millisOf(timestampStr) / 1000 / 60).toString(3);
  const withHash = Object.assign({}, trie, { hash: (trie.hash || 0) ^ hash });
  return insertKey(withHash, key, hash);
}

function insertKey(trie: TrieNode, key: string, hash: number): TrieNode {
  if (key.length === 0) {
    return trie;
  }
  const c = key[0]!;
  const t = isNumberTrieNodeKey(c) ? trie[c] : undefined;
  const n = t || {};
  return Object.assign({}, trie, {
    [c]: Object.assign({}, n, insertKey(n, key.slice(1), hash), {
      hash: (n.hash || 0) ^ hash,
    }),
  });
}

export function build(timestampStrs: string[]): TrieNode {
  let trie = emptyTrie();
  for (const t of timestampStrs) {
    trie = insert(trie, t);
  }
  return trie;
}

export function diff(trie1: TrieNode, trie2: TrieNode): number | null {
  if (trie1.hash === trie2.hash) {
    return null;
  }

  let node1 = trie1;
  let node2 = trie2;
  let k = '';

  for (;;) {
    const keyset = new Set([...getKeys(node1), ...getKeys(node2)]);
    const keys = [...keyset.values()];
    keys.sort((a, b) => a.localeCompare(b));

    let diffkey: null | NumberTrieNodeKey = null;

    for (const key of keys) {
      const next1 = node1[key];
      const next2 = node2[key];
      if (!next1 || !next2) {
        break;
      }
      if (next1.hash !== next2.hash) {
        diffkey = key;
        break;
      }
    }

    if (!diffkey) {
      return keyToTimestamp(k);
    }

    k += diffkey;
    node1 = node1[diffkey] || emptyTrie();
    node2 = node2[diffkey] || emptyTrie();
  }
}

export function prune(trie: TrieNode, n = 2): TrieNode {
  if (!trie.hash) {
    return trie;
  }

  const keys = getKeys(trie);
  keys.sort((a, b) => a.localeCompare(b));

  const next: TrieNode = { hash: trie.hash };

  for (const key of keys.slice(-n)) {
    const node = trie[key];
    if (!node) {
      throw new Error(`TrieNode for key ${key} could not be found`);
    }
    next[key] = prune(node, n);
  }

  return next;
}
