// AUTHORED-BY Claude Opus 4.8 (Fable unavailable) — re-review/upgrade candidate
//
// The merkle trie is part of the sync protocol — its hash MUST be byte-identical to
// Actual's so loot-core's `_fullSync` diff converges. These tests pin the
// hash/millis derivation and the insert/diff/prune behaviour ported from
// packages/crdt/src/crdt/merkle.ts.
import { describe, expect, it } from 'vitest';
import * as merkle from '../lib/merkle.js';

// A valid HLC timestamp string (ISO-millis - counter(hex4) - node(hex16)).
const ts = (iso: string, counter = 0, node = '0123456789abcdef') =>
  `${iso}-${counter.toString(16).toUpperCase().padStart(4, '0')}-${node}`;

describe('hashTimestamp', () => {
  it('is deterministic for the same timestamp string', () => {
    const t = ts('2026-06-21T10:00:00.000Z');
    expect(merkle.hashTimestamp(t)).toBe(merkle.hashTimestamp(t));
  });

  it('differs for different timestamps (avalanche, not a constant)', () => {
    const a = merkle.hashTimestamp(ts('2026-06-21T10:00:00.000Z'));
    const b = merkle.hashTimestamp(ts('2026-06-21T10:01:00.000Z'));
    expect(a).not.toBe(b);
  });
});

describe('millisOf', () => {
  it('extracts the epoch-millis of the ISO prefix', () => {
    expect(merkle.millisOf(ts('2026-06-21T10:00:00.000Z'))).toBe(
      Date.parse('2026-06-21T10:00:00.000Z'),
    );
  });

  it('throws on a malformed timestamp', () => {
    expect(() => merkle.millisOf('not-a-timestamp')).toThrow();
    expect(() => merkle.millisOf('a-b-c-d-e')).toThrow();
  });
});

describe('insert + build', () => {
  it('build is order-independent for the SAME set (the trie hash is a commutative XOR fold)', () => {
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const b = ts('2026-06-21T10:01:00.000Z', 1);
    const c = ts('2026-06-21T10:02:00.000Z', 2);
    const t1 = merkle.build([a, b, c]);
    const t2 = merkle.build([c, a, b]);
    expect(t1.hash).toBe(t2.hash);
  });

  it('inserting a message changes the trie hash', () => {
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const before = merkle.build([a]);
    const after = merkle.insert(before, ts('2026-06-21T10:05:00.000Z', 1));
    expect(after.hash).not.toBe(before.hash);
  });

  it('is immutable — insert returns a new trie and does not mutate its input', () => {
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const original = merkle.build([a]);
    const originalHash = original.hash;
    merkle.insert(original, ts('2026-06-21T11:00:00.000Z', 1));
    expect(original.hash).toBe(originalHash);
  });
});

describe('diff', () => {
  it('returns null for identical tries', () => {
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const b = ts('2026-06-21T10:01:00.000Z', 1);
    expect(merkle.diff(merkle.build([a, b]), merkle.build([a, b]))).toBeNull();
  });

  it('returns a divergence time <= the differing message minute', () => {
    const a = ts('2026-06-21T10:00:00.000Z', 0);
    const b = ts('2026-06-21T11:30:00.000Z', 1);
    const client = merkle.build([a]);
    const server = merkle.build([a, b]);
    const d = merkle.diff(server, client);
    expect(d).not.toBeNull();
    // The diff time floors to a minute boundary; it must be <= the new message's millis.
    expect(d!).toBeLessThanOrEqual(merkle.millisOf(b));
  });
});

describe('prune', () => {
  it('preserves the top-level hash (the load-bearing field for diff)', () => {
    const stamps = Array.from({ length: 6 }, (_, i) =>
      ts(`2026-06-2${i}T10:00:00.000Z`, i),
    );
    const full = merkle.build(stamps);
    const pruned = merkle.prune(full);
    expect(pruned.hash).toBe(full.hash);
  });

  it('keeps at most n top-level children', () => {
    const stamps = Array.from({ length: 6 }, (_, i) =>
      ts(`2026-0${i + 1}-21T10:00:00.000Z`, i),
    );
    const pruned = merkle.prune(merkle.build(stamps), 2);
    expect(merkle.getKeys(pruned).length).toBeLessThanOrEqual(2);
  });

  it('a pruned empty trie is returned unchanged', () => {
    const empty = merkle.emptyTrie();
    expect(merkle.prune(empty)).toEqual(empty);
  });
});
