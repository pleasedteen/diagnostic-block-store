/**
 * The exact acceptance scenario for the 6 MiB / 16 384 long-key workload.
 *
 * Shape (all constants are the acceptance numbers, no scaling):
 *
 *   - 16 384 original device keys, every key name exactly 256 UTF-8 bytes,
 *     each holding one 64-byte diagnostic block.
 *   - Cleanup batch 1 covers original-key interval A = indices [0, 8192).
 *   - Cleanup batch 2 covers interval B = indices [4096, 12288); A and B each
 *     contain 8192 keys and overlap on exactly 4096 keys (half).
 *   - Each batch additionally writes 32 brand-new 256-byte-key / 64-byte-block
 *     diagnostic blocks inside its own interval (B1's extras sit in A\\B,
 *     B2's in B\\A, so the overlap ordering is exercised by both snapshots).
 *   - Named snapshots `before-cleanup` (after seeding) and `between-batches`
 *     (after batch 1) pin the two historical views.
 *
 * This module is the single source of truth for keys, deterministic block
 * contents, the batch requests, and the independent expected-view oracle used
 * by every verification child.
 */
import { compareKeyBytes } from '../src/order.js';
import type { Store } from '../src/store.js';

export const MiB = 1024 * 1024;
/** Hard storage-directory budget for every measured checkpoint. */
export const LIMIT_BYTES = 6 * MiB;

export const KEY_COUNT = 16_384;
export const KEY_BYTES = 256;
export const BLOCK_BYTES = 64;
export const INTERVAL_KEYS = 8_192;
export const OVERLAP_KEYS = INTERVAL_KEYS / 2; // 4096
export const EXTRA_PER_BATCH = 32;

/** Interval A (batch 1): original indices [0, 8192). */
export const INTERVAL_A = { fromIndex: 0, toIndex: INTERVAL_KEYS } as const;
/** Interval B (batch 2): original indices [4096, 12288); half overlap. */
export const INTERVAL_B = { fromIndex: OVERLAP_KEYS, toIndex: OVERLAP_KEYS + INTERVAL_KEYS } as const;

export const SNAP_BEFORE = 'before-cleanup';
export const SNAP_BETWEEN = 'between-batches';

export type ViewId = 'current' | typeof SNAP_BEFORE | typeof SNAP_BETWEEN;
export const VIEW_IDS: readonly ViewId[] = ['current', SNAP_BEFORE, SNAP_BETWEEN];

/** `dev/blk/K` is 9 ASCII bytes; the 5-digit index leaves a 15-byte head. */
const KEY_HEAD_PREFIX = 'dev/blk/K';
const KEY_HEAD_LEN = KEY_HEAD_PREFIX.length + 5 + 1; // prefix + 5 digits + '/'

function assertKeyLength(key: string): string {
  const n = Buffer.byteLength(key, 'utf8');
  if (n !== KEY_BYTES) throw new Error(`test key must be exactly ${KEY_BYTES} bytes, got ${n}: ${key.slice(0, 32)}...`);
  return key;
}

/** Canonical 256-byte name of original device key `i` (0 <= i <= KEY_COUNT). */
export function origKey(i: number): string {
  if (!Number.isInteger(i) || i < 0 || i > KEY_COUNT) throw new RangeError(`origKey index out of range: ${i}`);
  const head = `${KEY_HEAD_PREFIX}${String(i).padStart(5, '0')}/`;
  return assertKeyLength(head + 'a'.repeat(KEY_BYTES - KEY_HEAD_LEN));
}

/**
 * The 32 supplementary blocks of one cleanup batch. Their 256-byte names share
 * the canonical index bucket of an anchor inside the batch interval but use a
 * different filler byte, so they sort immediately after the anchor's original
 * key and stay inside the intended interval bounds.
 */
export function extraKey(batch: 1 | 2, j: number): string {
  if (j < 0 || j >= EXTRA_PER_BATCH) throw new RangeError(`extra index out of range: ${j}`);
  const anchor = batch === 1 ? j * 128 : INTERVAL_B.fromIndex + j * 128;
  const fillChar = batch === 1 ? 'b' : 'c';
  const head = `${KEY_HEAD_PREFIX}${String(anchor).padStart(5, '0')}/`;
  return assertKeyLength(head + fillChar.repeat(KEY_BYTES - KEY_HEAD_LEN));
}

/** Deterministic, content-distinct 64-byte diagnostic block. */
export function diagBlock(seed: number, len: number = BLOCK_BYTES): Buffer {
  const buf = Buffer.allocUnsafe(len);
  let x = (seed >>> 0) || 1;
  for (let i = 0; i < len; i++) {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x >>>= 0;
    x ^= x << 5;
    x >>>= 0;
    buf[i] = x & 0xff;
  }
  return buf;
}

function seedFor(kind: number, i: number): number {
  let h = (0x9e3779b1 ^ Math.imul(kind + 1, 0x85ebca6b)) >>> 0;
  h = Math.imul(h ^ (i + 1), 0xc2b2ae35) >>> 0;
  return h || 1;
}

export function origBlock(i: number): Buffer {
  return diagBlock(seedFor(0, i));
}

export function extraBlock(batch: 1 | 2, j: number): Buffer {
  return diagBlock(seedFor(batch, j));
}

export function allOriginalKeys(): string[] {
  return Array.from({ length: KEY_COUNT }, (_, i) => origKey(i));
}

export function allExtraKeys(): string[] {
  const keys: string[] = [];
  for (const b of [1, 2] as const) for (let j = 0; j < EXTRA_PER_BATCH; j++) keys.push(extraKey(b, j));
  return keys;
}

/** Every key queried in point-read verification (originals plus supplements). */
export function allUnionKeys(): string[] {
  return [...allOriginalKeys(), ...allExtraKeys()];
}

/** The exact batch request for cleanup batch `n` (clear interval + 32 blocks). */
export function cleanupBatchRequest(batch: 1 | 2): {
  clear: { from: string; to: string }[];
  put: { key: string; value: Buffer }[];
} {
  if (batch === 1) {
    return {
      clear: [{ from: origKey(INTERVAL_A.fromIndex), to: origKey(INTERVAL_A.toIndex) }],
      put: Array.from({ length: EXTRA_PER_BATCH }, (_, j) => ({ key: extraKey(1, j), value: extraBlock(1, j) })),
    };
  }
  return {
    clear: [{ from: origKey(INTERVAL_B.fromIndex), to: origKey(INTERVAL_B.toIndex) }],
    put: Array.from({ length: EXTRA_PER_BATCH }, (_, j) => ({ key: extraKey(2, j), value: extraBlock(2, j) })),
  };
}

/**
 * Independent oracle for each readable view. The maps contain exactly the
 * key -> block pairs that must be visible in that view; every other queried
 * key must read as null.
 */
export function oracleView(view: ViewId): Map<string, Buffer> {
  const m = new Map<string, Buffer>();
  if (view === SNAP_BEFORE) {
    // Pre-cleanup snapshot: all 16 384 original blocks, nothing else.
    for (let i = 0; i < KEY_COUNT; i++) m.set(origKey(i), origBlock(i));
    return m;
  }
  if (view === SNAP_BETWEEN) {
    // After batch 1: A=[0,8192) is cleared (its marker seq precedes the 32
    // same-batch puts); the untouched tail [8192,16384) remains; B1's 32
    // supplements (placed in A\\B=[0,4096)) are visible.
    for (let i = INTERVAL_A.toIndex; i < KEY_COUNT; i++) m.set(origKey(i), origBlock(i));
    for (let j = 0; j < EXTRA_PER_BATCH; j++) m.set(extraKey(1, j), extraBlock(1, j));
    return m;
  }
  // Current after batch 2: the union A∪B=[0,12288) of original keys is
  // cleared; the untouched tail [12288,16384) remains; B1's supplements lie
  // outside B and outrank A's marker; B2's 32 supplements outrank B's marker.
  for (let i = INTERVAL_B.toIndex; i < KEY_COUNT; i++) m.set(origKey(i), origBlock(i));
  for (let j = 0; j < EXTRA_PER_BATCH; j++) m.set(extraKey(1, j), extraBlock(1, j));
  for (let j = 0; j < EXTRA_PER_BATCH; j++) m.set(extraKey(2, j), extraBlock(2, j));
  return m;
}

export interface RangeSpec {
  name: string;
  from: string;
  to: string | null;
}

/** Ranges checked with ordered scans in every view (boundaries included). */
export const RANGE_SPECS: RangeSpec[] = [
  { name: 'full-namespace', from: origKey(0), to: null },
  { name: 'A-interval-[0,8192)', from: origKey(0), to: origKey(INTERVAL_A.toIndex) },
  { name: 'B-interval-[4096,12288)', from: origKey(INTERVAL_B.fromIndex), to: origKey(INTERVAL_B.toIndex) },
  { name: 'overlap-[4096,8192)', from: origKey(INTERVAL_B.fromIndex), to: origKey(INTERVAL_A.toIndex) },
  { name: 'A-only-[0,4096)', from: origKey(INTERVAL_A.fromIndex), to: origKey(INTERVAL_B.fromIndex) },
  { name: 'B-only-[8192,12288)', from: origKey(INTERVAL_A.toIndex), to: origKey(INTERVAL_B.toIndex) },
  { name: 'untouched-tail-[12288,16384)', from: origKey(INTERVAL_B.toIndex), to: origKey(KEY_COUNT) },
  { name: 'overlap-middle-[5000,7000)', from: origKey(5000), to: origKey(7000) },
  { name: 'A-extra-boundary-anchor-3968', from: origKey(3968), to: origKey(3969) },
  { name: 'B-extra-boundary-anchor-8192', from: origKey(INTERVAL_A.toIndex), to: origKey(INTERVAL_A.toIndex + 1) },
  { name: 'small-[100,1000)', from: origKey(100), to: origKey(1000) },
];

export interface CheckFailure {
  view: ViewId;
  kind: 'key' | 'range';
  name: string;
  detail: string;
}

export interface VerifyReport {
  pointChecks: number;
  rangeChecks: number;
  viewCounts: Record<ViewId, number>;
  failures: CheckFailure[];
}

function describeMismatch(want: Buffer | null, got: Buffer | null): string {
  if (want === null) return `expected absent, got ${got ? `${got.length} bytes` : 'null'}`;
  if (got === null) return `expected ${want.length} bytes, got missing`;
  if (got.length !== want.length) return `length ${got.length} != ${want.length}`;
  for (let i = 0; i < want.length; i++) {
    if (got[i] !== want[i]) return `first byte difference at offset ${i}: ${got[i]} != ${want[i]}`;
  }
  return 'unknown mismatch';
}

function expectedRangeRows(oracle: Map<string, Buffer>, from: string, to: string | null): { key: string; value: Buffer }[] {
  const rows = [...oracle.entries()].filter(
    ([key]) => compareKeyBytes(key, from) >= 0 && (to === null || compareKeyBytes(key, to) < 0),
  );
  rows.sort((a, b) => compareKeyBytes(a[0], b[0]));
  return rows.map(([key, value]) => ({ key, value }));
}

/**
 * Exhaustive readback: every union key by point GET in every view (including
 * absence), plus every declared range by ordered SCAN in every view, comparing
 * keys, order and full 64-byte contents against the oracle.
 */
export async function verifyScenario(store: Store): Promise<VerifyReport> {
  const failures: CheckFailure[] = [];
  const unionKeys = allUnionKeys();
  const viewCounts = { current: 0, [SNAP_BEFORE]: 0, [SNAP_BETWEEN]: 0 } as Record<ViewId, number>;
  let pointChecks = 0;
  let rangeChecks = 0;

  for (const view of VIEW_IDS) {
    const snapshot = view === 'current' ? undefined : view;
    const oracle = oracleView(view);
    viewCounts[view] = oracle.size;

    const rows = await store.get(unionKeys, snapshot);
    for (let i = 0; i < unionKeys.length; i++) {
      pointChecks++;
      const key = unionKeys[i];
      const want = oracle.get(key) ?? null;
      const got = rows[i]?.value ?? null;
      const ok = want ? got !== null && got.length === want.length && got.equals(want) : got === null;
      if (!ok) failures.push({ view, kind: 'key', name: key, detail: describeMismatch(want, got) });
    }

    for (const spec of RANGE_SPECS) {
      rangeChecks++;
      const scanned = await store.scan(spec.from, spec.to, 1_000_000, snapshot);
      const expected = expectedRangeRows(oracle, spec.from, spec.to);
      if (scanned.length !== expected.length) {
        failures.push({
          view,
          kind: 'range',
          name: spec.name,
          detail: `scan returned ${scanned.length} rows, oracle ${expected.length}`,
        });
        continue;
      }
      for (let i = 0; i < expected.length; i++) {
        const gotRow = scanned[i];
        const wantRow = expected[i];
        if (gotRow.key !== wantRow.key || !gotRow.value.equals(wantRow.value)) {
          failures.push({
            view,
            kind: 'range',
            name: spec.name,
            detail:
              gotRow.key !== wantRow.key
                ? `row ${i}: key ${gotRow.key} != expected ${wantRow.key}`
                : `value mismatch at ${gotRow.key}`,
          });
          break;
        }
      }
    }
  }

  return { pointChecks, rangeChecks, viewCounts, failures };
}

export function fmtMiB(bytes: number): string {
  return `${(bytes / MiB).toFixed(3)} MiB`;
}
