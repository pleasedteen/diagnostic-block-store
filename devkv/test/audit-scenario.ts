/**
 * Shared fixtures for the snapshot-retention acceptance scenario.
 *
 * The shape of the workload:
 *
 *   1. 65,536 devices, each with a fixed 256-byte key and a 512-byte value.
 *   2. Two temporary snapshots (`tmp-1`, `tmp-2`) pin the initial view.
 *   3. Dropping one snapshot must not start any maintenance; dropping the last
 *      one crosses the default reclaim threshold and auto-compaction runs.
 *   4. A range clear drops the 61,440 devices outside the first 4,096 while
 *      `tmp-2` still retains them; the retained 4,096 become the `audit`
 *      snapshot view.
 *   5. During the triggered compaction a single batch clears the whole retained
 *      range and re-puts half of it (2,048 devices).
 *
 * Both the "writes stop" path and the "hard-kill mid compaction" path must end
 * with the audit snapshot intact, the same current view, and the whole storage
 * directory at or below 6 MiB within 15 seconds.
 */
export const DEVICE_COUNT = 65_536;
export const AUDIT_COUNT = 4096;
export const REWRITE_COUNT = AUDIT_COUNT / 2;
export const KEY_BYTES = 256;
export const VALUE_BYTES = 512;
export const DISK_BUDGET = 6 * 1024 * 1024;
/** time allowed for compaction to settle after writes stop / a restart */
export const SETTLE_DEADLINE_MS = 15_000;

export const TMP_SNAPSHOT_1 = 'tmp-1';
export const TMP_SNAPSHOT_2 = 'tmp-2';
export const AUDIT_SNAPSHOT = 'audit';

/**
 * Exactly KEY_BYTES long, and byte-ordered by `i`: the fixed prefix is the same
 * for every key, so ordering is determined by the zero-padded ordinal suffix.
 */
export function deviceKey(i: number): string {
  const prefix = 'dev/blk/';
  const suffix = String(i).padStart(KEY_BYTES - prefix.length, '0');
  const key = prefix + suffix;
  if (Buffer.byteLength(key, 'utf8') !== KEY_BYTES) {
    throw new Error(`key length mismatch: ${Buffer.byteLength(key, 'utf8')}`);
  }
  return key;
}

/** Deterministic incompressible 512-byte block for device `i`. */
export function deviceValue(i: number, version = 0): Buffer {
  const buf = Buffer.allocUnsafe(VALUE_BYTES);
  let x = ((0x9e3779b1 ^ Math.imul(i + 1, 2654435761) ^ (version * 40503)) >>> 0) || 1;
  for (let p = 0; p < VALUE_BYTES; p++) {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    buf[p] = x & 0xff;
  }
  return buf;
}

/** Value written during the compaction-time partial rewrite. */
export function rewrittenValue(i: number): Buffer {
  return deviceValue(i, 7);
}

/** First device key outside the audit range (exclusive scan bound). */
export const AUDIT_END_KEY = deviceKey(AUDIT_COUNT);
export const DEVICE_END_KEY = deviceKey(DEVICE_COUNT);

export interface DiskMeasurement {
  total: number;
  files: { name: string; size: number }[];
}
