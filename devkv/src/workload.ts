/**
 * The acceptance workload, shared by the replay scenarios.
 *
 *   1. 256 MiB of incompressible data across ordered device keys.
 *   2. Four rewrites of the same 8 MiB slice, one snapshot after each.
 *   3. Twelve consecutive overwrites of a different 16 MiB slice.
 *   4. Online maintenance: compaction while a range clear plus a partial
 *      rewrite of the cleared range run from a client.
 *   5. Writes pause once compaction has finished; the persisted files must
 *      total at most 384 MiB.
 */
import { LIMITS, MiB } from './limits.js';
import type { CompactionReport, Store } from './store.js';
import { KEY_PREFIX } from './store.js';

/**
 * Device keys look like "dev/blk/000012345". They are ASCII so the fast
 * comparison path applies and index entries stay one byte per character,
 * which the post-crash memory budget needs.
 */
export function deviceKey(id: string, i: number): string {
  return `${KEY_PREFIX}${id}/${String(i).padStart(9, '0')}`;
}

export function keyOfIndex(i: number): string {
  return deviceKey('b', i);
}

/** Deterministic, incompressible bytes (xorshift32 seeded per key+version). */
export function noise(seed: number, len: number, out?: Buffer): Buffer {
  const buf = out ?? Buffer.allocUnsafe(len);
  let x = (seed >>> 0) || 1;
  for (let i = 0; i < len; i++) {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    buf[i] = x & 0xff;
  }
  return buf;
}

export function seedFor(key: string, version: number): number {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < key.length; i++) {
    h ^= key.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return (h ^ Math.imul(version + 1, 0x9e3779b1)) >>> 0;
}

export interface Layout {
  keyCount: number;
  valueBytes: number;
  hotStart: number;
  hotCount: number;
  coldStart: number;
  coldCount: number;
  clearFrom: number;
  clearTo: number;
  hotRewrites: number;
  coldRewrites: number;
}

/**
 * The canonical layout at `scale` (1 = full acceptance size). Scaling shrinks
 * the dataset and keeps every structural property intact.
 */
export function layoutForScale(scale = 1): Layout {
  const valueBytes = 1024;
  const total = Math.max(64, Math.round((LIMITS.initialBytes / valueBytes) * scale));
  const hotCount = Math.max(8, Math.round((LIMITS.hotSliceBytes / valueBytes) * scale));
  const coldCount = Math.max(4, Math.round((LIMITS.coldSliceBytes / valueBytes) * scale));
  const hotStart = 0;
  const coldStart = Math.max(hotCount, total - coldCount);
  if (hotStart + hotCount > coldStart) throw new Error('layout too small for scale');
  const clearFrom = hotStart + Math.floor(hotCount * 0.25);
  const clearTo = hotStart + Math.floor(hotCount * 0.75);
  return {
    keyCount: total,
    valueBytes,
    hotStart,
    hotCount,
    coldStart,
    coldCount,
    clearFrom,
    clearTo,
    hotRewrites: LIMITS.hotRewrites,
    coldRewrites: LIMITS.coldRewrites,
  };
}

/** Version written to key `i` by rewrite round `r` (0-based) of a phase. */
export function hotVersion(r: number): number {
  return r + 1;
}
export function coldVersion(r: number): number {
  return 100 + r;
}
export const REWRITE_VERSION = 900;

export function valueOf(i: number, v: number, len: number): Buffer {
  return noise(seedFor(`k${i}`, v), len);
}

export const HOT_SNAPSHOTS = ['hot-1', 'hot-2', 'hot-3', 'hot-4'] as const;
export const COLD_AFTER_SNAPSHOT = 'after-cold';
export const ONLINE_SNAPSHOT = 'online';

export function allSnapshots(): string[] {
  return [...HOT_SNAPSHOTS, COLD_AFTER_SNAPSHOT, ONLINE_SNAPSHOT];
}

export interface ProgressSink {
  (event: string, fields?: Record<string, unknown>): void;
}

/** Write keys [from,to) at version `v` in batches of at most maxBatchBytes. */
export async function writeSlice(
  store: Store,
  from: number,
  to: number,
  v: number,
  len: number,
  progress?: ProgressSink,
  maxBatchBytes = 32 * MiB,
): Promise<void> {
  const perBatch = Math.max(1, Math.floor(maxBatchBytes / len));
  for (let start = from; start < to; start += perBatch) {
    const end = Math.min(to, start + perBatch);
    const put = [];
    for (let i = start; i < end; i++) put.push({ key: keyOfIndex(i), value: valueOf(i, v, len) });
    await store.writeBatch({ put });
    progress?.('write', { from: start, to: end, version: v });
  }
}

export async function runWorkload(
  store: Store,
  layout: Layout,
  log: ProgressSink,
  maxBatchBytes = 32 * MiB,
): Promise<void> {
  const { valueBytes } = layout;
  log('phase', { name: 'initial', keys: layout.keyCount, bytes: layout.keyCount * valueBytes });
  await writeSlice(store, 0, layout.keyCount, 0, valueBytes, log, maxBatchBytes);
  log('phase-done', { name: 'initial', seq: store.currentSeq() });

  for (let r = 0; r < layout.hotRewrites; r++) {
    await writeSlice(store, layout.hotStart, layout.hotStart + layout.hotCount, hotVersion(r), valueBytes, log, maxBatchBytes);
    const info = await store.snapshot(HOT_SNAPSHOTS[r]);
    log('snapshot', { name: info.name, seq: info.seq });
  }

  await writeSlice(store, layout.coldStart, layout.coldStart + layout.coldCount, coldVersion(0), valueBytes, log, maxBatchBytes);
  for (let r = 1; r < layout.coldRewrites; r++) {
    await writeSlice(store, layout.coldStart, layout.coldStart + layout.coldCount, coldVersion(r), valueBytes, log, maxBatchBytes);
  }
  const coldSnap = await store.snapshot(COLD_AFTER_SNAPSHOT);
  log('snapshot', { name: coldSnap.name, seq: coldSnap.seq });
}

export function rewriteSplit(layout: Layout): { from: number; to: number; mid: number } {
  const from = layout.clearFrom;
  const to = layout.clearTo;
  return { from, to, mid: from + Math.floor((to - from) / 2) };
}

export interface OnlineOptions {
  /**
   * concurrent: clear and rewrite while compaction copies (the shape clients
   *             actually see: maintenance does not block them).
   * staged:     clear and rewrite first, then start compaction and generate
   *             probe traffic. Used by the crash replay so the batches that
   *             survive the kill are deterministic.
   */
  profile?: 'concurrent' | 'staged';
  maxBatchBytes?: number;
  probeMaxBatches?: number;
}

export async function runOnlineMaintenance(
  store: Store,
  layout: Layout,
  log: ProgressSink,
  options: OnlineOptions = {},
): Promise<{ cleared: number; rewritten: number; snapshot: string }> {
  const { valueBytes } = layout;
  const split = rewriteSplit(layout);
  const maxBatchBytes = options.maxBatchBytes ?? 8 * MiB;

  const doClear = async (): Promise<number> => {
    const ack = await store.writeBatch({
      clear: [{ from: keyOfIndex(split.from), to: keyOfIndex(split.to) }],
    });
    log('online-clear', { from: split.from, to: split.to, deleted: ack.deleted });
    return ack.deleted;
  };
  const doRewrite = async (): Promise<void> => {
    await writeSlice(store, split.from, split.mid, REWRITE_VERSION, valueBytes, log, maxBatchBytes);
  };

  let cleared = 0;
  let compacting: Promise<CompactionReport>;
  if ((options.profile ?? 'concurrent') === 'concurrent') {
    compacting = store.compact();
    cleared = await doClear();
    await doRewrite();
  } else {
    cleared = await doClear();
    await doRewrite();
    compacting = store.compact();
  }

  // Keep the service busy while compaction runs: snapshot reads must work and
  // new batches must commit.
  const probeKey = keyOfIndex(layout.hotStart + 1);
  let probes = 0;
  const maxProbes = options.probeMaxBatches ?? 10_000;
  while (store.isCompacting) {
    const r = await store.get([probeKey], HOT_SNAPSHOTS[0]);
    if (!r[0].value) throw new Error('snapshot read returned no value during compaction');
    await store.writeBatch({ put: [{ key: `${KEY_PREFIX}live/probe`, value: Buffer.alloc(512, probes % 251) }] });
    probes++;
    if (probes >= maxProbes) break;
  }
  const report = await compacting;
  log('compaction', {
    before: report.beforeBytes,
    after: report.afterBytes,
    kept: report.keptVersions,
    dropped: report.droppedVersions,
    ms: report.elapsedMs,
    probes,
  });
  const snap = await store.snapshot(ONLINE_SNAPSHOT);
  log('snapshot', { name: snap.name, seq: snap.seq });
  return { cleared, rewritten: split.mid - split.from, snapshot: snap.name };
}
