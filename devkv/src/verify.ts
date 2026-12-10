/**
 * Independent verification performed after the workload, from a fresh process
 * where possible. Checks the current view and the snapshots for a sample of
 * affected keys, and computes the total size of persisted files.
 */
import * as fs from 'node:fs/promises';
import * as path from 'node:path';
import type { Store } from './store.js';
import {
  COLD_AFTER_SNAPSHOT,
  HOT_SNAPSHOTS,
  ONLINE_SNAPSHOT,
  REWRITE_VERSION,
  coldVersion,
  hotVersion,
  keyOfIndex,
  rewriteSplit,
  valueOf,
  type Layout,
} from './workload.js';
import { LIMITS, judgeBytes, type Judgement } from './limits.js';

export interface ReadbackCheck {
  key: string;
  view: string;
  ok: boolean;
  detail: string;
}

export async function directoryBytes(dir: string): Promise<number> {
  let total = 0;
  for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isFile()) total += (await fs.stat(full)).size;
  }
  return total;
}

/**
 * The version visible for key `i` in `view`, or null when it must be absent.
 *
 *   hot-N        hot-slice keys show hotVersion(N-1); every other key is
 *                still original, because the hot snapshots are taken before
 *                the cold slice and online phase are touched.
 *   after-cold   hot keys at the last hot version, cold keys at the last cold
 *                version.
 *   online       same as the state after the cold phase: the online snapshot
 *                is taken after the clear/rewrite, and both are in it.
 *   current      online snapshot's view, then: cleared-but-not-rewritten keys
 *                are absent, rewritten keys are at REWRITE_VERSION.
 */
export function expectedVersionFor(view: string, i: number, layout: Layout): number | null {
  const inHot = i >= layout.hotStart && i < layout.hotStart + layout.hotCount;
  const inCold = i >= layout.coldStart && i < layout.coldStart + layout.coldCount;
  const split = rewriteSplit(layout);
  const inRewritten = i >= split.from && i < split.mid;
  const inCleared = i >= split.from && i < split.to;

  // After the online phase: rewritten keys are at REWRITE_VERSION, the rest of
  // the cleared range is absent, untouched hot keys keep their last hot
  // version, cold keys their last cold version, everything else version 0.
  const onlineVersion = (): number | null => {
    if (inRewritten) return REWRITE_VERSION;
    if (inCleared) return null;
    if (inHot) return hotVersion(layout.hotRewrites - 1);
    if (inCold) return coldVersion(layout.coldRewrites - 1);
    return 0;
  };
  switch (view) {
    case 'current':
    case ONLINE_SNAPSHOT:
      return onlineVersion();
    case COLD_AFTER_SNAPSHOT:
      if (inHot) return hotVersion(layout.hotRewrites - 1);
      if (inCold) return coldVersion(layout.coldRewrites - 1);
      return 0;
    default: {
      const m = /^hot-(\d+)$/.exec(view);
      if (m) {
        const n = Number(m[1]);
        if (n < 1 || n > layout.hotRewrites) throw new Error(`unknown snapshot ${view}`);
        return inHot ? hotVersion(n - 1) : 0;
      }
      throw new Error(`unknown view ${view}`);
    }
  }
}

/**
 * Check `keys` in the current view and every snapshot, plus any extra views
 * supplied by the caller.
 */
export async function verifyReadback(
  store: Store,
  layout: Layout,
  keys: number[],
  opts: { views?: string[]; extraSnapshots?: string[] } = {},
): Promise<{ checks: ReadbackCheck[]; views: string[] }> {
  const checks: ReadbackCheck[] = [];
  const views: string[] =
    opts.views ?? ['current', ...HOT_SNAPSHOTS, COLD_AFTER_SNAPSHOT, ONLINE_SNAPSHOT, ...(opts.extraSnapshots ?? [])];
  const names = keys.map((i) => keyOfIndex(i));
  for (const view of views) {
    const snapshot = view === 'current' ? undefined : view;
    let rows;
    try {
      rows = await store.get(names, snapshot);
    } catch (err) {
      for (const name of names) checks.push({ key: name, view, ok: false, detail: (err as Error).message });
      continue;
    }
    for (let k = 0; k < keys.length; k++) {
      const expectedVersion = expectedVersionFor(view, keys[k], layout);
      const row = rows[k];
      if (expectedVersion === null) {
        checks.push({
          key: row.key,
          view,
          ok: row.value === null,
          detail: row.value === null ? 'absent as expected' : 'expected absent',
        });
        continue;
      }
      const expected = valueOf(keys[k], expectedVersion, layout.valueBytes);
      const ok = row.value !== null && row.value.length === expected.length && row.value.equals(expected);
      checks.push({
        key: row.key,
        view,
        ok,
        detail: ok ? `matches version ${expectedVersion}` : row.value === null ? 'missing' : 'mismatch',
      });
    }
  }
  return { checks, views };
}

export function sizeJudgement(bytes: number): Judgement {
  return judgeBytes('persisted bytes (all files in the storage directory)', bytes, LIMITS.diskBytes, `limit ${LIMITS.diskBytes}`);
}

export function rssJudgement(bytes: number): Judgement {
  return judgeBytes('process peak RSS', bytes, LIMITS.rssBytes, `limit ${LIMITS.rssBytes}`);
}
