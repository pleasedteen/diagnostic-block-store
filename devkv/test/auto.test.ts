import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

test('background maintenance reclaims space without blocking clients', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-auto-'));
  const s = await Store.open({ dir, fsync: false, segmentBytes: 256 * 1024, compactThreshold: 0.2 });
  // Overwrite the same keys many times so garbage dominates quickly.
  for (let round = 0; round < 40; round++) {
    const put = [];
    for (let k = 0; k < 16; k++) {
      put.push({ key: `dev/k${String(k).padStart(2, '0')}`, value: Buffer.alloc(4000, round % 251) });
    }
    await s.writeBatch({ put });
    const got = await s.get(['dev/k00'], 'nonexistent').catch((e: Error) => e);
    assert.ok(got instanceof Error, 'unknown snapshot still errors');
  }
  // Give the scheduler a chance to run, then wait for it.
  for (let i = 0; i < 100 && s.isCompacting; i++) await new Promise((r) => setTimeout(r, 20));
  await s.waitIdle();
  const report = s.compactionReport;
  assert.ok(report, 'a background compaction should have run');
  assert.ok(report!.afterBytes <= report!.beforeBytes, 'compaction must not grow the store');
  for (let k = 0; k < 16; k++) {
    const key = `dev/k${String(k).padStart(2, '0')}`;
    const r = await s.get([key]);
    assert.equal(r[0].value?.length, 4000, key);
    assert.equal(r[0].value![0], 39 % 251);
  }
  await s.close();

  const s2 = await Store.open({ dir, fsync: false, autoCompact: false });
  for (let k = 0; k < 16; k++) {
    const key = `dev/k${String(k).padStart(2, '0')}`;
    const r = await s2.get([key]);
    assert.equal(r[0].value?.length, 4000, key);
  }
  await s2.close();
});
