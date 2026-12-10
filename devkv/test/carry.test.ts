import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

test('writes that rotate the tail during compaction are preserved', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-carry-'));
  const s = await Store.open({ dir, fsync: false, segmentBytes: 48 * 1024, maxFramePayload: 16 * 1024 });
  for (let i = 0; i < 12; i++) {
    await s.writeBatch({ put: [{ key: 'dev/base', value: Buffer.alloc(8000, i) }] });
  }
  await s.snapshot('mid');
  const seen = new Set<string>();
  const compacting = s.compact();
  for (let i = 0; i < 25; i++) {
    await s.writeBatch({
      put: [
        { key: `dev/live/${String(i).padStart(2, '0')}`, value: Buffer.alloc(9000, i + 1) },
        { key: 'dev/other', value: Buffer.alloc(6000, i + 1) },
      ],
    });
    seen.add(`dev/live/${String(i).padStart(2, '0')}`);
  }
  await compacting;
  const segs = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-'));
  assert.ok(segs.length > 2, `expected multiple segments from rotation, got ${segs.length}`);
  for (const key of seen) {
    const r = await s.get([key]);
    assert.equal(r[0].value?.length, 9000, key);
  }
  assert.equal((await s.get(['dev/base'], 'mid'))[0].value?.length, 8000);
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  for (const key of seen) {
    const r = await s2.get([key]);
    assert.equal(r[0].value?.length, 9000, `after reopen: ${key}`);
  }
  assert.equal((await s2.get(['dev/base'], 'mid'))[0].value?.length, 8000);
  assert.equal((await s2.get(['dev/base']))[0].value?.length, 8000);
  await s2.close();
});
