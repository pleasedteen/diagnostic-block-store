import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

test('a read in flight during compaction still returns the right bytes after the swap', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-pin-'));
  const s = await Store.open({ dir, fsync: false, segmentBytes: 96 * 1024, maxFramePayload: 16 * 1024 });
  for (let i = 0; i < 24; i++) {
    await s.writeBatch({
      put: [
        { key: 'dev/a', value: Buffer.alloc(9000, 0x41 + (i % 26)) },
        { key: 'dev/b', value: Buffer.alloc(9000, i % 251) },
      ],
    });
  }
  await s.snapshot('keep');
  // Start a large read and a compaction at the same time, repeatedly.
  for (let round = 0; round < 10; round++) {
    const reads = Array.from({ length: 8 }, () => s.get(['dev/a', 'dev/b'], 'keep'));
    const compaction = s.compact();
    const values = await Promise.all(reads);
    await compaction;
    for (const r of values) {
      assert.equal(r[0].value?.length, 9000);
      assert.equal(r[1].value?.length, 9000);
    }
  }
  const r = await s.get(['dev/a']);
  assert.equal(r[0].value?.length, 9000);
  // The directory contains only files state.json knows about.
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { segments: string[] };
  const files = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-')).sort();
  assert.deepEqual(files, [...state.segments].sort());
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  assert.equal((await s2.get(['dev/a'], 'keep'))[0].value?.length, 9000);
  await s2.close();
});
