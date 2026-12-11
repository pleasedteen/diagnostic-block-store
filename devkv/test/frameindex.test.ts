import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-frame-'));
}

test('a batch larger than one segment rolls over and stays readable after reopen', async () => {
  const dir = await tmp();
  // Tiny segments force a single batch to span several segment files.
  const s = await Store.open({ dir, fsync: false, segmentBytes: 32 * 1024, maxFramePayload: 16 * 1024 });
  const keys = Array.from({ length: 40 }, (_, i) => `dev/k${String(i).padStart(3, '0')}`);
  await s.writeBatch({ put: keys.map((k, i) => ({ key: k, value: Buffer.alloc(2000, i % 251) })) });
  const filesAfterWrite = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-'));
  assert.ok(filesAfterWrite.length >= 2, 'batch should have rolled across segments');

  // Overwrite every key in a second multi-segment batch; latest version wins.
  await s.writeBatch({ put: keys.map((k, i) => ({ key: k, value: Buffer.alloc(2000, (i + 99) % 251) })) });
  for (const k of keys) {
    const r = await s.get([k]);
    assert.equal(r[0].value?.length, 2000);
    assert.equal(r[0].value![0], (keys.indexOf(k) + 99) % 251);
  }
  const scan = await s.scan('dev/k000', 'dev/z', 1000);
  assert.equal(scan.length, keys.length);
  await s.snapshot('s1');
  await s.close();

  // A fresh process must rebuild navigation for every segment of every batch.
  const s2 = await Store.open({ dir, fsync: false });
  for (const k of keys) {
    const r = await s2.get([k]);
    assert.equal(r[0].value?.length, 2000, k);
    assert.equal(r[0].value![0], (keys.indexOf(k) + 99) % 251, k);
  }
  assert.equal((await s2.scan('dev/k000', 'dev/z', 1000)).length, keys.length);
  await s2.close();
  await fs.rm(dir, { recursive: true, force: true });
});

test('resident frame index stays small regardless of key count and key length', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, autoCompact: false });
  const longKey = (i: number): string => {
    const tail = String(i).padStart(9, '0');
    return ('dev/blk/' + 'k'.repeat(960 - 17) + tail).slice(0, 960);
  };
  const N = 20_000;
  const B = 1000;
  for (let st = 0; st < N; st += B) {
    const put = [];
    for (let i = st; i < Math.min(N, st + B); i++) put.push({ key: longKey(i), value: Buffer.alloc(32, i % 251) });
    await s.writeBatch({ put });
  }
  await s.snapshot('a1');
  await s.snapshot('a2');
  // Frames hold ~2 KiB of keys each, so the navigation count is orders of
  // magnitude below the key count even with 960-byte keys.
  const frameCount = (s as unknown as { index: { frameCount: number } }).index.frameCount;
  assert.ok(frameCount > 0 && frameCount < N / 10, `frameCount=${frameCount}`);
  const r = await s.get([longKey(N - 1), longKey(0)]);
  assert.equal(r[0].value?.length, 32);
  assert.equal(r[1].value?.length, 32);
  await s.close();
  await fs.rm(dir, { recursive: true, force: true });
});
