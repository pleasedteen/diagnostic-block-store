import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-'));
}

test('put/get, overwrite, delete, clear+rewrite in one batch', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({
    put: [
      { key: 'dev/a', value: Buffer.from('A1') },
      { key: 'dev/b', value: Buffer.from('B1') },
      { key: 'dev/c', value: Buffer.from('C1') },
      { key: 'dev/d', value: Buffer.from('D1') },
    ],
  });
  let r = await s.get(['dev/a', 'dev/b']);
  assert.deepEqual(r.map((x) => x.value?.toString()), ['A1', 'B1']);

  // clear [a,c) and rewrite b in the same batch
  const ack = await s.writeBatch({
    clear: [{ from: 'dev/a', to: 'dev/c' }],
    put: [{ key: 'dev/b', value: Buffer.from('B2') }],
  });
  assert.equal(ack.put, 1);
  r = await s.get(['dev/a', 'dev/b', 'dev/c', 'dev/d']);
  assert.deepEqual(r.map((x) => x.value?.toString() ?? null), [null, 'B2', 'C1', 'D1']);

  await s.writeBatch({ delete: ['dev/c'] });
  r = await s.get(['dev/c']);
  assert.equal(r[0].value, null);

  const scan = await s.scan('dev/', 'dev0', 100);
  assert.deepEqual(scan.map((x) => x.key), ['dev/b', 'dev/d']);
  assert.deepEqual(scan.map((x) => x.value.toString()), ['B2', 'D1']);
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  const r2 = await s2.get(['dev/a', 'dev/b', 'dev/c', 'dev/d']);
  assert.deepEqual(r2.map((x) => x.value?.toString() ?? null), [null, 'B2', null, 'D1']);
  await s2.close();
});

test('snapshots are stable across overwrites and compaction', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, segmentBytes: 1024 * 1024 });
  const big = (ch: string, n: number) => Buffer.from(ch.repeat(n));
  for (let v = 1; v <= 4; v++) {
    await s.writeBatch({
      put: [
        { key: 'dev/x', value: big(String(v), 100_000) },
        { key: 'dev/y', value: big(String(v), 100_000) },
        { key: 'dev/z', value: big(String(v), 100_000) },
      ],
    });
    await s.snapshot(`v${v}`);
  }
  const before = BigInt(0);
  void before;
  const bytesBefore = s.totalBytesOnDisk();
  await s.compact();
  assert.ok(s.totalBytesOnDisk() < bytesBefore, `compaction should reclaim: ${s.totalBytesOnDisk()} < ${bytesBefore}`);
  for (let v = 1; v <= 4; v++) {
    const r = await s.get(['dev/x'], `v${v}`);
    assert.equal(r[0].value?.length, 100_000);
    assert.equal(r[0].value?.toString()[0], String(v));
  }
  const cur = await s.get(['dev/x']);
  assert.equal(cur[0].value?.toString()[0], '4');
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  for (let v = 1; v <= 4; v++) {
    const r = await s2.get(['dev/x', 'dev/y', 'dev/z'], `v${v}`);
    assert.equal(r[0].value?.toString()[0], String(v));
    assert.equal(r[2].value?.toString()[0], String(v));
  }
  assert.deepEqual(s2.listSnapshots().map((x) => x.name), ['v1', 'v2', 'v3', 'v4']);
  await s2.close();
});
