import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';
import { SegFile } from '../src/storage.js';
import { frameCrc, encodeHeaderFrame } from '../src/codec.js';
import { HEADER_FRAME_SIZE, KIND, FRAME_OVERHEAD } from '../src/format.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-crash-'));
}

test('a torn tail (partial batch, no commit) leaves no effect after recovery', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A') }] });
  await s.writeBatch({ put: [{ key: 'dev/b', value: Buffer.from('B') }] });
  await s.close();

  // Simulate a crash mid-write: append a valid-looking DATA frame for a batch
  // that never got its COMMIT frame, then cut the file in the middle of it.
  const segs = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-'));
  assert.equal(segs.length, 1);
  const file = path.join(dir, segs[0]);
  const payload = Buffer.alloc(4096);
  payload.writeUInt32LE(99, 0);
  payload.writeUInt32LE(1, 4);
  payload.writeUInt16LE(5, 8);
  payload.write('dev/c', 10);
  payload.writeUInt16LE(5, 15);
  payload.write('dev/c', 17);
  payload.writeUInt32LE(77, 34);
  payload.writeUInt8(0, 38);
  payload.writeUInt16LE(5, 39);
  payload.write('dev/c', 41);
  payload.writeUInt32LE(1, 46);
  payload.write('X', 50);
  const fh = await fs.open(file, 'a');
  const head = Buffer.alloc(FRAME_OVERHEAD);
  head.writeUInt8(KIND.DATA, 0);
  head.writeUInt32LE(payload.length, 1);
  head.writeUInt32LE(frameCrc(KIND.DATA, payload), 5);
  await fh.write(Buffer.concat([head, payload]));
  await fh.close();
  // and now truncate into the middle of that frame to simulate a torn write
  const st = await fs.stat(file);
  await fs.truncate(file, st.size - payload.length);

  const s2 = await Store.open({ dir, fsync: false });
  const r = await s2.get(['dev/a', 'dev/b', 'dev/c']);
  assert.deepEqual(r.map((x) => x.value?.toString() ?? null), ['A', 'B', null]);
  await s2.writeBatch({ put: [{ key: 'dev/d', value: Buffer.from('D') }] });
  await s2.close();

  const s3 = await Store.open({ dir, fsync: false });
  const r3 = await s3.get(['dev/a', 'dev/b', 'dev/c', 'dev/d']);
  assert.deepEqual(r3.map((x) => x.value?.toString() ?? null), ['A', 'B', null, 'D']);
  await s3.close();
});

test('a fully persisted batch without commit frame is also ignored', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A') }] });
  await s.close();
  const segs = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-'));
  const file = path.join(dir, segs[0]);
  const payload = Buffer.alloc(4096);
  payload.writeUInt32LE(98, 0);
  payload.writeUInt32LE(1, 4);
  payload.writeUInt16LE(5, 8);
  payload.write('dev/z', 10);
  payload.writeUInt16LE(5, 15);
  payload.write('dev/z', 17);
  payload.writeUInt32LE(77, 34);
  payload.writeUInt8(0, 38);
  payload.writeUInt16LE(5, 39);
  payload.write('dev/z', 41);
  payload.writeUInt32LE(1, 46);
  payload.write('Z', 50);
  const head = Buffer.alloc(FRAME_OVERHEAD);
  head.writeUInt8(KIND.DATA, 0);
  head.writeUInt32LE(payload.length, 1);
  head.writeUInt32LE(frameCrc(KIND.DATA, payload), 5);
  const fh = await fs.open(file, 'a');
  await fh.write(Buffer.concat([head, payload]));
  await fh.close();

  const s2 = await Store.open({ dir, fsync: false });
  const r = await s2.get(['dev/a', 'dev/z']);
  assert.deepEqual(r.map((x) => x.value?.toString() ?? null), ['A', null]);
  await s2.close();
});

test('a half-written segment header is discarded', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A') }] });
  await s.close();
  await fs.writeFile(path.join(dir, 'seg-00000009.dat'), encodeHeaderFrame().subarray(0, 5));
  const s2 = await Store.open({ dir, fsync: false });
  assert.equal((await s2.get(['dev/a']))[0].value?.toString(), 'A');
  const names = await fs.readdir(dir);
  assert.ok(!names.includes('seg-00000009.dat'));
  await s2.close();
});

test('crash during compaction leaves acknowledged data and snapshots reachable', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, segmentBytes: 64 * 1024 });
  for (let v = 1; v <= 4; v++) {
    await s.writeBatch({
      put: [
        { key: 'dev/a', value: Buffer.alloc(20_000, 0x61 + v) },
        { key: 'dev/b', value: Buffer.alloc(20_000, 0x61 + v) },
      ],
    });
    await s.snapshot(`v${v}`);
  }
  await s.close();
  const stateBefore = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8'));

  // Simulate a crash mid-copy: create plausible orphan output segments plus a
  // temp state file, without ever swapping state.json.
  const orphan = path.join(dir, 'seg-00000099.dat');
  await fs.writeFile(orphan, encodeHeaderFrame());
  await fs.writeFile(path.join(dir, '.state.json.dead.tmp'), '{"half":');

  const s2 = await Store.open({ dir, fsync: false });
  const names = await fs.readdir(dir);
  assert.ok(!names.includes('seg-00000099.dat'), 'orphan output must be removed');
  assert.ok(!names.some((n) => n.endsWith('.tmp')), 'temp files must be removed');
  for (let v = 1; v <= 4; v++) {
    const r = await s2.get(['dev/a', 'dev/b'], `v${v}`);
    assert.equal(r[0].value?.toString('hex').slice(0, 2), Buffer.from([0x61 + v]).toString('hex'));
    assert.equal(r[1].value?.length, 20_000);
  }
  const stateAfter = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8'));
  assert.deepEqual(stateAfter.snapshots, stateBefore.snapshots);
  await s2.close();
});
