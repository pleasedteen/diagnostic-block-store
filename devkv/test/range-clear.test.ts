import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';
import { SegFile, listSegmentFiles, readBatch } from '../src/storage.js';
import { encodeRangeFrames, parseRangePayload } from '../src/codec.js';
import { HEADER_FRAME_SIZE } from '../src/format.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-range-'));
}

function k(i: number, width = 4): string {
  return `dev/r/${String(i).padStart(width, '0')}`;
}

function block(i: number, tag = 0): Buffer {
  return Buffer.from([(i + tag) & 0xff, 0x5a, 0xa5, 1, 2, 3, 4, 5]);
}

/** Walk every committed batch of every segment and count RANGE frames. */
async function countRangeFrames(dir: string): Promise<number> {
  let n = 0;
  for (const name of await listSegmentFiles(dir)) {
    const seg = await SegFile.open(path.join(dir, name));
    try {
      let pos = HEADER_FRAME_SIZE;
      while (pos + 9 <= seg.size) {
        const batch = await readBatch(seg, pos, seg.size);
        if (!batch) break;
        n += batch.rangePos.length;
        pos = batch.end;
      }
    } finally {
      await seg.close();
    }
  }
  return n;
}

test('range clear + same-batch rewrite resolves across get, scan, snapshots, reopen and compaction', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  const puts = [];
  for (let i = 0; i < 10; i++) puts.push({ key: k(i), value: block(i) });
  await s.writeBatch({ put: puts });
  await s.snapshot('s0');

  // Clear [k(2), k(7)) and rewrite k(4) in the same batch: the put has the
  // higher seq and must win even though k(4) is inside the cleared interval.
  await s.writeBatch({
    clear: [{ from: k(2), to: k(7) }],
    put: [{ key: k(4), value: block(4, 9) }],
  });

  const cur = await s.get(Array.from({ length: 10 }, (_, i) => k(i)));
  const curExpected: (Buffer | null)[] = [
    block(0),
    block(1),
    null,
    null,
    block(4, 9),
    null,
    null,
    block(7),
    block(8),
    block(9),
  ];
  for (let i = 0; i < 10; i++) {
    const want = curExpected[i];
    assert.ok(
      want === null ? cur[i].value === null : cur[i].value?.equals(want),
      `current key ${k(i)}`,
    );
  }

  const old = await s.get(Array.from({ length: 10 }, (_, i) => k(i)), 's0');
  assert.ok(old.every((r, i) => r.value !== null && r.value.equals(block(i))), 'snapshot keeps all originals');

  const scan = await s.scan(k(0), k(10), 100);
  assert.deepEqual(scan.map((r) => r.key), [k(0), k(1), k(4), k(7), k(8), k(9)]);
  assert.ok(scan.find((r) => r.key === k(4))!.value.equals(block(4, 9)));

  assert.ok((await countRangeFrames(dir)) >= 1, 'the clear must be persisted as a RANGE frame');
  await s.close();

  // Reopen: RANGE frames are rebuilt from the log.
  const s2 = await Store.open({ dir, fsync: false });
  const cur2 = await s2.get([k(2), k(4), k(6), k(7)], undefined);
  assert.equal(cur2[0].value, null);
  assert.ok(cur2[1].value!.equals(block(4, 9)));
  assert.equal(cur2[2].value, null);
  assert.ok(cur2[3].value!.equals(block(7)));
  const old2 = await s2.get([k(4)], 's0');
  assert.ok(old2[0].value!.equals(block(4)));

  // Compaction copies the markers verbatim; everything still reads.
  await s2.compact();
  const after = await s2.get([k(0), k(2), k(4), k(6), k(8)], undefined);
  assert.ok(after[0].value!.equals(block(0)));
  assert.equal(after[1].value, null);
  assert.ok(after[2].value!.equals(block(4, 9)));
  assert.equal(after[3].value, null);
  assert.ok(after[4].value!.equals(block(8)));
  const snapAfterCompact = await s2.get([k(2), k(4), k(7)], 's0');
  assert.ok(snapAfterCompact.every((r, i) => r.value!.equals(block([2, 4, 7][i]))));
  await s2.close();

  // And once more from a fresh process after the compacted files are on disk.
  const s3 = await Store.open({ dir, fsync: false });
  const rows = await s3.scan(k(0), k(10), 100);
  assert.deepEqual(rows.map((r) => r.key), [k(0), k(1), k(4), k(7), k(8), k(9)]);
  await s3.close();
});

test('two overlapping range clears with snapshots resolve by global seq', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: Array.from({ length: 12 }, (_, i) => ({ key: k(i, 5), value: block(i) })) });
  await s.snapshot('before-cleanup');

  // Batch 1 clears A=[0,8) and supplements k(2) inside A.
  await s.writeBatch({
    clear: [{ from: k(0, 5), to: k(8, 5) }],
    put: [{ key: k(2, 5), value: block(2, 1) }],
  });
  await s.snapshot('between-batches');

  // Batch 2 clears B=[4,12) and supplements k(10) inside B.
  await s.writeBatch({
    clear: [{ from: k(4, 5), to: k(12, 5) }],
    put: [{ key: k(10, 5), value: block(10, 2) }],
  });

  const keys = Array.from({ length: 12 }, (_, i) => k(i, 5));
  const before = await s.get(keys, 'before-cleanup');
  assert.ok(before.every((r, i) => r.value?.equals(block(i))), 'before snapshot is the full original view');

  const between = await s.get(keys, 'between-batches');
  // Batch 1 cleared A=[0,8); only its same-batch supplement k(2) survives
  // inside A. The overlap [4,8) is already cleared at this snapshot; B=[4,12)
  // (batch 2) has not happened yet, so [8,12) still holds the originals.
  const betweenExpected: (Buffer | null)[] = [
    null, // 0 in A
    null, // 1 in A
    block(2, 1), // 2: same-batch put outranks A marker
    null, // 3 in A
    null, // 4 in overlap A∩B (cleared by A already)
    null, // 5
    null, // 6
    null, // 7
    block(8), // 8 outside A
    block(9),
    block(10), // B2 has not happened yet
    block(11),
  ];
  for (let i = 0; i < 12; i++) {
    const want = betweenExpected[i];
    assert.ok(
      want === null ? between[i].value === null : between[i].value?.equals(want),
      `between view key ${keys[i]}`,
    );
  }

  const current = await s.get(keys);
  const currentExpected = [
    null, null, block(2, 1), null, // [0,4): A only, k2 supplemented
    null, null, null, null, // overlap [4,8): both markers clear
    null, null, block(10, 2), null, // [8,12): B clears, k10 supplemented
  ];
  for (let i = 0; i < 12; i++) {
    const want = currentExpected[i];
    assert.ok(
      want === null ? current[i].value === null : current[i].value?.equals(want),
      `current view key ${keys[i]}`,
    );
  }

  // Range scans agree with the point reads: at the between snapshot the whole
  // overlap [4,8) is already gone (A cleared it), while [8,12) is intact.
  const overlap = await s.scan(k(4, 5), k(8, 5), 100, 'between-batches');
  assert.deepEqual(overlap.map((r) => r.key), []);
  const aOnly = await s.scan(k(0, 5), k(4, 5), 100, 'between-batches');
  assert.deepEqual(aOnly.map((r) => r.key), [k(2, 5)]);
  const bOnlyMid = await s.scan(k(8, 5), k(12, 5), 100, 'between-batches');
  assert.deepEqual(bOnlyMid.map((r) => r.key), [k(8, 5), k(9, 5), k(10, 5), k(11, 5)]);
  const overlapCur = await s.scan(k(4, 5), k(8, 5), 100);
  assert.deepEqual(overlapCur.map((r) => r.key), []);
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  await s2.compact();
  const curAfter = await s2.get(keys);
  for (let i = 0; i < 12; i++) {
    const want = currentExpected[i];
    assert.ok(
      want === null ? curAfter[i].value === null : curAfter[i].value?.equals(want),
      `post-compact current key ${keys[i]}`,
    );
  }
  const midAfter = await s2.scan(k(0, 5), k(12, 5), 100, 'between-batches');
  assert.deepEqual(midAfter.map((r) => r.key), [
    k(2, 5),
    k(8, 5),
    k(9, 5),
    k(10, 5),
    k(11, 5),
  ]);
  await s2.close();
});

test('a clear over hundreds of 256-byte keys is one tiny RANGE batch', async () => {
  const dir = await tmp();
  const long = (i: number): string => `dev/blk/K${String(i).padStart(5, '0')}/` + 'a'.repeat(241);
  assert.equal(Buffer.byteLength(long(0)), 256);
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: Array.from({ length: 200 }, (_, i) => ({ key: long(i), value: Buffer.alloc(64, i & 0xff) })) });
  const ack = await s.writeBatch({ clear: [{ from: long(0), to: long(100) }] });
  // The whole clear batch (RANGE frame + COMMIT) must stay under a few KiB;
  // expanding 100 256-byte tombstones would be ~27 KiB even at this scale.
  assert.ok(ack.bytes < 4096, `compact clear batch was ${ack.bytes} bytes`);
  const rows = await s.get([long(0), long(50), long(99), long(100), long(199)]);
  assert.equal(rows[0].value, null);
  assert.equal(rows[1].value, null);
  assert.equal(rows[2].value, null);
  assert.ok(rows[3].value !== null);
  assert.ok(rows[4].value !== null);
  await s.close();
});

test('RANGE payload codec round-trips bounded and unbounded markers', () => {
  const markers = [
    { seq: 1, from: 'dev/a', to: 'dev/z' },
    { seq: 2, from: `dev/${'x'.repeat(250)}`, to: null },
  ];
  const frames = encodeRangeFrames(7, markers);
  assert.equal(frames.length, 1);
  const parsed = parseRangePayload(frames[0].payload);
  assert.deepEqual(parsed, markers);
});
