import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-online-'));
}

test('reads, snapshot reads and writes succeed while compaction runs', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, segmentBytes: 256 * 1024, maxFramePayload: 64 * 1024 });
  // Some history worth compacting.
  for (let i = 0; i < 40; i++) {
    const batch = [];
    for (let k = 0; k < 20; k++) {
      batch.push({ key: `dev/k${String(k).padStart(3, '0')}`, value: Buffer.alloc(4000, (i * 20 + k) % 251) });
    }
    await s.writeBatch({ put: batch });
    if (i % 10 === 9) await s.snapshot(`s${i}`);
  }
  const snapSeqInfo = s.snapshotInfo('s39');
  const before = await s.get(['dev/k000', 'dev/k010'], 's39');

  const compacting = s.compact();
  let reads = 0;
  let writes = 0;
  const failures: string[] = [];
  const worker = (async () => {
    let n = 0;
    while (true) {
      try {
        const r = await s.get(['dev/k000', 'dev/k010'], 's39');
        assert.equal(r[0].value?.length, 4000);
        assert.ok(r[0].value!.equals(before[0].value!));
        reads++;
        await s.writeBatch({ put: [{ key: 'dev/live', value: Buffer.alloc(3000, n % 251) }] });
        writes++;
        n++;
      } catch (err) {
        if (err instanceof Error && /closed|not live/.test(err.message)) failures.push(err.message);
        else failures.push(String(err));
      }
      if (n > 30) break;
    }
  })();
  const report = await compacting;
  await worker;
  assert.deepEqual(failures, []);
  assert.ok(reads > 0 && writes > 0, `reads=${reads} writes=${writes}`);
  assert.ok(report.afterBytes < report.beforeBytes, `compaction should shrink: ${report.beforeBytes} -> ${report.afterBytes}`);

  // All snapshot views survive and the current view reflects the live writer.
  for (const name of ['s9', 's19', 's29', 's39']) {
    const r = await s.get(['dev/k000'], name);
    assert.equal(r[0].value?.length, 4000);
  }
  assert.equal(s.snapshotInfo('s39').seq, snapSeqInfo.seq);
  const current = await s.get(['dev/live']);
  assert.equal(current[0].value?.length, 3000);
  await s.close();

  const s2 = await Store.open({ dir, fsync: false });
  for (const name of ['s9', 's19', 's29', 's39']) {
    const r = await s2.get(['dev/k000', 'dev/k010'], name);
    assert.equal(r[0].value?.length, 4000);
  }
  assert.equal((await s2.get(['dev/live']))[0].value?.length, 3000);
  await s2.close();
});
