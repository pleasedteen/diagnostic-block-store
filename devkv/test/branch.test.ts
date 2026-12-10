import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-branch-'));
}

async function reopen(dir: string): Promise<Store> {
  return Store.open({ dir, fsync: false });
}

test('a branch forked from a snapshot keeps its view independent of later mainline writes', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({
    put: [
      { key: 'dev/a', value: Buffer.from('A0') },
      { key: 'dev/b', value: Buffer.from('B0') },
      { key: 'dev/c', value: Buffer.from('C0') },
    ],
  });
  await s.snapshot('base');

  await s.createBranch('diag', 'base');
  // Mainline advances after the fork.
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A1-main') }] });

  // The branch still observes the fork-point mainline values.
  const br = await s.get(['dev/a', 'dev/b', 'dev/c'], undefined, 'diag');
  assert.deepEqual(br.map((x) => x.value?.toString() ?? null), ['A0', 'B0', 'C0']);
  // The mainline moved on.
  const main = await s.get(['dev/a']);
  assert.equal(main[0].value?.toString(), 'A1-main');

  // Branch writes land in the branch only.
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A1-branch') }] }, 'diag');
  const br2 = await s.get(['dev/a'], undefined, 'diag');
  assert.equal(br2[0].value?.toString(), 'A1-branch');
  const main2 = await s.get(['dev/a']);
  assert.equal(main2[0].value?.toString(), 'A1-main');

  const info = s.branchInfo('diag');
  assert.equal(info.forkSeq, s.snapshotInfo('base').seq);
  assert.ok(info.headSeq > 0);
  assert.equal(info.source, 'base');
  await s.close();

  const s2 = await reopen(dir);
  assert.equal((await s2.get(['dev/a'], undefined, 'diag'))[0].value?.toString(), 'A1-branch');
  assert.equal((await s2.get(['dev/a']))[0].value?.toString(), 'A1-main');
  await s2.close();
});

test('a branch can clear a range and rewrite part of it in one batch', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({
    put: [
      { key: 'dev/k1', value: Buffer.from('1') },
      { key: 'dev/k2', value: Buffer.from('2') },
      { key: 'dev/k3', value: Buffer.from('3') },
      { key: 'dev/k4', value: Buffer.from('4') },
    ],
  });
  await s.snapshot('base');
  await s.createBranch('diag', 'base');

  const ack = await s.writeBatch(
    {
      clear: [{ from: 'dev/k1', to: 'dev/k4' }],
      put: [{ key: 'dev/k2', value: Buffer.from('2-new') }],
    },
    'diag',
  );
  assert.equal(ack.branch, s.branchInfo('diag').id);
  const rows = await s.get(['dev/k1', 'dev/k2', 'dev/k3', 'dev/k4'], undefined, 'diag');
  assert.deepEqual(rows.map((x) => x.value?.toString() ?? null), [null, '2-new', null, '4']);

  // Mainline is untouched by the branch clear/rewrite.
  const mainRows = await s.get(['dev/k1', 'dev/k2', 'dev/k3', 'dev/k4']);
  assert.deepEqual(mainRows.map((x) => x.value?.toString()), ['1', '2', '3', '4']);

  // A branch scan reflects the branch view.
  const scan = await s.scan('dev/', 'dev0', 100, undefined, 'diag');
  assert.deepEqual(scan.map((x) => x.key), ['dev/k2', 'dev/k4']);
  await s.close();
});

test('deleting the source snapshot or re-taking its name does not change branch data', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A0') }] });
  await s.snapshot('base');
  await s.createBranch('diag', 'base');
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A1') }] }, 'diag');

  // Drop the source snapshot; the branch keeps working.
  await s.dropSnapshot('base');
  assert.equal((await s.get(['dev/a'], undefined, 'diag'))[0].value?.toString(), 'A1');

  // Re-take a snapshot with the same name (now at a newer mainline seq).
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A2-main') }] });
  await s.snapshot('base');
  assert.notEqual(s.snapshotInfo('base').seq, s.branchInfo('diag').forkSeq);

  // The branch view is unchanged and still forked at the old seq.
  assert.equal((await s.get(['dev/a'], undefined, 'diag'))[0].value?.toString(), 'A1');
  const rows = await s.get(['dev/a'], 'base');
  assert.equal(rows[0].value?.toString(), 'A2-main');
  await s.close();

  const s2 = await reopen(dir);
  assert.equal((await s2.get(['dev/a'], undefined, 'diag'))[0].value?.toString(), 'A1');
  assert.equal(s2.branchInfo('diag').source, 'base');
  await s2.close();
});

test('two branches and the mainline are independently writable and isolated', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/x', value: Buffer.from('X0') }] });
  await s.snapshot('base');
  await s.createBranch('b1', 'base');
  await s.createBranch('b2', 'base');

  await s.writeBatch({ put: [{ key: 'dev/x', value: Buffer.from('X-b1') }] }, 'b1');
  await s.writeBatch({ put: [{ key: 'dev/x', value: Buffer.from('X-b2') }] }, 'b2');
  await s.writeBatch({ put: [{ key: 'dev/x', value: Buffer.from('X-main') }] });

  assert.equal((await s.get(['dev/x'], undefined, 'b1'))[0].value?.toString(), 'X-b1');
  assert.equal((await s.get(['dev/x'], undefined, 'b2'))[0].value?.toString(), 'X-b2');
  assert.equal((await s.get(['dev/x']))[0].value?.toString(), 'X-main');

  // b1 must not see b2's records or mainline records past the fork.
  const b1All = await s.scan('dev/', 'dev0', 10, undefined, 'b1');
  assert.equal(b1All[0].value.toString(), 'X-b1');
  await s.close();

  const s2 = await reopen(dir);
  assert.equal((await s2.get(['dev/x'], undefined, 'b1'))[0].value?.toString(), 'X-b1');
  assert.equal((await s2.get(['dev/x'], undefined, 'b2'))[0].value?.toString(), 'X-b2');
  await s2.close();
});

test('compaction preserves every branch view and deduplicates shared bytes', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, segmentBytes: 128 * 1024, maxFramePayload: 32 * 1024 });
  // Shared base data.
  for (let i = 0; i < 24; i++) {
    await s.writeBatch({ put: [{ key: `dev/base/${String(i).padStart(3, '0')}`, value: Buffer.alloc(8000, i) }] });
  }
  await s.snapshot('base');
  await s.createBranch('diag', 'base');

  // Mainline overwrites half the keys; the branch overwrites a different key.
  for (let i = 0; i < 12; i++) {
    await s.writeBatch({ put: [{ key: `dev/base/${String(i).padStart(3, '0')}`, value: Buffer.alloc(8000, i + 100) }] });
  }
  await s.writeBatch({ put: [{ key: 'dev/base/000', value: Buffer.alloc(8000, 7) }] }, 'diag');

  const before = s.totalBytesOnDisk();
  const report = await s.compact();
  assert.ok(report.afterBytes <= before, 'compaction must not grow the store');

  // Branch view: its own overwrite wins for key 0, fork-point mainline values
  // are visible elsewhere, and mainline rewrites past the fork are invisible.
  assert.equal((await s.get(['dev/base/000'], undefined, 'diag'))[0].value?.at(0), 7);
  assert.equal((await s.get(['dev/base/012'], undefined, 'diag'))[0].value?.at(0), 12);
  assert.equal((await s.get(['dev/base/023'], undefined, 'diag'))[0].value?.at(0), 23);
  // Mainline view: key 011 holds its rewrite; key 012 was never rewritten.
  assert.equal((await s.get(['dev/base/000']))[0].value?.at(0), 100);
  assert.equal((await s.get(['dev/base/011']))[0].value?.at(0), 111);
  assert.equal((await s.get(['dev/base/012']))[0].value?.at(0), 12);

  await s.compact();
  await s.close();

  const s2 = await reopen(dir);
  assert.equal((await s2.get(['dev/base/000'], undefined, 'diag'))[0].value?.at(0), 7);
  assert.equal((await s2.get(['dev/base/012'], undefined, 'diag'))[0].value?.at(0), 12);
  assert.equal((await s2.get(['dev/base/000']))[0].value?.at(0), 100);
  await s2.close();
});

test('dropping a branch lets compaction reclaim its records', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false, segmentBytes: 128 * 1024, maxFramePayload: 32 * 1024 });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.alloc(40_000, 1) }] });
  await s.snapshot('base');
  await s.createBranch('diag', 'base');
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.alloc(40_000, 9) }] }, 'diag');
  await s.writeBatch({ put: [{ key: 'dev/b', value: Buffer.alloc(40_000, 2) }] }, 'diag');
  await s.compact();
  const withBranch = s.totalBytesOnDisk();

  await s.dropBranch('diag');
  await s.compact();
  const afterDrop = s.totalBytesOnDisk();
  assert.ok(afterDrop < withBranch, `expected reclamation: ${afterDrop} < ${withBranch}`);

  // Mainline data is intact and the branch is gone.
  assert.equal((await s.get(['dev/a']))[0].value?.at(0), 1);
  await assert.rejects(() => s.get(['dev/a'], undefined, 'diag'), /branch not found/);
  await s.close();
});

test('branch and snapshot names share one namespace and are validated', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.snapshot('base');
  await s.createBranch('diag', 'base');

  await assert.rejects(() => s.createBranch('diag', 'base'), /exists/);
  await assert.rejects(() => s.snapshot('diag'), /exists/);
  await assert.rejects(() => s.createBranch('br', 'missing'), /snapshot not found/);
  await assert.rejects(() => s.createBranch('bad name', 'base'), /names use letters/);
  await assert.rejects(() => s.createBranch('current', 'base'), /reserved/);
  assert.deepEqual(s.listBranches().map((b) => b.name), ['diag']);
  await s.close();
});

test('a branch clear only affects keys visible in its own fork view', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/k', value: Buffer.from('v0') }] });
  await s.snapshot('base');
  // Mainline deletes the key after the fork point.
  await s.writeBatch({ delete: ['dev/k'] });
  await s.createBranch('diag', 'base');

  // In the branch the key still exists; clearing its range must tombstone it.
  await s.writeBatch({ clear: [{ from: 'dev/k', to: 'dev/l' }] }, 'diag');
  assert.equal((await s.get(['dev/k'], undefined, 'diag'))[0].value, null);
  // Mainline already had it absent.
  assert.equal((await s.get(['dev/k']))[0].value, null);
  await s.close();
});

test('recovery rebuilds a branch head that state.json lags behind the durable log', async () => {
  const dir = await tmp();
  const s = await Store.open({ dir, fsync: false });
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A0') }] });
  await s.snapshot('base');
  await s.createBranch('diag', 'base');
  await s.writeBatch({ put: [{ key: 'dev/a', value: Buffer.from('A1') }] }, 'diag');
  const want = s.branchInfo('diag').headSeq;
  await s.close();

  // Simulate a crash between the data fsync and the state.json rename: the
  // committed records are on disk but the persisted head is the fork point.
  const statePath = path.join(dir, 'state.json');
  const state = JSON.parse(await fs.readFile(statePath, 'utf8'));
  state.branches = state.branches.map((b: { name: string; headSeq: number }) =>
    b.name === 'diag' ? { ...b, headSeq: b.headSeq - 1 } : b,
  );
  await fs.writeFile(statePath, JSON.stringify(state));

  const s2 = await reopen(dir);
  assert.equal(s2.branchInfo('diag').headSeq, want);
  assert.equal((await s2.get(['dev/a'], undefined, 'diag'))[0].value?.toString(), 'A1');
  await s2.close();
});
