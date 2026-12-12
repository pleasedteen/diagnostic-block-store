import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Store } from '../src/store.js';
import {
  AUDIT_COUNT,
  AUDIT_END_KEY,
  AUDIT_SNAPSHOT,
  DEVICE_COUNT,
  DEVICE_END_KEY,
  DISK_BUDGET,
  KEY_BYTES,
  REWRITE_COUNT,
  SETTLE_DEADLINE_MS,
  TMP_SNAPSHOT_1,
  TMP_SNAPSHOT_2,
  VALUE_BYTES,
  deviceKey,
  deviceValue,
  rewrittenValue,
} from './audit-scenario.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-accept-'));
}

async function directorySize(dir: string): Promise<number> {
  let total = 0;
  for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
    if (entry.isFile()) total += (await fs.stat(path.join(dir, entry.name))).size;
  }
  return total;
}

/** Load the initial 65,536 devices in chunks, then take the two temp snapshots. */
async function seedInitial(store: Store): Promise<void> {
  const CHUNK = 4096;
  for (let start = 0; start < DEVICE_COUNT; start += CHUNK) {
    const put = [];
    for (let i = start; i < Math.min(start + CHUNK, DEVICE_COUNT); i++) {
      put.push({ key: deviceKey(i), value: deviceValue(i) });
    }
    await store.writeBatch({ put });
  }
  await store.snapshot(TMP_SNAPSHOT_1);
  await store.snapshot(TMP_SNAPSHOT_2);
}

/**
 * Run the whole retention scenario. The clear-and-partial-rewrite batch is
 * scheduled once compaction has sealed the old tail, so it lands in the new
 * active segment and is carried across the swap. Resolves after the store is
 * idle again.
 */
async function runScenario(store: Store): Promise<void> {
  await seedInitial(store);

  // Deleting one of the two snapshots while the other still pins every version
  // must not trigger any maintenance.
  await store.dropSnapshot(TMP_SNAPSHOT_1);
  await new Promise((r) => setImmediate(r));
  assert.equal(store.isCompacting, false, 'dropping one retaining snapshot must not compact');
  assert.equal(store.compactionReport, null, 'no compaction may run while data stays retained');

  // The 61,440 devices outside the audit range are cleared while tmp-2 still
  // retains their initial readings, so this is not reclaimable yet either.
  await store.writeBatch({
    clear: [{ from: AUDIT_END_KEY, to: DEVICE_END_KEY }],
  });
  await new Promise((r) => setImmediate(r));
  assert.equal(store.isCompacting, false, 'retained data must not count as reclaimable');

  // Audit view: exactly the first 4,096 devices with their initial readings.
  await store.snapshot(AUDIT_SNAPSHOT);

  // Dropping the last temporary snapshot makes the retained garbage
  // observable; the default threshold must schedule background compaction.
  await store.dropSnapshot(TMP_SNAPSHOT_2);

  // Whole-batch clear of the retained 4,096 with a rewrite of the first 2,048,
  // issued as soon as compaction has started (so it lands in the new tail).
  let fired = false;
  const t0 = Date.now();
  while (!store.isCompacting) {
    assert.ok(Date.now() - t0 < 2000, 'auto-compaction never started after the last snapshot was dropped');
    await new Promise((r) => setTimeout(r, 10));
  }
  while (!fired) {
    const put = [];
    for (let i = 0; i < REWRITE_COUNT; i++) put.push({ key: deviceKey(i), value: rewrittenValue(i) });
    await store.writeBatch({
      clear: [{ from: deviceKey(0), to: AUDIT_END_KEY }],
      put,
    });
    fired = true;
  }

  await store.waitIdle();
}

async function assertFinalState(dir: string, label: string): Promise<void> {
  const store = await Store.open({ dir, fsync: false });

  // Audit snapshot: earliest 4,096 devices, initial 512-byte readings, nothing
  // beyond that key.
  const auditSample = [0, 1, REWRITE_COUNT - 1, REWRITE_COUNT, AUDIT_COUNT - 1];
  const auditRows = await store.get(auditSample.map(deviceKey), AUDIT_SNAPSHOT);
  for (let k = 0; k < auditSample.length; k++) {
    const i = auditSample[k];
    assert.ok(auditRows[k].value, `${label}: audit value missing for ${i}`);
    assert.equal(auditRows[k].value!.length, VALUE_BYTES, `${label}: audit value length for ${i}`);
    assert.ok(auditRows[k].value!.equals(deviceValue(i)), `${label}: audit value content for ${i}`);
    assert.equal(Buffer.byteLength(auditRows[k].key), KEY_BYTES, `${label}: audit key length for ${i}`);
  }
  const outside = await store.get([AUDIT_COUNT, DEVICE_COUNT - 1].map(deviceKey), AUDIT_SNAPSHOT);
  assert.deepEqual(outside.map((r) => r.value), [null, null], `${label}: audit view ends at the first 4096 devices`);

  // Current view: first 2,048 carry the rewritten values; everything else is
  // absent, including the cleared half of the audit range and the 61,440.
  const rewrittenRows = await store.get([0, REWRITE_COUNT - 1].map(deviceKey));
  assert.ok(rewrittenRows[0].value!.equals(rewrittenValue(0)), `${label}: rewritten value`);
  assert.ok(rewrittenRows[1].value!.equals(rewrittenValue(REWRITE_COUNT - 1)), `${label}: rewritten value at edge`);
  const absentRows = await store.get([REWRITE_COUNT, AUDIT_COUNT - 1, AUDIT_COUNT, DEVICE_COUNT - 1].map(deviceKey));
  assert.deepEqual(absentRows.map((r) => r.value), [null, null, null, null], `${label}: cleared keys stay absent`);

  // The audit snapshot is the only retained one.
  assert.deepEqual(store.listSnapshots().map((s) => s.name), [AUDIT_SNAPSHOT], `${label}: snapshots`);

  await store.close();
}

test('snapshot retention scenario auto-reclaims within 6 MiB after writes stop', async () => {
  const dir = await tmp();
  const store = await Store.open({ dir, fsync: false });

  const t0 = Date.now();
  await runScenario(store);
  await store.close();
  const elapsed = Date.now() - t0;
  assert.ok(elapsed < SETTLE_DEADLINE_MS, `compaction settled in ${elapsed} ms`);

  const bytes = await directorySize(dir);
  assert.ok(
    bytes <= DISK_BUDGET,
    `storage directory is ${bytes} bytes (${(bytes / 1024 / 1024).toFixed(2)} MiB), budget 6 MiB`,
  );
  await assertFinalState(dir, 'normal');

  // A fresh process still sees the same state and needs no further compaction.
  const reopened = await Store.open({ dir, fsync: false });
  const before = reopened.totalBytesOnDisk();
  await reopened.waitIdle();
  assert.equal(reopened.totalBytesOnDisk(), before, 'reopen does not trigger another compaction');
  const rows = await reopened.get([deviceKey(0)]);
  assert.ok(rows[0].value!.equals(rewrittenValue(0)));
  await reopened.close();

  await fs.rm(dir, { recursive: true, force: true });
});
