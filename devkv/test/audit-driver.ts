#!/usr/bin/env node
/**
 * Hard-kill driver for the snapshot-retention acceptance scenario.
 *
 * A SIGKILL cannot be simulated in-process, so the crash test spawns this
 * script as a child: it runs the scenario until the threshold-triggered
 * compaction is copying, commits the clear-and-partial-rewrite batch, then
 * tells the parent (a single JSON line on stdout) that it may be killed.
 *
 *   node dist/test/audit-driver.js <data-dir>
 *
 * Emitted events:
 *   {"event":"ready-to-kill"}  compaction is in its copy phase and the batch
 *                              has been committed into the new tail
 *   {"event":"finished"}       compaction completed before the kill arrived
 */
import * as path from 'node:path';
import { Store } from '../src/store.js';
import {
  AUDIT_COUNT,
  AUDIT_END_KEY,
  AUDIT_SNAPSHOT,
  DEVICE_COUNT,
  DEVICE_END_KEY,
  REWRITE_COUNT,
  TMP_SNAPSHOT_1,
  TMP_SNAPSHOT_2,
  deviceKey,
  deviceValue,
  rewrittenValue,
} from './audit-scenario.js';

function emit(event: string, fields: Record<string, unknown> = {}): void {
  process.stdout.write(JSON.stringify({ event, ...fields }) + '\n');
}

async function main(): Promise<void> {
  const dir = path.resolve(process.argv[2]);
  if (!dir) throw new Error('data dir required');
  // Pacing: stretch the copy phase over many event-loop turns so the parent
  // gets a real window to deliver SIGKILL mid-copy instead of racing a
  // finished compaction. The promise is awaited inside the callback, so Store's
  // copy loop is genuinely suspended (no bytes copied) while the timer runs.
  const copyPaceMs = Number(process.env.DEVKVI_COPY_PACE_MS ?? 20);
  const tick = (): Promise<void> => new Promise((r) => setTimeout(r, copyPaceMs));
  const store = await Store.open({
    dir,
    fsync: false,
    onCopyProgress: () => tick(),
  });

  for (let start = 0; start < DEVICE_COUNT; start += 4096) {
    const put = [];
    for (let i = start; i < Math.min(start + 4096, DEVICE_COUNT); i++) {
      put.push({ key: deviceKey(i), value: deviceValue(i) });
    }
    await store.writeBatch({ put });
  }
  await store.snapshot(TMP_SNAPSHOT_1);
  await store.snapshot(TMP_SNAPSHOT_2);
  await store.dropSnapshot(TMP_SNAPSHOT_1);
  await store.writeBatch({ clear: [{ from: AUDIT_END_KEY, to: DEVICE_END_KEY }] });
  await store.snapshot(AUDIT_SNAPSHOT);
  await store.dropSnapshot(TMP_SNAPSHOT_2);

  // Wait for the threshold-triggered background compaction to start.
  let guard = 0;
  while (!store.isCompacting && guard++ < 2000) {
    await new Promise((r) => setTimeout(r, 10));
  }
  if (!store.isCompacting) throw new Error('auto-compaction did not start');

  // The acceptance batch: clear the whole retained 4,096 range and re-put the
  // first half, while the copy phase is running.
  const put = [];
  for (let i = 0; i < REWRITE_COUNT; i++) put.push({ key: deviceKey(i), value: rewrittenValue(i) });
  await store.writeBatch({
    clear: [{ from: deviceKey(0), to: deviceKey(AUDIT_COUNT) }],
    put,
  });

  // The store is now exactly at the state the parent expects to kill it in.
  emit('ready-to-kill', { seq: store.currentSeq() });
  // Give the parent a generous window to deliver the SIGKILL.
  await store.waitIdle();
  emit('finished');
  await store.close();
}

main().catch((err) => {
  process.stderr.write(`${(err as Error).stack ?? err}\n`);
  process.exit(1);
});
