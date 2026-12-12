import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Store } from '../src/store.js';
import { encodeDataFrames, encodeFrame } from '../src/codec.js';
import { KIND } from '../src/format.js';
import {
  AUDIT_COUNT,
  AUDIT_SNAPSHOT,
  DEVICE_COUNT,
  DISK_BUDGET,
  REWRITE_COUNT,
  SETTLE_DEADLINE_MS,
  VALUE_BYTES,
  deviceKey,
  deviceValue,
  rewrittenValue,
} from './audit-scenario.js';

async function tmp(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), 'devkv-kill-'));
}

/**
 * Append a torn, unacknowledged batch to the active segment, modelling a write
 * that was physically in flight when SIGKILL landed. Recovery must ignore it.
 */
async function appendTornTail(dir: string): Promise<void> {
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { active: string };
  const enc = encodeDataFrames(999_999, [{ key: 'dev/torn', seq: 4_000_000_000, value: Buffer.alloc(64, 0xee) }], 1024);
  const frame = Buffer.concat(enc.frames.map((f) => encodeFrame(KIND.DATA, f.payload)));
  const file = path.join(dir, state.active);
  const fh = await fs.open(file, 'a');
  try {
    await fh.write(frame, 0, Math.max(16, frame.length - 40));
    await fh.sync();
  } finally {
    await fh.close();
  }
}

/** Run the driver child and SIGKILL it once it reaches the copy phase. */
function runAndKill(dir: string): Promise<{ killed: boolean; signal: string | null; code: number | null }> {
  return new Promise((resolve, reject) => {
    const driver = fileURLToPath(new URL('./audit-driver.js', import.meta.url));
    const child: ChildProcess = spawn(process.execPath, [driver, dir], { stdio: ['ignore', 'pipe', 'inherit'] });
    let buf = '';
    let killed = false;
    child.stdout!.on('data', (chunk: Buffer) => {
      buf += chunk.toString();
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (!line.trim()) continue;
        const ev = JSON.parse(line) as { event: string };
        if (ev.event === 'ready-to-kill' && !killed) {
          killed = true;
          child.kill('SIGKILL');
        }
      }
    });
    child.on('error', reject);
    child.on('exit', (code, signal) => resolve({ killed, signal, code }));
  });
}

async function directorySize(dir: string): Promise<number> {
  let total = 0;
  for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
    if (entry.isFile()) total += (await fs.stat(path.join(dir, entry.name))).size;
  }
  return total;
}

/** Segment files present but not named by state.json: interrupted-copy residue. */
async function orphanSegments(dir: string): Promise<string[]> {
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { segments: string[] };
  const live = new Set(state.segments);
  return (await fs.readdir(dir)).filter((n) => n.startsWith('seg-') && !live.has(n));
}

test('hard-kill mid compaction: fresh process auto-reclaims and keeps the audit snapshot', async () => {
  const dir = await tmp();
  const outcome = await runAndKill(dir);
  assert.ok(outcome.killed, 'the storage process must have been killed during compaction');
  assert.equal(outcome.signal, 'SIGKILL');
  // Evidence that the kill really landed mid-copy: output segments exist that
  // state.json does not reference yet.
  assert.ok((await orphanSegments(dir)).length > 0, 'expected interrupted-compaction residue before recovery');
  await appendTornTail(dir);

  // Fresh process, no explicit compact() call: recovery itself must schedule
  // the deferred maintenance and finish it within the deadline, measured from
  // the moment this process starts opening the store ("after restart ... 15s").
  const t0 = Date.now();
  const store = await Store.open({ dir, fsync: false });
  let scheduled = store.isCompacting;
  for (let i = 0; !scheduled && i < 100; i++) {
    await new Promise((r) => setTimeout(r, 10));
    scheduled = store.isCompacting;
  }
  assert.ok(scheduled, 'recovery should resume the interrupted compaction automatically');
  await store.waitIdle();
  const elapsed = Date.now() - t0;
  assert.ok(elapsed < SETTLE_DEADLINE_MS, `reclaim after restart took ${elapsed} ms, limit 15000`);

  // Audit snapshot preserved through the kill: earliest 4,096 devices only.
  const auditSample = [0, 1, REWRITE_COUNT, AUDIT_COUNT - 1];
  const auditRows = await store.get(auditSample.map(deviceKey), AUDIT_SNAPSHOT);
  for (let k = 0; k < auditSample.length; k++) {
    const i = auditSample[k];
    assert.ok(auditRows[k].value, `audit value missing for ${i}`);
    assert.equal(auditRows[k].value!.length, VALUE_BYTES);
    assert.ok(auditRows[k].value!.equals(deviceValue(i)), `audit content for ${i}`);
  }
  const outside = await store.get([AUDIT_COUNT, DEVICE_COUNT - 1].map(deviceKey), AUDIT_SNAPSHOT);
  assert.deepEqual(outside.map((r) => r.value), [null, null]);

  // Current view matches the stop-write path: rewritten half, rest absent.
  const rewritten = await store.get([0, REWRITE_COUNT - 1].map(deviceKey));
  assert.ok(rewritten[0].value!.equals(rewrittenValue(0)));
  assert.ok(rewritten[1].value!.equals(rewrittenValue(REWRITE_COUNT - 1)));
  const absent = await store.get([REWRITE_COUNT, AUDIT_COUNT, DEVICE_COUNT - 1].map(deviceKey));
  assert.deepEqual(absent.map((r) => r.value), [null, null, null]);

  // The torn, unacknowledged batch left no trace.
  assert.deepEqual((await store.get(['dev/torn'])).map((r) => r.value), [null]);

  // Only the audit snapshot remains and every on-disk file fits the budget.
  assert.deepEqual(store.listSnapshots().map((s) => s.name), [AUDIT_SNAPSHOT]);
  await store.close();
  const bytes = await directorySize(dir);
  assert.ok(
    bytes <= DISK_BUDGET,
    `storage directory is ${bytes} bytes (${(bytes / 1024 / 1024).toFixed(2)} MiB), budget 6 MiB`,
  );

  // Another reopen is stable: no residue files, no further compaction needed.
  const again = await Store.open({ dir, fsync: false, autoCompact: false });
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { segments: string[] };
  const segFiles = (await fs.readdir(dir)).filter((n) => n.startsWith('seg-')).sort();
  assert.deepEqual(segFiles, [...state.segments].sort());
  assert.ok(!(await fs.readdir(dir)).some((n) => n.endsWith('.tmp')));
  await again.close();

  await fs.rm(dir, { recursive: true, force: true });
});
