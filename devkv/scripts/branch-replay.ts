#!/usr/bin/env node
/**
 * Branch acceptance replay.
 *
 * Drives the diagnostic-branch feature through the exact acceptance shape, in
 * real child processes so that a SIGKILL is a real hard kill rather than a
 * simulated one:
 *
 *   1. Write 48 MiB of incompressible data (48 KiB per key) and snapshot it.
 *   2. Fork a writable branch ("diag") from that snapshot.
 *   3. In one concurrent step:
 *        - the mainline rewrites a contiguous 16 MiB slice, and
 *        - the branch clears that same slice and writes 1 MiB back into it,
 *      each as its own batch, both fully acknowledged.
 *   4. SIGKILL the storage process right after the last batch acks. A separate
 *      process reopens the store and must read back both complete views.
 *   5. Drop the source snapshot and the branch is settled; with writes paused,
 *      finish compaction. The whole storage directory must stay <= 56 MiB.
 *
 * Branch isolation is additionally checked: deleting the source snapshot and
 * re-taking one with the same name must not change the branch's data.
 *
 *   npm run branch-replay
 *   npm run branch-replay -- --keep --json
 */
import { spawn } from 'node:child_process';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { MiB, fmtMiB, judgeBytes, type Judgement } from '../src/limits.js';
import { Store, KEY_PREFIX } from '../src/store.js';
import { noise } from '../src/workload.js';
import { directoryBytes } from '../src/verify.js';
import { encodeDataFrames, encodeFrame } from '../src/codec.js';
import { KIND } from '../src/format.js';

const VALUE = 48 * 1024; // 48 KiB per key -> 1024 keys = 48 MiB
const KEYS = (48 * MiB) / VALUE; // 1024
const REWRITE_KEYS = Math.floor((16 * MiB) / VALUE); // 341 keys (~15.98 MiB)
const CLEAR_KEYS = REWRITE_KEYS; // the same contiguous 16 MiB interval
const BRANCH_PUT_KEYS = Math.floor((1 * MiB) / VALUE) + 1; // 22 keys (~1.03 MiB)
const DISK_LIMIT = 56 * MiB;
const BRANCH = 'diag';
const SNAPSHOT = 'fork-point';

interface Args {
  keep: boolean;
  json: boolean;
  dir?: string;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { keep: false, json: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--keep') args.keep = true;
    else if (a === '--json') args.json = true;
    else if (a === '--dir') args.dir = argv[++i];
    else if (a === '--child') {
      return { ...args, dir: argv[i + 2] } as Args;
    } else throw new Error(`unknown argument: ${a}`);
  }
  return args;
}

function logLine(obj: Record<string, unknown>): void {
  process.stdout.write(JSON.stringify(obj) + '\n');
}

function key(i: number): string {
  return `${KEY_PREFIX}br/${String(i).padStart(6, '0')}`;
}

/** Deterministic, incompressible value for key index `i`, version `v`. */
function value(i: number, v: number): Buffer {
  let h = 2166136261 >>> 0;
  const tag = `br-${i}-${v}`;
  for (let k = 0; k < tag.length; k++) {
    h ^= tag.charCodeAt(k);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return noise(h ^ Math.imul(v + 1, 0x9e3779b1), VALUE);
}

async function writeAllKeys(store: Store, v: number): Promise<void> {
  const PER = 64; // 3 MiB per batch, well under the 64 MiB body cap
  for (let start = 0; start < KEYS; start += PER) {
    const end = Math.min(KEYS, start + PER);
    const put = [];
    for (let i = start; i < end; i++) put.push({ key: key(i), value: value(i, v) });
    await store.writeBatch({ put });
  }
}

// ----------------------------------------------------------- child: run+kill

async function childRun(dir: string): Promise<void> {
  // The kill is driven by the parent watching stdout; disable auto-compaction
  // so the on-disk shape at the kill is exactly the acknowledged batches.
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, autoCompact: false });
  logLine({ event: 'phase', name: 'seed', bytes: KEYS * VALUE });
  await writeAllKeys(store, 0);
  const snap = await store.snapshot(SNAPSHOT);
  logLine({ event: 'snapshot', name: snap.name, seq: snap.seq });

  const branch = await store.createBranch(BRANCH, SNAPSHOT);
  logLine({ event: 'branch', name: branch.name, id: branch.id, forkSeq: branch.forkSeq });

  // Mainline rewrites a contiguous slice.
  const mainAck = await store.writeBatch({
    put: Array.from({ length: REWRITE_KEYS }, (_, i) => ({ key: key(i), value: value(i, 100) })),
  });
  logLine({ event: 'mainline-rewrite', seq: mainAck.seq, keys: REWRITE_KEYS, bytes: mainAck.bytes });

  // The branch, in its own batch, clears the same slice and writes 1 MiB back.
  const clearFrom = key(0);
  const clearTo = key(CLEAR_KEYS);
  const branchAck = await store.writeBatch(
    {
      clear: [{ from: clearFrom, to: clearTo }],
      put: Array.from({ length: BRANCH_PUT_KEYS }, (_, i) => ({ key: key(i), value: value(i, 200) })),
    },
    BRANCH,
  );
  logLine({
    event: 'branch-clear-rewrite',
    seq: branchAck.seq,
    deleted: branchAck.deleted,
    put: branchAck.put,
    bytes: branchAck.bytes,
  });

  // Both batches are acknowledged (fsynced) before this line. The parent kills
  // the process on this marker, so no clean shutdown happens.
  logLine({ event: 'ready-to-kill', seq: store.currentSeq() });
  // Give the parent a beat to receive the marker and kill us.
  await new Promise((r) => setTimeout(r, 5000));
  await store.close();
}

// --------------------------------------------------------- child: verify views

async function childVerify(dir: string): Promise<void> {
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, autoCompact: false });

  // Full readback of every key in both views, compared against expected bytes.
  const allKeys = Array.from({ length: KEYS }, (_, i) => key(i));
  const failures: string[] = [];
  let mainOk = 0;
  let branchOk = 0;

  const check = async (branchName: string | undefined) => {
    const PER = 64;
    for (let start = 0; start < allKeys.length; start += PER) {
      const slice = allKeys.slice(start, start + PER);
      const rows = await store.get(slice, undefined, branchName);
      for (let k = 0; k < rows.length; k++) {
        const i = start + k;
        const row = rows[k];
        let expected: Buffer | null;
        if (branchName) {
          // Branch view: cleared slice absent except the 1 MiB written back;
          // everything else keeps the fork-point version 0.
          if (i < CLEAR_KEYS) expected = i < BRANCH_PUT_KEYS ? value(i, 200) : null;
          else expected = value(i, 0);
        } else {
          // Mainline view: rewritten slice at version 100, rest version 0.
          expected = i < REWRITE_KEYS ? value(i, 100) : value(i, 0);
        }
        const got = row.value;
        const ok = expected === null ? got === null : got !== null && got.equals(expected);
        if (!ok) failures.push(`${branchName ?? 'main'}:${key(i)}`);
        else if (branchName) branchOk++;
        else mainOk++;
      }
    }
  };

  await check(undefined);
  await check(BRANCH);

  // Isolation: the branch must not see mainline writes past its fork point.
  const probe = await store.get([key(0)], undefined, BRANCH);
  if (!probe[0].value?.equals(value(0, 200))) failures.push('isolation: branch key 0');

  const bytes = await directoryBytes(dir);
  const info = store.branchInfo(BRANCH);
  await store.close();
  logLine({
    event: 'verify',
    mainKeys: mainOk,
    branchKeys: branchOk,
    failures,
    failed: failures.length,
    bytes,
    branch: info,
  });
}

// ---------------------------------------------------- child: settle and budget

async function childSettle(dir: string): Promise<void> {
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, autoCompact: false });

  // Drop the source snapshot, then prove re-taking the same name does not move
  // the branch: capture the branch view of a rewritten key first.
  const branchBefore = await store.get([key(0)], undefined, BRANCH);
  await store.dropSnapshot(SNAPSHOT);
  await store.snapshot(SNAPSHOT); // same name, newer mainline seq
  const branchAfter = await store.get([key(0)], undefined, BRANCH);
  const stable = branchBefore[0].value?.equals(branchAfter[0].value!) ?? false;

  // Writes are paused. Finish maintenance until no further reclaim is possible.
  let before = await directoryBytes(dir);
  let report = await store.compact();
  let after = await directoryBytes(dir);
  let passes = 1;
  while (after < before && passes < 4) {
    before = after;
    report = await store.compact();
    after = await directoryBytes(dir);
    passes++;
  }

  // Re-verify both views after compaction.
  const failures: string[] = [];
  const mainRows = await store.get([key(0), key(REWRITE_KEYS - 1), key(REWRITE_KEYS), key(KEYS - 1)]);
  const branchRows = await store.get(
    [key(0), key(BRANCH_PUT_KEYS - 1), key(BRANCH_PUT_KEYS), key(CLEAR_KEYS - 1), key(CLEAR_KEYS), key(KEYS - 1)],
    undefined,
    BRANCH,
  );
  if (!mainRows[0].value?.equals(value(0, 100))) failures.push('main key0');
  if (!mainRows[mainRows.length - 1].value?.equals(value(KEYS - 1, 0))) failures.push('main last');
  if (!branchRows[0].value?.equals(value(0, 200))) failures.push('branch key0');
  if (branchRows[2].value !== null) failures.push('branch cleared key still present');
  if (!branchRows[branchRows.length - 1].value?.equals(value(KEYS - 1, 0))) failures.push('branch last');

  const bytes = await directoryBytes(dir);
  await store.close();
  logLine({
    event: 'settled',
    stableAfterRetake: stable,
    passes,
    after,
    kept: report.keptVersions,
    dropped: report.droppedVersions,
    failures,
    failed: failures.length + (stable ? 0 : 1),
  });
}

// ------------------------------------------------------------- process plumbing

interface ChildResult {
  events: Record<string, unknown>[];
  exit: { code: number | null; signal: string | null };
  killed: boolean;
}

function runChild(args: string[], killOn?: RegExp): Promise<ChildResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url), ...args], {
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    const events: Record<string, unknown>[] = [];
    let buf = '';
    let killed = false;
    child.stdout.on('data', (chunk: Buffer) => {
      buf += chunk.toString();
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (!line.trim()) continue;
        try {
          const ev = JSON.parse(line) as Record<string, unknown>;
          events.push(ev);
          process.stdout.write(`  ${line}\n`);
        } catch {
          process.stdout.write(`  ${line}\n`);
        }
        if (killOn && killOn.test(line) && !killed) {
          killed = true;
          child.kill('SIGKILL');
        }
      }
    });
    child.on('error', reject);
    child.on('exit', (code, signal) => resolve({ events, exit: { code, signal }, killed }));
  });
}

/** Append a torn, uncommitted DATA frame to the active segment, like replay.ts. */
async function appendTornTail(dir: string): Promise<void> {
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { active: string };
  const file = path.join(dir, state.active);
  const enc = encodeDataFrames(
    999_999,
    [{ key: `${KEY_PREFIX}torn`, seq: 4_000_000_000, branch: 0, value: Buffer.alloc(64, 0xee) }],
    1024,
  );
  const frame = Buffer.concat(enc.frames.map((f) => encodeFrame(KIND.DATA, f.payload)));
  const fh = await fs.open(file, 'a');
  try {
    await fh.write(frame, 0, Math.max(16, frame.length - 40));
    await fh.sync();
  } finally {
    await fh.close();
  }
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const childIdx = argv.indexOf('--child');
  if (childIdx >= 0) {
    const role = argv[childIdx + 1];
    const dir = argv[childIdx + 2];
    if (role === 'run') return childRun(dir);
    if (role === 'verify') return childVerify(dir);
    if (role === 'settle') return childSettle(dir);
    throw new Error(`unknown child role ${role}`);
  }

  const args = parseArgs(argv);
  const root = args.dir ?? (await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-branch-')));
  const dir = path.join(root, 'store');
  await fs.mkdir(dir, { recursive: true });
  process.stdout.write(`branch replay — storage dir ${dir}\n`);
  process.stdout.write(
    `seed ${fmtMiB(KEYS * VALUE)} (${KEYS} keys x ${VALUE / 1024} KiB), ` +
      `mainline rewrite ${REWRITE_KEYS} keys, branch clear ${CLEAR_KEYS} + put ${BRANCH_PUT_KEYS}\n`,
  );

  // 1-4: run then hard-kill right after the final acknowledged batch.
  const run = await runChild(['--child', 'run', dir], /"event":"ready-to-kill"/);
  if (!run.killed) throw new Error('storage process was not hard-killed at the ack point');
  process.stdout.write('  storage process SIGKILLed after final ack\n');
  await appendTornTail(dir);

  // 4 (cont.): a fresh process must recover both complete views.
  const verify = await runChild(['--child', 'verify', dir]);
  const vEvt = verify.events.find((e) => e.event === 'verify') as
    | { mainKeys: number; branchKeys: number; failed: number; bytes: number }
    | undefined;
  if (!vEvt) throw new Error('verify child produced no result');

  // 5: drop snapshot, settle compaction with writes paused, measure.
  const settle = await runChild(['--child', 'settle', dir]);
  const sEvt = settle.events.find((e) => e.event === 'settled') as
    | { after: number; failed: number; stableAfterRetake: boolean; passes: number }
    | undefined;
  if (!sEvt) throw new Error('settle child produced no result');

  const judgements: Judgement[] = [
    judgeBytes('storage directory after snapshot drop + settled compaction', sEvt.after, DISK_LIMIT, 'limit 56 MiB'),
  ];

  const ok =
    vEvt.failed === 0 &&
    vEvt.mainKeys === KEYS &&
    vEvt.branchKeys === KEYS &&
    sEvt.failed === 0 &&
    sEvt.stableAfterRetake &&
    judgements.every((j) => j.ok);

  process.stdout.write('\n=== BRANCH REPLAY SUMMARY ===\n');
  process.stdout.write(`  mainline keys verified:   ${vEvt.mainKeys}/${KEYS}\n`);
  process.stdout.write(`  branch keys verified:     ${vEvt.branchKeys}/${KEYS}\n`);
  process.stdout.write(`  post-recovery failures:   ${vEvt.failed}\n`);
  process.stdout.write(`  post-compaction failures: ${sEvt.failed}\n`);
  process.stdout.write(`  branch stable across snapshot retake: ${sEvt.stableAfterRetake}\n`);
  process.stdout.write(`  bytes right after recovery: ${fmtMiB(vEvt.bytes)}\n`);
  process.stdout.write(`  compaction passes: ${sEvt.passes}\n`);
  for (const j of judgements) {
    process.stdout.write(`  [${j.ok ? 'PASS' : 'FAIL'}] ${j.name}: ${fmtMiB(j.value)} (limit ${fmtMiB(j.limit)})\n`);
  }
  process.stdout.write(`\n  ${ok ? 'PASS' : 'FAIL'}\n`);
  if (args.json) process.stdout.write(JSON.stringify({ ok, verify: vEvt, settle: sEvt }, null, 2) + '\n');
  if (!args.keep) await fs.rm(root, { recursive: true, force: true });
  else process.stdout.write(`kept ${root}\n`);
  process.exitCode = ok ? 0 : 1;
}

main().catch((err) => {
  process.stderr.write(`${(err as Error).stack ?? err}\n`);
  process.exitCode = 1;
});
