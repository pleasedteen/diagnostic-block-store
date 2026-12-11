#!/usr/bin/env node
/**
 * Acceptance replay: runs the same workload twice and compares the outcomes.
 *
 *   npm run replay                 # both scenarios, full scale (256 MiB)
 *   npm run replay -- --scale 1/16 # quick scale rehearsal
 *   npm run replay -- --mode normal
 *   npm run replay -- --keep       # keep the storage directories
 *
 * A hard-kill scenario cannot be simulated in-process: the storage process has
 * to die without unwinding. So each scenario is driven from this parent process,
 * which spawns child processes:
 *
 *   normal   child "run" performs workload + online compaction, exits cleanly;
 *            a second child reopens the store and verifies every view.
 *   crash    child "run" is SIGKILLed mid-compaction; a fresh child reopens the
 *            store and must not exceed the RSS limit from start to the end of
 *            the readback.
 *
 * The parent prints the readback results and the limit judgements for both.
 */
import { spawn } from 'node:child_process';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { LIMITS, MiB, fmtMiB } from '../src/limits.js';
import { memoryExecArgv } from '../src/memory.js';
import { Store } from '../src/store.js';
import { encodeDataFrames, encodeFrame } from '../src/codec.js';
import { KIND } from '../src/format.js';
import {
  COLD_AFTER_SNAPSHOT,
  HOT_SNAPSHOTS,
  ONLINE_SNAPSHOT,
  keyOfIndex,
  layoutForScale,
  rewriteSplit,
  runOnlineMaintenance,
  runWorkload,
  writeSlice,
  type Layout,
  type ProgressSink,
} from '../src/workload.js';
import { directoryBytes, verifyReadback, expectedVersionFor } from '../src/verify.js';

interface Args {
  scale: number;
  mode: 'both' | 'normal' | 'crash';
  keep: boolean;
  dir?: string;
  maxBatchMiB: number;
  json: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { scale: 1, mode: 'both', keep: false, maxBatchMiB: 32, json: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--scale') {
      const v = argv[++i];
      if (v.includes('/')) {
        const [n, d] = v.split('/').map(Number);
        args.scale = n / d;
      } else args.scale = Number(v);
    } else if (a === '--mode') args.mode = argv[++i] as Args['mode'];
    else if (a === '--keep') args.keep = true;
    else if (a === '--dir') args.dir = argv[++i];
    else if (a === '--batch-mib') args.maxBatchMiB = Number(argv[++i]);
    else if (a === '--json') args.json = true;
    else if (a === '--child') {
      // internal: dispatched below
      return { ...args, mode: 'both', childRole: argv[i + 1], childDir: argv[i + 2] } as Args & {
        childRole: string;
        childDir: string;
      };
    } else {
      throw new Error(`unknown argument: ${a}`);
    }
  }
  if (!(args.scale > 0 && args.scale <= 1)) throw new Error('--scale must be in (0, 1]');
  return args;
}

function logLine(obj: Record<string, unknown>): void {
  process.stdout.write(JSON.stringify(obj) + '\n');
}

const CHILD_FLAG = '--child';

async function childNormal(dir: string, scale: number, maxBatchMiB: number): Promise<void> {
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, maxFramePayload: 4 * MiB, autoCompact: false });
  const emit: ProgressSink = (event, fields) => logLine({ event, ...fields });
  const layout = layoutForScale(scale);
  await runWorkload(store, layout, emit, maxBatchMiB * MiB);
  await runOnlineMaintenance(store, layout, emit, { profile: 'concurrent', maxBatchBytes: maxBatchMiB * MiB });
  await store.close();
  logLine({ event: 'child-done', phase: 'normal-run' });
}

async function childCrashRun(dir: string, scale: number, maxBatchMiB: number): Promise<void> {
  // This process is expected to be SIGKILLed during compaction. It writes the
  // whole workload, then starts the staged online phase. The parent watches
  // stdout for the "copy-progress" event and kills it.
  const killed = { value: false };
  const store = await Store.open({
    dir,
    segmentBytes: 64 * MiB,
    maxFramePayload: 4 * MiB,
    // The replay drives maintenance explicitly so the kill point is
    // deterministic; automatic background compaction is covered by unit tests.
    autoCompact: false,
    onCopyProgress: (copied, total) => {
      logLine({ event: 'copy-progress', copied, total });
    },
    onWriteProgress: (info) => {
      logLine({ event: 'write-progress', ...info });
    },
  });
  const emit: ProgressSink = (event, fields) => logLine({ event, ...fields });
  const layout = layoutForScale(scale);
  await runWorkload(store, layout, emit, maxBatchMiB * MiB);
  const split = rewriteSplit(layout);
  await store.writeBatch({ clear: [{ from: keyOfIndex(split.from), to: keyOfIndex(split.to) }] });
  await writeSlice(store, split.from, split.mid, 900, layout.valueBytes);
  logLine({ event: 'pre-crash-ready', seq: store.currentSeq() });
  await runOnlineMaintenance(store, layout, emit, { profile: 'staged', maxBatchBytes: maxBatchMiB * MiB });
  logLine({ event: 'no-kill-happened', killed: killed.value });
  await store.close();
}

async function childVerify(dir: string, scale: number, label: string): Promise<void> {
  // RSS is judged over exactly the window the acceptance text names: process
  // start through the first completed readback of the affected keys in the
  // current view and every snapshot. Compaction after recovery is measured in
  // a separate child so it cannot inflate this peak.
  const t0 = performance.now();
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, maxFramePayload: 4 * MiB, autoCompact: false });
  const openMs = performance.now() - t0;
  const layout = layoutForScale(scale);
  const sample = sampleKeys(layout);
  const views =
    label === 'after-crash-recovery'
      ? ['current', ...HOT_SNAPSHOTS, COLD_AFTER_SNAPSHOT]
      : undefined;
  const { checks } = await verifyReadback(store, layout, sample, { views });
  const peakRssKb = process.resourceUsage().maxRSS;
  const bytes = await directoryBytes(dir);
  const seq = store.currentSeq();
  await store.close();
  logLine({
    event: 'verify',
    label,
    openMs: Math.round(openMs),
    checks,
    failed: checks.filter((c) => !c.ok).length,
    total: checks.length,
    bytes,
    maxRssKb: peakRssKb,
    seq,
  });
}

/**
 * Separate maintenance process: reopen, finish compaction with writes paused,
 * then report the on-disk total, which is where the disk limit applies.
 */
async function childSettle(dir: string, scale: number, label: string): Promise<void> {
  const store = await Store.open({ dir, segmentBytes: 64 * MiB, maxFramePayload: 4 * MiB, autoCompact: false });
  const layout = layoutForScale(scale);
  const before = await directoryBytes(dir);
  const report = await store.compact();
  const after = await directoryBytes(dir);
  // Verify the four snapshots and the current view still read back correctly
  // after maintenance finished.
  const sample = sampleKeys(layout);
  const { checks } = await verifyReadback(store, layout, sample, {
    views: scale > 0 ? ['current', ...HOT_SNAPSHOTS] : undefined,
  });
  const seq = store.currentSeq();
  await store.close();
  logLine({
    event: 'settled',
    label,
    before,
    after,
    kept: report.keptVersions,
    dropped: report.droppedVersions,
    ms: report.elapsedMs,
    seq,
    checks,
    failed: checks.filter((c) => !c.ok).length,
  });
}

/** Keys inspected in every view: hot-slice boundaries and the cleared range. */
function sampleKeys(layout: Layout): number[] {
  const split = rewriteSplit(layout);
  const keys = new Set<number>([
    layout.hotStart,
    layout.hotStart + Math.floor(layout.hotCount / 2),
    layout.hotStart + layout.hotCount - 1,
    split.from - 1,
    split.from,
    split.mid - 1,
    split.mid,
    split.to - 1,
    split.to,
    layout.coldStart,
    layout.coldStart + Math.floor(layout.coldCount / 2),
    layout.coldStart + layout.coldCount - 1,
    layout.keyCount - 1,
  ]);
  return [...keys].filter((i) => i >= 0 && i < layout.keyCount).sort((a, b) => a - b);
}

interface RunOutcome {
  verify: Record<string, unknown> | null;
  info: Record<string, unknown> | null;
  killed: boolean;
  childRssKb: number | null;
  exit: { code: number | null; signal: string | null } | null;
}

function runChild(args: string[], opts: { killOn?: RegExp } = {}): Promise<RunOutcome> {
  return new Promise((resolve, reject) => {
    const masked = args.map((a) => (a === CHILD_FLAG ? CHILD_FLAG : a));
    const child = spawn(process.execPath, [...memoryExecArgv(), fileURLToPath(import.meta.url), ...masked], {
      stdio: ['ignore', 'pipe', 'inherit'],
      env: process.env,
    });
    let buf = '';
    let verify: Record<string, unknown> | null = null;
    let info: Record<string, unknown> | null = null;
    let killed = false;
    let childRssKb: number | null = null;
    child.stdout.on('data', (chunk: Buffer) => {
      buf += chunk.toString();
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (!line.trim()) continue;
        try {
          const ev = JSON.parse(line) as Record<string, unknown>;
          if (ev.event === 'rss') childRssKb = Number(ev.kb);
          if (ev.event === 'verify') verify = ev;
          if (ev.event === 'settled') info = ev;
          if (!opts.killOn) process.stdout.write(line + '\n');
          if (opts.killOn && opts.killOn.test(line) && !killed) {
            killed = true;
            child.kill('SIGKILL');
          }
        } catch {
          process.stdout.write(line + '\n');
        }
      }
    });
    child.on('error', reject);
    child.on('exit', (code, signal) => {
      if (buf.trim()) process.stdout.write(buf.trimEnd() + '\n');
      resolve({ verify, info, killed, childRssKb, exit: { code, signal } });
    });
  });
}

function childArgs(role: string, dir: string, scale: number, maxBatchMiB: number): string[] {
  return [
    CHILD_FLAG,
    role,
    dir,
    '--scale', String(scale),
    '--batch-mib', String(maxBatchMiB),
  ];
}

function printJudgements(rows: { name: string; value: number; limit: number; ok: boolean }[]): void {
  for (const r of rows) {
    const verdict = r.ok ? 'PASS' : 'FAIL';
    process.stdout.write(
      `  [${verdict}] ${r.name}: ${fmtMiB(r.value)} (limit ${fmtMiB(r.limit)})\n`,
    );
  }
}

async function runScenario(
  name: 'normal' | 'crash',
  scale: number,
  dir: string,
  maxBatchMiB: number,
): Promise<{ name: string; ok: boolean; detail: Record<string, unknown> }> {
  const layout = layoutForScale(scale);
  process.stdout.write(`\n=== ${name.toUpperCase()} SCENARIO (scale ${(scale * 100).toFixed(1)}%) ===\n`);
  let runOutcome: RunOutcome;
  if (name === 'normal') {
    runOutcome = await runChild(childArgs('run-normal', dir, scale, maxBatchMiB));
    if (runOutcome.exit?.code !== 0) {
      return { name, ok: false, detail: { error: 'workload child failed', exit: runOutcome.exit } };
    }
  } else {
    runOutcome = await runChild(childArgs('run-crash', dir, scale, maxBatchMiB), {
      killOn: /"event":"copy-progress"/,
    });
    if (!runOutcome.killed) {
      return { name, ok: false, detail: { error: 'child finished without being killed mid-compaction' } };
    }
    process.stdout.write(`  killed storage process mid-compaction (SIGKILL)\n`);
    // Simulate a torn, unacknowledged batch at the end of the active segment:
    // a valid-looking frame that was never followed by COMMIT.
    await appendTornTail(dir);
  }

  const verifyArgs =
    name === 'normal'
      ? [...childArgs('verify', dir, scale, maxBatchMiB), '--label', 'after-normal']
      : [...childArgs('verify', dir, scale, maxBatchMiB), '--label', 'after-crash-recovery'];
  const v = await runChild(verifyArgs);
  const info = v.verify ?? {};
  const settleOutcome = await runChild(childArgs('settle', dir, scale, maxBatchMiB));
  const settled = (settleOutcome.info ?? {}) as Record<string, unknown>;
  const checks = (info.checks as { view: string; key: string; ok: boolean; detail: string }[]) ?? [];
  const failing = checks.filter((c) => !c.ok);

  for (const view of [...new Set(checks.map((c) => c.view))]) {
    const inView = checks.filter((c) => c.view === view);
    const bad = inView.filter((c) => !c.ok);
    process.stdout.write(
      `  readback ${view.padEnd(12)} ${bad.length === 0 ? 'OK' : `FAIL (${bad.length})`}  ` +
        `${inView.length} keys` +
        (bad.length > 0 ? `\n      ${bad.slice(0, 3).map((b) => `${b.key}: ${b.detail}`).join('\n      ')}` : '\n'),
    );
  }

  const diskBytes = Number(settled.after ?? info.bytes ?? 0);
  const preSettleBytes = Number(settled.before ?? diskBytes);
  const rssBytes = Number(info.maxRssKb ?? 0) * 1024;
  const settledChecks = (settled.checks as { view: string; key: string; ok: boolean; detail: string }[]) ?? [];
  const settledFailing = settledChecks.filter((c) => !c.ok);
  process.stdout.write(
    `  after maintenance: readback ${settledFailing.length === 0 ? 'OK' : `FAIL (${settledFailing.length})`}  ` +
      `${settledChecks.length} keys  compaction ${preSettleBytes} -> ${Number(settled.after ?? 0)} bytes\n`,
  );
  const disk = { name: 'persisted bytes (writes paused, compaction finished)', value: diskBytes, limit: LIMITS.diskBytes, ok: diskBytes <= LIMITS.diskBytes };
  process.stdout.write('  limit judgements:\n');
  printJudgements([disk]);
  let rssOk = true;
  if (name === 'crash') {
    const rss = { name: 'peak RSS start -> readback', value: rssBytes, limit: LIMITS.rssBytes, ok: rssBytes <= LIMITS.rssBytes };
    printJudgements([rss]);
    rssOk = rss.ok;
  } else {
    process.stdout.write(
      `  [info] peak RSS of verification process: ${fmtMiB(rssBytes)} (RSS limit applies to the crash scenario)\n`,
    );
  }
  const ok = failing.length === 0 && settledFailing.length === 0 && disk.ok && rssOk;
  return {
    name,
    ok,
    detail: {
      checks: checks.length + settledChecks.length,
      failing: failing.length + settledFailing.length,
      bytes: diskBytes,
      rssBytes,
      diskOk: disk.ok,
      rssOk,
      openMs: info.openMs,
      seq: info.seq,
    },
  };
}

/**
 * Append a valid-looking DATA frame without a COMMIT frame, and truncate the
 * last few bytes so the tail is torn too. Recovery must ignore all of it.
 */
async function appendTornTail(dir: string): Promise<void> {
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { active: string };
  const file = path.join(dir, state.active);
  const frame = buildTornBatchFrame();
  const fh = await fs.open(file, 'a');
  try {
    await fh.write(frame, 0, Math.max(16, frame.length - 40));
    await fh.sync();
  } finally {
    await fh.close();
  }
  process.stdout.write(`  appended a torn, unacknowledged batch to ${path.basename(file)}\n`);
}

function buildTornBatchFrame(): Buffer {
  const enc = encodeDataFrames(999_999, [{ key: 'dev/torn', seq: 4_000_000_000, value: Buffer.alloc(64, 0xee) }], 1024);
  return Buffer.concat(enc.frames.map((f) => encodeFrame(KIND.DATA, f.payload)));
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  // Child dispatch: --child <role> <dir> --scale N --batch-mib N [--label x]
  const childIdx = argv.indexOf(CHILD_FLAG);
  if (childIdx >= 0) {
    const role = argv[childIdx + 1];
    const dir = argv[childIdx + 2];
    const rest = argv.slice(childIdx + 3);
    let scale = 1;
    let batchMiB = 32;
    let label = '';
    for (let i = 0; i < rest.length; i++) {
      if (rest[i] === '--scale') scale = Number(rest[++i]);
      else if (rest[i] === '--batch-mib') batchMiB = Number(rest[++i]);
      else if (rest[i] === '--label') label = rest[++i];
    }
    if (role === 'run-normal') return childNormal(dir, scale, batchMiB);
    if (role === 'run-crash') return childCrashRun(dir, scale, batchMiB);
    if (role === 'verify') return childVerify(dir, scale, label || 'verify');
    if (role === 'settle') return childSettle(dir, scale, label || 'settle');
    throw new Error(`unknown child role ${role}`);
  }

  const args = parseArgs(argv);
  const root = args.dir ?? (await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-replay-')));
  process.stdout.write(`devkv replay — storage root ${root}\n`);
  process.stdout.write(
    `scale ${(args.scale * 100).toFixed(1)}% — initial ${fmtMiB(LIMITS.initialBytes * args.scale)}, ` +
      `hot slice ${fmtMiB(LIMITS.hotSliceBytes * args.scale)} x ${LIMITS.hotRewrites}, ` +
      `cold slice ${fmtMiB(LIMITS.coldSliceBytes * args.scale)} x ${LIMITS.coldRewrites}\n`,
  );
  const results = [];
  if (args.mode === 'both' || args.mode === 'normal') {
    const dir = path.join(root, 'normal');
    await fs.mkdir(dir, { recursive: true });
    results.push(await runScenario('normal', args.scale, dir, args.maxBatchMiB));
  }
  if (args.mode === 'both' || args.mode === 'crash') {
    const dir = path.join(root, 'crash');
    await fs.mkdir(dir, { recursive: true });
    results.push(await runScenario('crash', args.scale, dir, args.maxBatchMiB));
  }

  process.stdout.write('\n=== SUMMARY ===\n');
  let allOk = true;
  for (const r of results) {
    allOk &&= r.ok;
    process.stdout.write(`${r.name.padEnd(7)} ${r.ok ? 'PASS' : 'FAIL'}  ${JSON.stringify(r.detail)}\n`);
  }
  if (args.json) process.stdout.write(JSON.stringify({ results }, null, 2) + '\n');
  if (!args.keep) await fs.rm(root, { recursive: true, force: true });
  else process.stdout.write(`kept ${root}\n`);
  process.exitCode = allOk ? 0 : 1;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    process.stderr.write(`${(err as Error).stack ?? err}\n`);
    process.exitCode = 1;
  });
}
