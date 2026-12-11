#!/usr/bin/env node
/**
 * Exact-scale acceptance replay for the 6 MiB / 16 384 long-key workload.
 *
 * One command replays BOTH rounds in isolated directories, each driven in real
 * child processes (a hard kill cannot be simulated in-process):
 *
 *   npm run acceptance
 *
 * Round `normal`:
 *   child `run-normal` seeds the library, takes `before-cleanup`, runs cleanup
 *   batch 1 (interval A + 32 blocks), pauses at the ack checkpoint while the
 *   parent independently measures the directory, takes `between-batches`, runs
 *   cleanup batch 2 (interval B, half overlap + 32 blocks), pauses at its ack
 *   checkpoint, then exits cleanly.
 *   child `verify` reopens the store and exhaustively checks current + both
 *   snapshots by key and by range against the oracle.
 *   child `settle` runs compaction with writes paused, re-verifies everything,
 *   and reports the finished directory size.
 *
 * Round `crash`:
 *   the same run sequence, then the run child starts compaction and the parent
 *   SIGKILLs it mid-copy; a torn unacknowledged tail is appended to model a
 *   partial write. A fresh `verify` child reopens (recovery), checks every view,
 *   and a `settle` child finishes compaction and checks again.
 *
 * Every required checkpoint is judged against 6 MiB:
 *   after batch 1 receipt with writes stopped, after batch 2 receipt with
 *   writes stopped, and after compaction finishes. The parent measures the
 *   first two itself over a stdin handshake (the run child blocks until the
 *   measurement is done), and measures the final directory after the settle
 *   child exits.
 *
 * Options: --mode both|normal|crash  --root <dir>  --keep  --json
 * Internal: --child <run-normal|run-crash|verify|settle> <dir> [label]
 */
import { spawn, type ChildProcess } from 'node:child_process';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Store } from '../src/store.js';
import { encodeDataFrames, encodeFrame } from '../src/codec.js';
import { KIND } from '../src/format.js';
import { directoryBytes } from '../src/verify.js';
import {
  EXTRA_PER_BATCH,
  INTERVAL_A,
  INTERVAL_B,
  KEY_BYTES,
  KEY_COUNT,
  BLOCK_BYTES,
  LIMIT_BYTES,
  MiB,
  SNAP_BEFORE,
  SNAP_BETWEEN,
  cleanupBatchRequest,
  fmtMiB,
  origBlock,
  origKey,
  verifyScenario,
  type CheckFailure,
} from './acceptance-scenario.js';

const SCRIPT = fileURLToPath(import.meta.url);
const CHILD_FLAG = '--child';
const HANDSHAKE_GO = 'go\n';

function emit(obj: Record<string, unknown>): void {
  process.stdout.write(JSON.stringify(obj) + '\n');
}

function log(line: string): void {
  process.stdout.write(line + '\n');
}

// ---------------------------------------------------------------- child roles

/**
 * Wait until the parent acknowledges a checkpoint measurement. The stream is
 * left flowing between handshakes: in this runtime's socket-backed stdio,
 * calling pause() here and re-attaching a 'data' listener later does not
 * re-arm reads. The run child exits explicitly after its final role, so the
 * still-open stdin handle cannot linger.
 */
function waitForContinue(): Promise<void> {
  return new Promise((resolve) => {
    if (process.stdin.readableEnded) {
      resolve();
      return;
    }
    const onData = (chunk: Buffer): void => {
      if (chunk.toString('utf8').includes('go')) {
        process.stdin.removeListener('data', onData);
        resolve();
      }
    };
    process.stdin.on('data', onData);
    process.stdin.once('end', () => resolve());
  });
}

/** Write the final child report and exit only after stdout has flushed. */
function flushReportAndExit(report: Record<string, unknown>, code: number): Promise<void> {
  return new Promise<void>((resolve) => {
    process.stdout.write(JSON.stringify(report) + '\n', () => {
      process.exit(code);
      resolve();
    });
  });
}

async function checkpoint(dir: string, name: string): Promise<void> {
  const bytes = await directoryBytes(dir);
  emit({ event: 'checkpoint', name, bytes });
  // Block the workload until the parent has independently measured the same
  // quiescent directory and released us.
  await waitForContinue();
}

/** The shared write sequence through both batch receipts and the snapshots. */
async function runCleanupSequence(store: Store, dir: string): Promise<void> {
  // Seed the existing library in four bulk batches (4096 keys each).
  const CHUNK = 4096;
  let seeded = 0;
  for (let start = 0; start < KEY_COUNT; start += CHUNK) {
    const end = Math.min(KEY_COUNT, start + CHUNK);
    const put = [];
    for (let i = start; i < end; i++) {
      put.push({ key: origKey(i), value: origBlock(i) });
    }
    const ack = await store.writeBatch({ put });
    seeded += end - start;
    emit({ event: 'seed-batch', start, end, batch: ack.batch, seq: ack.seq, bytes: ack.bytes });
  }
  if (seeded !== KEY_COUNT) throw new Error(`seeded ${seeded} keys, expected ${KEY_COUNT}`);

  const s0 = await store.snapshot(SNAP_BEFORE);
  emit({ event: 'snapshot', name: SNAP_BEFORE, seq: s0.seq });
  await checkpoint(dir, 'initial-library-after-snapshot');

  const b1 = await store.writeBatch(cleanupBatchRequest(1));
  emit({
    event: 'batch-ack',
    batch: 1,
    seq: b1.seq,
    put: b1.put,
    deleted: b1.deleted,
    bytes: b1.bytes,
  });
  await checkpoint(dir, 'after-batch-1-ack');

  const s1 = await store.snapshot(SNAP_BETWEEN);
  emit({ event: 'snapshot', name: SNAP_BETWEEN, seq: s1.seq });

  const b2 = await store.writeBatch(cleanupBatchRequest(2));
  emit({
    event: 'batch-ack',
    batch: 2,
    seq: b2.seq,
    put: b2.put,
    deleted: b2.deleted,
    bytes: b2.bytes,
  });
  await checkpoint(dir, 'after-batch-2-ack');
}

function openStore(dir: string, hooks: { onCopyProgress?: (c: number, t: number) => void } = {}): Promise<Store> {
  return Store.open({
    dir,
    autoCompact: false,
    segmentBytes: 64 * MiB,
    maxFramePayload: 4 * MiB,
    onCopyProgress: hooks.onCopyProgress,
  });
}

async function childRunNormal(dir: string): Promise<void> {
  const store = await openStore(dir);
  try {
    await runCleanupSequence(store, dir);
  } finally {
    await store.close();
  }
}

async function childRunCrash(dir: string): Promise<void> {
  const store = await openStore(dir, {
    onCopyProgress: (copied, total) => emit({ event: 'copy-progress', copied, total }),
  });
  try {
    await runCleanupSequence(store, dir);
    emit({ event: 'post-batch-ready', seq: store.currentSeq() });
    // The parent kills this process on the first copy-progress event.
    const report = await store.compact();
    emit({ event: 'compaction-finished', after: report.afterBytes });
  } finally {
    await store.close().catch(() => undefined);
  }
}

interface VerifyEvent {
  event: 'verify';
  label: string;
  seq: number;
  bytes: number;
  maxRssKb: number;
  elapsedMs: number;
  pointChecks: number;
  rangeChecks: number;
  viewCounts: Record<string, number>;
  failed: number;
  failures: CheckFailure[];
}

async function childVerify(dir: string, label: string): Promise<VerifyEvent> {
  const t0 = performance.now();
  const store = await openStore(dir);
  let report: Awaited<ReturnType<typeof verifyScenario>>;
  try {
    report = await verifyScenario(store);
  } finally {
    await store.close();
  }
  return {
    event: 'verify',
    label,
    seq: store.currentSeq(),
    bytes: await directoryBytes(dir),
    maxRssKb: process.resourceUsage().maxRSS,
    elapsedMs: Math.round(performance.now() - t0),
    pointChecks: report.pointChecks,
    rangeChecks: report.rangeChecks,
    viewCounts: report.viewCounts as Record<string, number>,
    failed: report.failures.length,
    failures: report.failures.slice(0, 25),
  };
}

interface SettleEvent {
  event: 'settled';
  before: number;
  after: number;
  maxRssKb: number;
  compaction: { beforeBytes: number; afterBytes: number; kept: number; dropped: number; ms: number };
  verifyMs: number;
  pointChecks: number;
  rangeChecks: number;
  viewCounts: Record<string, number>;
  failed: number;
  failures: CheckFailure[];
}

async function childSettle(dir: string): Promise<SettleEvent> {
  const store = await openStore(dir);
  let report: Awaited<ReturnType<Store['compact']>>;
  let verification: Awaited<ReturnType<typeof verifyScenario>>;
  let before = 0;
  let after = 0;
  const verifyT0 = performance.now();
  try {
    before = await directoryBytes(dir);
    report = await store.compact();
    after = await directoryBytes(dir);
    verification = await verifyScenario(store);
  } finally {
    await store.close();
  }
  return {
    event: 'settled',
    before,
    after,
    maxRssKb: process.resourceUsage().maxRSS,
    compaction: {
      beforeBytes: report.beforeBytes,
      afterBytes: report.afterBytes,
      kept: report.keptVersions,
      dropped: report.droppedVersions,
      ms: report.elapsedMs,
    },
    verifyMs: Math.round(performance.now() - verifyT0),
    pointChecks: verification.pointChecks,
    rangeChecks: verification.rangeChecks,
    viewCounts: verification.viewCounts,
    failed: verification.failures.length,
    failures: verification.failures.slice(0, 25),
  };
}

// ---------------------------------------------------------------- parent side

interface RoleOutcome {
  code: number | null;
  signal: string | null;
  events: Record<string, unknown>[];
}

interface SpawnOptions {
  onEvent?: (ev: Record<string, unknown>, child: ChildProcess) => void | Promise<void>;
  killOn?: RegExp;
  onKill?: (child: ChildProcess) => void;
}

function spawnRole(role: string, dir: string, extraArgs: string[], opts: SpawnOptions = {}): Promise<RoleOutcome> & { child: ChildProcess } {
  const child = spawn(process.execPath, [SCRIPT, CHILD_FLAG, role, dir, ...extraArgs], {
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const promise = new Promise<RoleOutcome>((resolve, reject) => {
    let buf = '';
    const events: Record<string, unknown>[] = [];
    let killed = false;
    child.stdout?.on('data', (chunk: Buffer) => {
      buf += chunk.toString('utf8');
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (!line.trim()) continue;
        if (opts.killOn && opts.killOn.test(line) && !killed) {
          killed = true;
          opts.onKill?.(child);
          child.kill('SIGKILL');
        }
        try {
          const ev = JSON.parse(line) as Record<string, unknown>;
          events.push(ev);
          void opts.onEvent?.(ev, child);
        } catch {
          process.stdout.write(line + '\n');
        }
      }
    });
    child.on('error', reject);
    child.on('exit', (code, signal) => {
      if (buf.trim()) process.stdout.write(buf.trimEnd() + '\n');
      // Release the parent-side stdin handle so it cannot keep this process
      // (the replay driver) alive after all rounds finish.
      child.stdin?.end();
      resolve({ code, signal, events });
    });
  });
  return Object.assign(promise, { child });
}

/** Append a valid-looking DATA frame without COMMIT, torn at the tail. */
async function appendTornTail(dir: string): Promise<void> {
  const state = JSON.parse(await fs.readFile(path.join(dir, 'state.json'), 'utf8')) as { active: string };
  const file = path.join(dir, state.active);
  const enc = encodeDataFrames(999_999, [{ key: 'dev/torn-unacked', seq: 4_000_000_000, value: Buffer.alloc(64, 0xee) }], 1024);
  const frame = Buffer.concat(enc.frames.map((f) => encodeFrame(KIND.DATA, f.payload)));
  const fh = await fs.open(file, 'a');
  try {
    await fh.write(frame, 0, Math.max(16, frame.length - 40));
    await fh.sync();
  } finally {
    await fh.close();
  }
  log(`  injected a torn, unacknowledged batch tail into ${path.basename(file)}`);
}

interface CheckpointJudgement {
  name: string;
  childBytes: number | null;
  bytes: number;
  limit: number;
  ok: boolean;
}

interface VerifySummary {
  label: string;
  failed: number;
  totalPoint: number;
  totalRange: number;
  viewCounts: Record<string, number>;
  bytes: number;
  maxRssMiB: number;
  elapsedMs: number;
  failures: CheckFailure[];
  exitCode: number | null;
  exitSignal: string | null;
}

function printCheckpoint(cp: CheckpointJudgement): void {
  const verdict = cp.ok ? 'PASS' : 'FAIL';
  const cross = cp.childBytes === null ? '' : ` (child measured ${fmtMiB(cp.childBytes)})`;
  log(`  [${verdict}] checkpoint ${cp.name}: ${fmtMiB(cp.bytes)} <= ${fmtMiB(cp.limit)}${cross}`);
}

interface ReadbackSummary {
  label: string;
  failed: number;
  totalPoint: number;
  totalRange: number;
  viewCounts: Record<string, number>;
  maxRssMiB: number;
  elapsedMs: number;
  failures: CheckFailure[];
}

function printVerifySummary(v: ReadbackSummary, title: string): void {
  const ok = v.failed === 0;
  log(
    `  readback ${title}: ${ok ? 'ALL OK' : `FAIL (${v.failed} mismatches)`} — ` +
      `${v.totalPoint} point-key checks + ${v.totalRange} range scans across current + ${SNAP_BEFORE} + ${SNAP_BETWEEN}; ` +
      `view sizes ${JSON.stringify(v.viewCounts)}; ${v.elapsedMs} ms; peak RSS ${(v.maxRssMiB).toFixed(1)} MiB`,
  );
  for (const f of v.failures.slice(0, 5)) {
    log(`      ✗ [${f.view}] ${f.kind} ${f.name}: ${f.detail}`);
  }
}

async function runVerifyChild(dir: string, label: string): Promise<VerifySummary | null> {
  const outcome = await spawnRole('verify', dir, [label]);
  const ev = outcome.events.find((e) => e.event === 'verify') as VerifyEvent | undefined;
  if (!ev) {
    log(`  verify child produced no report (exit ${outcome.code}/${outcome.signal})`);
    return null;
  }
  return {
    label,
    failed: Number(ev.failed),
    totalPoint: Number(ev.pointChecks),
    totalRange: Number(ev.rangeChecks),
    viewCounts: ev.viewCounts,
    bytes: Number(ev.bytes),
    maxRssMiB: Number(ev.maxRssKb) / 1024,
    elapsedMs: Number(ev.elapsedMs),
    failures: ev.failures,
    exitCode: outcome.code,
    exitSignal: outcome.signal,
  };
}

interface SettleSummary {
  before: number;
  after: number;
  failed: number;
  totalPoint: number;
  totalRange: number;
  viewCounts: Record<string, number>;
  kept: number;
  dropped: number;
  ms: number;
  verifyMs: number;
  failures: CheckFailure[];
  exitCode: number | null;
  exitSignal: string | null;
}

async function runSettleChild(dir: string): Promise<SettleSummary | null> {
  const outcome = await spawnRole('settle', dir, []);
  const ev = outcome.events.find((e) => e.event === 'settled') as Record<string, unknown> | undefined;
  if (!ev) {
    log(`  settle child produced no report (exit ${outcome.code}/${outcome.signal})`);
    return null;
  }
  const comp = ev.compaction as { beforeBytes: number; afterBytes: number; kept: number; dropped: number; ms: number };
  return {
    before: Number(ev.before),
    after: Number(ev.after),
    failed: Number(ev.failed),
    totalPoint: Number(ev.pointChecks),
    totalRange: Number(ev.rangeChecks),
    viewCounts: ev.viewCounts as Record<string, number>,
    kept: Number(comp.kept),
    dropped: Number(comp.dropped),
    ms: Number(comp.ms),
    verifyMs: Number(ev.verifyMs ?? 0),
    failures: (ev.failures as CheckFailure[]) ?? [],
    exitCode: outcome.code,
    exitSignal: outcome.signal,
  };
}

interface RoundResult {
  mode: 'normal' | 'crash';
  ok: boolean;
  checkpoints: CheckpointJudgement[];
  requiredPass: number;
  requiredTotal: number;
  killed: boolean;
  runExit: { code: number | null; signal: string | null };
  verify: VerifySummary | null;
  settle: SettleSummary | null;
  error?: string;
}

async function runRound(mode: 'normal' | 'crash', root: string): Promise<RoundResult> {
  const dir = path.join(root, mode);
  await fs.mkdir(dir, { recursive: true });
  log(`\n=== ${mode.toUpperCase()} ROUND — ${dir} ===`);

  const checkpoints: CheckpointJudgement[] = [];
  let killed = false;

  const runOutcome = await spawnRole(mode === 'normal' ? 'run-normal' : 'run-crash', dir, [], {
    killOn: mode === 'crash' ? /"event":"copy-progress"/ : undefined,
    onKill: () => {
      killed = true;
    },
    onEvent: async (ev, child) => {
      if (ev.event === 'seed-batch') {
        log(`  seeded keys [${ev.start}, ${ev.end}) in batch ${ev.batch} (seq ${ev.seq})`);
      } else if (ev.event === 'snapshot') {
        log(`  named snapshot "${ev.name}" retained at seq ${ev.seq}`);
      } else if (ev.event === 'batch-ack') {
        log(
          `  client received batch ${ev.batch} receipt: seq ${ev.seq}, ${ev.put} supplements, ` +
            `${ev.deleted} covered keys, batch wire ${fmtMiB(Number(ev.bytes))}`,
        );
      } else if (ev.event === 'copy-progress') {
        log(`  compaction copy progress ${fmtMiB(Number(ev.copied))} / ${fmtMiB(Number(ev.total))}`);
      } else if (ev.event === 'checkpoint') {
        // Independent parent-side measurement at the quiescent ack moment.
        const bytes = await directoryBytes(dir);
        const cp: CheckpointJudgement = {
          name: String(ev.name),
          childBytes: Number(ev.bytes),
          bytes,
          limit: LIMIT_BYTES,
          ok: bytes <= LIMIT_BYTES,
        };
        checkpoints.push(cp);
        printCheckpoint(cp);
        child.stdin?.write(HANDSHAKE_GO);
      }
    },
  });

  if (mode === 'crash') {
    if (!killed) {
      return {
        mode,
        ok: false,
        checkpoints,
        requiredPass: 0,
        requiredTotal: 3,
        killed,
        runExit: { code: runOutcome.code, signal: runOutcome.signal },
        verify: null,
        settle: null,
        error: 'crash run child completed before the parent could SIGKILL it mid-compaction',
      };
    }
    log(`  storage process SIGKILLed after the second batch receipt (exit signal ${runOutcome.signal})`);
    await appendTornTail(dir);
  } else if (runOutcome.code !== 0) {
    return {
      mode,
      ok: false,
      checkpoints,
      requiredPass: 0,
      requiredTotal: 3,
      killed,
      runExit: { code: runOutcome.code, signal: runOutcome.signal },
      verify: null,
      settle: null,
      error: `normal run child exited with code ${runOutcome.code} signal ${runOutcome.signal}`,
    };
  }

  const verify = await runVerifyChild(dir, mode === 'crash' ? 'crash-reopen' : 'normal-reopen');
  if (verify) printVerifySummary(verify, `fresh reopen (${verify.label})`);

  const settle = await runSettleChild(dir);
  if (settle) {
    log(
      `  compaction finished in fresh process: ${fmtMiB(settle.before)} -> ${fmtMiB(settle.after)} ` +
        `(kept ${settle.kept} versions, dropped ${settle.dropped}, ${settle.ms} ms)`,
    );
    printVerifySummary(
      {
        label: 'post-compaction',
        failed: settle.failed,
        totalPoint: settle.totalPoint,
        totalRange: settle.totalRange,
        viewCounts: settle.viewCounts,
        maxRssMiB: 0,
        elapsedMs: settle.verifyMs,
        failures: settle.failures,
      },
      'after compaction',
    );
    const parentBytes = await directoryBytes(dir);
    const cp: CheckpointJudgement = {
      name: 'after-compaction',
      childBytes: settle.after,
      bytes: parentBytes,
      limit: LIMIT_BYTES,
      ok: parentBytes <= LIMIT_BYTES,
    };
    checkpoints.push(cp);
    printCheckpoint(cp);
  }

  const requiredNames = new Set(['after-batch-1-ack', 'after-batch-2-ack', 'after-compaction']);
  const required = checkpoints.filter((c) => requiredNames.has(c.name));
  const requiredPass = required.filter((c) => c.ok).length;
  const ok =
    required.length === 3 &&
    requiredPass === 3 &&
    checkpoints.every((c) => c.ok) &&
    !!verify &&
    verify.failed === 0 &&
    verify.exitCode === 0 &&
    !!settle &&
    settle.failed === 0 &&
    settle.exitCode === 0 &&
    (mode === 'normal' ? runOutcome.code === 0 : killed);

  log(`  ${mode.toUpperCase()} ROUND ${ok ? 'PASS' : 'FAIL'}`);
  return {
    mode,
    ok,
    checkpoints,
    requiredPass,
    requiredTotal: 3,
    killed,
    runExit: { code: runOutcome.code, signal: runOutcome.signal },
    verify,
    settle,
  };
}

// ---------------------------------------------------------------- main

interface Args {
  mode: 'both' | 'normal' | 'crash';
  root?: string;
  keep: boolean;
  json: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { mode: 'both', keep: false, json: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--mode') args.mode = argv[++i] as Args['mode'];
    else if (a === '--root') args.root = argv[++i];
    else if (a === '--keep') args.keep = true;
    else if (a === '--json') args.json = true;
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!['both', 'normal', 'crash'].includes(args.mode)) throw new Error('--mode must be both|normal|crash');
  return args;
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const root = args.root ?? (await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-acceptance-')));
  await fs.mkdir(root, { recursive: true });

  log('devkv acceptance replay — exact 6 MiB device-key cleanup workload');
  log(
    `  ${KEY_COUNT} keys x ${KEY_BYTES} B names + ${BLOCK_BYTES} B diagnostic blocks; ` +
      `intervals A=[${INTERVAL_A.fromIndex},${INTERVAL_A.toIndex}) and B=[${INTERVAL_B.fromIndex},${INTERVAL_B.toIndex}) ` +
      `(each ${INTERVAL_A.toIndex - INTERVAL_A.fromIndex} keys, overlap ${INTERVAL_A.toIndex - INTERVAL_B.fromIndex}); ` +
      `${EXTRA_PER_BATCH} supplementary blocks per batch`,
  );
  log(`  named snapshots: ${SNAP_BEFORE} (pre-cleanup), ${SNAP_BETWEEN} (between batches)`);
  log(`  directory budget at every required checkpoint: ${fmtMiB(LIMIT_BYTES)} (${LIMIT_BYTES} bytes)`);
  log(`  storage root: ${root}`);

  const modes: ('normal' | 'crash')[] = args.mode === 'both' ? ['normal', 'crash'] : [args.mode];
  const results: RoundResult[] = [];
  for (const mode of modes) {
    results.push(await runRound(mode, root));
  }

  log('\n=== SUMMARY ===');
  let allOk = true;
  for (const r of results) {
    allOk &&= r.ok;
    const cp = r.checkpoints
      .filter((c) => ['after-batch-1-ack', 'after-batch-2-ack', 'after-compaction'].includes(c.name))
      .map((c) => `${c.name}=${fmtMiB(c.bytes)}${c.ok ? '✓' : '✗'}`)
      .join('  ');
    log(
      `  ${r.mode.padEnd(7)} ${r.ok ? 'PASS' : 'FAIL'}  required checkpoints ${r.requiredPass}/${r.requiredTotal}  ` +
        `readback point/range: ${r.verify ? `${r.verify.totalPoint}+${r.verify.totalRange} checks, ${r.verify.failed} failures` : 'missing'} / ` +
        `post-compaction: ${r.settle ? `${r.settle.totalPoint}+${r.settle.totalRange}, ${r.settle.failed} failures` : 'missing'}`,
    );
    log(`           ${cp}`);
    if (r.error) log(`           error: ${r.error}`);
  }
  const modeLabel = modes.map((m) => (m === 'normal' ? 'normal' : 'hard-kill')).join(' + ');
  log(
    allOk
      ? `\nACCEPTANCE PASS: the ${modeLabel} round(s) satisfy the 6 MiB checkpoint and key/range readback guarantees.`
      : '\nACCEPTANCE FAIL: see the failures above.',
  );

  if (args.json) {
    process.stdout.write(
      JSON.stringify(
        {
          limitBytes: LIMIT_BYTES,
          root,
          results: results.map((r) => ({
            mode: r.mode,
            ok: r.ok,
            killed: r.killed,
            checkpoints: r.checkpoints,
            verify: r.verify ? { failed: r.verify.failed, pointChecks: r.verify.totalPoint, rangeChecks: r.verify.totalRange, viewCounts: r.verify.viewCounts, bytes: r.verify.bytes } : null,
            settle: r.settle ? { after: r.settle.after, failed: r.settle.failed, kept: r.settle.kept, dropped: r.settle.dropped } : null,
            error: r.error ?? null,
          })),
        },
        null,
        2,
      ) + '\n',
    );
  }

  if (!args.keep && !args.json) {
    await fs.rm(root, { recursive: true, force: true });
  } else {
    log(`kept storage directories under ${root}`);
  }
  process.exitCode = allOk ? 0 : 1;
}

// ---------------------------------------------------------------- dispatch

const childIdx = process.argv.indexOf(CHILD_FLAG);
if (childIdx >= 0) {
  const role = process.argv[childIdx + 1];
  const dir = process.argv[childIdx + 2];
  const label = process.argv[childIdx + 3] ?? 'verify';
  try {
    if (role === 'run-normal') {
      await childRunNormal(dir);
      await flushReportAndExit({ event: 'child-done', role: 'run-normal' }, 0);
    } else if (role === 'run-crash') {
      await childRunCrash(dir);
      // Reached only if the parent's SIGKILL missed the copy window.
      await flushReportAndExit({ event: 'child-done', role: 'run-crash' }, 0);
    } else if (role === 'verify') {
      const ev = await childVerify(dir, label);
      await flushReportAndExit(ev as unknown as Record<string, unknown>, ev.failed === 0 ? 0 : 1);
    } else if (role === 'settle') {
      const ev = await childSettle(dir);
      await flushReportAndExit(ev as unknown as Record<string, unknown>, ev.failed === 0 ? 0 : 1);
    } else {
      throw new Error(`unknown child role: ${role}`);
    }
  } catch (err) {
    process.stderr.write(`acceptance child ${role} failed: ${(err as Error).stack ?? err}\n`);
    process.exit(1);
  }
} else if (process.argv[1] && path.resolve(process.argv[1]) === SCRIPT) {
  main().catch((err) => {
    process.stderr.write(`${(err as Error).stack ?? err}\n`);
    process.exitCode = 1;
  });
}
