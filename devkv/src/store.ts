import * as fs from 'node:fs/promises';
import * as path from 'node:path';
import { ApiError } from './errors.js';
import {
  DEFAULT_MAX_FRAME_PAYLOAD,
  encodeCommitFrame,
  encodeDataFrames,
  encodeFrame,
  parseCommitPayload,
  type DataInput,
} from './codec.js';
import {
  DATA_PREFIX_MAX,
  FRAME_OVERHEAD,
  HEADER_FRAME_SIZE,
  KIND,
  MAINLINE,
  MAX_KEY_BYTES,
  RECORD_HEADER,
  type BranchMeta,
  type CommitMeta,
  type SnapshotMeta,
  type StateFile,
} from './format.js';
import { KeyIndex, type ViewSelector, type Visible } from './index.js';
import { compareKeyBytes } from './order.js';
import {
  FrameCursor,
  SegFile,
  listSegmentFiles,
  readBatch,
  segIdOf,
  segName,
  writeSegmentHeader,
} from './storage.js';
import { fsyncDir, writeAll } from './fsutil.js';

const STATE = 'state.json';
const STATE_TMP = /^\.state\.json\..*\.tmp$/;
export const KEY_PREFIX = 'dev/';
const NAME_RE = /^[A-Za-z0-9._-]{1,128}$/;

export interface PutRequest {
  key: string;
  value: Buffer;
}
export interface ClearRequest {
  from: string;
  to?: string | null;
}
export interface BatchRequest {
  put?: PutRequest[];
  clear?: ClearRequest[];
  delete?: string[];
}
export interface BatchAck {
  batch: number;
  seq: number;
  branch: number;
  put: number;
  deleted: number;
  bytes: number;
}
export interface ReadResult {
  key: string;
  value: Buffer | null;
}
export interface ScanResult {
  key: string;
  size: number;
  value: Buffer;
}
export interface SnapshotInfo {
  name: string;
  seq: number;
  createdAt: number;
}
export interface BranchInfo {
  name: string;
  id: number;
  forkSeq: number;
  headSeq: number;
  source: string;
  createdAt: number;
}
export interface CompactionReport {
  segments: { from: string[]; to: string[] };
  beforeBytes: number;
  afterBytes: number;
  keptVersions: number;
  droppedVersions: number;
  elapsedMs: number;
}
export interface StoreOptions {
  dir: string;
  /** rotate once the active segment passes this many bytes */
  segmentBytes?: number;
  maxFramePayload?: number;
  /** fsync data and state (default true; only tests turn this off) */
  fsync?: boolean;
  /**
   * Run maintenance automatically in the background when enough of the
   * on-disk data is unreferenced. Default true. Compaction never blocks reads
   * or writes; disabling it is only useful for tests that drive it directly.
   */
  autoCompact?: boolean;
  /** garbage-to-live byte ratio that triggers background compaction (default 0.5) */
  compactThreshold?: number;
  /**
   * Test/diagnostic hook, called after every chunk of a batch's physical write
   * and before fsync/ack. A process that dies here leaves a torn, unacknowledged
   * tail, which recovery must ignore.
   */
  onWriteProgress?: (info: { batchId: number; written: number; total: number }) => void;
  /** Test/diagnostic hook, called periodically while compaction copies bytes. */
  onCopyProgress?: (copied: number, total: number) => void;
}

interface OutputSeg {
  id: number;
  name: string;
  len: number;
  seg: SegState;
}

interface SegState {
  id: number;
  name: string;
  /** committed length */
  len: number;
  /** index of this segment in the ordered live list */
  order: number;
  /** live versions stored here (for compaction accounting) */
  liveBytes: number;
  totalBytes: number;
  /** true if a compaction output segment (never appended to) */
  compacted: boolean;
  /** number of in-flight reads using this segment */
  pins: number;
}

function validateKey(key: unknown): string {
  if (typeof key !== 'string' || key.length === 0 || Buffer.byteLength(key, 'utf8') > MAX_KEY_BYTES) {
    throw new ApiError(400, 'bad_key', 'key must be a non-empty UTF-8 string of at most 1024 bytes');
  }
  for (let i = 0; i < key.length; i++) {
    const c = key.charCodeAt(i);
    if (c < 0x20 || c === 0x7f) throw new ApiError(400, 'bad_key', 'key must not contain control characters');
  }
  return key;
}

function validateName(name: unknown): string {
  if (typeof name !== 'string' || !NAME_RE.test(name)) {
    throw new ApiError(400, 'bad_name', 'names use letters, digits, dot, dash and underscore (1..128)');
  }
  if (name === 'current') throw new ApiError(400, 'bad_name', '"current" is reserved');
  return name;
}

function validateRange(from: unknown, to: unknown): { from: string; to: string | null } {
  validateKey(from);
  if (to === undefined || to === null || to === '') return { from: from as string, to: null };
  validateKey(to);
  const f = from as string;
  const t = to as string;
  if (compareKeyBytes(f, t) > 0) throw new ApiError(400, 'bad_range', 'range start is after range end');
  return { from: f, to: t };
}

async function closeQuietly(fh: fs.FileHandle | null): Promise<void> {
  if (fh) await fh.close().catch(() => undefined);
}

export class Store {
  static async open(storeOpts: StoreOptions): Promise<Store> {
    return Store.doOpen(storeOpts);
  }

  readonly dir: string;
  private readonly opts: Required<Omit<StoreOptions, never>>;
  private readonly index = new KeyIndex();
  private segs: SegState[] = [];
  private snapshots = new Map<string, SnapshotMeta>();
  private branches = new Map<string, BranchMeta>();
  private seq = 0;
  private nextBatch = 1;
  private nextSegId = 1;
  private nextBranchId = 1;
  private activeFh: fs.FileHandle | null = null;
  private active: SegState | null = null;
  /** pending (unacknowledged) bytes already written past the active len */
  private pendingLen = 0;
  private closed = false;
  /** serializes all state-changing operations */
  private tail: Promise<unknown> = Promise.resolve();
  private compacting = false;
  private compactionScheduled = false;
  private closing = false;
  /**
   * Running estimate of bytes invalidated by newer writes (superseded versions
   * that no retention view observes). Compaction triggering uses it; it is a
   * hint, never a correctness input. Reset after each compaction.
   */
  private wasteEstimate = 0;
  /** old segment files still pinned by readers, awaiting unlink */
  private pendingUnlink = new Set<string>();
  /** segments with live readers, kept alive independently of `segs` */
  private pinnedSegments = new Map<number, SegState>();
  private currentCompaction: Promise<void> = Promise.resolve();
  private lastCompaction: CompactionReport | null = null;
  private readonly idleWaiters: (() => void)[] = [];

  private constructor(dir: string, opts: Required<StoreOptions>) {
    this.dir = dir;
    this.opts = opts;
  }

  private static async doOpen(opts: StoreOptions): Promise<Store> {
    const dir = path.resolve(opts.dir);
    await fs.mkdir(dir, { recursive: true });
    const store = new Store(dir, {
      dir,
      segmentBytes: opts.segmentBytes ?? 32 * 1024 * 1024,
      maxFramePayload: opts.maxFramePayload ?? DEFAULT_MAX_FRAME_PAYLOAD,
      fsync: opts.fsync ?? true,
      autoCompact: opts.autoCompact ?? true,
      compactThreshold: opts.compactThreshold ?? 0.5,
      onWriteProgress: opts.onWriteProgress ?? (() => undefined),
      onCopyProgress: opts.onCopyProgress ?? (() => undefined),
    });
    await store.recover();
    return store;
  }

  // --------------------------------------------------------------- recovery

  private async recover(): Promise<void> {
    const names = await listSegmentFiles(this.dir);
    const byId = new Map<number, string>();
    for (const n of names) byId.set(segIdOf(n)!, n);
    for (const id of byId.keys()) this.nextSegId = Math.max(this.nextSegId, id + 1);

    let state: StateFile | null = null;
    try {
      state = JSON.parse(await fs.readFile(path.join(this.dir, STATE), 'utf8')) as StateFile;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code !== 'ENOENT') {
        // A corrupt state file is fatal: guessing could resurrect or lose data.
        throw new ApiError(500, 'corrupt_state', `state.json is unreadable: ${(err as Error).message}`);
      }
    }

    const liveIds = state
      ? state.segments.map((n) => segIdOf(n)).filter((x): x is number => x !== null).sort((a, b) => a - b)
      : [...byId.keys()].sort((a, b) => a - b);
    const liveSet = new Set(liveIds);

    let maxSeq = 0;
    let maxBatch = 0;
    let maxSegId = 0;
    let maxBranchId = 0;
    /** greatest durable record seq per branch id, so branch heads can be rebuilt from the log */
    const branchHeadFromLog = new Map<number, number>();

    for (const id of liveIds) {
      const name = byId.get(id);
      if (!name) continue;
      const seg = await SegFile.open(path.join(this.dir, name));
      try {
        if (!(await seg.headerOk())) continue;
        let pos = HEADER_FRAME_SIZE;
        let committed = HEADER_FRAME_SIZE;
        let lastCommitSeq = 0;
        let lastCommitBatch = 0;
        while (pos + FRAME_OVERHEAD <= seg.size) {
          const batch = await readBatch(seg, pos, seg.size);
          if (!batch) break;
          if (batch.meta.b !== 0 && batch.meta.b < maxBatch) {
            // Replayed out of order (shouldn't happen with sorted ids).
            break;
          }
          for (const dp of batch.dataPos) {
            const cursor = await FrameCursor.open(seg, dp);
            if (!cursor) {
              batch.end = -1;
              break;
            }
            for (;;) {
              const r = await cursor.next();
              if (!r) break;
              if (!r.key.startsWith(KEY_PREFIX)) continue;
              this.index.insert(
                r.key,
                r.seq,
                r.branch,
                id,
                dp,
                r.tombstone ? -1 : r.valueOff,
                r.valueLen,
                r.tombstone,
              );
              if (r.seq > maxSeq) maxSeq = r.seq;
              if (r.branch > maxBranchId) maxBranchId = r.branch;
              if (r.branch !== MAINLINE) {
                branchHeadFromLog.set(r.branch, Math.max(branchHeadFromLog.get(r.branch) ?? 0, r.seq));
              }
            }
            if (!cursor.done) {
              // A header that parses but whose records do not: treat the batch
              // as truncated rather than trusting half of it.
              batch.end = -1;
              break;
            }
          }
          if (batch.end === -1) break;
          if (batch.meta.b !== 0) maxBatch = Math.max(maxBatch, batch.meta.b);
          lastCommitSeq = Math.max(lastCommitSeq, batch.meta.seq);
          lastCommitBatch = Math.max(lastCommitBatch, batch.meta.b);
          pos = batch.end;
          committed = pos;
        }
        maxSegId = Math.max(maxSegId, id);
        if (lastCommitSeq > maxSeq) maxSeq = lastCommitSeq;
        if (lastCommitBatch > maxBatch) maxBatch = lastCommitBatch;
        this.segs.push({
          id,
          name,
          len: committed,
          order: this.segs.length,
          liveBytes: 0,
          totalBytes: committed,
          compacted: false,
          pins: 0,
        });
      } finally {
        await seg.close();
      }
    }

    if (state) {
      for (const s of state.snapshots ?? []) {
        this.snapshots.set(s.name, s);
        maxSeq = Math.max(maxSeq, s.seq);
      }
      for (const b of state.branches ?? []) {
        // The committed log is authoritative for the head: a crash between the
        // data fsync and the state rename can leave state.json behind the
        // durable records, exactly as it can for the mainline clock.
        const logHead = branchHeadFromLog.get(b.id);
        if (logHead !== undefined && logHead > b.headSeq) b.headSeq = logHead;
        this.branches.set(b.name, b);
        maxBranchId = Math.max(maxBranchId, b.id);
        maxSeq = Math.max(maxSeq, b.headSeq);
      }
      maxBatch = Math.max(maxBatch, state.nextBatch - 1);
      this.nextBranchId = Math.max(this.nextBranchId, (state.nextBranchId ?? maxBranchId + 1));
    }
    this.nextBranchId = Math.max(this.nextBranchId, maxBranchId + 1);

    this.seq = maxSeq;
    // Replay keeps every version, because the current sequence number is only
    // known once the whole log is read. Prune once here, now that all retention
    // views (mainline, snapshots, branches) are known.
    this.index.prune(this.retentionViews());
    this.nextBatch = maxBatch + 1;
    this.nextSegId = Math.max(this.nextSegId, maxSegId + 1);

    this.recountSegments();

    // Choose / create the active segment and drop everything else.
    const activeName = state?.active && liveSet.has(segIdOf(state.active) ?? -1) ? state.active : null;
    let active = activeName ? this.segs.find((s) => s.name === activeName) ?? null : null;
    if (!active && this.segs.length > 0) {
      active = this.segs[this.segs.length - 1];
    }
    if (active) {
      await this.openActive(active);
    } else {
      await this.createActive();
    }
    await this.removeUnreferenced(byId);
    await this.persistState();
  }

  private async openActive(seg: SegState): Promise<void> {
    if (this.activeFh) await this.activeFh.close().catch(() => undefined);
    const file = path.join(this.dir, seg.name);
    this.activeFh = await fs.open(file, 'r+');
    const st = await this.activeFh.stat();
    if (st.size > seg.len) await this.activeFh.truncate(seg.len);
    this.active = seg;
    this.active.len = seg.len;
    this.pendingLen = 0;
  }

  private async createActive(): Promise<void> {
    if (this.activeFh) await this.activeFh.close().catch(() => undefined);
    const id = this.nextSegId++;
    const name = segName(id);
    const fh = await fs.open(path.join(this.dir, name), 'wx');
    const len = await writeSegmentHeader(fh);
    await fsyncDir(this.dir);
    const seg: SegState = {
      id,
      name,
      len,
      order: this.segs.length,
      liveBytes: 0,
      totalBytes: len,
      compacted: false,
      pins: 0,
    };
    this.segs.push(seg);
    this.activeFh = fh;
    this.active = seg;
    this.pendingLen = 0;
  }

  private async removeUnreferenced(byId: Map<number, string>): Promise<void> {
    const live = new Set(this.segs.map((s) => s.name));
    for (const name of byId.values()) {
      if (live.has(name)) continue;
      // A segment not referenced by the current state is the residue of an
      // interrupted compaction (or a file written before its state update).
      await fs.rm(path.join(this.dir, name), { force: true });
    }
    for (const name of await fs.readdir(this.dir)) {
      if (STATE_TMP.test(name) || name.endsWith('.tmp')) {
        await fs.rm(path.join(this.dir, name), { force: true });
      }
    }
  }

  /** Recompute per-segment live/total bytes from the index. */
  private recountSegments(): void {
    const live = this.index.liveBytesBySegment();
    for (const s of this.segs) {
      s.liveBytes = live.get(s.id) ?? 0;
      s.totalBytes = s.len;
    }
  }

  private async persistState(): Promise<void> {
    const state: StateFile = {
      formatVersion: 3,
      segments: this.segs.map((s) => s.name),
      active: this.active?.name ?? '',
      snapshots: [...this.snapshots.values()],
      branches: [...this.branches.values()],
      nextBatch: this.nextBatch,
      nextBranchId: this.nextBranchId,
    };
    const tmp = path.join(this.dir, `.state.json.${process.pid}.${Date.now()}.tmp`);
    const fh = await fs.open(tmp, 'w');
    try {
      const buf = Buffer.from(JSON.stringify(state), 'utf8');
      await writeAll(fh, buf, 0);
      if (this.opts.fsync) await fh.sync();
    } finally {
      await fh.close();
    }
    await fs.rename(tmp, path.join(this.dir, STATE));
    if (this.opts.fsync) await fsyncDir(this.dir);
  }

  // ------------------------------------------------------------------ reads

  /** Sequence number of the current mainline view. */
  currentSeq(): number {
    return this.seq;
  }

  snapshotInfo(name: string): SnapshotInfo {
    const s = this.snapshots.get(name);
    if (!s) throw new ApiError(404, 'no_snapshot', `snapshot not found: ${name}`);
    return { name: s.name, seq: s.seq, createdAt: s.createdAt };
  }

  listSnapshots(): SnapshotInfo[] {
    return [...this.snapshots.values()]
      .sort((a, b) => a.seq - b.seq || a.name.localeCompare(b.name))
      .map((s) => ({ name: s.name, seq: s.seq, createdAt: s.createdAt }));
  }

  branchInfo(name: string): BranchInfo {
    return { ...this.requireBranch(name) };
  }

  /** Live (mutable) branch metadata; throws when the branch is unknown. */
  private requireBranch(name: string): BranchMeta {
    const b = this.branches.get(name);
    if (!b) throw new ApiError(404, 'no_branch', `branch not found: ${name}`);
    return b;
  }

  listBranches(): BranchInfo[] {
    return [...this.branches.values()]
      .sort((a, b) => a.id - b.id)
      .map((b) => ({ ...b }));
  }

  /**
   * Resolve a read view. With neither argument it is the mainline "now" view;
   * otherwise exactly one named snapshot or branch must be given.
   */
  private resolveView(snapshot: string | undefined, branch: string | undefined): ViewSelector {
    if (snapshot !== undefined && branch !== undefined) {
      throw new ApiError(400, 'bad_view', 'specify either a snapshot or a branch, not both');
    }
    if (snapshot !== undefined) {
      const s = this.snapshotInfo(snapshot);
      return { branch: MAINLINE, forkSeq: s.seq, headSeq: s.seq };
    }
    if (branch !== undefined) {
      const b = this.branchInfo(branch);
      return { branch: b.id, forkSeq: b.forkSeq, headSeq: b.headSeq };
    }
    return { branch: MAINLINE, forkSeq: this.seq, headSeq: this.seq };
  }

  /**
   * Read keys atomically with respect to batches: capture one view once, then
   * read. Because a batch only becomes visible after its COMMIT frame is
   * durable, a multi-key read sees exactly one committed state.
   */
  async get(
    keys: string[],
    snapshot?: string,
    branch?: string,
  ): Promise<ReadResult[]> {
    if (keys.length === 0) throw new ApiError(400, 'bad_keys', 'at least one key is required');
    const validated = keys.map(validateKey);
    const out: ReadResult[] = new Array(validated.length);
    await this.run(() => {
      const view = this.resolveView(snapshot, branch);
      return this.withReaders(async (readers) => {
        for (let i = 0; i < validated.length; i++) {
          const vis = this.index.visibleAtView(validated[i], view);
          out[i] = { key: validated[i], value: vis ? await this.readValue(vis, readers) : null };
        }
      });
    });
    return out;
  }

  /** Inclusive-start, exclusive-end scan of the visible view. */
  async scan(
    from: string,
    to: string | null | undefined,
    limit: number | undefined,
    snapshot?: string,
    branch?: string,
  ): Promise<ScanResult[]> {
    const range = validateRange(from, to);
    const cap = limit === undefined ? 10_000 : limit;
    if (!Number.isInteger(cap) || cap <= 0 || cap > 1_000_000) {
      throw new ApiError(400, 'bad_limit', 'limit must be a positive integer');
    }
    const out: ScanResult[] = [];
    await this.run(() => {
      const view = this.resolveView(snapshot, branch);
      return this.withReaders(async (readers) => {
        for (const v of this.index.scanView(range.from, range.to, view)) {
          if (out.length >= cap) break;
          const value = await this.readValue(v, readers);
          if (value) out.push({ key: v.key, size: v.len, value });
        }
      });
    });
    return out;
  }

  private assertOpen(): void {
    if (this.closed) throw new ApiError(503, 'closed', 'store is closed');
  }

  /**
   * Read one value. Frame integrity is checked when a segment is scanned
   * (recovery and compaction); steady-state reads are direct preads of the
   * value bytes so reading one key costs one small I/O, not one whole frame.
   */
  private async readValue(v: Visible, readers: Map<number, SegFile>): Promise<Buffer | null> {
    if (v.valueOff < 0) return null;
    const sf = await this.readerFor(v.seg, readers);
    const value = await sf.readValueAt(v.pos, v.valueOff, v.len);
    if (!value) throw new ApiError(500, 'corrupt', `unreadable value in segment ${v.seg}@${v.pos}`);
    return value;
  }

  private async withReaders(fn: (readers: Map<number, SegFile>) => Promise<void>): Promise<void> {
    const readers = new Map<number, SegFile>();
    try {
      await fn(readers);
    } finally {
      await this.releaseReaders(readers);
    }
  }

  /**
   * Open (or reuse) a reader and pin the segment against deletion. A reader
   * that holds a file handle to a deleted file still works on POSIX, but the
   * pin also lets compaction know when it is safe to unlink.
   */
  private async releaseReaders(readers: Map<number, SegFile>): Promise<void> {
    for (const [id, r] of readers) {
      await r.close().catch(() => undefined);
      const seg = this.pinnedSegments.get(id);
      if (seg) {
        seg.pins = Math.max(0, seg.pins - 1);
        this.pinnedSegments.delete(id);
      }
    }
    readers.clear();
    await this.drainUnlinks();
  }

  private async drainUnlinks(): Promise<void> {
    for (const [, seg] of [...this.pinnedSegments]) {
      if (seg.pins === 0) this.pinnedSegments.delete(seg.id);
    }
    for (const name of [...this.pendingUnlink.keys()]) {
      const seg = [...this.pinnedSegments.values()].find((s) => s.name === name);
      if (seg && seg.pins > 0) continue;
      this.pendingUnlink.delete(name);
      await fs.rm(path.join(this.dir, name), { force: true });
    }
    if (this.pendingUnlink.size === 0) await fsyncDir(this.dir);
  }

  private async readerFor(id: number, readers: Map<number, SegFile>): Promise<SegFile> {
    const existing = readers.get(id);
    if (existing) return existing;
    const seg = this.segs.find((s) => s.id === id);
    if (!seg) throw new ApiError(500, 'internal', `segment ${id} is not live`);
    seg.pins++;
    this.pinnedSegments.set(id, seg);
    try {
      const opened = await SegFile.open(path.join(this.dir, seg.name));
      readers.set(id, opened);
      return opened;
    } catch (err) {
      seg.pins--;
      if (seg.pins === 0) this.pinnedSegments.delete(id);
      throw err;
    }
  }

  /** Read raw value bytes in [from,to) without the per-record tombstone checks. */
  async readRangeKeys(from: string, to: string | null): Promise<string[]> {
    const view: ViewSelector = { branch: MAINLINE, forkSeq: this.seq, headSeq: this.seq };
    const out: string[] = [];
    for (const v of this.index.scanView(from, to, view)) out.push(v.key);
    return out;
  }

  // ----------------------------------------------------------------- writes

  private run<T>(fn: () => Promise<T>): Promise<T> {
    const p = this.tail.then(fn, fn);
    this.tail = p.then(
      () => undefined,
      () => undefined,
    );
    return p;
  }

  async writeBatch(req: BatchRequest, branchName?: string): Promise<BatchAck> {
    return this.run(() => this.writeBatchNow(req, branchName));
  }

  private async writeBatchNow(req: BatchRequest, branchName?: string): Promise<BatchAck> {
    this.assertOpen();
    const target = branchName === undefined ? null : this.requireBranch(branchName);
    const branchId = target?.id ?? MAINLINE;
    const puts = req.put ?? [];
    const clears = req.clear ?? [];
    const dels = req.delete ?? [];
    if (puts.length + clears.length + dels.length === 0) {
      throw new ApiError(400, 'empty_batch', 'batch has no operations');
    }
    const seen = new Set<string>();
    const writeInputs: DataInput[] = [];
    for (const d of dels) {
      const key = validateKey(d);
      if (seen.has(key)) throw new ApiError(400, 'duplicate_key', `duplicate key in batch: ${key}`);
      seen.add(key);
      writeInputs.push({ key, seq: 0, branch: branchId, value: null });
    }
    for (const p of puts) {
      const key = validateKey(p.key);
      if (seen.has(key)) throw new ApiError(400, 'duplicate_key', `duplicate key in batch: ${key}`);
      seen.add(key);
      if (!Buffer.isBuffer(p.value)) throw new ApiError(400, 'bad_value', 'value must be a Buffer');
      writeInputs.push({ key, seq: 0, branch: branchId, value: p.value });
    }
    const ranges = clears.map((c) => validateRange(c.from, c.to));

    // Range clears expand into tombstones for exactly the keys visible in the
    // target view right now. In a branch that means the branch's own view: the
    // mainline history past the fork point, and other branches, are not seen.
    const view: ViewSelector = target
      ? { branch: target.id, forkSeq: target.forkSeq, headSeq: target.headSeq }
      : { branch: MAINLINE, forkSeq: this.seq, headSeq: this.seq };
    const tombKeys = new Set<string>();
    const scannedPerRange: number[] = [];
    for (const r of ranges) {
      const hit = this.index.scanView(r.from, r.to, view);
      scannedPerRange.push(hit.length);
      for (const v of hit) tombKeys.add(v.key);
    }
    const seqBase = this.seq;
    let nextSeq = seqBase;
    const clearInputs: DataInput[] = [];
    for (const k of tombKeys) clearInputs.push({ key: k, seq: 0, branch: branchId, value: null });
    for (const d of clearInputs) d.seq = ++nextSeq;
    for (const d of writeInputs) d.seq = ++nextSeq;
    const all = [...clearInputs, ...writeInputs];

    // Stable order for the frame: key, then seq (ascending; later ops win).
    all.sort((a, b) => compareKeyBytes(a.key, b.key) || a.seq - b.seq);

    const batchId = this.nextBatch;
    const encoded = encodeDataFrames(batchId, all, this.opts.maxFramePayload);
    let dataBytes = 0;
    for (const f of encoded.frames) dataBytes += f.payload.length;
    const meta: CommitMeta = {
      t: 'commit',
      b: batchId,
      seq: nextSeq,
      minSeq: all.length === 0 ? seqBase : seqBase + 1,
      rec: all.length,
      bytes: dataBytes,
    };
    const frames = [
      ...encoded.frames.map((f) => encodeFrame(KIND.DATA, f.payload)),
      encodeCommitFrame(meta),
    ];
    let total = 0;
    for (const f of frames) total += f.length;

    await this.appendBatch(frames, total, (positions) => {
      const segId = this.active!.id;
      // Publish to the index only after the batch is durable.
      for (let fi = 0; fi < encoded.frames.length; fi++) {
        const pos = positions[fi];
        for (const r of encoded.frames[fi].records) {
          // The version this record shadows within its own write view becomes
          // reclaimable unless some other retention view still observes it.
          const prev = this.index.visibleAtView(r.key, view);
          if (prev && !this.index.retained(prev.branch, prev.seq, r.seq)) {
            this.wasteEstimate += prev.len + 48;
          }
          this.index.insert(
            r.key,
            r.seq,
            r.branch,
            segId,
            pos,
            r.tombstone ? -1 : r.valueOff,
            r.valueLen,
            r.tombstone,
          );
        }
      }
      this.seq = nextSeq;
      this.nextBatch = batchId + 1;
      if (target) target.headSeq = nextSeq;
      this.maybeScheduleCompaction();
    });
    return {
      batch: batchId,
      seq: nextSeq,
      branch: branchId,
      put: puts.length,
      deleted: dels.length + scannedPerRange.reduce((n, c) => n + c, 0),
      bytes: total,
    };
  }

  /**
   * Append frames as one batch: write, fsync, then run `publish`, then persist
   * state. On failure the file is truncated back so the partial batch can never
   * be observed.
   */
  private async appendBatch(
    frames: Buffer[],
    total: number,
    publish: (positions: number[]) => void,
  ): Promise<void> {
    if (!this.activeFh || !this.active) throw new ApiError(500, 'internal', 'no active segment');
    if (this.active.len > HEADER_FRAME_SIZE && this.active.len + total > this.opts.segmentBytes) {
      await this.rotate();
    }
    const fh = this.activeFh;
    const base = this.active.len + this.pendingLen;
    const positions: number[] = [];
    let off = base;
    for (let i = 0; i < frames.length; i++) {
      const f = frames[i];
      const kind = f.readUInt8(0);
      if (kind === KIND.DATA) positions.push(off);
      off += f.length;
    }
    const buf = Buffer.concat(frames, total);
    this.pendingLen += total;
    let ok = false;
    try {
      const CHUNK = 1024 * 1024;
      for (let off = 0; off < buf.length; off += CHUNK) {
        const end = Math.min(off + CHUNK, buf.length);
        await writeAll(fh, buf.subarray(off, end), base + off);
        this.opts.onWriteProgress({ batchId: this.nextBatch, written: end, total: buf.length });
      }
      if (this.opts.fsync) await fh.sync();
      ok = true;
    } finally {
      if (!ok) {
        this.pendingLen -= total;
        await fh.truncate(base).catch(() => undefined);
      }
    }
    // Durable: publish, then commit the state.
    publish(positions);
    this.active.len = base + total;
    this.pendingLen = 0;
    this.active.totalBytes = this.active.len;
    try {
      await this.persistState();
    } catch (err) {
      // The data is durable but state.json still names the old length. On the
      // next recovery the batch would be replayed anyway because it is a valid
      // committed batch in a live segment, so no acknowledged data is lost.
      throw err;
    }
  }

  private async rotate(): Promise<void> {
    await this.createActive();
    await this.persistState();
  }

  // -------------------------------------------------------------- snapshots

  /**
   * Take a named snapshot. It is a retention point (a mainline sequence
   * number), recorded in state.json before returning. It stays readable for the
   * whole compaction. Branch and snapshot names share one namespace.
   */
  async snapshot(name: string): Promise<SnapshotInfo> {
    return this.run(async () => {
      this.assertOpen();
      validateName(name);
      if (this.snapshots.has(name)) throw new ApiError(409, 'exists', `snapshot already exists: ${name}`);
      if (this.branches.has(name)) throw new ApiError(409, 'exists', `a branch with that name already exists: ${name}`);
      const info: SnapshotMeta = { name, seq: this.seq, createdAt: Date.now() };
      this.snapshots.set(name, info);
      try {
        await this.persistState();
      } catch (err) {
        this.snapshots.delete(name);
        throw err;
      }
      return { name, seq: info.seq, createdAt: info.createdAt };
    });
  }

  async dropSnapshot(name: string): Promise<void> {
    await this.run(async () => {
      this.assertOpen();
      if (!this.snapshots.has(name)) throw new ApiError(404, 'no_snapshot', `snapshot not found: ${name}`);
      const saved = this.snapshots.get(name)!;
      this.snapshots.delete(name);
      try {
        await this.persistState();
      } catch (err) {
        this.snapshots.set(name, saved);
        throw err;
      }
    });
  }

  // ---------------------------------------------------------------- branches

  /**
   * Create a writable diagnostic branch from a named snapshot. The branch
   * forks at the snapshot's mainline sequence number; deleting the snapshot or
   * re-creating one with the same name never changes the fork point, so the
   * branch keeps its data independently of the snapshot's lifecycle.
   */
  async createBranch(name: string, snapshotName: string): Promise<BranchInfo> {
    return this.run(async () => {
      this.assertOpen();
      validateName(name);
      if (this.branches.has(name)) throw new ApiError(409, 'exists', `branch already exists: ${name}`);
      if (this.snapshots.has(name)) throw new ApiError(409, 'exists', `a snapshot with that name already exists: ${name}`);
      const snap = this.snapshotInfo(snapshotName);
      const meta: BranchMeta = {
        name,
        id: this.nextBranchId++,
        forkSeq: snap.seq,
        // A branch with no writes of its own reads exactly its fork view, so
        // its head starts at the fork point and advances with each write.
        headSeq: snap.seq,
        source: snap.name,
        createdAt: Date.now(),
      };
      this.branches.set(name, meta);
      try {
        await this.persistState();
      } catch (err) {
        this.branches.delete(name);
        this.nextBranchId--;
        throw err;
      }
      return { ...meta };
    });
  }

  /**
   * Drop a branch. Its records stop being retained; the space is reclaimed by
   * the next compaction. Mainline data and every other view are unaffected.
   */
  async dropBranch(name: string): Promise<void> {
    await this.run(async () => {
      this.assertOpen();
      if (!this.branches.has(name)) throw new ApiError(404, 'no_branch', `branch not found: ${name}`);
      const saved = this.branches.get(name)!;
      this.branches.delete(name);
      try {
        await this.persistState();
      } catch (err) {
        this.branches.set(name, saved);
        throw err;
      }
    });
  }

  /** Every retention view compaction must preserve. */
  private retentionViews(): ViewSelector[] {
    const views: ViewSelector[] = [{ branch: MAINLINE, forkSeq: this.seq, headSeq: this.seq }];
    for (const s of this.snapshots.values()) {
      views.push({ branch: MAINLINE, forkSeq: s.seq, headSeq: s.seq });
    }
    for (const b of this.branches.values()) {
      views.push({ branch: b.id, forkSeq: b.forkSeq, headSeq: b.headSeq });
    }
    return views;
  }

  // ------------------------------------------------------------- compaction
  //
  // Compaction has three phases so that writers never have to stop:
  //
  //   plan  (write lock)  Seal the active segment, build the retention views
  //                       (mainline, snapshots, branches), prune the in-memory
  //                       retention set to exactly the observable versions, and
  //                       freeze the survivor list. No values are read, so this
  //                       is fast. Sealing means the active segment stops
  //                       growing: the survivors in it can be copied without
  //                       racing appends.
  //   copy  (no lock)     Stream each survivor's value into fresh output
  //                       segments, preserving each record's branch id. Writes
  //                       from any branch continue into a new active segment.
  //   swap  (write lock)  Publish state.json naming the outputs plus the new
  //                       active segment, retarget the index, delete the old
  //                       files.
  //
  // Because all branches share one segment pool and records name their owning
  // branch, a single copy keeps each observable version exactly once: bytes the
  // mainline and a branch share are stored once, which is what bounds the
  // on-disk footprint.
  //
  // A crash before the swap leaves only unreferenced output files, which
  // recovery deletes. A crash after it leaves a complete output set. Either way
  // every acknowledged batch survives, because the active segment is carried
  // across the swap.

  /**
   * Background maintenance. Runs when invalidated bytes exceed
   * `compactThreshold` times the live size, which is the point where rewriting
   * is profitable. It uses the same `compact()` path, so it never blocks
   * clients.
   */
  private maybeScheduleCompaction(): void {
    if (!this.opts.autoCompact || this.closing) return;
    if (this.compacting || this.compactionScheduled) return;
    if (this.wasteEstimate < 1024 * 1024) return;
    const total = this.totalBytesOnDisk();
    const live = Math.max(1, total - this.wasteEstimate);
    if (this.wasteEstimate <= live * this.opts.compactThreshold) return;
    this.compactionScheduled = true;
    setImmediate(() => {
      this.compactionScheduled = false;
      if (this.closing || this.compacting) return;
      this.compact().catch(() => undefined);
    });
  }

  /** Bytes on disk that no retention view needs (an estimate, for stats). */
  garbageBytes(): number {
    return this.wasteEstimate;
  }

  async compact(): Promise<CompactionReport> {
    if (this.compacting) {
      await this.currentCompaction;
      return this.lastCompaction!;
    }
    this.compacting = true;
    const started = Date.now();
    const begun = this.beginCompaction(started);
    this.currentCompaction = begun.then(
      () => undefined,
      () => undefined,
    );
    try {
      return await begun;
    } finally {
      this.compacting = false;
      for (const w of this.idleWaiters.splice(0)) w();
    }
  }

  get isCompacting(): boolean {
    return this.compacting;
  }

  get compactionReport(): CompactionReport | null {
    return this.lastCompaction;
  }

  /** Resolves once no compaction is running. */
  async waitIdle(): Promise<void> {
    while (this.compacting) await new Promise<void>((r) => this.idleWaiters.push(r));
  }

  private async beginCompaction(started: number): Promise<CompactionReport> {
    const plan = await this.run(async () => {
      this.assertOpen();
      // Seal the active segment so its contents stop changing for the copy.
      const sealed = await this.sealActive();
      const views = this.retentionViews();
      const removed = this.index.prune(views);
      // Freeze only the sorted key list; each key's (small) version chain is
      // read when its turn comes in the copy phase.
      const keys = this.index.sortedKeys();
      const planSeq = this.seq;
      // Survivors all point at segments that existed before sealing. The fresh
      // active opened by sealing is intentionally excluded: writes that arrive
      // during the copy land in it and it is carried across the swap.
      const sources = this.segs
        .filter((s) => s.id !== sealed.id)
        .map((s) => ({ id: s.id, name: s.name, len: s.len }));
      const kept = this.index.countUpTo(planSeq).count;
      return {
        keys,
        planSeq,
        sources,
        sealedId: sealed.id,
        removed,
        kept,
        beforeBytes: sources.reduce((n, s) => n + s.len, 0),
        baseSeq: this.seq,
      };
    });

    const out: OutputSeg[] = [];
    try {
      await this.copySurvivors(plan.keys, plan.planSeq, plan.sources, out);
      return await this.run(() => this.swapCompaction(plan, out, started));
    } catch (err) {
      for (const o of out) await fs.rm(path.join(this.dir, o.name), { force: true });
      throw err;
    }
  }

  private async sealActive(): Promise<SegState> {
    // Make the current segment immutable and immediately open a fresh active
    // one, so writes that arrive during the copy never touch a source segment.
    await this.createActive();
    await this.persistState();
    return this.active!;
  }

  private async copySurvivors(
    keys: readonly string[],
    planSeq: number,
    sources: { id: number; name: string; len: number }[],
    out: OutputSeg[],
  ): Promise<void> {
    const frameTarget = Math.min(this.opts.maxFramePayload, 1024 * 1024);
    const segTarget = this.opts.segmentBytes;
    const readers = new Map<number, SegFile>();
    const reader = async (id: number): Promise<SegFile | null> => {
      const existing = readers.get(id);
      if (existing) return existing;
      const src = sources.find((s) => s.id === id);
      if (!src) return null;
      const opened = await SegFile.open(path.join(this.dir, src.name));
      readers.set(id, opened);
      return opened;
    };

    let fh: fs.FileHandle | null = null;
    let outId = 0;
    let outName = '';
    let outLen = 0;
    let frame: DataInput[] = [];
    let frameBytes = 0;
    let segMinSeq = 0;
    let segMaxSeq = 0;
    let segRecs = 0;

    const openOut = async () => {
      outId = this.nextSegId++;
      outName = segName(outId);
      fh = await fs.open(path.join(this.dir, outName), 'wx');
      outLen = await writeSegmentHeader(fh);
      frame = [];
      frameBytes = 0;
      segMinSeq = 0;
      segMaxSeq = 0;
      segRecs = 0;
    };
    const flushFrame = async () => {
      if (frame.length === 0) return;
      const enc = encodeDataFrames(0, frame, frameTarget);
      const bufs: Buffer[] = [];
      let pos = outLen;
      for (const ef of enc.frames) {
        const fbytes = encodeFrame(KIND.DATA, ef.payload);
        bufs.push(fbytes);
        pos += fbytes.length;
      }
      await writeAll(fh!, Buffer.concat(bufs), outLen);
      outLen = pos;
      frame = [];
      frameBytes = 0;
    };
    const closeOut = async () => {
      const handle = fh;
      if (handle === null) return;
      await flushFrame();
      if (segRecs > 0) {
        // Rewrites are batch 0; the commit frame still records the sequence
        // range so recovery can reconstruct the clock without state.json.
        const meta: CommitMeta = {
          t: 'commit',
          b: 0,
          seq: segMaxSeq,
          minSeq: segMinSeq,
          rec: segRecs,
          bytes: outLen - HEADER_FRAME_SIZE,
        };
        const cf = encodeCommitFrame(meta);
        await writeAll(handle, cf, outLen);
        outLen += cf.length;
      }
      fh = null;
      await handle.sync();
      await handle.close();
      out.push({
        id: outId,
        name: outName,
        len: outLen,
        seg: {
          id: outId,
          name: outName,
          len: outLen,
          order: out.length,
          liveBytes: 0,
          totalBytes: outLen,
          compacted: true,
          pins: 0,
        },
      });
    };

    let copied = 0;
    let totalCopy = 0;
    for (const key of keys) {
      for (const v of this.index.versionsUpTo(key, planSeq)) if (!v.tomb) totalCopy += v.len;
    }
    let lastReport = 0;
    const reportEvery = Math.max(Math.floor(totalCopy / 16), 256 * 1024);
    try {
      await openOut();
      const visit = async (
        key: string,
        version: { seq: number; branch: number; seg: number; pos: number; valueOff: number; len: number; tomb: boolean },
      ): Promise<void> => {
        let value: Buffer | null = null;
        if (!version.tomb) {
          const r = await reader(version.seg);
          if (!r) throw new ApiError(500, 'internal', `missing source segment ${version.seg}`);
          value = await r.readValueAt(version.pos, version.valueOff, version.len);
          if (!value) {
            throw new ApiError(500, 'corrupt', `unreadable value in ${version.seg}@${version.pos}`);
          }
        }
        const sz = RECORD_HEADER + Buffer.byteLength(key) + (value?.length ?? 0);
        if (frameBytes > 0 && frameBytes + sz > frameTarget) await flushFrame();
        if (
          outLen + DATA_PREFIX_MAX + FRAME_OVERHEAD + frameBytes + sz > segTarget &&
          outLen > HEADER_FRAME_SIZE
        ) {
          await closeOut();
          await openOut();
        }
        frame.push({ key, seq: version.seq, branch: version.branch, value });
        frameBytes += sz;
        copied += value?.length ?? 0;
        if (copied - lastReport >= reportEvery) {
          lastReport = copied;
          this.opts.onCopyProgress(copied, totalCopy);
        }
        segRecs++;
        if (segMinSeq === 0 || version.seq < segMinSeq) segMinSeq = version.seq;
        if (version.seq > segMaxSeq) segMaxSeq = version.seq;
      };
      for (const key of keys) {
        for (const version of this.index.versionsUpTo(key, planSeq)) {
          await visit(key, version);
        }
      }
      await closeOut();
    } finally {
      for (const r of readers.values()) await r.close().catch(() => undefined);
      await closeQuietly(fh);
    }
  }

  private async swapCompaction(
    plan: {
      keys: readonly string[];
      planSeq: number;
      sources: { id: number; name: string; len: number }[];
      removed: number;
      kept: number;
      beforeBytes: number;
      baseSeq: number;
      sealedId: number;
    },
    out: OutputSeg[],
    started: number,
  ): Promise<CompactionReport> {
    this.assertOpen();
    if (this.segs.length <= 1 && this.active!.len === HEADER_FRAME_SIZE) {
      // Only the empty sealed tail exists; nothing to reclaim.
      for (const o of out) await fs.rm(path.join(this.dir, o.name), { force: true });
      const report: CompactionReport = {
        segments: { from: [], to: this.segs.map((s) => s.name) },
        beforeBytes: plan.beforeBytes,
        afterBytes: this.totalBytesOnDisk(),
        keptVersions: plan.kept,
        droppedVersions: plan.removed,
        elapsedMs: Date.now() - started,
      };
      this.lastCompaction = report;
      return report;
    }

    // plan.sources are the segments that existed when the survivor list was
    // frozen. Anything the writers created since then (including rotations of
    // the sealed active segment) holds committed batches that are not in the
    // survivor list, so it must be carried across the swap untouched.
    const oldSegs = this.segs;
    const survivorSources = new Set(plan.sources.map((s) => s.id));
    // Segments to carry over verbatim: the active segment opened by sealing,
    // plus anything writers created (including rotations) during the copy.
    const carry = oldSegs.filter((s) => !survivorSources.has(s.id));
    const writerCreated = carry.filter((s) => s.id !== plan.sealedId);
    const newSegs: SegState[] = out.map((o, i) => ({ ...o.seg, order: i }));
    for (const c of carry) newSegs.push({ ...c, order: newSegs.length });

    const prevActive = this.active;
    const prevFh = this.activeFh;
    const prevPending = this.pendingLen;

    let newActive: SegState;
    let openHandle: fs.FileHandle | null = null;
    if (writerCreated.length > 0) {
      // Writers rotated the tail during the copy. Keep their newest segment
      // (and its handle) active; nothing else changes.
      newActive = newSegs[newSegs.length - 1];
    } else {
      // No writer touched the tail: the newest output becomes active.
      newActive = newSegs[out.length - 1];
      openHandle = await fs.open(path.join(this.dir, newActive.name), 'r+');
    }

    this.segs = newSegs;
    this.active = newActive;
    this.activeFh = openHandle ?? prevFh;
    if (openHandle) this.pendingLen = 0;
    try {
      await this.persistState();
    } catch (err) {
      if (openHandle) await openHandle.close().catch(() => undefined);
      this.segs = oldSegs;
      this.active = prevActive;
      this.activeFh = prevFh;
      this.pendingLen = prevPending;
      throw err;
    }
    if (openHandle && prevFh) await prevFh.close().catch(() => undefined);

    // Retarget the index by streaming the new segments' record headers. This
    // costs one pass of small reads but no per-version memory, which matters
    // for the crash-recovery RSS budget.
    for (const o of out) await this.retargetSegment(o.seg);
    this.recountSegments();

    // Segments no longer referenced by state are removed now if no reader is
    // using them; otherwise they are unlinked as soon as the last read ends.
    // A crash in between leaves unreferenced files that recovery deletes.
    const pending: string[] = [];
    for (const s of oldSegs) {
      if (this.segs.some((n) => n.name === s.name)) continue;
      if (s.pins > 0) {
        pending.push(s.name);
        this.pendingUnlink.add(s.name);
        this.pinnedSegments.set(s.id, s);
      } else {
        await fs.rm(path.join(this.dir, s.name), { force: true });
      }
    }
    if (pending.length === 0) await fsyncDir(this.dir);
    this.recountSegments();

    const report: CompactionReport = {
      segments: { from: oldSegs.map((s) => s.name), to: this.segs.map((s) => s.name) },
      beforeBytes: plan.beforeBytes,
      afterBytes: this.totalBytesOnDisk(),
      keptVersions: plan.kept,
      droppedVersions: plan.removed,
      elapsedMs: Date.now() - started,
    };
    this.wasteEstimate = 0;
    this.lastCompaction = report;
    return report;
  }

  /** Point live versions at their copies inside a compaction output segment. */
  private async retargetSegment(seg: SegState): Promise<void> {
    if (seg.len <= HEADER_FRAME_SIZE) return;
    const sf = await SegFile.open(path.join(this.dir, seg.name));
    try {
      let pos = HEADER_FRAME_SIZE;
      while (pos + FRAME_OVERHEAD <= seg.len) {
        const batch = await readBatch(sf, pos, seg.len);
        if (!batch) break;
        for (const dp of batch.dataPos) {
          const cursor = await FrameCursor.open(sf, dp);
          if (!cursor) return;
          for (;;) {
            const r = await cursor.next();
            if (!r) break;
            this.index.relocate(r.key, r.seq, r.branch, seg.id, dp, r.tombstone ? -1 : r.valueOff, r.valueLen);
          }
        }
        pos = batch.end;
      }
    } finally {
      await sf.close();
    }
  }

  totalBytesOnDisk(): number {
    let n = 0;
    for (const s of this.segs) n += s.len;
    return n;
  }

  async close(): Promise<void> {
    await this.run(async () => {
      if (this.closed) return;
      this.closed = true;
      this.closing = true;
      if (this.activeFh) {
        await this.activeFh.sync().catch(() => undefined);
        await this.activeFh.close().catch(() => undefined);
        this.activeFh = null;
      }
    });
  }
}
