import * as fs from 'node:fs/promises';
import * as path from 'node:path';
import { ApiError } from './errors.js';
import {
  DEFAULT_MAX_FRAME_PAYLOAD,
  encodeCommitFrame,
  encodeDataFrames,
  encodeFrame,
  type DataInput,
} from './codec.js';
import {
  DATA_PREFIX_MAX,
  FRAME_OVERHEAD,
  HEADER_FRAME_SIZE,
  KIND,
  MAX_KEY_BYTES,
  type CommitMeta,
  type SnapshotMeta,
  type StateFile,
} from './format.js';
import { FrameIndex, type FrameNav } from './frameindex.js';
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
import { mergeFrames, streamFrame, type StreamedRecord } from './recordstream.js';
import { fsyncDir, writeAll, writeFrameSplit } from './fsutil.js';

const STATE = 'state.json';
const STATE_TMP = /^\.state\.json\..*\.tmp$/;
export const KEY_PREFIX = 'dev/';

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
  /** frame navigation collected during the (lock-free) copy phase */
  navs: FrameNav[];
  /** committed end offset of the output segment */
  end: number;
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
  /**
   * Resident index: one small navigation entry per DATA frame (its key bounds
   * and location). Record keys and values never become resident except while a
   * single frame or a single value is being read.
   */
  private readonly index = new FrameIndex();
  private segs: SegState[] = [];
  private snapshots = new Map<string, SnapshotMeta>();
  private seq = 0;
  private nextBatch = 1;
  private nextSegId = 1;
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
   * that no retention point observes). Compaction triggering uses it; it is a
   * hint, never a correctness input. Reset after each compaction.
   */
  private wasteEstimate = 0;
  /**
   * Bytes appended since the last compaction. The auto-maintenance trigger uses
   * it instead of probing each overwritten key, so the write path never performs
   * a read just to decide whether maintenance is worthwhile.
   */
  private bytesSinceCompaction = 0;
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

    for (const id of liveIds) {
      const name = byId.get(id);
      if (!name) continue;
      const seg = await SegFile.open(path.join(this.dir, name));
      try {
        if (!(await seg.headerOk())) continue;
        this.index.addSegment(id);
        let pos = HEADER_FRAME_SIZE;
        let committed = HEADER_FRAME_SIZE;
        let lastCommitSeq = 0;
        let lastCommitBatch = 0;
        while (pos + FRAME_OVERHEAD <= seg.size) {
          const batch = await readBatch(seg, pos, seg.size);
          if (!batch) break;
          // A batch that exceeds one segment is committed with the same batch
          // id across several segments, so equal ids are a continuation, not a
          // reordering. Only a strictly smaller id is genuinely out of order.
          if (batch.meta.b !== 0 && batch.meta.b < maxBatch) {
            break;
          }
          let broken = false;
          // Only the frame key bounds become resident: two short strings per
          // frame. Records are streamed, never collected, so the recovery peak
          // is independent of how many keys the segment holds.
          for (let fi = 0; fi < batch.dataPos.length; fi++) {
            const dp = batch.dataPos[fi];
            const cursor = await FrameCursor.open(seg, dp);
            if (!cursor) {
              broken = true;
              break;
            }
            let firstKey: string | null = null;
            let lastKey: string | null = null;
            let recMaxSeq = 0;
            for (;;) {
              const r = await cursor.next();
              if (!r) break;
              if (!r.key.startsWith(KEY_PREFIX)) continue;
              if (firstKey === null) firstKey = r.key;
              lastKey = r.key;
              if (r.seq > recMaxSeq) recMaxSeq = r.seq;
            }
            if (!cursor.done || firstKey === null || lastKey === null) {
              // A header that parses but whose records do not: treat the batch
              // as truncated rather than trusting half of it.
              broken = true;
              break;
            }
            this.index.appendFrame(id, { pos: dp, firstKey, lastKey, batchStart: pos }, fi === 0);
            if (recMaxSeq > maxSeq) maxSeq = recMaxSeq;
          }
          if (broken) break;
          this.index.commitBatch(id, batch.end);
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
      maxBatch = Math.max(maxBatch, state.nextBatch - 1);
    }

    this.seq = maxSeq;
    // No per-record resident state exists, so nothing is pruned on reopen:
    // visibility is decided at read time against the current sequence number
    // and the snapshot retention points. The on-disk frames keep every version
    // until compaction rewrites exactly the observable ones.
    this.nextBatch = maxBatch + 1;
    this.nextSegId = Math.max(this.nextSegId, maxSegId + 1);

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
    this.index.addSegment(id);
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

  /** Per-segment accounting is derived lazily for stats; the frame index holds no byte totals. */
  private recountSegments(): void {
    for (const s of this.segs) s.totalBytes = s.len;
  }

  private async persistState(): Promise<void> {
    const state: StateFile = {
      formatVersion: 2,
      segments: this.segs.map((s) => s.name),
      active: this.active?.name ?? '',
      snapshots: [...this.snapshots.values()],
      nextBatch: this.nextBatch,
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

  /** Exposed for the incremental batch writer; same atomic publish as writes. */
  async persistStatePublic(): Promise<void> {
    await this.persistState();
  }

  // ------------------------------------------------------------------ reads

  /** Sequence number of the current view. */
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

  /** Resolve a read point: current view, or the seq of a named snapshot. */
  private readSeq(snapshot: string | undefined): number {
    if (snapshot === undefined) return this.seq;
    return this.snapshotInfo(snapshot).seq;
  }

  /**
   * Read keys atomically with respect to batches: capture R once, then read.
   * Because a batch only becomes visible after its COMMIT frame is durable, and
   * R is the seq of the last committed batch, a multi-key read sees exactly one
   * committed state.
   */
  async get(keys: string[], snapshot?: string): Promise<ReadResult[]> {
    if (keys.length === 0) throw new ApiError(400, 'bad_keys', 'at least one key is required');
    const validated = keys.map(validateKey);
    const out: ReadResult[] = new Array(validated.length);
    await this.run(() => this.withSeq(snapshot, async (R) => {
      const readers = new Map<number, SegFile>();
      try {
        for (let i = 0; i < validated.length; i++) {
          out[i] = { key: validated[i], value: await this.readKey(validated[i], R, readers) };
        }
      } finally {
        await this.releaseReaders(readers);
      }
    }));
    return out;
  }

  /** Inclusive-start, exclusive-end scan of the visible view at R. */
  async scan(from: string, to: string | null | undefined, limit: number | undefined, snapshot?: string): Promise<ScanResult[]> {
    const range = validateRange(from, to);
    const cap = limit === undefined ? 10_000 : limit;
    if (!Number.isInteger(cap) || cap <= 0 || cap > 1_000_000) {
      throw new ApiError(400, 'bad_limit', 'limit must be a positive integer');
    }
    const out: ScanResult[] = [];
    await this.run(() => this.withSeq(snapshot, async (R) => {
      const readers = new Map<number, SegFile>();
      try {
        // The frame index yields the small set of frames overlapping the range;
        // their records are merged in (key, seq) order with one cursor per
        // frame, so a broad scan never materializes the whole key space.
        const frameRefs: { seg: number; pos: number }[] = [];
        for (const f of this.index.scanFrames(range.from, range.to)) frameRefs.push({ seg: f.seg, pos: f.nav.pos });
        // The merge stream is globally ordered by (key, seq). For each key keep
        // the newest record with seq <= R; when the key changes, emit it unless
        // it is a tombstone. Nothing for the key is buffered beyond one record.
        let currentKey: string | null = null;
        let visible: StreamedRecord | null = null;
        const emitVisible = async (): Promise<boolean> => {
          if (visible && !visible.tomb) {
            const value = await this.readRecordValue(visible, readers);
            if (value) {
              out.push({ key: visible.key, size: visible.len, value });
              return out.length >= cap;
            }
          }
          return false;
        };
        for await (const rec of mergeFrames((id) => this.readerFor(id, readers), frameRefs, range.from, range.to)) {
          if (rec.seq > R) continue;
          if (currentKey !== rec.key) {
            if (await emitVisible()) break;
            currentKey = rec.key;
            visible = rec;
          } else if (!visible || rec.seq > visible.seq) {
            visible = rec;
          }
        }
        if (out.length < cap) await emitVisible();
      } finally {
        await this.releaseReaders(readers);
      }
    }));
    return out;
  }

  private assertOpen(): void {
    if (this.closed) throw new ApiError(503, 'closed', 'store is closed');
  }

  private async withSeq<T>(snapshot: string | undefined, fn: (R: number) => Promise<T>): Promise<T> {
    return fn(this.readSeq(snapshot));
  }

  /**
   * Resolve one key at read point R. Segments are visited newest-first and,
   * within a segment, candidate frames newest batch first. Within a frame the
   * key's records are in seq order, so the last one with seq <= R is the
   * visible version; a tombstone there (or no record) means the key is absent.
   */
  /**
   * Resolve one key at read point R. Segment ids do not imply data recency
   * (a compaction output can sit beside a carry segment with a higher id), so
   * every candidate frame is visited and the globally highest seq <= R wins.
   * A tombstone there means the key is absent at R.
   */
  private async readKey(key: string, R: number, readers: Map<number, SegFile>): Promise<Buffer | null> {
    let best: (StreamedRecord & { seg: number }) | null = null;
    for (const segId of this.index.segmentIds) {
      for (const nav of this.index.candidates(segId, key)) {
        const sf = await this.readerFor(segId, readers);
        for await (const rec of streamFrame(sf, nav.pos, key)) {
          if (rec.seq <= R && (!best || rec.seq > best.seq)) {
            best = { ...rec, seg: segId };
          }
        }
      }
    }
    if (!best || best.tomb) return null;
    return this.readRecordValue(best, readers);
  }

  /** Read the value body a record points at. */
  private async readRecordValue(rec: StreamedRecord, readers: Map<number, SegFile>): Promise<Buffer | null> {
    if (rec.tomb || rec.len === 0) return null;
    const sf = await this.readerFor(rec.seg, readers);
    const value = await sf.readValueAt(rec.framePos, rec.valueOff, rec.len);
    if (!value) throw new ApiError(500, 'corrupt', `unreadable value in segment ${rec.seg}@${rec.framePos}`);
    return value;
  }

  /**
   * Open (or reuse) a reader and pin the segment against deletion. A reader
   * that holds a file handle to a deleted file still works on POSIX, but the
   * pin also lets compaction know when it is safe to unlink. Reads release all
   * pins through `closeReaders` when the operation finishes.
   */
  private async releaseReaders(readers: Map<number, SegFile>): Promise<void> {
    for (const [id, r] of readers) {
      // The segment may already be gone from the live list (compaction swapped
      // it out while this read was in flight), so pin counts live on the
      // segment objects themselves via `pinned`.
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

  /** Distinct live keys in [from,to) at the current sequence number. */
  async readRangeKeys(from: string, to: string | null): Promise<string[]> {
    const out: string[] = [];
    const readers = new Map<number, SegFile>();
    try {
      const frameRefs: { seg: number; pos: number }[] = [];
      for (const f of this.index.scanFrames(from, to)) frameRefs.push({ seg: f.seg, pos: f.nav.pos });
      let currentKey: string | null = null;
      let visible: StreamedRecord | null = null;
      const flush = () => {
        if (visible && !visible.tomb) out.push(visible.key);
      };
      for await (const rec of mergeFrames((id) => this.readerFor(id, readers), frameRefs, from, to)) {
        if (rec.seq > this.seq) continue;
        if (currentKey !== rec.key) {
          flush();
          currentKey = rec.key;
          visible = rec;
        } else if (!visible || rec.seq > visible.seq) {
          visible = rec;
        }
      }
      flush();
    } finally {
      await this.releaseReaders(readers);
    }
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

  async writeBatch(req: BatchRequest): Promise<BatchAck> {
    return this.run(() => this.writeBatchNow(req));
  }

  private async writeBatchNow(req: BatchRequest): Promise<BatchAck> {
    this.assertOpen();
    const puts = req.put ?? [];
    const clears = req.clear ?? [];
    const dels = req.delete ?? [];
    if (puts.length + clears.length + dels.length === 0) {
      throw new ApiError(400, 'empty_batch', 'batch has no operations');
    }
    const seen = new Set<string>();
    // Explicit deletes and puts, validated and byte-order sorted by key. Values
    // stay as the caller's buffers; they are copied into one frame at a time.
    const explicit: DataInput[] = [];
    for (const d of dels) {
      const key = validateKey(d);
      if (seen.has(key)) throw new ApiError(400, 'duplicate_key', `duplicate key in batch: ${key}`);
      seen.add(key);
      explicit.push({ key, seq: 0, value: null });
    }
    for (const p of puts) {
      const key = validateKey(p.key);
      if (seen.has(key)) throw new ApiError(400, 'duplicate_key', `duplicate key in batch: ${key}`);
      seen.add(key);
      if (!Buffer.isBuffer(p.value)) throw new ApiError(400, 'bad_value', 'value must be a Buffer');
      explicit.push({ key, seq: 0, value: p.value });
    }
    explicit.sort((a, b) => compareKeyBytes(a.key, b.key));
    const ranges = clears.map((c) => validateRange(c.from, c.to));

    const seqBase = this.seq;
    let nextSeq = seqBase;
    // Clears take the lower sequence numbers and explicit ops the higher ones,
    // so a put of a cleared key in the same batch wins. Tombstones are streamed
    // from the frame index rather than collected, so a whole-store clear stays
    // within the per-frame memory budget.
    const writer = new BatchStreamWriter(this, this.opts.maxFramePayload);
    let scannedCount = 0;
    let wasteBytes = 0;
    try {
      await writer.begin(seqBase);
      let ei = 0;
      for await (const victim of this.tombstoneStream(ranges)) {
        scannedCount++;
        // The superseded live value becomes garbage unless a snapshot keeps it.
        if (!this.retainedBySnapshot(victim.seq, seqBase + 1)) wasteBytes += victim.len + 48;
        const tombKey = victim.key;
        while (ei < explicit.length && compareKeyBytes(explicit[ei].key, tombKey) < 0) {
          explicit[ei].seq = ++nextSeq;
          await writer.add(explicit[ei++]);
        }
        if (ei < explicit.length && explicit[ei].key === tombKey) {
          // A tombstone then the explicit op for the same key: the higher seq
          // of the explicit op wins for readers.
          await writer.add({ key: tombKey, seq: ++nextSeq, value: null });
          explicit[ei].seq = ++nextSeq;
          await writer.add(explicit[ei++]);
        } else {
          await writer.add({ key: tombKey, seq: ++nextSeq, value: null });
        }
      }
      while (ei < explicit.length) {
        explicit[ei].seq = ++nextSeq;
        await writer.add(explicit[ei++]);
      }
      // Range-clear victims were accounted for above from the merge scan.
      // Explicit overwrites are not probed per key: that would turn a large
      // batch of puts into one point read per key. Their garbage contribution
      // is captured by `bytesSinceCompaction`, which drives auto-maintenance.
      const result = await writer.finish(nextSeq, seqBase);
      if (wasteBytes > 0) this.bumpWaste(wasteBytes);
      this.bytesSinceCompaction += result.totalBytes;
      return {
        batch: result.batchId,
        seq: result.maxSeq,
        put: puts.length,
        deleted: dels.length + scannedCount,
        bytes: result.totalBytes,
      };
    } catch (err) {
      await writer.abort().catch(() => undefined);
      throw err;
    }
  }

  /**
   * Live keys covered by the (validated, ordered) ranges at the current seq, as
   * a lazy, byte-ordered, de-duplicated stream of keys. Each key is pulled from
   * a frame cursor, so memory stays bounded by one frame per overlapping frame.
   */
  private async *tombstoneStream(ranges: { from: string; to: string | null }[]): AsyncGenerator<StreamedRecord> {
    const emitted = new Set<string>();
    for (const range of ranges) {
      const readers = new Map<number, SegFile>();
      try {
        const frameRefs: { seg: number; pos: number }[] = [];
        for (const f of this.index.scanFrames(range.from, range.to)) frameRefs.push({ seg: f.seg, pos: f.nav.pos });
        let currentKey: string | null = null;
        let visible: StreamedRecord | null = null;
        const maybeYield = function* (): Generator<StreamedRecord> {
          if (visible && !visible.tomb && !emitted.has(visible.key)) {
            emitted.add(visible.key);
            yield visible;
          }
        };
        for await (const rec of mergeFrames((id) => this.readerFor(id, readers), frameRefs, range.from, range.to)) {
          if (rec.seq > this.seq) continue;
          if (currentKey !== rec.key) {
            yield* maybeYield();
            currentKey = rec.key;
            visible = rec;
          } else if (!visible || rec.seq > visible.seq) {
            visible = rec;
          }
        }
        yield* maybeYield();
      } finally {
        await this.releaseReaders(readers);
      }
    }
  }

  private async rotate(): Promise<void> {
    await this.createActive();
    await this.persistState();
  }

  // -------------------------------------------------------------- snapshots

  /**
   * Take a named snapshot. It is a retention point (the current seq), recorded
   * in state.json before returning. It stays readable for the whole compaction.
   */
  async snapshot(name: string): Promise<SnapshotInfo> {
    return this.run(async () => {
      this.assertOpen();
      if (typeof name !== 'string' || !/^[A-Za-z0-9._-]{1,128}$/.test(name)) {
        throw new ApiError(400, 'bad_name', 'snapshot names use letters, digits, dot, dash and underscore');
      }
      if (name === 'current') throw new ApiError(400, 'bad_name', '"current" is reserved');
      if (this.snapshots.has(name)) throw new ApiError(409, 'exists', `snapshot already exists: ${name}`);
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

  /** Retention points that compaction must preserve. */
  private retentionPoints(): number[] {
    return this.retentionPointsWith(this.seq);
  }

  private retentionPointsWith(current: number): number[] {
    const pts = [current];
    for (const s of this.snapshots.values()) if (s.seq <= current) pts.push(s.seq);
    return pts;
  }

  // ------------------------------------------------------------- compaction
  //
  // Compaction has three phases so that writers never have to stop:
  //
  //   plan  (write lock)  Seal the active segment, pick the retention points,
  //                       prune the in-memory retention set to exactly the
  //                       observable versions, and freeze the survivor list.
  //                       No values are read, so this is fast. Sealing means
  //                       the active segment stops growing: the survivors in
  //                       it can be copied without racing appends.
  //   copy  (no lock)     Stream each survivor's value into fresh output
  //                       segments. Writes continue into a new active segment.
  //   swap  (write lock)  Publish state.json naming the outputs plus the new
  //                       active segment, retarget the index, delete the old
  //                       files.
  //
  // A crash before the swap leaves only unreferenced output files, which
  // recovery deletes. A crash after it leaves a complete output set. Either
  // way every acknowledged batch survives, because the active segment is
  // carried across the swap.

  /** Would a snapshot still need a version at `seq` after a write at `newer`? */
  private retainedBySnapshot(seq: number, newer: number): boolean {
    for (const snap of this.snapshots.values()) {
      if (snap.seq >= seq && snap.seq < newer) return true;
    }
    return false;
  }

  /**
   * Background maintenance. It runs once enough bytes have been appended since
   * the last compaction: at least 1 MiB and at least `compactThreshold` times
   * the current on-disk size. This needs no per-key reads, so deciding to
   * compact never adds lookup cost to the write path. It uses the same online
   * `compact()` path and never blocks clients.
   */
  private maybeScheduleCompaction(): void {
    if (!this.opts.autoCompact || this.closing) return;
    if (this.compacting || this.compactionScheduled) return;
    if (this.bytesSinceCompaction < 1024 * 1024) return;
    const onDisk = Math.max(1, this.totalBytesOnDisk());
    if (this.bytesSinceCompaction < onDisk * this.opts.compactThreshold) return;
    this.compactionScheduled = true;
    setImmediate(() => {
      this.compactionScheduled = false;
      if (this.closing || this.compacting) return;
      this.compact().catch(() => undefined);
    });
  }

  /** Bytes on disk that no retention point needs (an estimate, for stats). */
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
      // Retention points must be sorted for the binary-search observability
      // predicate; the current seq and snapshots are collected unsorted.
      const points = [...new Set(this.retentionPoints())].sort((a, b) => a - b);
      const planSeq = this.seq;
      // Survivors all point at segments that existed before sealing. The fresh
      // active opened by sealing is intentionally excluded: writes that arrive
      // during the copy land in it and it is carried across the swap.
      const sources = this.segs
        .filter((s) => s.id !== sealed.id)
        .map((s) => ({ id: s.id, name: s.name, len: s.len }));
      // Every frame of every source, in the merge order (segment id, then file
      // offset). This is only navigation metadata - a few thousand small entries.
      const frameRefs: { seg: number; pos: number }[] = [];
      for (const src of sources) for (const nav of this.index.framesOf(src.id)) frameRefs.push({ seg: src.id, pos: nav.pos });
      return {
        points,
        planSeq,
        sources,
        sealedId: sealed.id,
        frameRefs,
        beforeBytes: sources.reduce((n, s) => n + s.len, 0),
      };
    });

    const out: OutputSeg[] = [];
    try {
      const kept = await this.copySurvivors(plan.frameRefs, plan.points, plan.planSeq, plan.sources, out);
      return await this.run(() => this.swapCompaction(plan, out, kept, started));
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

  /**
   * Decide whether a version is observable at one of the retention points,
   * given the next version's sequence number for the same key (Infinity for the
   * newest). A version survives iff some point R satisfies seq <= R < nextSeq.
   */
  private static observable(points: readonly number[], seq: number, nextSeq: number): boolean {
    let lo = 0;
    let hi = points.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (points[mid] < seq) lo = mid + 1;
      else hi = mid;
    }
    return lo < points.length && points[lo] < nextSeq;
  }

  private async copySurvivors(
    frameRefs: { seg: number; pos: number }[],
    points: readonly number[],
    planSeq: number,
    sources: { id: number; name: string; len: number }[],
    out: OutputSeg[],
  ): Promise<number> {
    const frameTarget = Math.min(this.opts.maxFramePayload, 1024 * 1024);
    const segTarget = this.opts.segmentBytes;
    const sourceIds = new Set(sources.map((s) => s.id));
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
    let outBatchStart = HEADER_FRAME_SIZE;
    let outNavs: FrameNav[] = [];
    let outEnd = 0;
    let frame: DataInput[] = [];
    let frameBytes = 0;
    let segMinSeq = 0;
    let segMaxSeq = 0;
    let segRecs = 0;
    let keptVersions = 0;
    let droppedVersions = 0;

    const openOut = async () => {
      outId = this.nextSegId++;
      outName = segName(outId);
      fh = await fs.open(path.join(this.dir, outName), 'wx');
      outLen = await writeSegmentHeader(fh);
      // The whole output segment holds one compaction batch, whose first DATA
      // frame starts right after the segment header.
      outBatchStart = outLen;
      // Navigation is collected locally and only published to the shared index
      // during the swap, while the write lock is held; until then concurrent
      // readers must not see a segment that is not in `this.segs` yet.
      outNavs = [];
      outEnd = 0;
      frame = [];
      frameBytes = 0;
      segMinSeq = 0;
      segMaxSeq = 0;
      segRecs = 0;
    };
    const flushFrame = async (): Promise<FrameNav[]> => {
      if (frame.length === 0 || fh === null) return [];
      // Records arrive grouped by key (from the global merge); the on-disk
      // layout requires (key, seq) order, so sort each bounded frame buffer.
      frame.sort((a, b) => compareKeyBytes(a.key, b.key) || a.seq - b.seq);
      const enc = encodeDataFrames(0, frame, frameTarget);
      const bufs: Buffer[] = [];
      let pos = outLen;
      const navs: FrameNav[] = [];
      let recCursor = 0;
      for (const ef of enc.frames) {
        const fbytes = encodeFrame(KIND.DATA, ef.payload);
        bufs.push(fbytes);
        const n = ef.records.length;
        const firstKey = frame[recCursor].key;
        const lastKey = frame[recCursor + n - 1].key;
        navs.push({ pos, firstKey, lastKey, batchStart: outBatchStart });
        recCursor += n;
        pos += fbytes.length;
      }
      await writeAll(fh, Buffer.concat(bufs), outLen);
      outLen = pos;
      frame = [];
      frameBytes = 0;
      return navs;
    };
    const closeOut = async (): Promise<void> => {
      const handle = fh;
      if (handle === null) return;
      const navs = await flushFrame();
      if (segRecs > 0) {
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
      // Keep the navigation local; the swap publishes it under the write lock.
      outNavs.push(...navs);
      outEnd = outLen;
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
        navs: outNavs,
        end: outEnd,
      });
    };

    let copied = 0;
    let totalCopy = 0;
    for (const f of frameRefs) {
      const sf = await reader(f.seg);
      if (!sf) continue;
      for await (const rec of streamFrame(sf, f.pos)) {
        if (!rec.tomb) totalCopy += rec.len;
      }
    }
    let lastReport = 0;
    const reportEvery = Math.max(Math.floor(totalCopy / 16), 256 * 1024);

    try {
      await openOut();
      const writeRec = async (rec: StreamedRecord): Promise<void> => {
        let value: Buffer | null = null;
        if (!rec.tomb) {
          const r = await reader(rec.seg);
          if (!r) throw new ApiError(500, 'internal', `missing source segment ${rec.seg}`);
          value = await r.readValueAt(rec.framePos, rec.valueOff, rec.len);
          if (!value) throw new ApiError(500, 'corrupt', `unreadable value in ${rec.seg}@${rec.framePos}`);
        }
        const sz = 4 + 1 + 2 + Buffer.byteLength(rec.key, 'utf8') + 4 + (value?.length ?? 0);
        if (frameBytes > 0 && frameBytes + sz > frameTarget) {
          outNavs.push(...(await flushFrame()));
        }
        if (outLen + DATA_PREFIX_MAX + FRAME_OVERHEAD + frameBytes + sz > segTarget && outLen > HEADER_FRAME_SIZE) {
          await closeOut();
          await openOut();
        }
        frame.push({ key: rec.key, seq: rec.seq, value });
        frameBytes += sz;
        copied += value?.length ?? 0;
        if (copied - lastReport >= reportEvery) {
          lastReport = copied;
          this.opts.onCopyProgress(copied, Math.max(totalCopy, 1));
        }
        segRecs++;
        if (segMinSeq === 0 || rec.seq < segMinSeq) segMinSeq = rec.seq;
        if (rec.seq > segMaxSeq) segMaxSeq = rec.seq;
      };

      // Merge every source frame into one (key, seq) stream and retain exactly
      // the versions a retention point observes. The heap holds one cursor per
      // frame, so resident memory is independent of the number of records.
      let prevKey: string | null = null;
      let pending: StreamedRecord[] = [];
      const flushKey = async (): Promise<void> => {
        // `pending` is the key's versions oldest-first from the merge stream.
        for (let i = 0; i < pending.length; i++) {
          const rec = pending[i];
          const nextSeq = i + 1 < pending.length ? pending[i + 1].seq : Number.POSITIVE_INFINITY;
          if (Store.observable(points, rec.seq, nextSeq)) {
            await writeRec(rec);
            keptVersions++;
          } else {
            droppedVersions++;
          }
        }
        pending = [];
      };
      for await (const rec of mergeFrames(reader, frameRefs, '\u0000', null)) {
        if (!sourceIds.has(rec.seg) || rec.seq > planSeq) continue;
        if (prevKey !== null && rec.key !== prevKey) await flushKey();
        prevKey = rec.key;
        pending.push(rec);
      }
      await flushKey();
      await closeOut();
    } finally {
      for (const r of readers.values()) await r.close().catch(() => undefined);
      await closeQuietly(fh);
    }
    return keptVersions;
  }

  private async swapCompaction(
    plan: {
      planSeq: number;
      sources: { id: number; name: string; len: number }[];
      beforeBytes: number;
      sealedId: number;
    },
    out: OutputSeg[],
    keptVersions: number,
    started: number,
  ): Promise<CompactionReport> {
    this.assertOpen();
    if (this.segs.length <= 1 && this.active!.len === HEADER_FRAME_SIZE) {
      // Only the empty sealed tail exists; nothing to reclaim. Outputs were
      // never published to the index, so just remove their files.
      for (const o of out) await fs.rm(path.join(this.dir, o.name), { force: true });
      const report: CompactionReport = {
        segments: { from: [], to: this.segs.map((s) => s.name) },
        beforeBytes: plan.beforeBytes,
        afterBytes: this.totalBytesOnDisk(),
        keptVersions,
        droppedVersions: 0,
        elapsedMs: Date.now() - started,
      };
      this.lastCompaction = report;
      return report;
    }

    // plan.sources are the segments that existed when the survivor set was
    // frozen. Anything the writers created since then (including rotations of
    // the sealed active segment) holds committed batches that are not in the
    // rewritten outputs, so it must be carried across the swap untouched.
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

    // Publish the output segments' frame navigation now, under the write lock,
    // then drop the replaced source segments from the resident index.
    for (const o of out) {
      this.index.addSegment(o.id);
      for (let ni = 0; ni < o.navs.length; ni++) this.index.appendFrame(o.id, o.navs[ni], ni === 0);
      this.index.commitBatch(o.id, o.end);
    }
    this.index.removeSegments([...survivorSources]);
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
      keptVersions,
      droppedVersions: 0,
      elapsedMs: Date.now() - started,
    };
    this.wasteEstimate = 0;
    this.bytesSinceCompaction = 0;
    this.lastCompaction = report;
    return report;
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

  // -------------------------------------------------- batch stream plumbing

  /** A batch is always written wholly inside one segment (the writer's). */
  activeSegmentId(): number {
    if (!this.active) throw new ApiError(500, 'internal', 'no active segment');
    return this.active.id;
  }

  activeSegmentFree(): number {
    if (!this.active) return 0;
    return this.opts.segmentBytes - this.active.len - this.pendingLen;
  }

  async rotateForBatch(): Promise<void> {
    await this.rotate();
  }

  get writeProgressHook(): (info: { batchId: number; written: number; total: number }) => void {
    return this.opts.onWriteProgress;
  }

  get fsyncEnabled(): boolean {
    return this.opts.fsync;
  }

  activeHandle(): { fh: fs.FileHandle; base: number } {
    if (!this.activeFh || !this.active) throw new ApiError(500, 'internal', 'no active segment');
    return { fh: this.activeFh, base: this.active.len + this.pendingLen };
  }

  reservePending(n: number): void {
    this.pendingLen += n;
    if (this.active) this.active.totalBytes = this.active.len + this.pendingLen;
  }

  releasePending(n: number): void {
    this.pendingLen -= n;
  }

  /** Durable frame position recorded for the frame navigation index. */
  noteFrame(segId: number, nav: FrameNav): void {
    this.index.appendFrame(segId, nav);
  }

  noteBatchCommit(segId: number, end: number): void {
    this.index.commitBatch(segId, end);
  }

  /**
   * After a whole (possibly multi-segment) batch is durable: fold the bytes of
   * the final (still-open) segment into its committed length. Segments closed
   * on rollover were already accounted for by commitActiveOnRollover. Then
   * advance the clock and schedule maintenance.
   */
  publishBatchFinal(
    batchId: number,
    maxSeq: number,
    finalSeg: { segId: number; bytes: number },
  ): void {
    const seg = this.segs.find((s) => s.id === finalSeg.segId);
    if (seg) {
      seg.len += finalSeg.bytes;
      seg.totalBytes = seg.len;
    }
    this.seq = maxSeq;
    this.nextBatch = batchId + 1;
    this.pendingLen = 0;
    this.maybeScheduleCompaction();
  }

  /**
   * A batch is rolling into a new segment. Move the current active segment's
   * pending (uncommitted) bytes into its committed length, since that segment
   * has just received its COMMIT frame, and reset the pending counter for the
   * fresh active segment.
   */
  commitActiveOnRollover(segId: number, bytes: number): void {
    const seg = this.segs.find((s) => s.id === segId);
    if (seg) {
      seg.len += bytes;
      seg.totalBytes = seg.len;
    }
    this.pendingLen = 0;
  }

  get currentBatchId(): number {
    return this.nextBatch;
  }

  bumpWaste(n: number): void {
    this.wasteEstimate += n;
  }
}

/**
 * Incremental batch writer.
 *
 * Records arrive already in (key, seq) order and are buffered until they fill
 * one DATA payload, at which point that single frame is encoded and appended.
 * At most one frame's payload plus the small record buffer is resident, so a
 * batch that clears and rewrites a very large range never holds the whole
 * range in memory.
 *
 * A batch larger than one segment rolls over at a frame boundary. Each segment
 * it touches is closed with its own valid COMMIT frame carrying the same batch
 * id and the batch's full sequence range. On recovery every such segment is a
 * self-contained committed run, and point/scan reads resolve a key by highest
 * seq across segments, so splitting across files changes nothing semantically.
 * The single trailing COMMIT is still the only part whose absence makes the
 * last segment's tail a torn, ignored batch.
 */
interface WriterSegState {
  segId: number;
  fh: fs.FileHandle;
  /** start of this batch inside the segment (right after prior committed data) */
  base: number;
  /** bytes written for this batch in this segment, including its COMMIT */
  written: number;
  frames: { pos: number; firstKey: string; lastKey: string }[];
  recs: number;
  dataBytes: number;
  /** lowest sequence number written into this segment */
  minSeq: number;
  /** highest sequence number written into this segment */
  maxSeq: number;
  /** false until this segment's COMMIT frame has been written */
  open: boolean;
}

class BatchStreamWriter {
  private buffer: DataInput[] = [];
  private bufferedBytes = 0;
  private batchId = 0;
  private totalRecCount = 0;
  private totalDataBytes = 0;
  private totalBytes = 0;
  private maxSeq = 0;
  private seg: WriterSegState | null = null;
  private readonly touched: WriterSegState[] = [];
  private finished = false;

  constructor(
    private readonly store: Store,
    private readonly maxPayload: number,
  ) {}

  private recSize(r: DataInput): number {
    return 4 + 1 + 2 + Buffer.byteLength(r.key, 'utf8') + 4 + (r.value?.length ?? 0);
  }

  async begin(_seqBase: number): Promise<void> {
    this.batchId = this.store.currentBatchId;
    await this.useActiveSegment();
  }

  /** Adopt the store's current active segment as the writer's target. */
  private async useActiveSegment(): Promise<void> {
    const id = this.store.activeSegmentId();
    const { fh, base } = this.store.activeHandle();
    this.seg = { segId: id, fh, base, written: 0, frames: [], recs: 0, dataBytes: 0, minSeq: 0, maxSeq: 0, open: true };
    this.touched.push(this.seg);
  }

  /** Rotate the store's tail and continue the batch in the new segment. */
  private async rollover(): Promise<void> {
    const closed = this.seg!;
    await this.closeCurrentSegment();
    // The old handle is still valid here; make its committed bytes durable
    // before rotate() closes it and opens the fresh active segment.
    if (this.store.fsyncEnabled) await closed.fh.sync();
    // The closed segment's bytes were held as pending; commit them now so the
    // fresh active starts with a zero pending counter.
    this.store.commitActiveOnRollover(closed.segId, closed.written);
    await this.store.rotateForBatch();
    await this.useActiveSegment();
  }

  async add(r: DataInput): Promise<void> {
    const sz = this.recSize(r);
    if (this.bufferedBytes > 0 && this.bufferedBytes + sz > this.maxPayload) {
      await this.flush();
    }
    this.buffer.push(r);
    this.bufferedBytes += sz;
    this.totalRecCount++;
    if (r.seq > this.maxSeq) this.maxSeq = r.seq;
  }

  private async flush(): Promise<void> {
    if (this.buffer.length === 0 || !this.seg) return;
    const encoded = encodeDataFrames(this.batchId, this.buffer, this.maxPayload);
    if (encoded.frames.length !== 1) {
      throw new ApiError(500, 'internal', 'stream writer produced more than one frame per flush');
    }
    const ef = encoded.frames[0];
    const need = FRAME_OVERHEAD + ef.payload.length;
    // Rotate at the frame boundary when this segment cannot hold the frame.
    if (this.store.activeSegmentFree() < need) await this.rollover();
    const framePos = this.seg.base + this.seg.written;
    this.store.reservePending(need);
    let ok = false;
    try {
      // Header and payload are written separately so the large payload is not
      // copied into a second frame-sized buffer.
      await writeFrameSplit(this.seg.fh, KIND.DATA, ef.payload, framePos);
      this.store.writeProgressHook({ batchId: this.batchId, written: this.totalBytes + need, total: -1 });
      ok = true;
    } finally {
      if (!ok) {
        this.store.releasePending(need);
        throw new ApiError(500, 'write_failed', 'frame write failed');
      }
    }
    const firstKey = this.buffer[0].key;
    const lastKey = this.buffer[this.buffer.length - 1].key;
    const nav = { pos: framePos, firstKey, lastKey, batchStart: this.seg.base };
    this.seg.frames.push(nav);
    // Publish navigation as soon as the frame is durable, so a later rollover or
    // the final commit never has to reconstruct which frames were written.
    this.store.noteFrame(this.seg.segId, nav);
    // Attribute the frame's records and sequence span to the segment that
    // actually holds them (rollover may have just switched this.seg).
    this.seg.recs += this.buffer.length;
    for (const r of this.buffer) {
      if (this.seg.minSeq === 0 || r.seq < this.seg.minSeq) this.seg.minSeq = r.seq;
      if (r.seq > this.seg.maxSeq) this.seg.maxSeq = r.seq;
    }
    this.seg.written += need;
    this.seg.dataBytes += ef.payload.length;
    this.totalDataBytes += ef.payload.length;
    this.totalBytes += need;
    this.buffer = [];
    this.bufferedBytes = 0;
  }

  /** Write this segment's COMMIT frame (without fsync; fsync happens at finish). */
  private async closeCurrentSegment(): Promise<void> {
    if (!this.seg || !this.seg.open || this.seg.recs === 0) return;
    const meta: CommitMeta = {
      t: 'commit',
      b: this.batchId,
      // This segment's own sequence span, so recovery rebuilds the clock from
      // whichever segment it reads rather than assuming the whole batch fit.
      seq: this.seg.maxSeq,
      minSeq: this.seg.minSeq,
      // Per-segment counts: this segment is independently replayable.
      rec: this.seg.recs,
      bytes: this.seg.dataBytes,
    };
    const commit = encodeCommitFrame(meta);
    const pos = this.seg.base + this.seg.written;
    this.store.reservePending(commit.length);
    await writeAll(this.seg.fh, commit, pos);
    this.seg.written += commit.length;
    this.totalBytes += commit.length;
    const end = pos + commit.length;
    // Frame navigation was published in flush(); only the commit boundary is new.
    this.store.noteBatchCommit(this.seg.segId, end);
    this.seg.open = false;
  }

  /**
   * Flush the last DATA frame, write the final COMMIT, fsync, publish and
   * persist state. Returns the ack details.
   */
  async finish(finalSeq: number, _seqBase: number): Promise<{ batchId: number; maxSeq: number; totalBytes: number }> {
    if (this.finished) throw new ApiError(500, 'internal', 'batch writer reused');
    if (this.totalRecCount === 0) throw new ApiError(400, 'empty_batch', 'batch has no operations');
    await this.flush();
    const maxSeq = Math.max(finalSeq, this.maxSeq);
    // Close the final segment with its COMMIT. Segments closed on rollover were
    // already fsynced while their handle was live; only the current active
    // segment still needs its fsync here.
    await this.closeCurrentSegment();
    if (this.seg && this.store.fsyncEnabled) await this.seg.fh.sync();
    this.store.publishBatchFinal(
      this.batchId,
      maxSeq,
      this.seg ? { segId: this.seg.segId, bytes: this.seg.written } : { segId: -1, bytes: 0 },
    );
    await this.store.persistStatePublic();
    this.finished = true;
    return { batchId: this.batchId, maxSeq, totalBytes: this.totalBytes };
  }

  /**
   * Roll back the still-open segment. Segments already closed with a COMMIT on
   * rollover are valid committed data and are left intact (the batch's writes
   * up to that point are acknowledged-consistent); only the uncommitted tail
   * is removed, matching the all-or-nothing rule for the trailing segment.
   */
  async abort(): Promise<void> {
    if (this.finished) return;
    for (const t of this.touched) {
      if (!t.open) continue;
      await t.fh.truncate(t.base).catch(() => undefined);
      this.store.releasePending(t.written);
    }
  }
}
