import { compareKeyBytes } from './order.js';
import { MAINLINE } from './format.js';

/**
 * In-memory index.
 *
 * Every version slot belongs to a view: the mainline (branch 0) or a writable
 * diagnostic branch. There is one version per (key, retention-relevant point),
 * so the index holds only the versions that some view can observe. Versions
 * are stored in parallel typed arrays addressed by slot, with a linked list per
 * key:
 *
 *   heads: Map<key, slot>      first (oldest) version of the key
 *   seq/branch/seg/pos/...      per-slot fields
 *   next/prev                   chain links (ordered by global seq)
 *
 * A view is a {@link ViewSelector}. A record belongs to a view when
 *   - it is a mainline record and its seq <= the view's mainline horizon, or
 *   - it is one of the view's own branch records with seq <= headSeq.
 * The visible version of a key in a view is its last belonging record with
 * seq <= the view's read point; a tombstone there means "absent".
 */
export interface VersionRef {
  slot: number;
}

export interface Visible {
  key: string;
  seq: number;
  branch: number;
  seg: number;
  pos: number;
  valueOff: number;
  len: number;
}

/**
 * A read/retention view.
 *
 * `branch` is MAINLINE for the mainline and for snapshots (snapshots only ever
 * observe mainline records). For a branch view it is the branch id, `forkSeq`
 * the mainline horizon inherited from its source snapshot, and `headSeq` the
 * greatest seq assigned to one of its own records.
 */
export interface ViewSelector {
  branch: number;
  forkSeq: number;
  headSeq: number;
}

const NIL = -1;
const GROW_MIN = 1024;

export class KeyIndex {
  private heads = new Map<string, number>();
  private seq!: Float64Array;
  private branch!: Int32Array;
  private seg!: Int32Array;
  private pos!: Float64Array;
  private valueOff!: Int32Array;
  private len!: Int32Array;
  private tomb!: Uint8Array;
  private next!: Int32Array;
  private prev!: Int32Array;
  private capacity = 0;
  private used = 0;
  private free = NIL;
  private views: ViewSelector[] = [];

  constructor() {
    this.grow(GROW_MIN);
  }

  get keyCount(): number {
    return this.heads.size;
  }

  get versionCount(): number {
    return this.used - this.freeCount;
  }

  private freeCount = 0;

  private grow(min: number): void {
    let cap = Math.max(this.capacity * 2, min, GROW_MIN);
    const seq = new Float64Array(cap);
    const branch = new Int32Array(cap);
    const seg = new Int32Array(cap);
    const pos = new Float64Array(cap);
    const valueOff = new Int32Array(cap);
    const len = new Int32Array(cap);
    const tomb = new Uint8Array(cap);
    const next = new Int32Array(cap).fill(NIL);
    const prev = new Int32Array(cap).fill(NIL);
    if (this.capacity > 0) {
      seq.set(this.seq);
      branch.set(this.branch);
      seg.set(this.seg);
      pos.set(this.pos);
      valueOff.set(this.valueOff);
      len.set(this.len);
      tomb.set(this.tomb);
      next.set(this.next);
      prev.set(this.prev);
    }
    this.seq = seq;
    this.branch = branch;
    this.seg = seg;
    this.pos = pos;
    this.valueOff = valueOff;
    this.len = len;
    this.tomb = tomb;
    this.next = next;
    this.prev = prev;
    this.capacity = cap;
  }

  private alloc(): number {
    if (this.free !== NIL) {
      const s = this.free;
      this.free = this.next[s];
      this.next[s] = NIL;
      this.prev[s] = NIL;
      this.freeCount--;
      return s;
    }
    if (this.used === this.capacity) this.grow(this.used + 1);
    return this.used++;
  }

  private release(slot: number): void {
    this.next[slot] = this.free;
    this.prev[slot] = NIL;
    this.free = slot;
    this.freeCount++;
  }

  clear(): void {
    this.heads.clear();
    this.used = 0;
    this.free = NIL;
    this.freeCount = 0;
  }

  insert(
    key: string,
    seq: number,
    branch: number,
    seg: number,
    pos: number,
    valueOff: number,
    len: number,
    tomb: boolean,
  ): void {
    if (seq > 0x7fffffff) throw new RangeError('sequence number out of range');
    let slot = this.heads.get(key);
    if (slot === undefined) {
      const s = this.alloc();
      this.write(s, seq, branch, seg, pos, valueOff, len, tomb);
      this.heads.set(key, s);
      return;
    }
    // Walk to the insertion point, keeping the chain ordered by seq.
    let tail = NIL;
    let cur = slot;
    while (cur !== NIL && this.seq[cur] < seq) {
      tail = cur;
      cur = this.next[cur];
    }
    if (cur !== NIL && this.seq[cur] === seq) return;
    const s = this.alloc();
    this.write(s, seq, branch, seg, pos, valueOff, len, tomb);
    if (tail === NIL) {
      this.next[s] = slot;
      this.prev[slot] = s;
      this.heads.set(key, s);
    } else {
      const after = this.next[tail];
      this.next[tail] = s;
      this.prev[s] = tail;
      this.next[s] = after;
      if (after !== NIL) this.prev[after] = s;
    }
  }

  private write(
    s: number,
    seq: number,
    branch: number,
    seg: number,
    pos: number,
    valueOff: number,
    len: number,
    tomb: boolean,
  ): void {
    this.seq[s] = seq;
    this.branch[s] = branch;
    this.seg[s] = seg;
    this.pos[s] = pos;
    this.valueOff[s] = valueOff;
    this.len[s] = len;
    this.tomb[s] = tomb ? 1 : 0;
    this.next[s] = NIL;
    this.prev[s] = NIL;
  }

  /** Does a record in `slot` belong to the given view? */
  private slotInView(slot: number, v: ViewSelector): boolean {
    const b = this.branch[slot];
    if (b === MAINLINE) return this.seq[slot] <= v.forkSeq;
    return b === v.branch && this.seq[slot] <= v.headSeq;
  }

  /** Slot of the visible version of `key` in view `v`, or NIL. */
  private slotForView(key: string, v: ViewSelector): number {
    let cur = this.heads.get(key);
    if (cur === undefined) return NIL;
    let found = NIL;
    const limit = v.branch === MAINLINE ? v.forkSeq : v.headSeq;
    while (cur !== NIL && this.seq[cur] <= limit) {
      if (this.slotInView(cur, v)) found = cur;
      cur = this.next[cur];
    }
    return found;
  }

  /** Visible (non-tombstone) version of `key` in view `v`, or null. */
  visibleAtView(key: string, v: ViewSelector): Visible | null {
    const s = this.slotForView(key, v);
    if (s === NIL || this.tomb[s] === 1) return null;
    return this.visibleOf(key, s);
  }

  private visibleOf(key: string, s: number): Visible {
    return {
      key,
      seq: this.seq[s],
      branch: this.branch[s],
      seg: this.seg[s],
      pos: this.pos[s],
      valueOff: this.valueOff[s],
      len: this.len[s],
    };
  }

  /** Visible versions in view `v` within [from, to), sorted by key. */
  scanView(from: string, to: string | null, v: ViewSelector): Visible[] {
    if (this.heads.size === 0) return [];
    const keys = [...this.heads.keys()].sort(compareKeyBytes);
    const out: Visible[] = [];
    for (const key of keys) {
      if (compareKeyBytes(key, from) < 0) continue;
      if (to !== null && compareKeyBytes(key, to) >= 0) break;
      const s = this.slotForView(key, v);
      if (s !== NIL && this.tomb[s] === 0) out.push(this.visibleOf(key, s));
    }
    return out;
  }

  /** Keys sorted by byte order. Compaction calls this once per pass. */
  sortedKeys(): string[] {
    return [...this.heads.keys()].sort(compareKeyBytes);
  }

  /**
   * Drop versions that no view selects. A version survives iff it is the last
   * slot belonging to some view before the next slot, i.e. it is visible in at
   * least one of `views`. The list must include every live retention view
   * (mainline "now", snapshots, branch heads).
   */
  prune(views: readonly ViewSelector[]): number {
    if (views.length === 0) return 0;
    this.views = [...views];
    let removed = 0;
    for (const key of [...this.heads.keys()]) {
      removed += this.pruneChain(key);
    }
    return removed;
  }

  private pruneChain(key: string): number {
    const head = this.heads.get(key);
    if (head === undefined) return 0;
    // A slot is observable when some view treats it as the visible version of
    // this key: no later slot that belongs to the same view follows it.
    let cur = head;
    let kept = NIL;
    let removed = 0;
    while (cur !== NIL) {
      const nxt = this.next[cur];
      let observable = false;
      for (const v of this.views) {
        if (!this.slotInView(cur, v)) continue;
        // A later slot in the same view would shadow this one.
        let shadowed = false;
        let scan = nxt;
        while (scan !== NIL) {
          if (this.slotInView(scan, v)) {
            shadowed = true;
            break;
          }
          scan = this.next[scan];
        }
        if (!shadowed) {
          observable = true;
          break;
        }
      }
      if (observable) {
        if (kept === NIL) this.heads.set(key, cur);
        else this.next[kept] = cur;
        this.prev[cur] = kept;
        kept = cur;
      } else {
        removed++;
        this.release(cur);
      }
      cur = nxt;
    }
    if (kept === NIL) this.heads.delete(key);
    else this.next[kept] = NIL;
    return removed;
  }

  /**
   * Is version (seq, branch) still visible in any view after a newer write at
   * `newerSeq`? Used to estimate reclaimable bytes; a conservative "yes" only
   * delays compaction, never loses data.
   */
  retained(branch: number, seq: number, newerSeq: number): boolean {
    for (const v of this.views) {
      if (branch === MAINLINE) {
        if (v.forkSeq >= seq && v.forkSeq < newerSeq) return true;
      } else if (v.branch === branch && v.headSeq >= seq && v.headSeq < newerSeq) {
        return true;
      }
    }
    return false;
  }

  /** Retarget a version after compaction copied it to a new location. */
  relocate(
    key: string,
    seq: number,
    branch: number,
    seg: number,
    pos: number,
    valueOff: number,
    len: number,
  ): void {
    let cur = this.heads.get(key);
    while (cur !== undefined && cur !== NIL) {
      if (this.seq[cur] === seq && this.branch[cur] === branch) {
        this.seg[cur] = seg;
        this.pos[cur] = pos;
        this.valueOff[cur] = valueOff;
        this.len[cur] = len;
        return;
      }
      cur = this.next[cur];
    }
  }

  keys(): IterableIterator<string> {
    return this.heads.keys();
  }

  /** Live versions per segment, for compaction accounting. */
  liveBytesBySegment(): Map<number, number> {
    const out = new Map<number, number>();
    for (const head of this.heads.values()) {
      let cur = head;
      while (cur !== NIL) {
        const seg = this.seg[cur];
        out.set(seg, (out.get(seg) ?? 0) + (this.tomb[cur] === 1 ? 24 : this.len[cur] + 48));
        cur = this.next[cur];
      }
    }
    return out;
  }

  /** Count and total value bytes of versions with seq <= planSeq. */
  countUpTo(planSeq: number): { count: number; bytes: number } {
    let count = 0;
    let bytes = 0;
    for (const head of this.heads.values()) {
      let cur = head;
      while (cur !== NIL) {
        if (this.seq[cur] <= planSeq) {
          count++;
          if (this.tomb[cur] === 0) bytes += this.len[cur];
        }
        cur = this.next[cur];
      }
    }
    return { count, bytes };
  }

  /** Versions of a key with seq <= limit, in seq order. */
  *versionsUpTo(key: string, limit: number): IterableIterator<{
    seq: number;
    branch: number;
    seg: number;
    pos: number;
    valueOff: number;
    len: number;
    tomb: boolean;
  }> {
    let cur = this.heads.get(key);
    while (cur !== undefined && cur !== NIL) {
      if (this.seq[cur] > limit) break;
      yield {
        seq: this.seq[cur],
        branch: this.branch[cur],
        seg: this.seg[cur],
        pos: this.pos[cur],
        valueOff: this.valueOff[cur],
        len: this.len[cur],
        tomb: this.tomb[cur] === 1,
      };
      cur = this.next[cur];
    }
  }

  /** True if the key has any version with seq > limit. */
  hasNewerThan(key: string, limit: number): boolean {
    let cur = this.heads.get(key);
    while (cur !== undefined && cur !== NIL) {
      if (this.seq[cur] > limit) return true;
      cur = this.next[cur];
    }
    return false;
  }
}
