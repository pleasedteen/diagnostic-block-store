import { compareKeyBytes } from './order.js';

/**
 * In-memory index.
 *
 * There is one version per (key, retention point), so at the acceptance scale
 * the index holds a few hundred thousand versions and the post-crash RSS budget
 * leaves little room per entry. Versions are therefore stored in parallel typed
 * arrays addressed by slot, with a linked list per key:
 *
 *   heads: Map<key, slot>      first (oldest) version of the key
 *   seq/seg/pos/valueOff/len    per-slot fields
 *   next/prev                   chain links
 *
 * A version is visible at retention point R if it is the last chain entry with
 * seq <= R and is not a tombstone.
 */
export interface VersionRef {
  slot: number;
}

export interface Visible {
  key: string;
  seq: number;
  seg: number;
  pos: number;
  valueOff: number;
  len: number;
}

const NIL = -1;
const GROW_MIN = 1024;

export class KeyIndex {
  private heads = new Map<string, number>();
  private seq!: Float64Array;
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
  private points: number[] = [];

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
    const seg = new Int32Array(cap);
    const pos = new Float64Array(cap);
    const valueOff = new Int32Array(cap);
    const len = new Int32Array(cap);
    const tomb = new Uint8Array(cap);
    const next = new Int32Array(cap).fill(NIL);
    const prev = new Int32Array(cap).fill(NIL);
    if (this.capacity > 0) {
      seq.set(this.seq);
      seg.set(this.seg);
      pos.set(this.pos);
      valueOff.set(this.valueOff);
      len.set(this.len);
      tomb.set(this.tomb);
      next.set(this.next);
      prev.set(this.prev);
    }
    this.seq = seq;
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
      this.write(s, seq, seg, pos, valueOff, len, tomb);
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
    this.write(s, seq, seg, pos, valueOff, len, tomb);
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

  private write(s: number, seq: number, seg: number, pos: number, valueOff: number, len: number, tomb: boolean): void {
    this.seq[s] = seq;
    this.seg[s] = seg;
    this.pos[s] = pos;
    this.valueOff[s] = valueOff;
    this.len[s] = len;
    this.tomb[s] = tomb ? 1 : 0;
    this.next[s] = NIL;
    this.prev[s] = NIL;
  }

  /** Slot of the visible version at R, or NIL. */
  private slotAt(key: string, R: number): number {
    let cur = this.heads.get(key);
    if (cur === undefined) return NIL;
    let found = NIL;
    while (cur !== NIL && this.seq[cur] <= R) {
      found = cur;
      cur = this.next[cur];
    }
    return found;
  }

  versionAt(key: string, R: number): { seq: number; seg: number; pos: number; valueOff: number; len: number; tomb: boolean } | null {
    const s = this.slotAt(key, R);
    if (s === NIL) return null;
    return {
      seq: this.seq[s],
      seg: this.seg[s],
      pos: this.pos[s],
      valueOff: this.valueOff[s],
      len: this.len[s],
      tomb: this.tomb[s] === 1,
    };
  }

  /** Visible (non-tombstone) version at R, or null. */
  visibleAt(key: string, R: number): Visible | null {
    const s = this.slotAt(key, R);
    if (s === NIL || this.tomb[s] === 1) return null;
    return { key, seq: this.seq[s], seg: this.seg[s], pos: this.pos[s], valueOff: this.valueOff[s], len: this.len[s] };
  }

  /** Visible versions at R within [from, to), sorted by key. */
  scan(from: string, to: string | null, R: number): Visible[] {
    if (this.heads.size === 0) return [];
    const keys = [...this.heads.keys()].sort(compareKeyBytes);
    const out: Visible[] = [];
    for (const key of keys) {
      if (compareKeyBytes(key, from) < 0) continue;
      if (to !== null && compareKeyBytes(key, to) >= 0) break;
      const s = this.slotAt(key, R);
      if (s !== NIL && this.tomb[s] === 0) {
        out.push({ key, seq: this.seq[s], seg: this.seg[s], pos: this.pos[s], valueOff: this.valueOff[s], len: this.len[s] });
      }
    }
    return out;
  }

  /** Keys sorted by byte order. Compaction calls this once per pass. */
  sortedKeys(): string[] {
    return [...this.heads.keys()].sort(compareKeyBytes);
  }

  /**
   * Partition every key into those whose observable history contains at least
   * one live (non-tombstone) version and those whose chain is tombstone-only
   * under `points` (which must include the current seq). Tombstone-only chains
   * answer "absent" at every retention point and need no on-disk survivor.
   */
  partitionByLive(points: readonly number[]): { live: string[]; tombOnly: string[] } {
    const pts = [...new Set(points)].sort((a, b) => a - b);
    const live: string[] = [];
    const tombOnly: string[] = [];
    for (const [key, head] of this.heads) {
      let hasValue = false;
      let cur = head;
      while (cur !== NIL) {
        const nxt = this.next[cur];
        const nextSeq = nxt === NIL ? Infinity : this.seq[nxt];
        if (this.observableAt(pts, this.seq[cur], nextSeq) && this.tomb[cur] === 0) {
          hasValue = true;
          break;
        }
        cur = nxt;
      }
      (hasValue ? live : tombOnly).push(key);
    }
    live.sort(compareKeyBytes);
    tombOnly.sort(compareKeyBytes);
    return { live, tombOnly };
  }

  /** Remove every version of the given keys from the index. */
  dropKeys(keys: readonly string[]): number {
    let removed = 0;
    for (const key of keys) {
      let cur: number = this.heads.get(key) ?? NIL;
      if (cur === NIL) continue;
      while (cur !== NIL) {
        const nxt: number = this.next[cur];
        this.release(cur);
        removed++;
        cur = nxt;
      }
      this.heads.delete(key);
    }
    return removed;
  }

  /**
   * Total on-disk bytes of the versions observable at some point in `points`
   * (including the current seq), using the same per-version accounting as
   * `liveBytesBySegment` (value bytes plus framing, a flat cost for tombstones).
   */
  retainedBytes(points: readonly number[]): number {
    const pts = [...new Set(points)].sort((a, b) => a - b);
    let bytes = 0;
    for (const head of this.heads.values()) {
      let cur = head;
      while (cur !== NIL) {
        const nxt = this.next[cur];
        const nextSeq = nxt === NIL ? Infinity : this.seq[nxt];
        if (this.observableAt(pts, this.seq[cur], nextSeq)) {
          bytes += this.tomb[cur] === 1 ? 24 : this.len[cur] + 48;
        }
        cur = nxt;
      }
    }
    return bytes;
  }

  /** Bytes accounted by every version currently in the index. */
  versionBytesTotal(): number {
    let bytes = 0;
    for (const head of this.heads.values()) {
      let cur = head;
      while (cur !== NIL) {
        bytes += this.tomb[cur] === 1 ? 24 : this.len[cur] + 48;
        cur = this.next[cur];
      }
    }
    return bytes;
  }

  /**
   * Drop versions no retention point selects. Version i survives iff some point
   * R has seq_i <= R < seq_{i+1}. `points` must include the current seq.
   */
  prune(points: readonly number[]): number {
    if (points.length === 0) return 0;
    this.points = [...new Set(points)].sort((a, b) => a - b);
    let removed = 0;
    for (const key of [...this.heads.keys()]) {
      removed += this.pruneChain(key);
    }
    return removed;
  }

  private pruneChain(key: string): number {
    const head = this.heads.get(key);
    if (head === undefined) return 0;
    // Walk the chain, keeping only observable versions.
    let cur = head;
    let kept = NIL;
    let removed = 0;
    while (cur !== NIL) {
      const nxt = this.next[cur];
      const nextSeq = nxt === NIL ? Infinity : this.seq[nxt];
      if (this.observableBetween(this.seq[cur], nextSeq)) {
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

  private observableBetween(seq: number, nextSeq: number): boolean {
    return this.observableAt(this.points, seq, nextSeq);
  }

  private observableAt(pts: readonly number[], seq: number, nextSeq: number): boolean {
    let lo = 0;
    let hi = pts.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (pts[mid] < seq) lo = mid + 1;
      else hi = mid;
    }
    return lo < pts.length && pts[lo] < nextSeq;
  }

  /** Retarget a version after compaction copied it to a new location. */
  relocate(key: string, seq: number, seg: number, pos: number, valueOff: number, len: number): void {
    let cur = this.heads.get(key);
    while (cur !== undefined && cur !== NIL) {
      if (this.seq[cur] === seq) {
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

  /** Count and total value bytes of versions observable at or below `planSeq`. */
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
