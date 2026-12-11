import { compareKeyBytes } from './order.js';

/**
 * Frame-level navigation index.
 *
 * The index never stores record keys as resident objects. For every DATA frame
 * of every live segment it keeps only the frame's key bounds (first/last key,
 * which the frame's fixed prefix already carries on disk) plus its location.
 * Point reads and range scans decide which frames can contain a key from these
 * bounds, then stream the candidate frame's records on demand. At the acceptance
 * scale this is a few hundred to a few thousand entries, so resident memory
 * stays in the low megabytes regardless of key length, while every value stays
 * on disk until a client actually reads it.
 *
 * Within one segment frames are ordered by file offset; batches appear in
 * commit order, so when several batches contain a key, scanning batches from
 * the newest backwards yields the highest sequence number first.
 */
export interface FrameNav {
  /** absolute file offset of the frame header */
  pos: number;
  firstKey: string;
  lastKey: string;
  /** start offset of the batch that owns this frame (its first DATA frame) */
  batchStart: number;
}

interface SegmentNav {
  id: number;
  /** frames in file-offset order */
  frames: FrameNav[];
  /**
   * Index (into `frames`) of the first frame of each batch, in file order.
   * Batches are contiguous runs of frames, so batch k spans
   * frames[batchFirst[k] .. batchFirst[k+1]-1]. A new batch starts on the first
   * frame appended after a commit (or the segment's first frame).
   */
  batchFirst: number[];
  /** true while appending frames of a not-yet-committed batch */
  batchOpen: boolean;
}

/** One record resolved from a frame, with its key and version metadata. */
export interface NavRecord {
  key: string;
  seq: number;
  tomb: boolean;
  valueOff: number;
  len: number;
  pos: number;
  seg: number;
}

function lowerBound(frames: FrameNav[], key: string): number {
  let lo = 0;
  let hi = frames.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compareKeyBytes(frames[mid].lastKey, key) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export class FrameIndex {
  private segs = new Map<number, SegmentNav>();

  /** Register a segment before its frames are appended. */
  addSegment(id: number): void {
    if (!this.segs.has(id)) this.segs.set(id, { id, frames: [], batchFirst: [], batchOpen: false });
  }

  appendFrame(id: number, nav: FrameNav, startsBatch = false): void {
    const s = this.segs.get(id);
    if (!s) throw new Error(`frame index has no segment ${id}`);
    // A batch boundary is explicit: recovery passes startsBatch for the first
    // DATA frame of each committed batch; the live writer relies on the open
    // flag flipped by commitBatch. Frame offsets alone are insufficient because
    // one logical batch can be committed across segments, each restarting at
    // the same in-segment offset.
    if (startsBatch || !s.batchOpen) {
      s.batchFirst.push(s.frames.length);
      s.batchOpen = true;
    }
    s.frames.push(nav);
  }

  /** Mark the batch whose frames were appended as fully committed. */
  commitBatch(id: number, _end: number): void {
    const s = this.segs.get(id);
    if (!s) throw new Error(`frame index has no segment ${id}`);
    s.batchOpen = false;
  }

  /** Drop segments that compaction replaced. */
  removeSegments(ids: Iterable<number>): void {
    for (const id of ids) this.segs.delete(id);
  }

  hasSegment(id: number): boolean {
    return this.segs.has(id);
  }

  get segmentIds(): number[] {
    return [...this.segs.keys()].sort((a, b) => a - b);
  }

  /** All frame entries of a segment, in file-offset order. */
  framesOf(id: number): FrameNav[] {
    return this.segs.get(id)?.frames ?? [];
  }

  /**
   * Candidate frames of one segment whose [firstKey, lastKey] interval contains
   * `key`, ordered newest batch first and frame offset ascending within a
   * batch. The newest matching record wins, so callers walk in this order.
   */
  *candidates(segId: number, key: string): IterableIterator<FrameNav> {
    const s = this.segs.get(segId);
    if (!s) return;
    const frames = s.frames;
    if (frames.length === 0) return;
    // Batches, newest first. Batch b covers frames [first[b], first[b+1]).
    for (let bi = s.batchFirst.length - 1; bi >= 0; bi--) {
      const lo = s.batchFirst[bi];
      const hi = bi + 1 < s.batchFirst.length ? s.batchFirst[bi + 1] : frames.length;
      // First frame in this batch whose lastKey >= key.
      let i = lo;
      while (i < hi && compareKeyBytes(frames[i].lastKey, key) < 0) i++;
      // At most one frame in a sorted, non-overlapping run contains the key.
      if (i < hi && compareKeyBytes(frames[i].firstKey, key) <= 0) yield frames[i];
    }
  }

  /**
   * Iterate every frame overlapping [from, to) (to === null means unbounded),
   * in segment order then file-offset order. Each frame is reported once;
   * callers stream its records and merge by key.
   */
  *scanFrames(from: string, to: string | null): IterableIterator<{ seg: number; nav: FrameNav }> {
    for (const id of this.segmentIds) {
      const s = this.segs.get(id)!;
      const frames = s.frames;
      let i = lowerBound(frames, from);
      for (; i < frames.length; i++) {
        const f = frames[i];
        if (to !== null && compareKeyBytes(f.firstKey, to) >= 0) break;
        yield { seg: id, nav: f };
      }
    }
  }

  /** Total number of indexed frames (diagnostics / tests). */
  get frameCount(): number {
    let n = 0;
    for (const s of this.segs.values()) n += s.frames.length;
    return n;
  }
}
