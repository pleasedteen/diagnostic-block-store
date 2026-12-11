import { SegFile, FrameCursor } from './storage.js';
import { compareKeyBytes } from './order.js';

/**
 * On-demand record streams built on top of FrameCursor. Nothing here buffers a
 * whole frame or a whole range: callers pull one record at a time, so scans of
 * arbitrary breadth stay bounded by the number of *frames* currently open and
 * the caller's own result cap, not by the number of keys in the store.
 */

export interface StreamedRecord {
  key: string;
  seq: number;
  tomb: boolean;
  /** byte offset of the value inside its frame payload */
  valueOff: number;
  len: number;
  seg: number;
  /** frame header offset this record lives in */
  framePos: number;
}

/**
 * Stream the records of one frame in (key, seq) order. `keyFilter`, when set,
 * restricts the stream to records of exactly that key. Records of one key are
 * contiguous and seq-ordered, so the walk stops once the key is passed; every
 * record of the target key (e.g. a tombstone and a later put) is still seen.
 */
export async function* streamFrame(
  seg: SegFile,
  framePos: number,
  keyFilter?: string,
): AsyncGenerator<StreamedRecord> {
  const cursor = await FrameCursor.open(seg, framePos);
  if (!cursor) return;
  while (!cursor.done) {
    const r = await cursor.next();
    if (!r) break;
    if (keyFilter !== undefined) {
      const cmp = compareKeyBytes(r.key, keyFilter);
      if (cmp > 0) break;
      if (cmp < 0) continue;
    }
    yield {
      key: r.key,
      seq: r.seq,
      tomb: r.tombstone,
      valueOff: r.valueOff,
      len: r.valueLen,
      seg: 0,
      framePos,
    };
  }
}

/** A heap node for the sorted merge of several frame streams. */
interface Node {
  rec: StreamedRecord;
  seg: number;
  navPos: number;
  gen: AsyncGenerator<StreamedRecord>;
}

function nodeLess(a: Node, b: Node): boolean {
  const c = compareKeyBytes(a.rec.key, b.rec.key);
  if (c !== 0) return c < 0;
  if (a.rec.seq !== b.rec.seq) return a.rec.seq < b.rec.seq;
  if (a.seg !== b.seg) return a.seg < b.seg;
  return a.navPos < b.navPos;
}

class MinHeap {
  private a: Node[] = [];

  get size(): number {
    return this.a.length;
  }

  push(n: Node): void {
    const a = this.a;
    a.push(n);
    let i = a.length - 1;
    while (i > 0) {
      const p = (i - 1) >>> 1;
      if (!nodeLess(a[i], a[p])) break;
      [a[i], a[p]] = [a[p], a[i]];
      i = p;
    }
  }

  peek(): Node | undefined {
    return this.a[0];
  }

  pop(): Node | undefined {
    const a = this.a;
    if (a.length === 0) return undefined;
    const top = a[0];
    const last = a.pop()!;
    if (a.length > 0) {
      a[0] = last;
      let i = 0;
      for (;;) {
        const l = i * 2 + 1;
        const r = l + 1;
        let smallest = i;
        if (l < a.length && nodeLess(a[l], a[smallest])) smallest = l;
        if (r < a.length && nodeLess(a[r], a[smallest])) smallest = r;
        if (smallest === i) break;
        [a[i], a[smallest]] = [a[smallest], a[i]];
        i = smallest;
      }
    }
    return top;
  }
}

export interface FrameRef {
  seg: number;
  pos: number;
}

/**
 * Merge the records of several frames into one global (key, seq) stream.
 * Frames must overlap one common key range; records outside [from, to) are
 * skipped. Each frame keeps one small read window open, so the resident cost is
 * proportional to the frame count, not the record count.
 */
export async function* mergeFrames(
  reader: (seg: number) => Promise<SegFile | null>,
  frames: FrameRef[],
  from: string,
  to: string | null,
): AsyncGenerator<StreamedRecord> {
  const heap = new MinHeap();
  const gens: AsyncGenerator<StreamedRecord>[] = [];
  try {
    for (const f of frames) {
      const sf = await reader(f.seg);
      if (!sf) continue;
      const gen = streamFrame(sf, f.pos);
      gens.push(gen);
      const first = await advanceInto(gen, f, from);
      if (first) heap.push(first);
    }
    while (heap.size > 0) {
      const node = heap.peek()!;
      if (to !== null && compareKeyBytes(node.rec.key, to) >= 0) return;
      const out = heap.pop()!;
      yield out.rec;
      const next = await out.gen.next();
      if (!next.done) {
        const n: Node = { rec: { ...next.value, seg: out.seg }, seg: out.seg, navPos: out.navPos, gen: out.gen };
        if (to === null || compareKeyBytes(n.rec.key, to) < 0) heap.push(n);
      }
    }
  } finally {
    for (const g of gens) await g.return(undefined).catch(() => undefined);
  }
}

async function advanceInto(
  gen: AsyncGenerator<StreamedRecord>,
  f: FrameRef,
  from: string,
): Promise<Node | null> {
  for (;;) {
    const nxt = await gen.next();
    if (nxt.done) return null;
    const rec = { ...nxt.value, seg: f.seg };
    if (compareKeyBytes(rec.key, from) >= 0) {
      return { rec, seg: f.seg, navPos: f.pos, gen };
    }
  }
}
