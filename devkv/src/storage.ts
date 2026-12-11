import * as fs from 'node:fs/promises';
import { crc32 } from 'node:zlib';
import { CorruptError } from './errors.js';
import {
  DATA_PREFIX_MAX,
  FLAG_TOMBSTONE,
  FRAME_OVERHEAD,
  HEADER_FRAME_SIZE,
  KIND,
  type CommitMeta,
  type Kind,
} from './format.js';
import { dataBounds, encodeHeaderFrame, frameCrc, headerValid, parseCommitPayload } from './codec.js';

export const SEG_RE = /^seg-(\d{8})\.dat$/;

export function segName(id: number): string {
  return `seg-${String(id).padStart(8, '0')}.dat`;
}

export function segIdOf(name: string): number | null {
  const m = SEG_RE.exec(name);
  return m ? Number(m[1]) : null;
}

export async function listSegmentFiles(dir: string): Promise<string[]> {
  const names = await fs.readdir(dir);
  return names.filter((n) => SEG_RE.test(n)).sort();
}

export interface FrameHead {
  kind: Kind;
  len: number;
  crc: number;
}

/**
 * Random-access reader for one segment file. The size is captured at open
 * time; callers pass a `limit` (the committed length) so bytes of an
 * unacknowledged tail are never interpreted.
 */
export class SegFile {
  private constructor(
    readonly file: string,
    private fh: fs.FileHandle,
    readonly size: number,
  ) {}

  static async open(file: string): Promise<SegFile> {
    const fh = await fs.open(file, 'r');
    try {
      const st = await fh.stat();
      return new SegFile(file, fh, st.size);
    } catch (err) {
      await fh.close().catch(() => undefined);
      throw err;
    }
  }

  async close(): Promise<void> {
    await this.fh.close().catch(() => undefined);
  }

  async readHead(pos: number): Promise<FrameHead | null> {
    if (pos + FRAME_OVERHEAD > this.size) return null;
    const buf = Buffer.allocUnsafe(FRAME_OVERHEAD);
    const { bytesRead } = await this.fh.read(buf, 0, FRAME_OVERHEAD, pos);
    if (bytesRead !== FRAME_OVERHEAD) return null;
    return { kind: buf.readUInt8(0) as Kind, len: buf.readUInt32LE(1), crc: buf.readUInt32LE(5) };
  }

  /** Verified payload of the frame at `pos`, or null if truncated/corrupt. */
  async readPayload(pos: number, head?: FrameHead): Promise<Buffer | null> {
    const h = head ?? (await this.readHead(pos));
    if (!h) return null;
    if (pos + FRAME_OVERHEAD + h.len > this.size) return null;
    const payload = Buffer.allocUnsafe(h.len);
    let done = 0;
    while (done < h.len) {
      const r = await this.fh.read(payload, done, h.len - done, pos + FRAME_OVERHEAD + done);
      if (r.bytesRead <= 0) return null;
      done += r.bytesRead;
    }
    if (frameCrc(h.kind, payload) !== h.crc) return null;
    return payload;
  }

  /** Read a value body directly at its file offset, without its frame. */
  async readValueAt(framePos: number, valueOff: number, len: number): Promise<Buffer | null> {
    return this.readRaw(framePos + FRAME_OVERHEAD + valueOff, len);
  }

  /** Raw bytes [pos, pos+len), unverified. */
  async readRaw(pos: number, len: number): Promise<Buffer | null> {
    if (pos + len > this.size) return null;
    const buf = Buffer.allocUnsafe(len);
    let done = 0;
    while (done < len) {
      const r = await this.fh.read(buf, done, len - done, pos + done);
      if (r.bytesRead <= 0) return null;
      done += r.bytesRead;
    }
    return buf;
  }

  /** The complete verified frame, or null. */
  async readFrame(pos: number): Promise<{ head: FrameHead; bytes: Buffer; payload: Buffer } | null> {
    const head = await this.readHead(pos);
    if (!head) return null;
    const bytes = await this.readRaw(pos, FRAME_OVERHEAD + head.len);
    if (!bytes) return null;
    const payload = bytes.subarray(FRAME_OVERHEAD);
    if (frameCrc(head.kind, payload) !== head.crc) return null;
    return { head, bytes, payload };
  }

  async headerOk(): Promise<boolean> {
    if (this.size < HEADER_FRAME_SIZE) return false;
    const buf = Buffer.allocUnsafe(HEADER_FRAME_SIZE);
    const { bytesRead } = await this.fh.read(buf, 0, HEADER_FRAME_SIZE, 0);
    return bytesRead === HEADER_FRAME_SIZE && headerValid(buf);
  }
}

export interface ParsedBatch {
  meta: CommitMeta;
  /** absolute offsets of the batch's DATA frames, in order */
  dataPos: number[];
  /** absolute offsets of the batch's RANGE frames, in order */
  rangePos: number[];
  /** offset just past the COMMIT frame */
  end: number;
}

/**
 * Read the batch starting at `pos`. Returns null if the batch is truncated,
 * corrupt, or missing its COMMIT frame - i.e. it was never acknowledged.
 */
export async function readBatch(seg: SegFile, pos: number, limit: number): Promise<ParsedBatch | null> {
  // Only frame headers are inspected here. DATA payloads are streamed (and
  // CRC-checked) by FrameCursor when a caller actually needs their records, so
  // recovery never has to hold a whole frame in memory.
  const dataPos: number[] = [];
  const rangePos: number[] = [];
  let cur = pos;
  while (cur + FRAME_OVERHEAD <= Math.min(limit, seg.size)) {
    const head = await seg.readHead(cur);
    if (!head) return null;
    if (cur + FRAME_OVERHEAD + head.len > seg.size) return null;
    const next = cur + FRAME_OVERHEAD + head.len;
    if (head.kind === KIND.COMMIT) {
      const payload = await seg.readPayload(cur, head);
      if (!payload) return null;
      let meta: CommitMeta;
      try {
        meta = parseCommitPayload(payload);
      } catch {
        return null;
      }
      return { meta, dataPos, rangePos, end: next };
    }
    if (head.kind === KIND.DATA) {
      dataPos.push(cur);
      cur = next;
      continue;
    }
    if (head.kind === KIND.RANGE) {
      rangePos.push(cur);
      cur = next;
      continue;
    }
    return null;
  }
  return null;
}

export interface IndexedRecord {
  seq: number;
  key: string;
  tombstone: boolean;
  /** byte offset of the value relative to the frame payload */
  valueOff: number;
  valueLen: number;
}

/**
 * Streaming parser for the records of one DATA frame.
 *
 * Recovery only needs record headers (seq, key, offsets); the values stay on
 * disk. Reading the frame through a small recycled window keeps the resident
 * set flat no matter how large the frame or the database is, which is what the
 * post-crash memory budget requires.
 */
export class FrameCursor {
  private buf: Buffer;
  private bufStart: number;
  private bufLen: number;
  private off: number;
  private readonly frameStart: number;
  private readonly frameEnd: number;
  private remaining: number;
  private crcState = -1;
  /** count of bytes verified so far, from the payload start */
  private verified = 0;

  private constructor(
    private readonly seg: SegFile,
    framePos: number,
    framePayloadLen: number,
    count: number,
    window: number,
  ) {
    this.frameStart = framePos + FRAME_OVERHEAD;
    this.frameEnd = this.frameStart + framePayloadLen;
    this.off = this.frameStart + DATA_PREFIX_MAX;
    this.bufStart = this.off;
    this.bufLen = 0;
    this.buf = Buffer.allocUnsafe(window);
    this.remaining = count;
  }

  static async open(seg: SegFile, pos: number, window = 128 * 1024): Promise<FrameCursor | null> {
    const head = await seg.readHead(pos);
    if (!head || head.kind !== KIND.DATA || head.len < DATA_PREFIX_MAX) return null;
    const prefix = await seg.readRaw(pos + FRAME_OVERHEAD, DATA_PREFIX_MAX);
    if (!prefix) return null;
    const b = dataBounds(prefix);
    if (!b) return null;
    return new FrameCursor(seg, pos, head.len, b.count, window);
  }

  get done(): boolean {
    return this.remaining === 0;
  }

  /**
   * Verify the whole payload's CRC by streaming it (skipping any bytes the
   * record walk already passed over). Returns false on a mismatch.
   */
  async verify(): Promise<boolean> {
    const head = await this.seg.readHead(this.frameStart - FRAME_OVERHEAD);
    if (!head) return false;
    let crc = this.verified === 0 ? 0 : this.crcState;
    let pos = this.frameStart + this.verified;
    const chunk = 256 * 1024;
    while (pos < this.frameEnd) {
      const want = Math.min(chunk, this.frameEnd - pos);
      const got = await this.seg.readRaw(pos, want);
      if (!got) return false;
      crc = this.verified === 0 ? crc32(got) : crc32(got, crc);
      this.verified += got.length;
      pos = this.frameStart + this.verified;
    }
    this.crcState = crc;
    return crc === head.crc;
  }

  /** Refill the window so at least `need` bytes are available, if possible. */
  private async ensure(need: number): Promise<boolean> {
    if (this.off + need <= this.bufStart + this.bufLen) return true;
    const want = Math.max(need, Math.min(this.buf.length, this.frameEnd - this.off));
    if (want <= 0) return false;
    const got = await this.seg.readRaw(this.off, want);
    if (!got) return false;
    this.buf = got;
    this.bufStart = this.off;
    this.bufLen = got.length;
    return true;
  }

  /** Read `n` bytes advancing the cursor; returns null at end of frame. */
  private async take(n: number): Promise<Buffer | null> {
    if (this.off + n > this.frameEnd) return null;
    if (!(await this.ensure(n))) return null;
    const rel = this.off - this.bufStart;
    const out = this.buf.subarray(rel, rel + n);
    this.off += n;
    return out;
  }

  async next(): Promise<IndexedRecord | null> {
    if (this.remaining === 0) return null;
    const h1 = await this.take(7);
    if (!h1) return null;
    const seq = h1.readUInt32LE(0);
    const flags = h1.readUInt8(4);
    const klen = h1.readUInt16LE(5);
    const kb = await this.take(klen);
    if (!kb) return null;
    const key = kb.toString('utf8');
    const vb = await this.take(4);
    if (!vb) return null;
    const vlen = vb.readUInt32LE(0);
    const valueOff = this.off - this.frameStart;
    if (this.off + vlen > this.frameEnd) return null;
    this.off += vlen;
    this.remaining--;
    return { seq, key, tombstone: (flags & FLAG_TOMBSTONE) !== 0, valueOff, valueLen: vlen };
  }
}

export async function writeSegmentHeader(fh: fs.FileHandle): Promise<number> {
  const buf = encodeHeaderFrame();
  let done = 0;
  while (done < buf.length) {
    const { bytesWritten } = await fh.write(buf, done, buf.length - done, done);
    if (bytesWritten <= 0) throw new Error('short write');
    done += bytesWritten;
  }
  await fh.sync();
  return buf.length;
}

export { CorruptError };
