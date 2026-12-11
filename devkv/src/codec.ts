import { crc32 } from 'node:zlib';
import { CorruptError } from './errors.js';
import {
  DATA_PREFIX_MAX,
  FLAG_TOMBSTONE,
  FRAME_OVERHEAD,
  HEADER_FRAME_SIZE,
  KIND,
  MAX_KEY_BYTES,
  SEGMENT_MAGIC,
  type CommitMeta,
  type Kind,
  type RangeMarker,
} from './format.js';

/** Maximum DATA payload size. A single larger record still gets its own frame. */
export const DEFAULT_MAX_FRAME_PAYLOAD = 4 * 1024 * 1024;

const U32_MAX = 0xffffffff;
const U16_MAX = 0xffff;

export function frameCrc(kind: Kind, payload: Buffer): number {
  const head = Buffer.allocUnsafe(5);
  head.writeUInt8(kind, 0);
  head.writeUInt32LE(payload.length, 1);
  return crc32(payload, crc32(head));
}

export function encodeHeaderFrame(): Buffer {
  const buf = Buffer.allocUnsafe(HEADER_FRAME_SIZE);
  SEGMENT_MAGIC.copy(buf, 0);
  buf.writeUInt32LE(crc32(SEGMENT_MAGIC), SEGMENT_MAGIC.length);
  return buf;
}

export function headerValid(buf: Buffer): boolean {
  if (buf.length < HEADER_FRAME_SIZE) return false;
  if (!buf.subarray(0, SEGMENT_MAGIC.length).equals(SEGMENT_MAGIC)) return false;
  return buf.readUInt32LE(SEGMENT_MAGIC.length) === crc32(SEGMENT_MAGIC);
}

export function encodeFrame(kind: Kind, payload: Buffer): Buffer {
  if (payload.length > U32_MAX) throw new RangeError('frame payload too large');
  const buf = Buffer.allocUnsafe(FRAME_OVERHEAD + payload.length);
  buf.writeUInt8(kind, 0);
  buf.writeUInt32LE(payload.length, 1);
  buf.writeUInt32LE(frameCrc(kind, payload), 5);
  payload.copy(buf, FRAME_OVERHEAD);
  return buf;
}

export function encodeCommitFrame(meta: CommitMeta): Buffer {
  return encodeFrame(KIND.COMMIT, Buffer.from(JSON.stringify(meta), 'utf8'));
}

export interface DataInput {
  key: string;
  seq: number;
  /** null means a tombstone; its encoded value length is 0 */
  value: Buffer | null;
}

export interface EncodedRecord {
  key: string;
  seq: number;
  tombstone: boolean;
  /** byte offset of the value inside its frame's payload */
  valueOff: number;
  valueLen: number;
}

export interface EncodedFrame {
  payload: Buffer;
  records: EncodedRecord[];
}

export interface EncodedData {
  frames: EncodedFrame[];
}

/**
 * Encode records (already sorted by key, then seq) into DATA payloads, each at
 * most `maxPayload` bytes unless it holds a single oversized record. Returns
 * the value offsets so the caller can index the records without re-reading.
 */
export function encodeDataFrames(
  batchId: number,
  records: readonly DataInput[],
  maxPayload: number,
): EncodedData {
  const frames: EncodedFrame[] = [];
  let start = 0;
  while (start < records.length) {
    let end = start + 1;
    let bytes = 4 + 1 + 2 + Buffer.byteLength(records[start].key) + 4 + (records[start].value?.length ?? 0);
    for (; end < records.length; end++) {
      const r = records[end];
      const sz = 4 + 1 + 2 + Buffer.byteLength(r.key) + 4 + (r.value?.length ?? 0);
      if (bytes + sz > maxPayload) break;
      bytes += sz;
    }
    const first = Buffer.from(records[start].key, 'utf8');
    const last = Buffer.from(records[end - 1].key, 'utf8');
    if (first.length > U16_MAX || last.length > U16_MAX) throw new RangeError('key too long');
    if (first.length > MAX_KEY_BYTES || last.length > MAX_KEY_BYTES) throw new RangeError('key too long');
    const payload = Buffer.allocUnsafe(DATA_PREFIX_MAX + bytes);
    payload.writeUInt32LE(batchId, 0);
    payload.writeUInt32LE(end - start, 4);
    let off = 8;
    payload.writeUInt16LE(first.length, off);
    off += 2;
    first.copy(payload, off);
    off += first.length;
    payload.writeUInt16LE(last.length, off);
    off += 2;
    last.copy(payload, off);
    off += last.length;
    if (off > DATA_PREFIX_MAX) throw new RangeError('key bounds exceed prefix');
    payload.fill(0, off, DATA_PREFIX_MAX);
    off = DATA_PREFIX_MAX;
    const recs: EncodedRecord[] = [];
    for (let i = start; i < end; i++) {
      const r = records[i];
      const kb = Buffer.from(r.key, 'utf8');
      payload.writeUInt32LE(r.seq, off);
      off += 4;
      const tomb = r.value === null;
      payload.writeUInt8(tomb ? FLAG_TOMBSTONE : 0, off);
      off += 1;
      payload.writeUInt16LE(kb.length, off);
      off += 2;
      kb.copy(payload, off);
      off += kb.length;
      const v = r.value;
      payload.writeUInt32LE(v?.length ?? 0, off);
      off += 4;
      const valueOff = off;
      if (v) {
        v.copy(payload, off);
        off += v.length;
      }
      recs.push({
        key: r.key,
        seq: r.seq,
        tombstone: tomb,
        valueOff,
        valueLen: v?.length ?? 0,
      });
    }
    frames.push({ payload, records: recs });
    start = end;
  }
  return { frames };
}

/** The fixed prefix of a DATA payload: batch id, record count, key bounds. */
export interface DataBounds {
  batchId: number;
  count: number;
  firstKey: string;
  lastKey: string;
}

export function dataBounds(payload: Buffer): DataBounds | null {
  if (payload.length < DATA_PREFIX_MAX) return null;
  try {
    const batchId = payload.readUInt32LE(0);
    const count = payload.readUInt32LE(4);
    const fkLen = payload.readUInt16LE(8);
    if (fkLen > MAX_KEY_BYTES) return null;
    const firstKey = payload.toString('utf8', 10, 10 + fkLen);
    const lkOff = 10 + fkLen;
    const lkLen = payload.readUInt16LE(lkOff);
    if (lkLen > MAX_KEY_BYTES) return null;
    const lastKey = payload.toString('utf8', lkOff + 2, lkOff + 2 + lkLen);
    return { batchId, count, firstKey, lastKey };
  } catch {
    return null;
  }
}

export interface ParsedRecord {
  seq: number;
  key: string;
  tombstone: boolean;
  valueOffset: number;
  valueLen: number;
}

export interface ParsedData extends DataBounds {
  records: ParsedRecord[];
}

export function parseDataPayload(payload: Buffer): ParsedData {
  try {
    const b = dataBounds(payload);
    if (!b) throw new CorruptError('short data payload');
    if (b.count === 0) throw new CorruptError('empty data frame');
    let off = DATA_PREFIX_MAX;
    const records: ParsedRecord[] = [];
    for (let i = 0; i < b.count; i++) {
      if (off + 4 > payload.length) throw new CorruptError('record seq overruns payload');
      const seq = payload.readUInt32LE(off);
      off += 4;
      if (off + 1 > payload.length) throw new CorruptError('record flags overrun payload');
      const flags = payload.readUInt8(off);
      off += 1;
      if (off + 2 > payload.length) throw new CorruptError('key length overruns payload');
      const klen = payload.readUInt16LE(off);
      off += 2;
      if (off + klen > payload.length) throw new CorruptError('key overruns payload');
      const key = payload.toString('utf8', off, off + klen);
      off += klen;
      if (off + 4 > payload.length) throw new CorruptError('value length overruns payload');
      const vlen = payload.readUInt32LE(off);
      off += 4;
      if (off + vlen > payload.length) throw new CorruptError('value overruns payload');
      records.push({ seq, key, tombstone: (flags & FLAG_TOMBSTONE) !== 0, valueOffset: off, valueLen: vlen });
      off += vlen;
    }
    if (off !== payload.length) throw new CorruptError('trailing bytes in data payload');
    return { ...b, records };
  } catch (err) {
    if (err instanceof CorruptError) throw err;
    throw new CorruptError(`bad data payload: ${(err as Error).message}`);
  }
}

export function parseCommitPayload(payload: Buffer): CommitMeta {
  let meta: CommitMeta;
  try {
    meta = JSON.parse(payload.toString('utf8')) as CommitMeta;
  } catch {
    throw new CorruptError('unparseable commit record');
  }
  if (
    !meta ||
    meta.t !== 'commit' ||
    !Number.isInteger(meta.b) ||
    meta.b < 0 ||
    !Number.isInteger(meta.seq) ||
    meta.seq < 0 ||
    !Number.isInteger(meta.minSeq) ||
    meta.minSeq < 0 ||
    meta.minSeq > meta.seq ||
    !Number.isInteger(meta.rec) ||
    meta.rec < 0 ||
    !Number.isInteger(meta.bytes) ||
    meta.bytes < 0
  ) {
    throw new CorruptError('invalid commit record');
  }
  return meta;
}

// ---------------------------------------------------------------- RANGE frames

/** Payload header of a RANGE frame: batch id and marker count. */
export const RANGE_PREFIX = 8;

export interface EncodedRangeFrame {
  payload: Buffer;
  markers: RangeMarker[];
}

function rangeRecordSize(m: RangeMarker): number {
  return 4 + 2 + Buffer.byteLength(m.from, 'utf8') + 2 + Buffer.byteLength(m.to ?? '', 'utf8');
}

/**
 * Encode range-clear markers into RANGE payloads, each at most `maxPayload`
 * bytes unless it holds a single oversized marker.
 */
export function encodeRangeFrames(
  batchId: number,
  markers: readonly RangeMarker[],
  maxPayload = 1024 * 1024,
): EncodedRangeFrame[] {
  if (markers.length === 0) return [];
  const frames: EncodedRangeFrame[] = [];
  let start = 0;
  while (start < markers.length) {
    let end = start + 1;
    let bytes = rangeRecordSize(markers[start]);
    for (; end < markers.length; end++) {
      const sz = rangeRecordSize(markers[end]);
      if (RANGE_PREFIX + bytes + sz > maxPayload) break;
      bytes += sz;
    }
    const payload = Buffer.allocUnsafe(RANGE_PREFIX + bytes);
    payload.writeUInt32LE(batchId, 0);
    payload.writeUInt32LE(end - start, 4);
    let off = RANGE_PREFIX;
    for (let i = start; i < end; i++) {
      const m = markers[i];
      const from = Buffer.from(m.from, 'utf8');
      const to = m.to === null ? Buffer.alloc(0) : Buffer.from(m.to, 'utf8');
      if (from.length > U16_MAX || to.length > U16_MAX) throw new RangeError('range bound too long');
      payload.writeUInt32LE(m.seq >>> 0, off);
      off += 4;
      payload.writeUInt16LE(from.length, off);
      off += 2;
      from.copy(payload, off);
      off += from.length;
      payload.writeUInt16LE(to.length, off);
      off += 2;
      to.copy(payload, off);
      off += to.length;
    }
    frames.push({ payload, markers: markers.slice(start, end) as RangeMarker[] });
    start = end;
  }
  return frames;
}

/** Strictly parse and bounds-check a RANGE payload. Throws CorruptError. */
export function parseRangePayload(payload: Buffer): RangeMarker[] {
  try {
    if (payload.length < RANGE_PREFIX) throw new CorruptError('short range payload');
    const count = payload.readUInt32LE(4);
    if (count === 0) throw new CorruptError('empty range frame');
    let off = RANGE_PREFIX;
    const out: RangeMarker[] = [];
    for (let i = 0; i < count; i++) {
      if (off + 4 > payload.length) throw new CorruptError('range seq overruns payload');
      const seq = payload.readUInt32LE(off);
      off += 4;
      if (off + 2 > payload.length) throw new CorruptError('range from-length overruns payload');
      const fromLen = payload.readUInt16LE(off);
      off += 2;
      if (fromLen > MAX_KEY_BYTES || off + fromLen > payload.length) {
        throw new CorruptError('range from key overruns payload');
      }
      const from = payload.toString('utf8', off, off + fromLen);
      off += fromLen;
      if (off + 2 > payload.length) throw new CorruptError('range to-length overruns payload');
      const toLen = payload.readUInt16LE(off);
      off += 2;
      if (toLen > MAX_KEY_BYTES || off + toLen > payload.length) {
        throw new CorruptError('range to key overruns payload');
      }
      const to = toLen === 0 ? null : payload.toString('utf8', off, off + toLen);
      off += toLen;
      out.push({ seq, from, to });
    }
    if (off !== payload.length) throw new CorruptError('trailing bytes in range payload');
    return out;
  } catch (err) {
    if (err instanceof CorruptError) throw err;
    throw new CorruptError(`bad range payload: ${(err as Error).message}`);
  }
}
