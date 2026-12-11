/**
 * Data model and on-disk layout.
 *
 * Segment file
 * ------------
 *   header frame   MAGIC "DEVKV001" (8) | CRC32(MAGIC) (u32)
 *   frames*        KIND(u8) | LEN(u32) | CRC32(KIND,LEN,payload) (u32) | payload
 *
 * Frame kinds:
 *
 *   DATA    payload = batchId(u32) | count(u32)
 *                     | firstKeyLen(u16) | firstKey | lastKeyLen(u16) | lastKey
 *                     | zero padding up to DATA_PREFIX_MAX | record*
 *           record  = seq(u32) | flags(u8) | keyLen(u16) | key(utf8)
 *                     | valueLen(u32) | value
 *           flags bit 0 marks a tombstone (an exact delete or a range clear
 *           expanded to this key); its valueLen is 0.
 *
 *           Records are sorted by (key, seq). Every frame carries the first and
 *           last key of its records in a fixed-size prefix, so a range scan can
 *           skip a frame without reading its records.
 *
 *   COMMIT  payload = JSON {t:'commit', b, seq, minSeq, rec, bytes}
 *           Terminates a batch.
 *
 *   RANGE   payload = batchId(u32) | count(u32) | rangeRec*
 *           rangeRec = seq(u32) | fromLen(u16) | from(utf8)
 *                      | toLen(u16) | to(utf8)   (toLen 0 = unbounded)
 *           A compact range-clear version. Instead of expanding a clear into
 *           one tombstone record per key (which copies every 256-byte key), a
 *           RANGE frame records the interval once. Reads resolve the latest
 *           operation at R across per-key records and RANGE markers, so a
 *           later put inside the interval wins and a snapshot taken before the
 *           marker does not see it. RANGE frames belong to the COMMIT-terminated
 *           batch, are replayed during recovery, and are copied verbatim by
 *           compaction.
 *
 * A batch is the run of DATA and RANGE frames followed by one COMMIT frame. A
 * batch is visible iff its COMMIT frame is complete and valid; otherwise every
 * frame of it is ignored by readers and truncated by recovery. This is what makes
 * a multi-key read see either a whole committed batch or none of it, and it is
 * why a partially persisted, unacknowledged batch leaves no trace.
 *
 * Ordering and snapshots
 * ----------------------
 * Every mutation (put, exact delete, range clear) gets a globally increasing
 * `seq`, assigned in commit order and increasing within a batch; a range clear
 * is one RANGE marker with its own seq (its interval is not expanded into
 * per-key records). The visible state of a key at retention point R is the
 * latest operation with seq <= R: the greatest per-key record (put or
 * tombstone) or the latest covering RANGE marker. A tombstone or a winning
 * range marker means "absent". So "clear a range, then re-write part of it in
 * the same batch" is ordinary ordering: the re-write gets a higher seq.
 *
 * A snapshot is logical: it stores only a sequence number R. The in-memory
 * index keeps every version that is visible at some retention point (each live
 * snapshot and "now"); compaction rewrites exactly those versions and drops the
 * rest. That is how old, unreferenced data is reclaimed while snapshots and
 * the current view stay readable throughout.
 */
export const SEGMENT_MAGIC = Buffer.from('DEVKV001', 'ascii');
export const HEADER_FRAME_SIZE = 12;
export const FRAME_OVERHEAD = 9;
export const MAX_KEY_BYTES = 1024;
/** Fixed-size prefix of every DATA payload (batch id, count, key bounds). */
export const DATA_PREFIX_MAX = 8 + 2 + MAX_KEY_BYTES + 2 + MAX_KEY_BYTES;
export const FLAG_TOMBSTONE = 1;

export const KIND = {
  DATA: 1,
  COMMIT: 2,
  /** Compact range-clear markers; payload layout documented at the top. */
  RANGE: 3,
} as const;
export type Kind = (typeof KIND)[keyof typeof KIND];

/**
 * One committed range-clear version. The interval is inclusive of `from` and
 * exclusive of `to`; `to === null` means unbounded. `seq` is the globally
 * increasing sequence of the operation (it orders the marker against every
 * per-key record at read time).
 */
export interface RangeMarker {
  seq: number;
  from: string;
  to: string | null;
}

export interface CommitMeta {
  t: 'commit';
  /** batch id, increasing; 0 marks a compaction rewrite */
  b: number;
  /** highest sequence number in the batch */
  seq: number;
  /** lowest sequence number in the batch */
  minSeq: number;
  /** number of records */
  rec: number;
  /** payload bytes of the batch's DATA frames */
  bytes: number;
  /** number of RANGE markers in the batch (absent in older commits = 0) */
  ranges?: number;
}

export interface SnapshotMeta {
  name: string;
  /** sequence number the snapshot observes */
  seq: number;
  createdAt: number;
}

export interface StateFile {
  formatVersion: 2;
  /** live segment file names */
  segments: string[];
  /** the segment currently appended to (always one of `segments`) */
  active: string;
  snapshots: SnapshotMeta[];
  /** next batch id to allocate */
  nextBatch: number;
}
