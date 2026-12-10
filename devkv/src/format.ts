/**
 * Data model and on-disk layout.
 *
 * Segment file
 * ------------
 *   header frame   MAGIC "DEVKV002" (8) | CRC32(MAGIC) (u32)
 *   frames*        KIND(u8) | LEN(u32) | CRC32(KIND,LEN,payload) (u32) | payload
 *
 * Frame kinds:
 *
 *   DATA    payload = batchId(u32) | count(u32)
 *                     | firstKeyLen(u16) | firstKey | lastKeyLen(u16) | lastKey
 *                     | zero padding up to DATA_PREFIX_MAX | record*
 *           record  = seq(u32) | branch(u32) | flags(u8) | keyLen(u16) | key(utf8)
 *                     | valueLen(u32) | value
 *           flags bit 0 marks a tombstone (an exact delete or a range clear
 *           expanded to this key); its valueLen is 0.
 *
 *           `branch` is 0 for mainline records and the branch id for records
 *           written by a writable diagnostic branch. Segment files are shared
 *           by every branch: the record itself says which view it belongs to,
 *           so compaction keeps each observable version exactly once.
 *
 *           Records are sorted by (key, seq). Every frame carries the first and
 *           last key of its records in a fixed-size prefix, so a range scan can
 *           skip a frame without reading its records.
 *
 *   COMMIT  payload = JSON {t:'commit', b, seq, minSeq, rec, bytes}
 *           Terminates a batch.
 *
 * A batch is the run of DATA frames followed by one COMMIT frame. A batch is
 * visible iff its COMMIT frame is complete and valid; otherwise every frame of
 * it is ignored by readers and truncated by recovery. This is what makes a
 * multi-key read see either a whole committed batch or none of it, and it is
 * why a partially persisted, unacknowledged batch leaves no trace.
 *
 * Ordering, snapshots and branches
 * --------------------------------
 * Every mutation (put, exact delete, range clear expanded per key) gets a
 * globally increasing `seq`, assigned in commit order and increasing within a
 * batch. The visible version of a key at retention point R is the record with
 * the greatest seq <= R; a tombstone there means "absent". So "clear a range,
 * then re-write part of it in the same batch" is ordinary ordering: the re-write
 * gets a higher seq.
 *
 * A snapshot is logical: it stores only a mainline sequence number R. A
 * writable branch forked from that snapshot stores the same R as its `forkSeq`
 * plus its own branch id and head seq. A read at the branch head accepts
 * mainline records (branch 0) whose seq <= forkSeq and the branch's own
 * records whose seq <= head seq; records of any other branch, and mainline
 * records newer than the fork point, are invisible to it. Deleting the source
 * snapshot, or creating another snapshot with the same name, changes neither
 * the stored forkSeq nor the branch's data.
 *
 * The in-memory index keeps every version visible from at least one view (the
 * mainline "now", a live snapshot, or a branch head); compaction rewrites
 * exactly those versions and drops the rest. That is how old, unreferenced
 * data is reclaimed while every view stays readable throughout.
 */
export const SEGMENT_MAGIC = Buffer.from('DEVKV002', 'ascii');
export const HEADER_FRAME_SIZE = 12;
export const FRAME_OVERHEAD = 9;
export const MAX_KEY_BYTES = 1024;
/** Fixed-size prefix of every DATA payload (batch id, count, key bounds). */
export const DATA_PREFIX_MAX = 8 + 2 + MAX_KEY_BYTES + 2 + MAX_KEY_BYTES;
/** Fixed record header: seq(u32) + branch(u32) + flags(u8) + keyLen(u16) + valueLen(u32). */
export const RECORD_HEADER = 4 + 4 + 1 + 2 + 4;
export const FLAG_TOMBSTONE = 1;
/** Branch id carried by every mainline record. */
export const MAINLINE = 0;

export const KIND = {
  DATA: 1,
  COMMIT: 2,
} as const;
export type Kind = (typeof KIND)[keyof typeof KIND];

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
}

export interface SnapshotMeta {
  name: string;
  /** sequence number the snapshot observes */
  seq: number;
  createdAt: number;
}

export interface BranchMeta {
  name: string;
  /** stable per-record branch id; 0 is reserved for the mainline */
  id: number;
  /** mainline sequence number the branch forked from (its source snapshot's seq) */
  forkSeq: number;
  /** read point for the branch's own records; starts at forkSeq, grows with writes */
  headSeq: number;
  /** name of the snapshot it was created from, retained for diagnostics */
  source: string;
  createdAt: number;
}

export interface StateFile {
  formatVersion: 3;
  /** live segment file names */
  segments: string[];
  /** the segment currently appended to (always one of `segments`) */
  active: string;
  snapshots: SnapshotMeta[];
  branches: BranchMeta[];
  /** next batch id to allocate (one global counter across all branches) */
  nextBatch: number;
  /** next branch id to allocate */
  nextBranchId: number;
}
