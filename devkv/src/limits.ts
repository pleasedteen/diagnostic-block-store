/** Limits from the acceptance criteria. */
export const MiB = 1024 * 1024;
export const LIMITS = {
  /** total length of every persisted file in the storage directory */
  diskBytes: 384 * MiB,
  /**
   * Peak RSS of the storage process measured from process start through the
   * first completed readback of the affected keys after recovery (with or
   * without a torn batch), including finishing compaction.
   */
  rssBytes: 128 * MiB,
  /** initial dataset, incompressible */
  initialBytes: 256 * MiB,
  /** size of the hot key slice rewritten four times */
  hotSliceBytes: 8 * MiB,
  /** size of the cold key slice overwritten twelve times */
  coldSliceBytes: 16 * MiB,
  hotRewrites: 4,
  coldRewrites: 12,
} as const;

export interface Judgement {
  name: string;
  value: number;
  limit: number;
  unit: 'bytes';
  ok: boolean;
  detail: string;
}

export function judgeBytes(name: string, value: number, limit: number, detail: string): Judgement {
  return { name, value, limit, unit: 'bytes', ok: value <= limit, detail };
}

export function fmtMiB(bytes: number): string {
  return `${(bytes / MiB).toFixed(1)} MiB`;
}
