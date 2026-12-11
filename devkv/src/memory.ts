/**
 * Process-level memory configuration.
 *
 * The store keeps almost no record data resident: at the acceptance scale the
 * in-memory index is a few thousand small frame-navigation entries while every
 * key and value stays on disk until read. What remains is V8's heap, whose
 * default young-generation and committed-old-space sizes are tuned for
 * short-lived, allocation-heavy programs. This workload instead makes many
 * small, long-lived allocations, so the defaults leave tens of MiB of empty
 * but still-resident heap pages that push peak RSS past the budget even after
 * garbage collection.
 *
 * These flags shrink the young generation and cap the committed old space.
 * They only change how much *empty* heap V8 reserves; they do not alter the
 * store's data structures or limits. Explicit NODE_OPTIONS from the operator
 * always win, so nothing here overrides a deliberate configuration.
 */
export const MEMORY_V8_FLAGS = ['--max-semi-space-size=1', '--max-old-space-size=96'] as const;

/** V8 flags to prepend to a spawned Node command line, unless already set. */
export function memoryExecArgv(): string[] {
  const existing = process.execArgv.join(' ');
  const setSemi = /--max-semi-space-size(=|\s)/.test(existing) || /--max-semi-space-size(=|\s)/.test(process.env.NODE_OPTIONS ?? '');
  const setOld = /--max-old-space-size(=|\s)/.test(existing) || /--max-old-space-size(=|\s)/.test(process.env.NODE_OPTIONS ?? '');
  const out: string[] = [];
  if (!setSemi) out.push(MEMORY_V8_FLAGS[0]);
  if (!setOld) out.push(MEMORY_V8_FLAGS[1]);
  return out;
}
