/** Byte-order comparisons and range predicate shared by disk and index code. */
const encoder = new TextEncoder();

/**
 * Latin-1 strings (every char <= 0xff) compare identically as JS strings and as
 * UTF-8 bytes, which is why device keys use a printable Latin-1 encoding: they
 * sort correctly without allocating, and each key costs one byte per character
 * of string storage instead of the two bytes V8 spends on UTF-16.
 */
export function isAscii(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) > 0x7f) return false;
  }
  return true;
}

export function compareKeyBytes(a: string, b: string): number {
  if (a === b) return 0;
  if (isAscii(a) && isAscii(b)) return a < b ? -1 : 1;
  const ab = encoder.encode(a);
  const bb = encoder.encode(b);
  return Buffer.compare(Buffer.from(ab.buffer, ab.byteOffset, ab.byteLength), Buffer.from(bb.buffer, bb.byteOffset, bb.byteLength));
}

export function keyInRange(key: string, from: string, to: string | null): boolean {
  if (compareKeyBytes(key, from) < 0) return false;
  return to === null || compareKeyBytes(key, to) < 0;
}

export function byteLength(s: string): number {
  return isAscii(s) ? s.length : encoder.encode(s).byteLength;
}
