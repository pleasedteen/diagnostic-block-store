import * as fs from 'node:fs/promises';

/** Write a whole buffer at a position, looping over short writes. */
export async function writeAll(
  fh: fs.FileHandle,
  buf: Buffer,
  position: number,
): Promise<void> {
  let done = 0;
  while (done < buf.length) {
    const { bytesWritten } = await fh.write(buf, done, buf.length - done, position + done);
    if (bytesWritten <= 0) throw new Error('short write');
    done += bytesWritten;
  }
}

/** Read exactly `length` bytes at `position`; returns null on EOF / short read. */
export async function readExact(
  fh: fs.FileHandle,
  length: number,
  position: number,
  scratch?: Buffer,
): Promise<Buffer | null> {
  const buf = scratch && scratch.length >= length ? scratch.subarray(0, length) : Buffer.allocUnsafe(length);
  let done = 0;
  while (done < length) {
    const { bytesRead } = await fh.read(buf, done, length - done, position + done);
    if (bytesRead <= 0) return null;
    done += bytesRead;
  }
  return buf;
}

export async function fsyncDir(dir: string): Promise<void> {
  let fh: fs.FileHandle | undefined;
  try {
    fh = await fs.open(dir, 'r');
    await fh.sync();
  } catch {
    // Some filesystems do not support fsync on directories. The rename is
    // still atomic; durability of the rename is best-effort there.
  } finally {
    await fh?.close().catch(() => undefined);
  }
}

export async function atomicWriteFile(dir: string, name: string, data: Buffer): Promise<void> {
  const tmp = `${dir}/.${name}.${process.pid}.${Date.now()}.tmp`;
  const fh = await fs.open(tmp, 'w');
  try {
    await writeAll(fh, data, 0);
    await fh.sync();
  } finally {
    await fh.close();
  }
  await fs.rename(tmp, `${dir}/${name}`);
  await fsyncDir(dir);
}
