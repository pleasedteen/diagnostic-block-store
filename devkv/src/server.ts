/**
 * Local HTTP API.
 *
 *   GET  /health
 *   POST /batch                 varbinary body, see below; ?branch= for branch writes
 *   GET  /get?keys=a,b&snapshot=s   or   &branch=br
 *   POST /get                   JSON {"keys":[...],"snapshot":"..."} | {"branch":"..."}
 *   GET  /scan?from=&to=&limit=&snapshot= | &branch=
 *   POST /snapshot              JSON {"name"}
 *   GET  /snapshots
 *   DELETE /snapshot?name=
 *   POST /branch                JSON {"name","snapshot"}
 *   GET  /branches
 *   DELETE /branch?name=
 *   POST /compact
 *   GET  /stats
 *
 * POST /batch accepts either JSON or the compact binary encoding documented in
 * the README.  Responses are JSON.
 */
import * as http from 'node:http';
import { Buffer } from 'node:buffer';
import { ApiError } from './errors.js';
import { Store, type BatchRequest } from './store.js';

const MAX_BODY = 64 * 1024 * 1024;

function send(res: http.ServerResponse, status: number, body: unknown): void {
  const data = Buffer.from(JSON.stringify(body), 'utf8');
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': data.length });
  res.end(data);
}

async function readBody(req: http.IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const c of req) {
    const b = c as Buffer;
    total += b.length;
    if (total > MAX_BODY) throw new ApiError(413, 'too_large', 'request body too large');
    chunks.push(b);
  }
  return Buffer.concat(chunks);
}

/**
 * Binary batch body:
 *   MAGIC "DKVB1" (5) | opCount(u32) | op*
 *   op = 1 put:    keyLen(u16) | key | valueLen(u32) | value
 *        2 delete: keyLen(u16) | key
 *        3 clear:  fromLen(u16) | from | toLen(u16) | to   (toLen 0 = unbounded)
 */
function parseBinaryBatch(body: Buffer): BatchRequest {
  if (body.length < 9 || body.subarray(0, 5).toString('ascii') !== 'DKVB1') {
    throw new ApiError(400, 'bad_batch', 'bad batch magic');
  }
  const count = body.readUInt32LE(5);
  let off = 9;
  const req: Required<BatchRequest> = { put: [], clear: [], delete: [] };
  for (let i = 0; i < count; i++) {
    if (off + 1 > body.length) throw new ApiError(400, 'bad_batch', 'truncated op');
    const op = body.readUInt8(off);
    off += 1;
    if (op === 1 || op === 2) {
      if (off + 2 > body.length) throw new ApiError(400, 'bad_batch', 'truncated key length');
      const klen = body.readUInt16LE(off);
      off += 2;
      if (off + klen > body.length) throw new ApiError(400, 'bad_batch', 'truncated key');
      const key = body.toString('utf8', off, off + klen);
      off += klen;
      if (op === 2) {
        req.delete.push(key);
      } else {
        if (off + 4 > body.length) throw new ApiError(400, 'bad_batch', 'truncated value length');
        const vlen = body.readUInt32LE(off);
        off += 4;
        if (off + vlen > body.length) throw new ApiError(400, 'bad_batch', 'truncated value');
        req.put.push({ key, value: Buffer.from(body.subarray(off, off + vlen)) });
        off += vlen;
      }
    } else if (op === 3) {
      if (off + 2 > body.length) throw new ApiError(400, 'bad_batch', 'truncated range');
      const flen = body.readUInt16LE(off);
      off += 2;
      if (off + flen + 2 > body.length) throw new ApiError(400, 'bad_batch', 'truncated range');
      const from = body.toString('utf8', off, off + flen);
      off += flen;
      const tlen = body.readUInt16LE(off);
      off += 2;
      if (off + tlen > body.length) throw new ApiError(400, 'bad_batch', 'truncated range');
      const to = tlen === 0 ? null : body.toString('utf8', off, off + tlen);
      off += tlen;
      req.clear.push({ from, to });
    } else {
      throw new ApiError(400, 'bad_batch', `unknown op ${op}`);
    }
  }
  if (off !== body.length) throw new ApiError(400, 'bad_batch', 'trailing bytes in batch');
  return req;
}

function parseJsonBatch(body: Buffer): BatchRequest {
  let doc: unknown;
  try {
    doc = JSON.parse(body.toString('utf8'));
  } catch {
    throw new ApiError(400, 'bad_json', 'body is not valid JSON');
  }
  if (typeof doc !== 'object' || doc === null) throw new ApiError(400, 'bad_json', 'expected an object');
  const d = doc as Record<string, unknown>;
  const req: BatchRequest = {};
  if (Array.isArray(d.put)) {
    req.put = d.put.map((p: unknown) => {
      const o = p as { key?: unknown; value?: unknown };
      let value: Buffer;
      if (typeof o.value === 'string') value = Buffer.from(o.value, 'base64');
      else if (Array.isArray(o.value)) value = Buffer.from(o.value as number[]);
      else throw new ApiError(400, 'bad_batch', 'put.value must be base64 or a byte array');
      return { key: String(o.key), value };
    });
  }
  if (Array.isArray(d.delete)) req.delete = d.delete.map(String);
  if (Array.isArray(d.clear)) {
    req.clear = d.clear.map((c: unknown) => {
      const o = c as { from?: unknown; to?: unknown };
      return { from: String(o.from), to: o.to === undefined || o.to === null ? null : String(o.to) };
    });
  }
  return req;
}

export function createServer(store: Store): http.Server {
  return http.createServer((req, res) => {
    handle(store, req, res).catch((err: unknown) => {
      if (res.headersSent) {
        res.destroy();
        return;
      }
      if (err instanceof ApiError) send(res, err.status, { error: err.code, message: err.message });
      else send(res, 500, { error: 'internal', message: (err as Error).message });
    });
  });
}

async function handle(store: Store, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const p = url.pathname;
  const snap = url.searchParams.get('snapshot') ?? undefined;
  const branchQ = url.searchParams.get('branch') ?? undefined;

  if (req.method === 'GET' && p === '/health') {
    send(res, 200, { ok: true, seq: store.currentSeq(), compacting: store.isCompacting });
    return;
  }

  if (req.method === 'GET' && p === '/stats') {
    const snaps = store.listSnapshots();
    const branches = store.listBranches();
    send(res, 200, {
      seq: store.currentSeq(),
      snapshots: snaps,
      branches,
      bytes: store.totalBytesOnDisk(),
      reclaimableBytes: store.garbageBytes(),
      compacting: store.isCompacting,
      lastCompaction: store.compactionReport,
    });
    return;
  }

  if (p === '/batch') {
    if (req.method !== 'POST') throw new ApiError(405, 'method', 'use POST');
    const body = await readBody(req);
    const isJson = (req.headers['content-type'] ?? '').includes('json');
    const parsed = isJson ? parseJsonBatch(body) : parseBinaryBatch(body);
    const ack = await store.writeBatch(parsed, branchQ);
    send(res, 200, ack);
    return;
  }

  if (p === '/get') {
    if (req.method === 'GET') {
      const keys = (url.searchParams.get('keys') ?? '').split(',').filter((k) => k.length > 0);
      const rows = await store.get(keys, snap, branchQ);
      send(res, 200, { results: rows.map((r) => ({ key: r.key, value: r.value?.toString('base64') ?? null })) });
      return;
    }
    if (req.method === 'POST') {
      const body = await readBody(req);
      let doc: { keys?: unknown; snapshot?: unknown; branch?: unknown };
      try {
        doc = JSON.parse(body.toString('utf8'));
      } catch {
        throw new ApiError(400, 'bad_json', 'body is not valid JSON');
      }
      if (!Array.isArray(doc.keys)) throw new ApiError(400, 'bad_request', 'keys must be an array');
      const snapshot = doc.snapshot ? String(doc.snapshot) : snap;
      const branch = doc.branch ? String(doc.branch) : branchQ;
      const rows = await store.get(doc.keys.map(String), snapshot, branch);
      send(res, 200, { results: rows.map((r) => ({ key: r.key, value: r.value?.toString('base64') ?? null })) });
      return;
    }
    throw new ApiError(405, 'method', 'use GET or POST');
  }

  if (req.method === 'GET' && p === '/scan') {
    const from = url.searchParams.get('from');
    if (!from) throw new ApiError(400, 'bad_request', 'from is required');
    const to = url.searchParams.get('to');
    const limitRaw = url.searchParams.get('limit');
    const rows = await store.scan(from, to ?? null, limitRaw === null ? undefined : Number(limitRaw), snap, branchQ);
    send(res, 200, {
      results: rows.map((r) => ({ key: r.key, size: r.size, value: r.value.toString('base64') })),
    });
    return;
  }

  if (p === '/snapshot') {
    if (req.method === 'POST') {
      const body = await readBody(req);
      let name: string | undefined;
      try {
        const doc = JSON.parse(body.toString('utf8')) as { name?: unknown };
        if (doc && typeof doc.name === 'string') name = doc.name;
      } catch {
        throw new ApiError(400, 'bad_json', 'body is not valid JSON');
      }
      if (name === undefined) name = url.searchParams.get('name') ?? undefined;
      if (!name) throw new ApiError(400, 'bad_request', 'name is required');
      send(res, 200, await store.snapshot(name));
      return;
    }
    if (req.method === 'DELETE') {
      const name = url.searchParams.get('name');
      if (!name) throw new ApiError(400, 'bad_request', 'name is required');
      await store.dropSnapshot(name);
      send(res, 200, { dropped: name });
      return;
    }
    throw new ApiError(405, 'method', 'use POST or DELETE');
  }

  if (req.method === 'GET' && p === '/snapshots') {
    send(res, 200, { snapshots: store.listSnapshots() });
    return;
  }

  if (p === '/branch') {
    if (req.method === 'POST') {
      const body = await readBody(req);
      let name: string | undefined;
      let snapshot: string | undefined;
      try {
        const doc = JSON.parse(body.toString('utf8')) as { name?: unknown; snapshot?: unknown };
        if (doc && typeof doc.name === 'string') name = doc.name;
        if (doc && typeof doc.snapshot === 'string') snapshot = doc.snapshot;
      } catch {
        throw new ApiError(400, 'bad_json', 'body is not valid JSON');
      }
      if (name === undefined) name = url.searchParams.get('name') ?? undefined;
      if (snapshot === undefined) snapshot = url.searchParams.get('snapshot') ?? undefined;
      if (!name) throw new ApiError(400, 'bad_request', 'branch name is required');
      if (!snapshot) throw new ApiError(400, 'bad_request', 'source snapshot is required');
      send(res, 200, await store.createBranch(name, snapshot));
      return;
    }
    if (req.method === 'DELETE') {
      const name = url.searchParams.get('name');
      if (!name) throw new ApiError(400, 'bad_request', 'name is required');
      await store.dropBranch(name);
      send(res, 200, { dropped: name });
      return;
    }
    throw new ApiError(405, 'method', 'use POST or DELETE');
  }

  if (req.method === 'GET' && p === '/branches') {
    send(res, 200, { branches: store.listBranches() });
    return;
  }

  if (req.method === 'POST' && p === '/compact') {
    send(res, 200, await store.compact());
    return;
  }

  throw new ApiError(404, 'not_found', `no route for ${req.method} ${p}`);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const dir = process.env.DEVKV_DIR ?? './data';
  const port = Number(process.env.PORT ?? 7070);
  const host = process.env.HOST ?? '127.0.0.1';
  const segmentBytes = Number(process.env.DEVKV_SEGMENT_BYTES ?? 32 * 1024 * 1024);
  const store = await Store.open({ dir, segmentBytes });
  const server = createServer(store);
  server.listen(port, host, () => {
    process.stdout.write(`devkv listening on http://${host}:${port} (dir ${dir})\n`);
  });
  const shutdown = async (): Promise<void> => {
    server.close();
    await store.close();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}
