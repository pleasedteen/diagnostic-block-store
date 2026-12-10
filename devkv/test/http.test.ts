import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import type { AddressInfo } from 'node:net';
import { Store } from '../src/store.js';
import { createServer } from '../src/server.js';

let dir = '';
let store: Store;
let server: import('node:http').Server;
let base = '';

before(async () => {
  dir = await fs.mkdtemp(path.join(os.tmpdir(), 'devkv-http-'));
  store = await Store.open({ dir, fsync: false });
  server = createServer(store);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
after(async () => {
  await new Promise<void>((r) => server.close(() => r()));
  await store.close();
});

function binaryBatch(ops: ({ put: [string, Buffer] } | { del: string } | { clear: [string, string | null] })[]): Buffer {
  const parts: Buffer[] = [];
  for (const op of ops) {
    if ('put' in op) {
      const [key, value] = op.put;
      const kb = Buffer.from(key);
      const h = Buffer.alloc(3);
      h.writeUInt8(1, 0);
      h.writeUInt16LE(kb.length, 1);
      const vl = Buffer.alloc(4);
      vl.writeUInt32LE(value.length);
      parts.push(h, kb, vl, value);
    } else if ('del' in op) {
      const kb = Buffer.from(op.del);
      const h = Buffer.alloc(3);
      h.writeUInt8(2, 0);
      h.writeUInt16LE(kb.length, 1);
      parts.push(h, kb);
    } else {
      const [from, to] = op.clear;
      const fb = Buffer.from(from);
      const tb = to === null ? Buffer.alloc(0) : Buffer.from(to);
      const h = Buffer.alloc(3);
      h.writeUInt8(3, 0);
      h.writeUInt16LE(fb.length, 1);
      const tl = Buffer.alloc(2);
      tl.writeUInt16LE(tb.length);
      parts.push(h, fb, tl, tb);
    }
  }
  const head = Buffer.alloc(9);
  head.write('DKVB1', 0, 'ascii');
  head.writeUInt32LE(ops.length, 5);
  return Buffer.concat([head, ...parts]);
}

test('binary batch, get, scan, snapshot, delete, compact over HTTP', async () => {
  const body = binaryBatch([
    { put: ['dev/a', Buffer.from('A-value')] },
    { put: ['dev/b', Buffer.from([0, 1, 2, 3, 255])] },
    { put: ['dev/c', Buffer.from('C-value')] },
  ]);
  let res = await fetch(`${base}/batch`, { method: 'POST', body: new Uint8Array(body) });
  assert.equal(res.status, 200);
  const ack = await res.json();
  assert.equal(ack.put, 3);

  res = await fetch(`${base}/get?keys=dev/a,dev/b,dev/missing`);
  let doc = await res.json();
  assert.equal(doc.results.length, 3);
  assert.equal(Buffer.from(doc.results[0].value, 'base64').toString(), 'A-value');
  assert.deepEqual([...Buffer.from(doc.results[1].value, 'base64')], [0, 1, 2, 3, 255]);
  assert.equal(doc.results[2].value, null);

  res = await fetch(`${base}/snapshot`, { method: 'POST', body: JSON.stringify({ name: 's1' }) });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).name, 's1');

  // clear [dev/a, dev/c) and rewrite b, in one binary batch
  const b2 = binaryBatch([{ clear: ['dev/a', 'dev/c'] }, { put: ['dev/b', Buffer.from('B2')] }]);
  res = await fetch(`${base}/batch`, { method: 'POST', body: new Uint8Array(b2) });
  assert.equal(res.status, 200);

  res = await fetch(`${base}/get?keys=dev/a,dev/b,dev/c&snapshot=s1`);
  doc = await res.json();
  assert.deepEqual(doc.results.map((r: { value: string | null }) => r.value && Buffer.from(r.value, 'base64').toString()), ['A-value', Buffer.from([0, 1, 2, 3, 255]).toString(), 'C-value']);
  res = await fetch(`${base}/get?keys=dev/a,dev/b,dev/c`);
  doc = await res.json();
  assert.deepEqual(doc.results.map((r: { value: string | null }) => r.value && Buffer.from(r.value, 'base64').toString()), [null, 'B2', 'C-value']);

  res = await fetch(`${base}/scan?from=dev/&to=dev0`);
  doc = await res.json();
  assert.deepEqual(doc.results.map((r: { key: string }) => r.key), ['dev/b', 'dev/c']);

  // JSON batch with base64
  res = await fetch(`${base}/batch`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ put: [{ key: 'dev/d', value: Buffer.from('DD').toString('base64') }], delete: ['dev/c'] }),
  });
  assert.equal(res.status, 200);
  res = await fetch(`${base}/get?keys=dev/c,dev/d`);
  doc = await res.json();
  assert.deepEqual(doc.results.map((r: { value: string | null }) => r.value && Buffer.from(r.value, 'base64').toString()), [null, 'DD']);

  res = await fetch(`${base}/snapshots`);
  doc = await res.json();
  assert.deepEqual(doc.snapshots.map((s: { name: string }) => s.name), ['s1']);

  res = await fetch(`${base}/compact`, { method: 'POST' });
  assert.equal(res.status, 200);
  const rep = await res.json();
  assert.equal(rep.keptVersions >= 1, true);

  res = await fetch(`${base}/get?keys=dev/a,dev/b,dev/c&snapshot=s1`);
  doc = await res.json();
  assert.deepEqual(doc.results.map((r: { value: string | null }) => r.value && Buffer.from(r.value, 'base64').toString()), ['A-value', Buffer.from([0, 1, 2, 3, 255]).toString(), 'C-value']);

  res = await fetch(`${base}/snapshot?name=s1`, { method: 'DELETE' });
  assert.equal(res.status, 200);
  res = await fetch(`${base}/get?keys=dev/a&snapshot=s1`);
  assert.equal(res.status, 404);
});

test('errors are reported with status codes', async () => {
  let res = await fetch(`${base}/batch`, { method: 'POST', body: new Uint8Array(Buffer.from('garbage')) });
  assert.equal(res.status, 400);
  assert.equal((await res.json()).error, 'bad_batch');
  res = await fetch(`${base}/get?keys=`); // empty keys
  assert.equal(res.status, 400);
  res = await fetch(`${base}/nope`);
  assert.equal(res.status, 404);
});

test('branches over HTTP: fork, scoped writes, reads, scan and lifecycle', async () => {
  const P = 'dev/httpbr/';
  const j = (o: unknown) => ({ method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(o) });

  let res = await fetch(`${base}/batch`, j({ put: [{ key: `${P}a`, value: Buffer.from('A0').toString('base64') }, { key: `${P}b`, value: Buffer.from('B0').toString('base64') }] }));
  assert.equal(res.status, 200);

  res = await fetch(`${base}/snapshot`, j({ name: 'br-base' }));
  assert.equal(res.status, 200);

  res = await fetch(`${base}/branch`, j({ name: 'br1', snapshot: 'br-base' }));
  assert.equal(res.status, 200);
  const created = await res.json();
  assert.equal(created.name, 'br1');
  assert.ok(created.id > 0);

  res = await fetch(`${base}/branches`);
  assert.deepEqual((await res.json()).branches.map((b: { name: string }) => b.name), ['br1']);

  // A branch-scoped write does not touch the mainline.
  res = await fetch(`${base}/batch?branch=br1`, j({ put: [{ key: `${P}a`, value: Buffer.from('A1-branch').toString('base64') }] }));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).branch, created.id);

  res = await fetch(`${base}/get?keys=${P}a&branch=br1`);
  assert.equal(Buffer.from((await res.json()).results[0].value, 'base64').toString(), 'A1-branch');
  res = await fetch(`${base}/get`, j({ keys: [`${P}a`], branch: 'br1' }));
  assert.equal(Buffer.from((await res.json()).results[0].value, 'base64').toString(), 'A1-branch');
  res = await fetch(`${base}/get?keys=${P}a`);
  assert.equal(Buffer.from((await res.json()).results[0].value, 'base64').toString(), 'A0');

  // Branch scan and a clear+rewrite over HTTP.
  res = await fetch(`${base}/scan?from=${P}&to=dev0&branch=br1`);
  assert.deepEqual((await res.json()).results.map((r: { key: string }) => r.key), [`${P}a`, `${P}b`]);
  res = await fetch(`${base}/batch?branch=br1`, j({
    clear: [{ from: `${P}a`, to: `${P}c` }],
    put: [{ key: `${P}b`, value: Buffer.from('B1-branch').toString('base64') }],
  }));
  assert.equal(res.status, 200);
  res = await fetch(`${base}/get?keys=${P}a,${P}b&branch=br1`);
  assert.deepEqual(
    (await res.json()).results.map((r: { value: string | null }) => (r.value ? Buffer.from(r.value, 'base64').toString() : null)),
    [null, 'B1-branch'],
  );

  // Forking from an unknown snapshot, and writing to an unknown branch, are 404s.
  res = await fetch(`${base}/branch`, j({ name: 'brX', snapshot: 'nope' }));
  assert.equal(res.status, 404);
  res = await fetch(`${base}/batch?branch=ghost`, j({ put: [{ key: `${P}z`, value: Buffer.from('Z').toString('base64') }] }));
  assert.equal(res.status, 404);

  // Drop the branch; its reads 404 and it leaves the listing.
  res = await fetch(`${base}/branch?name=br1`, { method: 'DELETE' });
  assert.equal(res.status, 200);
  res = await fetch(`${base}/get?keys=${P}a&branch=br1`);
  assert.equal(res.status, 404);
});
