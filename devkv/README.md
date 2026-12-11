# devkv — local key/value service for binary diagnostic blocks

A crash-safe, append-only key/value store for ordered device keys holding binary
diagnostic blocks. It supports multi-key atomic batches, named snapshots, and
online compaction that reclaims old data without stopping clients.

* TypeScript, Node.js ≥ 22 (uses `node:zlib` `crc32`; no runtime dependencies).
* Optional local HTTP JSON/binary API (`src/server.ts`).
* One command replays the acceptance workload in both "normal" and
  "hard-killed" modes and prints readback results and limit judgements.

```
npm install
npm run build
npm test                    # unit + crash + concurrency tests
npm run replay              # full 256 MiB acceptance replay (both scenarios)
npm run acceptance          # exact 6 MiB / 16384 long-key workload, normal + SIGKILL rounds
npm run replay -- --scale 1/16 --mode crash   # quick rehearsal
npm run serve               # HTTP API on 127.0.0.1:7070, data in ./data
```

`npm run acceptance` (or `./acceptance.sh`, or `/workspace/run-acceptance.sh` from the
repository root) replays the exact long-device-key acceptance from the task
specification in **both** the normal and hard-killed rounds and exits non-zero
unless every checkpoint and every readback passes. See [section 8](#8-the-6-mib-long-key-acceptance-npm-run-acceptance).


---

## 1. Guarantees

| Requirement | Mechanism |
| --- | --- |
| Batch write is all-or-nothing | A batch is DATA frames followed by one CRC'd COMMIT frame. A batch exists only if the COMMIT frame is complete; recovery ignores and truncates anything after the last COMMIT. |
| A multi-key read sees exactly one committed state | Reads capture one sequence number `R` and resolve every key against it. Nothing becomes visible before its commit frame is fsynced. |
| Write ack means durable | The API responds only after the batch bytes and a state update are fsynced (with `fsync` enabled, the default). |
| Same batch may clear a range and re-write part of it | Operations get increasing sequence numbers in batch order (clears, then deletes, then puts). The later put wins for the same key. |
| Named snapshots keep their creation view | A snapshot is a retention point (a sequence number). The index keeps every version visible at some retention point, so snapshots never copy data and compaction cannot change them. |
| Background cleanup reclaims what neither the current view nor any snapshot can see | Compaction rewrites exactly the versions some retention point observes, then atomically swaps the live file set. Everything else is dropped. |
| Clients keep working during cleanup | Compaction is seal → copy (no lock) → swap (short lock). Reads and writes run throughout; the tail segment is carried across the swap. |
| Crash during cleanup loses nothing acknowledged | Each step publishes by atomically replacing `state.json`. Before it, only unreferenced files exist (deleted on recovery); after it, the complete output set is live. |
| A partially persisted, unacknowledged batch leaves no trace | Its frames have no COMMIT frame, so readers never see them and recovery truncates them. A torn frame fails CRC and looks like EOF. |
| Bounded disk and memory | Only observable versions are kept; values are streamed in recovery, compaction, and reads, so RSS tracks the index, not the data size. |

---

## 2. Data model

Keys are printable UTF-8 strings up to 1024 bytes. The store is generic; the
acceptance workload uses device keys like `dev/blk/000012345`, whose ASCII
ordering matches byte order, so ordered scans are cheap.

Values are arbitrary binary blocks.

A read is evaluated at a **sequence number** `R`:

* Every mutation (put, exact delete, range clear) gets a globally increasing
  `seq` assigned in commit order. A range clear is one RANGE marker with its own
  seq rather than per-key tombstones.
* The visible version of a key at `R` is the latest operation with `seq ≤ R`:
  the greatest per-key record (`seq`; a tombstone means "absent") or the latest
  covering RANGE marker. A winning tombstone or marker means "absent".
* A snapshot stores one `R`. The current view is `R = current seq`.

This is what makes snapshots free and compaction exact: the in-memory index
holds, per key, exactly the versions that some retention point (a snapshot, or
"now") selects. Compaction rewrites those and nothing else.

---

## 3. On-disk format

One directory contains:

```
state.json                 atomic manifest: live segments, active segment,
                           snapshots, next batch id
seg-00000001.dat ...       immutable segments plus one growing tail
```

`state.json` is replaced with write-temp → fsync → rename → fsync(dir).

### Segment

```
header frame   MAGIC "DEVKV001" (8) | CRC32(MAGIC) (u32)
frames         KIND(u8) | LEN(u32) | CRC32(KIND,LEN,payload) (u32) | payload
```

* **DATA** payload
  ```
  batchId(u32) | count(u32)
  | firstKeyLen(u16) | firstKey | lastKeyLen(u16) | lastKey
  | zero padding to a fixed prefix | record*
  record = seq(u32) | flags(u8) | keyLen(u16) | key | valueLen(u32) | value
  ```
  Bit 0 of `flags` marks a tombstone. Records are sorted by `(key, seq)`. The
  first/last key in the fixed prefix lets a range scan skip a frame without
  reading its records.
* **RANGE** payload (compact range-clear markers)
  ```
  batchId(u32) | count(u32) | rangeRec*
  rangeRec = seq(u32) | fromLen(u16) | fromKey | toLen(u16) | toKey
             (toLen 0 = unbounded)
  ```
  A range clear is recorded once as a RANGE marker instead of expanding into one
  256-byte-key tombstone per covered key. Reads resolve the latest operation
  at `R` across per-key records and RANGE markers by global sequence number, so
  a same-batch put inside the cleared interval (higher seq) wins and a snapshot
  taken before the marker is unaffected. RANGE frames are replayed by recovery
  and copied verbatim by compaction.
* **COMMIT** payload
  ```
  {"t":"commit","b":batchId,"seq":maxSeq,"minSeq":minSeq,"rec":n,"bytes":n,"ranges":m?}
  ```
  Rewrites produced by compaction use batch id 0; their COMMIT frame records the
  sequence range so recovery can rebuild the clock even without `state.json`.

### Batch rules

* A batch is DATA and RANGE frames terminated by exactly one COMMIT frame.
* Readers and recovery only accept batches whose COMMIT frame parses and passes
  its checksum; a truncated or missing COMMIT discards the whole batch.
* Recovery truncates the active segment to the end of the last accepted batch,
  and deletes segment files not named by `state.json` (residue of interrupted
  compactions or writes).

---

## 4. Compaction

Compaction (`POST /compact`, or automatic when invalidated bytes exceed a
threshold) has three phases:

1. **seal** (write lock, fast): stop appending to the current segment by opening
   a new active segment; compute retention points; prune the in-memory index to
   observable versions only; freeze the sorted survivor key list. No values are
   read.
2. **copy** (no lock): stream each survivor's value from its source segment into
   new output segments, batching records into ≤ 1 MiB DATA frames and ≤
   `segmentBytes` files. Clients read and write normally; their new batches go
   to the new active segment, and rotations during this phase are fine.
3. **swap** (write lock, fast): atomically replace `state.json` naming the
   outputs plus the current active segment, retarget the index by streaming the
   output record headers, then unlink the old files. Files still pinned by an
   in-flight read are unlinked when that read finishes.

A crash before the swap leaves only unreferenced output files, which recovery
deletes. A crash after it leaves a complete output set. The active segment is
always carried across, so no acknowledged batch is ever dropped.

Snapshots are unaffected: versions they observe are copied verbatim, and their
sequence numbers are in `state.json`.

---

## 5. HTTP API

Start with `npm run serve` (env: `DEVKV_DIR`, `PORT`, `HOST`,
`DEVKV_SEGMENT_BYTES`). All responses are JSON. Values are base64 in JSON and
raw bytes in the binary batch format.

| Method & path | Body / query | Response |
| --- | --- | --- |
| `GET /health` | – | `{ok, seq, compacting}` |
| `GET /stats` | – | `{seq, snapshots[], bytes, reclaimableBytes, compacting, lastCompaction}` |
| `POST /batch` | binary or JSON batch (below) | `{batch, seq, put, deleted, bytes}` |
| `GET /get` | `?keys=a,b,c&snapshot=name` | `{results:[{key, value\|null}]}` |
| `POST /get` | `{"keys":[...], "snapshot":"name"?}` | same |
| `GET /scan` | `?from=&to=&limit=&snapshot=` (`to` exclusive, optional) | `{results:[{key,size,value}]}` |
| `POST /snapshot` | `{"name":"..."}` or `?name=` | `{name, seq, createdAt}` |
| `GET /snapshots` | – | `{snapshots:[{name,seq,createdAt}]}` |
| `DELETE /snapshot` | `?name=` | `{dropped}` |
| `POST /compact` | – | compaction report |

Errors: `{error, message}` with 400 (bad request), 404 (unknown snapshot/route),
409 (snapshot exists), 413 (body too large), 500 (corruption/internal),
503 (closed).

### Binary batch body

Compact and avoids base64 overhead for large blocks:

```
MAGIC "DKVB1" (5) | opCount(u32) | op*
op = 1 put:    keyLen(u16) | key | valueLen(u32) | value
     2 delete: keyLen(u16) | key
     3 clear:  fromLen(u16) | from | toLen(u16) | to     (toLen 0 = unbounded)
```

Operations are applied in the semantic order **clears → deletes → puts**, with
increasing sequence numbers, so "clear [a,c) and re-write b" in one batch works
as expected. Duplicate keys within a batch are rejected.

### JSON batch body

```json
{"put":[{"key":"dev/blk/000000001","value":"<base64>"}],
 "delete":["dev/blk/000000002"],
 "clear":[{"from":"dev/blk/000000010","to":"dev/blk/000000020"}]}
```

---

## 6. Library use

```ts
import { Store } from './src/store.js';

const store = await Store.open({ dir: './data' });
const ack = await store.writeBatch({
  put: [{ key: 'dev/a', value: Buffer.from([1,2,3]) }],
  clear: [{ from: 'dev/b', to: 'dev/c' }],
});                               // resolves only after fsync
const rows = await store.get(['dev/a'], undefined);       // current view
const snap = await store.snapshot('audit-1');
const old = await store.get(['dev/a'], 'audit-1');         // snapshot view
const page = await store.scan('dev/', 'dev/z', 100, 'audit-1');
await store.compact();                                     // online
await store.close();
```

`StoreOptions`: `segmentBytes` (default 32 MiB), `maxFramePayload` (default
4 MiB), `fsync` (default true), `autoCompact` (default true),
`compactThreshold` (default 0.5).

---

## 7. Acceptance replay

`npm run replay` runs the workload twice, each in its own directory, each in
child processes so a hard kill is real rather than simulated:

1. 256 MiB of incompressible data across ordered keys (`dev/blk/...`, 1 KiB
   values).
2. Four rewrites of the same 8 MiB slice, with snapshots `hot-1` … `hot-4`.
3. Twelve overwrites of a different 16 MiB slice, then snapshot `after-cold`.
4. Online maintenance: a compaction while a client clears a 2 MiB range inside
   the hot slice and rewrites half of it; snapshot `online`.
5. Writes pause; compaction finishes; every persisted file is measured.

* **normal** — the storage process runs the workload and maintenance, then a
  fresh process reopens the store and verifies the current view and all
  snapshots.
* **crash** — the storage process is `SIGKILL`ed while compaction is copying.
  A torn, unacknowledged batch is appended to the active segment to model a
  partial write. A fresh process reopens the store, and its peak RSS is measured
  from start until the readback of the affected keys in the current view and the
  four snapshots completes. A separate process then finishes compaction and the
  persisted bytes are measured with writes paused.

Limits judged (both scenarios):

* persisted bytes across the storage directory ≤ 384 MiB;
* crash scenario only: process peak RSS ≤ 192 MiB.

`--scale N` shrinks the dataset while keeping every structural property (useful
for quick runs); `--mode normal|crash`; `--keep` keeps the directories;
`--json` prints machine-readable results.

### Expected figures at full scale

| | normal | crash |
| --- | --- | --- |
| readback checks | all pass (current + 6 snapshots) | all pass (current + 5 snapshots) |
| persisted bytes after finished compaction | ~306 MiB | ~306 MiB |
| peak RSS (crash window) | n/a | ~158 MiB |

The 384 MiB budget is what makes the workload a real test: the raw write volume
is roughly 256 + 4×8 + 12×16 + 8 MiB ≈ 480 MiB, so reaching ~306 MiB requires
reclaiming all superseded versions while keeping every snapshot view intact.

---

## 8. The 6 MiB long-key acceptance (`npm run acceptance`)

The task-specific acceptance is one command that replays **both** the normal and
the hard-killed rounds at the exact specified scale (no scaling):

```
npm run acceptance            # from devkv/  (builds first)
./acceptance.sh                # same, with an automatic npm install if needed
/workspace/run-acceptance.sh   # same, from the repository/workspace root
npm run acceptance -- --keep   # keep the two storage directories under /tmp
npm run acceptance -- --mode normal   # only one round
npm run acceptance -- --json   # machine-readable result
```

The workload (`scripts/acceptance-scenario.ts` is the single source of truth for
keys, blocks, the oracle and the range list):

* 16 384 original device keys, **each key name exactly 256 bytes**, each holding
  a **64-byte** diagnostic block (4 MiB of key names + 1 MiB of blocks).
* Cleanup batch 1 clears interval A = original indices `[0, 8192)` and writes 32
  supplementary 256-byte-key/64-byte-block diagnostics inside A (`A\\B`).
* Cleanup batch 2 clears interval B = `[4096, 12288)` — 8192 keys with a
  4096-key (half) overlap on A — and writes 32 supplements in `B\\A`.
* Named snapshots `before-cleanup` (after seeding) and `between-batches` (after
  batch 1) are retained in `state.json`.
* Because a 256-byte key is copied into every per-key tombstone, expanding an
  8192-key clear would add ~2.1 MiB per batch and blow the 6 MiB checkpoint budget;
  the store therefore records clears as compact **RANGE markers** (section 3),
  one small frame per batch, resolved against per-key records by sequence.

Checkpoints judged (the parent process measures the first two itself over a
stdin handshake while the run child is blocked at the ack moment; the final one
is measured by the parent after the settle child exits):

| checkpoint | measured directory size | limit |
| --- | --- | --- |
| after batch 1 receipt, client stopped | ≈ 5.193 MiB | 6 MiB |
| after batch 2 receipt, client stopped | ≈ 5.206 MiB | 6 MiB |
| after compaction finished (writes paused) | ≈ 5.205 MiB | 6 MiB |

Readback in every fresh process compares against an independent oracle for the
**current** view and both snapshots: all 16 448 union keys by point `get`
(49 344 key checks per verification pass — absent keys included) and 11 ordered
range scans per view (33 scans), covering both intervals, the half overlap,
the non-overlap strips, the untouched tail and the supplement boundary buckets.
Each check compares full 64-byte contents, key order and row counts.

The **normal** round runs the sequence in a child, then a verify child reopens
and checks, then a settle child runs `compact()` and checks again. The **crash**
round runs the identical sequence, starts compaction, and the parent SIGKILLs
the storage child on the first `copy-progress` event (kill lands after the
second batch receipt and after its durable ack); a torn, unacknowledged DATA
tail is appended to the active segment. A fresh verify child performs recovery
(orphan compaction outputs and the torn tail are discarded/truncated) and the
same exhaustive readback; a settle child then finishes compaction and verifies
once more. The command exits `0` only when both rounds pass every checkpoint and
every readback; the kept directories (`--keep`) end as one compacted segment
(~5.205 MiB) plus the 12-byte sealed tail and `state.json`.

---

## 9. Tests

`npm test` covers:

* batch atomicity, clear-then-rewrite, deletes, ordered scans;
* compact RANGE markers: overlapping clears, seq ordering vs same-batch puts,
  snapshot views, reopen recovery, compaction copy and a size regression for
  long-key intervals (`test/range-clear.test.ts`);
* snapshot stability across overwrites, compaction, and reopen;
* torn tail, persisted-but-uncommitted batch, half-written segment header,
  interrupted-compaction residue;
* reads, snapshot reads, and writes completing while compaction runs;
* tail rotation during compaction;
* reads in flight across the compaction swap (file pinning);
* automatic background maintenance;
* the HTTP surface end to end.

## 10. Known limits

* One writer process per directory; there is no multi-process coordination.
* Compaction memory is bounded by the index (a fixed-size slot per retained
  version) plus one frame and one value, not by the dataset.
* `POST /batch` bodies are capped at 64 MiB.
* Keys must be ≤ 1024 bytes; values are bounded only by the batch body limit.
