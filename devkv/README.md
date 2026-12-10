# devkv — local key/value service for binary diagnostic blocks

A crash-safe, append-only key/value store for ordered device keys holding binary
diagnostic blocks. It supports multi-key atomic batches, named snapshots,
writable diagnostic branches forked from a snapshot, and online compaction that
reclaims old data without stopping clients.

* TypeScript, Node.js ≥ 22 (uses `node:zlib` `crc32`; no runtime dependencies).
* Optional local HTTP JSON/binary API (`src/server.ts`).
* One command replays the acceptance workload in both "normal" and
  "hard-killed" modes and prints readback results and limit judgements.
* A second replay (`npm run branch-replay`) drives the branch feature through
  its own hard-kill and 56 MiB disk-budget acceptance scenario.

```
npm install
npm run build
npm test                    # unit + crash + concurrency + branch tests
npm run replay              # full acceptance replay (both scenarios)
npm run branch-replay       # diagnostic-branch acceptance replay (hard kill + 56 MiB)
npm run replay -- --scale 1/16 --mode crash   # quick rehearsal
npm run serve               # HTTP API on 127.0.0.1:7070, data in ./data
```

---

## 1. Guarantees

| Requirement | Mechanism |
| --- | --- |
| Batch write is all-or-nothing | A batch is DATA frames followed by one CRC'd COMMIT frame. A batch exists only if the COMMIT frame is complete; recovery ignores and truncates anything after the last COMMIT. |
| A multi-key read sees exactly one committed state | Reads capture one sequence number `R` and resolve every key against it. Nothing becomes visible before its commit frame is fsynced. |
| Write ack means durable | The API responds only after the batch bytes and a state update are fsynced (with `fsync` enabled, the default). |
| Same batch may clear a range and re-write part of it | Operations get increasing sequence numbers in batch order (clears, then deletes, then puts). The later put wins for the same key. |
| Named snapshots keep their creation view | A snapshot is a retention point (a sequence number). The index keeps every version visible at some retention point, so snapshots never copy data and compaction cannot change them. |
| Writable branches fork a snapshot and stay independent of it | A branch stores the snapshot's sequence number (`forkSeq`) plus its own branch id and head. It reads mainline records up to the fork and its own tagged records. Deleting the snapshot, or re-taking one with the same name, never changes the branch. |
| Mainline and branches share bytes, then diverge cheaply | Every record names its owning branch id (0 = mainline). All views share one segment pool, so a branch fork copies nothing; only the versions a view actually changes are stored. |
| Background cleanup reclaims what no view can see | Compaction rewrites exactly the versions the mainline, a snapshot, or a branch head observes, then atomically swaps the live file set. Everything else is dropped. |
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

* Every mutation (put, exact delete, range clear expanded per key) gets a
  globally increasing `seq` assigned in commit order.
* The visible version of a key at `R` is the one with the greatest `seq ≤ R`.
  A tombstone there means "absent".
* A snapshot stores one `R`. The current view is `R = current seq`.

This is what makes snapshots free and compaction exact: the in-memory index
holds, per key, exactly the versions that some retention point (a snapshot, a
branch head, or "now") selects. Compaction rewrites those and nothing else.

### Branches

A **branch** is a writable view forked from a named snapshot. It records the
snapshot's mainline sequence number as its `forkSeq`, a stable branch id, and
its own head sequence. Every record on disk carries a `branch` field (0 for the
mainline); a branch read at its head accepts:

* mainline records (`branch = 0`) with `seq ≤ forkSeq`, and
* its own records with `seq ≤ headSeq`.

Mainline records past the fork and the records of every other branch are
invisible to it, so the mainline and any number of branches can batch writes,
clear ranges, and re-write keys independently. Consequences worth relying on:

* **Forking copies no data.** The branch is just metadata plus a view selector;
  it reads the same segments the mainline does.
* **The snapshot's lifecycle cannot change the branch.** The fork point is the
  stored `forkSeq`, not the snapshot name. Deleting the source snapshot, or
  creating a new snapshot with the same name, leaves the branch's data intact.
* **One global clock.** Batch ids and sequence numbers are shared across views,
  so a branch batch uses the exact same append/fsync/COMMIT crash machinery and
  ordering rules as a mainline batch.
* **Retention is view-aware.** The index and compaction keep a version only if
  the mainline "now", a snapshot, or some branch head observes it. Shared
  fork-point bytes are therefore stored once even after the mainline and the
  branch have both rewritten the same keys; dropping a branch makes its private
  records reclaimable on the next compaction.


---

## 3. On-disk format

One directory contains:

```
state.json                 atomic manifest: live segments, active segment,
                           snapshots, branches, next batch/branch ids
seg-00000001.dat ...       immutable segments plus one growing tail
```

`state.json` is replaced with write-temp → fsync → rename → fsync(dir).

### Segment

```
header frame   MAGIC "DEVKV002" (8) | CRC32(MAGIC) (u32)
frames         KIND(u8) | LEN(u32) | CRC32(KIND,LEN,payload) (u32) | payload
```

* **DATA** payload
  ```
  batchId(u32) | count(u32)
  | firstKeyLen(u16) | firstKey | lastKeyLen(u16) | lastKey
  | zero padding to a fixed prefix | record*
  record = seq(u32) | branch(u32) | flags(u8) | keyLen(u16) | key | valueLen(u32) | value
  ```
  `branch` is 0 for mainline records and the branch id for branch records.
  Bit 0 of `flags` marks a tombstone. Records are sorted by `(key, seq)`. The
  first/last key in the fixed prefix lets a range scan skip a frame without
  reading its records.
* **COMMIT** payload
  ```
  {"t":"commit","b":batchId,"seq":maxSeq,"minSeq":minSeq,"rec":n,"bytes":n}
  ```
  Rewrites produced by compaction use batch id 0; their COMMIT frame records the
  sequence range so recovery can rebuild the clock even without `state.json`.

### Batch rules

* A batch is DATA frames terminated by exactly one COMMIT frame.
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
| `GET /stats` | – | `{seq, snapshots[], branches[], bytes, reclaimableBytes, compacting, lastCompaction}` |
| `POST /batch` | binary or JSON batch (below); add `?branch=name` for a branch write | `{batch, seq, branch, put, deleted, bytes}` |
| `GET /get` | `?keys=a,b,c&snapshot=name` **or** `&branch=name` | `{results:[{key, value\|null}]}` |
| `POST /get` | `{"keys":[...], "snapshot":"name"?}` or `{"branch":"name"}` | same |
| `GET /scan` | `?from=&to=&limit=&snapshot=` or `&branch=` (`to` exclusive, optional) | `{results:[{key,size,value}]}` |
| `POST /snapshot` | `{"name":"..."}` or `?name=` | `{name, seq, createdAt}` |
| `GET /snapshots` | – | `{snapshots:[{name,seq,createdAt}]}` |
| `DELETE /snapshot` | `?name=` | `{dropped}` |
| `POST /branch` | `{"name":"...","snapshot":"..."}` or `?name=&snapshot=` | `{name, id, forkSeq, headSeq, source, createdAt}` |
| `GET /branches` | – | `{branches:[{name,id,forkSeq,headSeq,source,createdAt}]}` |
| `DELETE /branch` | `?name=` | `{dropped}` |
| `POST /compact` | – | compaction report |

Reads accept either `snapshot` or `branch` (never both); with neither, they
read the current mainline view. Branch and snapshot names share one namespace
and use letters, digits, dot, dash and underscore.

Errors: `{error, message}` with 400 (bad request), 404 (unknown snapshot/branch/
route), 409 (name exists), 413 (body too large), 500 (corruption/internal),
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

// Fork a writable diagnostic branch from the snapshot.
const branch = await store.createBranch('diag', 'audit-1');
await store.writeBatch(
  { clear: [{ from: 'dev/b', to: 'dev/c' }], put: [{ key: 'dev/b', value: Buffer.from('B*') }] },
  'diag',
);
const branchRows = await store.get(['dev/a', 'dev/b'], undefined, 'diag'); // branch view
await store.dropSnapshot('audit-1');   // the branch keeps its data regardless
await store.compact();                 // online; branch and mainline stay readable
await store.close();
```

Reads take an optional snapshot name then an optional branch name
(`get(keys, snapshot?, branch?)`, `scan(..., snapshot?, branch?)`); supply at
most one. `writeBatch(req, branchName?)` writes to the mainline by default or to
the named branch.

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

## 8. Branch acceptance replay

`npm run branch-replay` runs the diagnostic-branch scenario in real child
processes (so the hard kill is genuine):

1. Write **48 MiB** of incompressible data (1024 keys × 48 KiB) and snapshot it
   as `fork-point`.
2. Fork a writable branch `diag` from that snapshot.
3. The mainline rewrites a contiguous **16 MiB** interval (341 keys) in one
   batch; in the same step the branch clears that same interval and writes
   **1 MiB** back (22 keys) in its own batch. Both batches are fully
   acknowledged.
4. The storage process is `SIGKILL`ed right after the last ack; a torn,
   uncommitted batch is appended to the tail. A fresh process must reopen and
   read back **both complete views** (all 1024 keys in the mainline and all
   1024 in the branch).
5. The source snapshot is deleted (and a same-named one re-taken to prove the
   branch is unaffected); with writes paused, compaction settles and the whole
   storage directory is measured.

Judged limits and observed result:

* every mainline and branch key reads back correctly after the hard kill;
* the branch view is unchanged after the snapshot is deleted and re-created;
* persisted bytes after settled compaction **≈ 49 MiB, limit 56 MiB**.

The margin comes from view-aware retention: the 32 MiB of fork-point data the
two views still share is stored once, alongside only the 16 MiB mainline
rewrite and the 1 MiB branch write-back (plus frame/segment overhead).

---

## 9. Tests

`npm test` covers:

* batch atomicity, clear-then-rewrite, deletes, ordered scans;
* snapshot stability across overwrites, compaction, and reopen;
* branch forking, independent mainline/branch writes and clears, multi-branch
  isolation, snapshot deletion/re-take stability, branch-head crash recovery,
  branch compaction/dedup and branch-drop reclamation;
* torn tail, persisted-but-uncommitted batch, half-written segment header,
  interrupted-compaction residue;
* reads, snapshot reads, and writes completing while compaction runs;
* tail rotation during compaction;
* reads in flight across the compaction swap (file pinning);
* automatic background maintenance;
* the HTTP surface end to end, including the branch routes.

## 10. Known limits

* One writer process per directory; there is no multi-process coordination.
* The on-disk format moved from `DEVKV001` to `DEVKV002` (records gained a
  branch id); a store written by the older format must be re-created.
* Compaction memory is bounded by the index (a fixed-size slot per retained
  version) plus one frame and one value, not by the dataset.
* `POST /batch` bodies are capped at 64 MiB.
* Keys must be ≤ 1024 bytes; values are bounded only by the batch body limit.
