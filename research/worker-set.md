# Research: a service-shaped mode for lite-worker-pool -- `createWorkerSet`

**Status:** DECIDED 2026-10-05 (all recommendations accepted, E1-E11) and IMPLEMENTED 2026-10-05 in 1.1.0:
`createWorkerSet` in `WorkerPool.js`, `test/WorkerSet.test.js`, `test/torture-set.mjs` (`npm run torture:set`).
Added 2026-12-22: the per-job byte figures of section 2 and E10 are corrected, and E12 (shared-memory lanes) is
decided: PARKED.
**Why now:** the lite-pick capstone (LitePick `research/capstone-pickEcosystem.md`, decided 2026-10-05, C3) needs a
worker layer where a load balancer CHOOSES the worker. lite-pick's ADR 0001 said this is the one place lite-pick
adds value next to this package: keyed, push and heterogeneous dispatch. It is P0 of the capstone.

**Question:** what does lite-worker-pool need so that a caller (lite-pick's `/pool`, or anyone) can run a job on
worker i, queue a few behind it, survive one worker dying, restart that worker alone, and see each worker's load
and readiness -- without touching `map()` and without allocating in our own code per job?

**Short answer:** a second export, `createWorkerSet(workerFn, opts)`, in the same file. Per worker: two jobs in
flight (measured: +71-92% throughput for short jobs over one), a capped FIFO queue behind them, its own state
(STARTING -> READY -> DOWN), and `respawn(i)`. A transform throw fails ONE job; a dead worker fails ITS jobs only.
`map()` and its batch semantics stay exactly as they are -- the two modes never share a queue (Akka makes the
same split: a shared mailbox and keyed routing cannot be combined).

---

## 1. What `map()` does today, and why the service case needs something else

`createWorkerPool(fn).map(items)` is a batch: each worker pulls the next unassigned item (work stealing), results
land by index, one batch at a time, and any worker error rejects the batch and POISONS the pool (dispose and
recreate). All of that is right for a batch. For a service:

| Need | `map()` today | WorkerSet |
|---|---|---|
| Run a job on a CHOSEN worker | no -- workers pull | `submit(i, value)` |
| More than one job per worker | one scratch buffer -> one in flight | k slots + a capped queue |
| One worker dies | the whole pool is poisoned | that worker goes DOWN, its jobs fail, the rest serve |
| Restart one worker | no | `respawn(i)` |
| Is worker i up? how loaded? | `stats()` for the whole pool | `isReady(i)`, `load(i)`, `state(i)` -- 0-alloc reads for health probes |
| Make a worker genuinely slow / flaky (the demo's fault injection) | no | per-worker control values the transform reads |

## 2. Measured on this machine (Node 26.8, 12 cores, `worker_threads`, 32-byte transferred buffer)

**Jobs in flight per worker** (4 workers, jobs/s):

| work per job | 1 in flight | 2 | 4 |
|---|---|---|---|
| none | 207k | 397k | 510k |
| ~0.01 ms | 168k | 287k | 296k |
| ~0.1 ms | 33.6k | 38.9k | 39.2k |

With one job in flight the worker idles for a whole main-thread round trip between jobs; a second slot hides it.
Beyond two the gain on real work is small. -> default 2 (E3).

**Start-up:** a probe that waited a fixed 200-1000 ms before sending failed intermittently under load; with a
READY message from the worker it never failed. -> a READY handshake, and STARTING is not eligible (E6).

**What a job costs the main thread** (`--trace-gc`, pinned 1 MB semi-space, 400k jobs, 2 in flight).
*SUPERSEDED 2026-12-22: these figures are too high for the main thread, see the correction below.*

| | Node 26.8 | Node 22.23 |
|---|---|---|
| Node's MessagePort receive alone (we touch nothing) | ~1.06 KB/job | ~1.44 KB/job |
| + one `Float64Array` view over the returned buffer | ~1.19 KB/job | ~1.56 KB/job |

So per-job allocation is dominated by Node's own messaging (the message event + deserialization), not by any
pool code. The existing `bench/gc-gate.mjs` measures `map()`'s own dispatch over an in-process loopback (< 8 B/op)
and never sees this. We keep that discipline for WorkerSet's own code AND disclose the transport cost (E10).

**Correction, 2026-12-22 (JS heap bytes per job, each thread read by itself):**

| 4 workers, 2 in flight, no work | Node 26.8.2, main | workers | Node 22.23.4, main | workers |
|---|---|---|---|---|
| bare message there and back, no pool code | 363 | 449 | 479 | 600 |
| + one `Float64Array` view per reply | 467 | 449 | 575 | 600 |
| `createWorkerSet`, `post()` + `onSettle` | 448 | 601 | 596 | 754 |
| `map()` (1 in flight, by design; results array included) | 465 | 601 | 600 | 777 |

- In every row the worker makes one view over the buffer to read the job and write the result; the workers' columns
  include it.
- Method: `heapUsed` after minus before over 60,000 jobs, after 20,000 warm-up jobs and a full GC, with a 256 MB
  semi-space; `--trace-gc` showed no GC inside the window (one extra run per row, load 6.7). Workers read with `worker.getHeapStatistics()`. 3 runs per
  row, equal within 2 B. Apple M4 Pro, 12 cores, shared host, load 3.5 to 5.6. Memory outside the JS heap is not
  counted.
- Checks: one extra one-element array per reply reads +56 B on the main thread and 0 on the workers. Summing heap
  growth between GCs from `--trace-gc` (1 MB semi-space, one isolate at a time) gives 357 (Node 26) and 479 (Node 22)
  for the bare message on the main thread. With one view per reply it agrees within 4 B too. For the two pool rows it
  does not: 465..468 and 645..655 for `createWorkerSet`, 439..445 and 617..618 for `map()`, 3 to 10% off the table.
  The cause was not looked for.
- The transport here is the thinnest one that works. The one in `test/torture/harness.mjs` adds 96 B on the main thread.
- Where the old table probably came from: the GCs of ALL threads, each counted as 1 MB, divided by the jobs. Run that
  way (400k jobs, start-up included; KB = 1024 bytes) Node 22.23.4 gives 1.44 and 1.56 KB, the old figures. Node
  26.8.2 gives 1.12 and 1.26 KB, 5.5 to 5.8% above them. The limit set before the run was 5%, so for Node 26 this
  explanation did not pass. The original script was not kept, so it stays an inference. A GC at this setting
  collects less than 1 MB, so the count overstates the bytes as well as mixing the threads.
- What the `0.00 B/op` gate (TS5) sees: with 800 B of garbage added per operation it still passes (2.7 to 3.2 B/op);
  with one kept array per operation it fails (43 B/op). It proves that nothing is kept, not that nothing is allocated.
- The conclusion stands: about 80% of the main thread's bytes per job are Node's messaging, not the pool's.

## 3. Prior art (summarised; full table in the capstone note, section 7)

- **Akka / Pekko:** keyed routing (`ConsistentHashingPool`) and a shared work-stealing mailbox (`BalancingPool`)
  are separate routers and cannot be combined -> `map()` and WorkerSet stay separate.
- **Piscina:** a pluggable `loadBalancer(task, workers)`, idle-first by default, `concurrentTasksPerWorker`,
  `maxQueue` (`'auto'` = threads squared). **poolifier:** per-worker queues opt-in, default size = pool size
  squared, load = executing + queued. **workerpool / threads.js:** one queue, unbounded by default -- do not copy.
- **BookKeeper `OrderedExecutor` / Kafka:** same key -> same thread -> FIFO per key. Per-worker FIFO is what
  makes strict affinity (capstone C8) give per-key ordering.
- **HAProxy `hash-preserve-affinity maxqueue`:** a full queue is a reason to leave the hash target -> a full
  WorkerSet queue rejects immediately with a code, so `/pool` can fail over (or a strict caller can wait).

## 4. Proposed API (one more export from `WorkerPool.js`)

```js
import { createWorkerSet } from '@zakkster/lite-worker-pool';

const set = createWorkerSet((item, ctl) => work(item, ctl), {
  size: 8,            // workers (as createWorkerPool)
  slots: 2,           // jobs in flight per worker (E3)
  queue: 32,          // queued jobs per worker beyond the slots; full -> reject (E4)
  spawn, name,        // as createWorkerPool (injectable transport, used by the tests)
  onSettle,           // optional zero-alloc completion callback for post() (E2)
});

await set.ready();                        // every worker has said READY (or rejects on a start failure)
const r = await set.submit(i, value, { signal });   // Promise<number>; rejects with a coded Error
set.post(i, value, tag);                  // -> boolean accepted; completion via onSettle(i, tag, ok, value)
set.state(i);                             // STARTING | READY | DOWN  (frozen enum)
set.isReady(i); set.load(i);              // 0-alloc reads: health probes, a balancer's inflight
set.kill(i);                              // terminate worker i now (DOWN; its jobs fail LWP_WORKER_DOWN)
await set.respawn(i);                     // fresh worker in slot i; READY after its handshake
set.control(i, ctlValues);                // Float64Array copied to worker i; the transform sees it as `ctl`
set.dispose();
```

Composition with lite-pick (the capstone): `pool.run((i, signal) => set.submit(i, job, { signal }), { tries: 2 })`
-- lite-pick chooses, WorkerSet executes; a rejection (queue full, worker down) is a failed attempt, so `/pool`
fails over to a different worker. `/pool`'s own `inflight[i]` then counts executing + queued for free. WorkerSet
imports nothing from lite-pick (and lite-pick nothing from it).

## 5. Decisions needed

1. **E1 Shape:** a second export `createWorkerSet` in `WorkerPool.js` (single main file law), `map()` untouched
   (recommended). Name alternatives: `createWorkerService`, `createWorkerFleet`.
2. **E2 Two completion paths:** `submit()` -> Promise (what `/pool` needs; one Promise per job, like any async
   API) AND `post()` + `onSettle` callback, which allocates nothing in our code per job (the zero-GC path for
   callers that do not need a Promise). `submit` is built on the same internals. Recommended: both.
   *Corrected 2026-12-22:* `post()` creates no Promise and no closure per job and keeps nothing; over real threads
   each reply also needs one new `Float64Array` view.
3. **E3 Slots:** default 2 jobs in flight per worker (measured above); configurable 1-8.
4. **E4 Queue:** a fixed-capacity FIFO ring per worker (default 32, never unbounded); a full queue REJECTS at
   once with `LWP_QUEUE_FULL` (no waiting inside the set -- the caller decides: fail over, or retry later).
5. **E5 Failure isolation:** a transform throw rejects only that job (`LWP_TRANSFORM`, with the message); the
   worker stays READY and its buffer comes back (the set-mode worker body returns it flagged -- scratch grows to
   24 bytes). A worker death or `kill(i)`: worker i goes DOWN, its in-flight and queued jobs reject
   `LWP_WORKER_DOWN`, every other worker keeps serving, nothing is poisoned. `respawn(i)` makes a fresh worker
   in the same slot (stable index, so a keyed balancer's mapping stays valid).
6. **E6 Readiness and load for health probes:** STARTING until the worker's READY message (never eligible
   before), `isReady(i)` and `load(i)` are 0-alloc reads, `busySince(i)` gives the age of the oldest executing
   job so a health probe can call a worker hung and the supervisor can `kill` + `respawn` it.
7. **E7 Per-worker control values:** `control(i, Float64Array)` copies a few numbers to worker i; the transform
   receives them as its second argument. This is how the capstone makes a worker GENUINELY slow or flaky (the
   cost is paid inside the real thread), rather than faking it on the main thread. `map()`'s transform keeps
   its one-argument contract.
8. **E8 Ordering guarantee:** jobs submitted to the same worker complete in submission order (per-worker FIFO,
   tested). This is what makes strict keyed routing give per-key order (capstone C8).
9. **E9 Abort:** a `signal` aborts a QUEUED job (removed, rejects with the signal's reason, never sent); an
   EXECUTING job cannot be interrupted inside the thread -- it rejects at once with `LWP_ABORTED`, its late
   result is discarded, and its slot frees when the reply arrives. A hung job is handled by `kill(i)`.
10. **E10 Transport cost, disclosed:** our own per-job code is gated < 8 B/op over the loopback (as `map()` is);
    the README states Node's MessagePort cost measured above (~1.1 KB/job Node 26, ~1.4 KB/job Node 22). A
    SharedArrayBuffer ring transport would remove it (Node always; browsers only when cross-origin isolated --
    on GitHub Pages only through a service-worker header shim) -- a separate research item, NOT in this release.
    *Corrected 2026-12-22:* on the main thread the bare message costs 363 B/job on Node 26 and 479 B on Node 22, a
    whole `createWorkerSet` job 448 B and 596 B (section 2). "Would remove it" is refuted: E12.
11. **E11 Release:** lite-worker-pool 1.1.0 (additive), built on top of your pending, uncommitted 1.0.1
    (test-only) -- which should be committed first.
12. **E12 Shared-memory lanes: PARKED (maintainer, 2026-12-22).** `createWorkerSet` over one single-producer lane per
    worker per direction (lite-worker `mailbox()`) was built as a prototype and measured. It works, and it does not
    do what it was wanted for. Section 7 has the evidence. Reopen only on a new mechanism, for example a wake that
    does not allocate, or one wake for all workers. Credit: the lane is Leslie Lamport's single-producer queue, with
    Paul Adenot's `ringbuf.js` as the web's reference; Dmitry Vyukov's analysis (1024cores.net) shows why one
    claimant per end needs no more than this.

## 6. Gates (the package's existing discipline, extended)

- `node:test` over the synchronous loopback: submit/post, queue cap, abort (queued and executing), codes,
  state transitions, control values, per-worker FIFO.
- Torture over REAL `worker_threads` (the existing harness): conservation (every submitted job settles exactly
  once -- resolved or rejected, never lost), per-worker FIFO, isolation (kill one of 8 mid-stream: only its jobs
  fail, the other 7 keep their throughput), respawn (READY again, serves), transform throw (one job fails, worker
  stays READY), a hung job detected through `busySince`.
- Retention: 1000 kill/respawn cycles and 1000 set create/dispose cycles, finalization residual (the T6 pattern).
- GC gate: the set's own dispatch + settle path < 8 B/op over the loopback (post/onSettle path).
- Break controls (`TORTURE_BREAK=...`) for each new gate: a queue that grows past its cap, a death that poisons
  the whole set, a reorder within a worker, a lost job.

## 7. E12: the evidence for parking the lanes

A prototype of the 1.1.0 pool over lite-worker's `mailbox()` (commit 51c8802, after 1.6.0), 2026-12-22, Node 26.8.2,
Apple M4 Pro, 4 workers. Every figure is PRELIMINARY: a shared host, load 2.5 to 4.3, 2 to 8 runs per row. The messages
figures are the same prototype on its message path, in its own test harness. With no work and 2 slots they read 136 B
higher than the 448 B of section 2: the package's test harness adds 96 B, the other 40 B are not explained. Compare within a row only.

| work per job, slots | main thread, B/job: messages -> lanes | thousand jobs/s: messages -> lanes |
|---|---|---|
| none, 1 | 598 -> 337 | 245..304 -> 184..188 |
| none, 2 (default) | 584 -> 192..193 | 353..402 -> 366..402 |
| none, 8 | 584 -> 82..83 | 517..541 -> 1195..1418 |
| 10 us, 2 | 584 -> 289..296 | 263..293 -> 214..228 |
| 10 us, 8 | 584 -> 301..309 | 288..292 -> 297..305 |
| 100 us, 2 | 727 -> 406..408 | 38..39 -> 38 |

- **Not 0 B/job.** The lane itself carries a job without a message, but `watch()` allocates about 280 B (about 365 B with
  100 us jobs) each time the main thread waits (`Atomics.waitAsync`), and a set with real work waits about once per job.
- **Not faster at the default 2 slots:** level with no work, slower with 10 us jobs, level with 100 us jobs. Clearly
  ahead only with almost no work and 3 slots or more.
- **The contracts that were tested hold** (E3 to E9, over real threads: 40,000 jobs with kill and respawn, crash, hang,
  control values, abort, no leak), with five additions. Each was checked by a variant without it. Without 1, 2, 3 or 5,
  workers went down, jobs ran with the wrong control values, error texts were lost, or finished results were lost.
  Without 4 no job was lost, but the set did not know at READY whether it had lanes:
  1. lane capacity of at least `slots` + 1: a record is freed only after its handler returned;
  2. a control epoch in every job: `control()` is a message and jobs would overtake it;
  3. a failed result waits for its error text, which is a message too;
  4. a two-step start, so that both lanes are attached before READY (104 of 104 starts with it, 0 of 104 without);
  5. one last drain when a worker dies by itself, or results it had already published are lost.

  Not tested over a lane: `dispose()` with jobs pending, a throwing `onSettle`, `kill` / `respawn` / `dispose` /
  `control` from inside `onSettle`, and an error that escapes the transform's own catch in a browser worker.
- **Isolation:** Chromium 151 and Firefox 153 used lanes on a cross-origin isolated page and messages on a plain one,
  with the same results. Not run: Safari, Node 22 and 24, more than 8 workers.
- **Better leads for speed:** in a spike, `map()` over a shared ticket counter, with one wake per batch, did 388..390 thousand
  10 us items/s against 169..175 today. A set over plain messages goes from 170..175 with 1 slot to 263..293 with 2, so
  two items in flight may bring about half of that gain with no shared memory. Both are researched next (ROADMAP, S-D3).

## What we would NOT do

- Merge the modes (keyed jobs in `map()`'s shared queue) -- Akka shows why they exclude each other.
- Unbounded queues (workerpool / threads.js defaults).
- Work stealing between workers' queues: it would break keyed placement and per-key order; idle workers in a
  set just receive what the chooser sends them.
- A chooser inside the set: selection is lite-pick's job (or the caller's); the set only executes.
- Fake slowness on the main thread for the demo: `control()` puts it inside the real worker.
