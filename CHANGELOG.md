# Changelog

All notable changes to `@zakkster/lite-worker-pool` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Tests

- `test/MapEdges.test.js`, part of `npm test`: numeric edge values, every typed array kind and batch sizes around each
  doubling of the shared memory from 64 to 1024 items, on both paths; and the worker text of the message path, equal to
  that of 1.1.0.
- `npm run browser`: a pool and a set made without `size`; in Chromium only, `dispose()` right after `map()`. An error of
  a page now wins over the death of its process (exit 1, not 3).
- `npm run torture` and `torture:set` refuse an unknown `TORTURE_BREAK`. Before, they ran without a break and passed.

## [1.2.0] - 2026-12-26

`map()` can run over shared memory: the workers take item numbers from a counter and there is no message per item.
Under the default it is used where it can be, so read "Changed" before you upgrade a cross-origin isolated page.

The counter is a plain atomic ticket counter. The vocabulary and the reference design are Dmitry Vyukov's
[bounded MPMC queue](https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue); his queue is
NOT used here.

### Added

- The option `transport: "auto" | "shared" | "transfer"` for `createWorkerPool`. `"auto"` (default) uses shared
  memory when `crossOriginIsolated` is not `false`, `SharedArrayBuffer` and `Atomics` exist, the counters could be
  allocated and every worker can run it; else messages. `"shared"` throws and names what is missing. `"transfer"`
  is always messages. In a browser, shared memory needs a cross-origin isolated page, for example with
  `Cross-Origin-Opener-Policy: same-origin` and `Cross-Origin-Embedder-Policy: require-corp`.
- `pool.transport`, `"shared"` or `"transfer"`: what the pool was built with. A batch whose shared arrays cannot be
  allocated runs over messages under `"auto"` and rejects under `"shared"`; the pool stays usable.
- For custom transports: `spec.body` (the worker body as source text), and on the returned worker `runsBody: true`,
  `post(type, data)` and `onPost(fn(type, data))`. A transport without them keeps working over messages.
- Scripts `npm run torture:shared` (the shared path over real threads) and `npm run browser` (Chromium and Firefox,
  by hand; needs `LW_PLAYWRIGHT`; Safari is not covered).
- `research/map-counter.md`: the design and its limits.

### Changed

- Not new, true on every page since 1.1.1: the items are copied when `map()` is called.
- Shared memory only: a worker does not return to its event loop inside a batch. A timer or promise callback that
  the transform started waits until that worker runs out of items.
- Shared memory only: a worker error that arrives after the last item is done no longer rejects that batch. It
  resolves, and the next `map()` rejects.
- Shared memory only: memory stays held between batches, 16 bytes per item of room, until `dispose()`. After the room
  grows, a worker can keep the earlier arrays until its engine next collects garbage.
- Shared memory only: the main thread copies the items in and the results out, each in one piece.
- Shared memory only: `stats().active` is items taken and not yet counted as done, an upper bound of the items being
  computed. It can be larger than `size` for a moment, and after a throw until the batch rejects.
- On every page, with the default transport: a transform that itself calls `postMessage({ t: "error" })` was ignored
  in 1.1.1. Now it is a worker error: the pool is poisoned and the batch rejects (over shared memory the batch
  resolves if every item was already done when the message arrived).
- On every page: `workerFn.toString()` also runs when you inject `spawn`. One that throws now fails
  `createWorkerPool`, and no worker is started.

### Fixed

- The typings promised two classes, `Pool` and `WorkerSet`, that the module never exported: `import { Pool }` as a
  value compiled and then failed at load. Both are now exported as types only, and using them as types works as
  before. The compiler now refuses these: use as a value; `export { Pool } from` under `isolatedModules` or
  `verbatimModuleSyntax`; a plain `import { Pool }` under `verbatimModuleSyntax` (use `import type`).

### Fixed (docs and tests; no code change)

- `scratchBytes`: the docs now say that the value is cut to an integer, and that above 16 this must be a multiple of 8,
  else a `RangeError`, as in 1.1.1.
- README, "Contract values": the worker count falls back to `navigator.hardwareConcurrency` when `size` is missing, NaN,
  below 1 or Infinity. It said "not a positive integer", but `1.5` gives one worker.
- README and llms.txt give the limit of the memory gates, `< 8 B/op` retained, in place of `0.00 B/op`.
- The memory gates of `npm run torture`, `torture:set` and `gate` could fail with nothing wrong, when the heap ended a
  little below its start. They now accept a small loss, up to the same 8 bytes per operation, and measure 40,000 operations.

### Known limit

- Shared memory only: a worker held up while the pool gives out 2^32 more item numbers takes the running batch for
  its own. That batch can hang or resolve with wrong results.

## [1.1.1] - 2026-12-22

`map()` now rejects in every case found where 1.1.0 hung, stayed busy or threw. No new option and no new export.

### Changed

- `map()` copies the items when it is called, so changing the array afterwards no longer changes the batch (the
  1.1.0 llms.txt said not to reuse the array during a `map()`). This costs 8 bytes per item per batch.

### Fixed

- `map()`, an item whose conversion to a number throws (`1n`, a Symbol, a `valueOf` that throws): in 1.1.0 one of
  the first items rejected the batch and every later `map()` said "already in progress"; a later item left `map()`
  pending for ever with an uncaught error. Now `map()` rejects, nothing is sent and the pool stays usable.
- `map()`, a send that throws: in 1.1.0 at the start of a batch `map()` rejected and every later `map()` said
  "already in progress"; later in the batch `map()` never settled and the error was uncaught. Now the batch
  rejects with an error and the pool is poisoned, as after any worker error.
- `map()`, a `length` too large to allocate, or a `length` getter that throws: in 1.1.0 `map()` threw
  synchronously. Now it rejects and the pool stays usable.
- `map()`, a `length` getter that calls `map()`: in 1.1.0 the inner call was accepted and broke the outer
  batch. Now the inner call rejects with "already in progress" and the outer batch is right.
- `map()`, a worker message that cannot be read (its size is no multiple of 8 bytes): in 1.1.0 an uncaught error.
  Now the batch rejects and the pool is poisoned.
- `map()`, after a worker error without a readable text (its message is a Symbol): in 1.1.0 `map()` threw
  synchronously. Now it rejects.
- `map()` called from inside a synchronous transport's `send`, right after the last reply of a batch: in 1.1.0 the
  new batch could get wrong results. Now they are right.
- `createWorkerPool()`, a constructor that throws: in 1.1.0 the workers already started kept running (also with
  `scratchBytes: 20`). Now they are terminated first, and a `scratchBytes` that cannot be used throws before any
  worker is started.

### Fixed (docs and comments; no code change)

- The bytes a job costs on the main thread were published too high. Re-measured with each thread read by itself:
  363 B for the bare message on Node 26.8.2 and 479 B on Node 22.23.4 (1.1.0 said ~1.06 and ~1.44 KB); a whole
  `createWorkerSet` job costs 448 and 596 B. A `map()` item costs 465 and 600 B, as in 1.1.0 (about 470 and 615 B
  when the items are a `Float64Array`), plus 8 B outside the JS heap for the copy. README has the table and the method.
- README and llms.txt say what the `0.00 B/op` gates see: memory that is kept, not garbage that is collected again.
  `post()` is therefore no longer called "zero-allocation": it creates no Promise and no closure and keeps nothing.

### Research

- `createWorkerSet` over shared-memory lanes was tried as a prototype and parked (research/worker-set.md, E12).

## [1.1.0] - 2026-10-05

A service mode for the @zakkster/lite-pick capstone (research/worker-set.md, decisions E1-E11). `map()` is unchanged.

### Added

- **`createWorkerSet(workerFn, opts?)` and `WORKER_STATE`.** The caller chooses the worker per job:
  `submit(i, value, { signal }?) -> Promise<number>`, or the zero-allocation `post(i, value, tag)` with an
  `onSettle(i, tag, ok, value, code)` callback (0.00 B/op in this package's code over the loopback). Per worker:
  `slots` jobs in flight (default 2; measured 207k -> 397k jobs/s on 4 threads with an empty transform, 34k -> 39k
  at ~0.1 ms of work) and a capped FIFO `queue` (default 32; full -> `LWP_QUEUE_FULL` at once). Jobs to one worker
  settle in submission order; a reply out of order takes the worker DOWN. A transform throw fails one job
  (`LWP_TRANSFORM`); a worker death or `kill(i)` fails only that worker's jobs (`LWP_WORKER_DOWN`); `respawn(i)`
  restarts one worker in the same slot. READY handshake (STARTING accepts nothing). 0-alloc probes `isReady`,
  `load`, `busySince`; `control(i, Float64Array)` hands per-worker values to the transform as its second argument
  (re-applied after respawn). Abort: a queued job never runs; an executing one rejects `LWP_ABORTED` and its late
  result is discarded. Every error carries a `code`. Types: `WorkerSet`, `WorkerSetOptions`, `SetWorker`,
  `SetSpawnSpec`, `WorkerSetErrorCode`, `WorkerState`.
- **`test/WorkerSet.test.js`** (13 cases over a step-driven loopback) and **`npm run torture:set`**
  (`test/torture-set.mjs`, real `worker_threads`): 40000-job conservation with a mid-stream kill + respawn,
  transform throws, a thread crash + 50 respawns, hung-job detection, control values, retention (1000 respawns,
  1024 create/dispose cycles, residual <= 16), and controls that must fail (`TORTURE_BREAK=set-drop|set-reorder|set-leak`).

### Changed

- The real-thread test entry (`test/torture/thread-entry.mjs`) also dispatches typed `{ t, d }` messages to
  `ctx.on(type, fn)` handlers (set mode's control values); the raw buffer path is unchanged.
- README discloses what Node's `MessagePort` allocates per job on the main thread (~1.06 KB on Node 26.8, ~1.44 KB
  on Node 22.23; transient, for `map()` too) -- outside this package's gated code path.

## [1.0.1] - 2026-08-31

Test-only maintenance release. Library source (`WorkerPool.js`) is unchanged.

### Changed

- **T6 retention gate** converted from a vacuous track-then-immediate-untrack
  `tracker.size() === 0` tautology to the finalization-authority pattern: the real
  pool is tracked with no untrack, references are hard-settled, and the residual
  live count is asserted `<= RES` (RES = 16).

### Added

- **`TORTURE_BREAK=leak`** control that pins pools to force the retention gate RED
  (residual ~2048), proving the T6 gate can fail.

## [1.0.0] - 2026-08-10

Initial release. A zero-GC data-parallel worker pool over `@zakkster/lite-worker`:
bind one worker body once, `map` an array across every core, get results back in
input order, with nothing allocating in the per-item dispatch loop.

### Added

- **`createWorkerPool(workerFn, opts?) -> Pool`** -- binds the per-item transform
  `(item) => result` ONCE, serialized into all N workers. No per-`map` worker
  function. `opts`: `{ size?, scratchBytes?, name?, spawn? }`.
- **`pool.map(items) -> Promise<results[]>`** -- a saturating job queue feeds every
  worker (each pulls the next unassigned index as it finishes); results are written
  into a preallocated array BY INDEX so output order === input order regardless of
  completion order. One batch at a time.
- **Per-worker transferable scratch ArrayBuffer** -- one per worker, allocated once
  at construction, ping-ponged main<->worker via ownership transfer with a single
  reused transfer list, so the per-item dispatch path allocates nothing. `map()`
  allocates only the results array + one Promise per batch (cold).
- **`pool.stats() -> { size, queued, active, done }`** and **`pool.size`** -- cold
  progress snapshots.
- **`pool.dispose()`** -- idempotent full teardown; terminates all workers, rejects
  an in-flight batch, and a second call is a no-op that never throws.
- **`opts.spawn`** -- an injectable worker factory returning
  `{ send, onRaw, onError, terminate }`, so the pool logic is transport-agnostic and
  can be proven over a real `node:worker_threads` bridge without a browser (mirrors
  lite-worker's `frameChannel(transport, ...)`). Default factory builds workers via
  `defineWorker`.
- **`VERSION`** export, three-place synced with package.json and this file.
- **Fail-closed sizing** -- a missing/NaN/negative/zero `size` floors to
  `navigator.hardwareConcurrency`, then to 1; never 0.
- **Fail-closed worker errors** -- an uncaught transform throw (reported on the
  reserved `lwp:err` channel) or a worker crash (via the handle's `onError`)
  rejects the in-flight `map()` with the underlying error instead of hanging it,
  and poisons the pool until `dispose()` (a thrown transform is deterministic, so
  the item is not reassigned).
- **Fail-closed configuration** -- an unknown option key throws with a
  did-you-mean hint (never a silent default); `map()` rejects uniformly for
  null/undefined/non-array-like input rather than throwing a raw `TypeError`.
- **Torture suite** (`test/torture.mjs`, `npm run torture`) -- T0 conservation
  (10k items over real threads, every item processed exactly once, filed by index),
  T1 ordering (out-of-order completion, output order preserved), T2 saturation (no
  starved worker, queue drains, `active` returns to 0), T3 worker-error (a throwing
  transform rejects `map()` bounded over the real bridge, no hang, no lost item),
  T6 retention (`< 8 B/op` over 10k dispatch hops via @zakkster/lite-gc-profiler,
  scratch byteLength stable, @zakkster/lite-leak `tracker.size() === 0` after
  create/dispose cycles), and T9 controls that prove the conservation, ordering,
  retention, and worker-error gates each fail on a break.
- **Release gate** (`bench/gc-gate.mjs`, `npm run gate`) -- the fast per-item
  retention check.

[1.0.1]: https://github.com/PeshoVurtoleta/lite-worker-pool/releases/tag/v1.0.1
[1.0.0]: https://github.com/PeshoVurtoleta/lite-worker-pool/releases/tag/v1.0.0
