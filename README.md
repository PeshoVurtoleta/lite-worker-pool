# @zakkster/lite-worker-pool

> Zero-GC data-parallel worker pool over @zakkster/lite-worker. Bind one worker body ONCE, `map` an array across every core, and get results back in input order. Where shared memory can be used (in a browser: a cross-origin isolated page) the workers take item numbers from a counter in it; else each item goes to a worker and back as a message, in that worker's transferable scratch buffer. Fails closed: a worker throw, or a worker death that the transport reports, ends the batch instead of hanging it.

[![npm version](https://img.shields.io/npm/v/@zakkster/lite-worker-pool.svg?style=for-the-badge&color=latest)](https://www.npmjs.com/package/@zakkster/lite-worker-pool)
[![sponsor](https://img.shields.io/badge/sponsor-PeshoVurtoleta-ea4aaa.svg?logo=github)](https://github.com/sponsors/PeshoVurtoleta)
![Zero-GC](https://img.shields.io/badge/Zero--GC-Engine-00C853?style=for-the-badge&logo=leaf&logoColor=white)
[![npm bundle size](https://img.shields.io/bundlephobia/minzip/@zakkster/lite-worker-pool?style=for-the-badge)](https://bundlephobia.com/result?p=@zakkster/lite-worker-pool)
[![npm downloads](https://img.shields.io/npm/dm/@zakkster/lite-worker-pool?style=for-the-badge&color=blue)](https://www.npmjs.com/package/@zakkster/lite-worker-pool)
[![npm total downloads](https://img.shields.io/npm/dt/@zakkster/lite-worker-pool?style=for-the-badge&color=blue)](https://www.npmjs.com/package/@zakkster/lite-worker-pool)
![Tree-Shakeable](https://img.shields.io/badge/tree--shakeable-yes-brightgreen)
![TypeScript](https://img.shields.io/badge/TypeScript-Types-informational)
![Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)
[![license](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](./LICENSE.txt)

## The N-core pool `lite-worker` deliberately isn't

`@zakkster/lite-worker` gives you ONE off-thread core with a clean main thread: define a worker inline, ping-pong transferable buffers, keep 60fps rendering unblocked. That is exactly one extra core -- by design, so the core stays single-file and dependency-free. What it never does is fan a batch of work out across all the cores the machine actually has.

`lite-worker-pool` is that piece. It builds N workers over `defineWorker`, binds one transform into all of them, and exposes a single `map(items)` that saturates every worker with a job queue and files results back in input order. The pool depends on the core; the core never depends on the pool.

```bash
npm install @zakkster/lite-worker-pool
```

Peer dependency (not bundled, install it alongside):

```bash
npm install @zakkster/lite-worker
```

```js
import { createWorkerPool } from '@zakkster/lite-worker-pool';

// The transform is serialized into EVERY worker, so it must be self-contained --
// it cannot close over anything (it crosses a thread boundary). Items in and
// results out are numbers (see "Numeric items" below).
const pool = createWorkerPool((n) => {
  // an expensive per-item job -- runs off the main thread, one per core
  let x = n;
  for (let i = 0; i < 2000; i++) x = (x * 1.0000001 + 1) % 4294967296;
  return x;
});

const items = Uint32Array.from({ length: 100000 }, (_, i) => i);

const results = await pool.map(items);   // saturates all cores; results in input order
console.log(results.length, results[0]); // 100000, results[i] === transform(items[i])

pool.dispose();                          // terminate every worker; map() rejects after
```

One transform, one `map`, N cores. The pool's own per-item dispatch step allocates nothing. Over shared memory there is no message per item at all ([two paths](#two-paths-shared-memory-or-messages)). Worker count defaults to `navigator.hardwareConcurrency` (floored to 1, never 0). In Node -- or any host without a Blob-URL Worker -- inject `opts.spawn` to run the pool over a `node:worker_threads` bridge (this is how the torture suites prove it without a browser).

---

## Table of contents

- [Why this exists](#why-this-exists)
- [What you get](#what-you-get)
- [How map, the queue, and the scratch fit together](#how-map-the-queue-and-the-scratch-fit-together)
  - [Two paths: shared memory or messages](#two-paths-shared-memory-or-messages)
- [Service mode: `createWorkerSet` (1.1.0)](#service-mode-createworkerset-110)
- [API reference](#api-reference)
  - [The factory](#the-factory)
  - [The pool](#the-pool)
  - [Injecting a transport](#injecting-a-transport)
  - [Contract values](#contract-values)
- [Fail-closed behavior](#fail-closed-behavior)
- [Composability with the ecosystem](#composability-with-the-ecosystem)
- [Zero-GC design notes](#zero-gc-design-notes)
- [Throughput](#throughput)
- [Design decisions worth knowing](#design-decisions-worth-knowing)
- [Testing](#testing)
- [What this is not](#what-this-is-not)
- [Ecosystem](#ecosystem)

---

## Why this exists

Fanning batch work across cores in the browser (or Node) has three problems that no small library solves at once:

1. **Saturating every worker, not round-robining them.** A naive pool assigns item `k` to worker `k % N`. If job durations vary -- and for real work they always do -- fast workers finish and idle while one slow worker holds the tail. The pool has to be a job QUEUE: each worker takes the next unassigned item when it finishes one, so no worker sits idle while items remain. lite-worker-pool does exactly this. Over messages the main thread hands out the next index; over shared memory the workers take it from a counter themselves.

2. **Order without allocation.** Results must come back in input order even though workers finish out of order -- but you cannot afford to allocate a wrapper object, a closure, or a promise per item to remember where each result belongs. The pool files each result into a preallocated array BY INDEX (over messages the index round-trips inside the transferable scratch; over shared memory a worker stores the result at the item's own number), so ordering needs no per-item object.

3. **Failing closed instead of hanging.** If a worker's transform throws, or a worker dies, a pool that only settles on success just... never settles. The `map()` promise hangs forever with the item silently lost. lite-worker-pool subscribes to a worker error channel and, when it hears of a failure, rejects the batch with the underlying error and poisons the pool. (One case resolves instead, with every result present: see [Fail-closed behavior](#fail-closed-behavior).)

Existing options: hand-rolled `new Worker()` fan-out (round-robin, no queue, no ordering guarantee, no error path), a Comlink-based pool (Proxy-per-call allocation, structured clone per job), or a heavyweight thread-pool framework (not embeddable, not zero-GC). lite-worker-pool is the API for this specific job -- embarrassingly parallel numeric batch work -- and nothing else.

---

## What you get

- **`createWorkerPool(workerFn, opts?)`** -- one factory that binds the per-item transform `(item) => result` ONCE, serialized into all N workers (there is NO per-`map` worker function), spawns the workers, and returns a `Pool`. Build it once; reuse it across many `map` calls.
- **`pool.map(items)`** -- dispatch every item across the pool, one item at a time to each free worker, and resolve with an array the length of `items`, filled BY INDEX so output order === input order regardless of completion order. One batch at a time.
- **`pool.stats()`** -- a cold `{ size, queued, active, done }` progress snapshot.
- **`pool.size`** -- the resolved worker count.
- **`pool.dispose()`** -- idempotent full teardown: terminate every worker, drop handlers, reject an in-flight batch. A second call is a no-op that never throws.
- **`opts.transport` and `pool.transport`** -- ask for a path (`"auto"`, `"shared"`, `"transfer"`) and read which one the pool was built with.
- **`opts.spawn`** -- an injectable worker factory, so the pool logic is transport-agnostic and can run over a real `node:worker_threads` bridge (or any mock) without a browser -- mirroring lite-worker's `frameChannel(transport, ...)`. A factory that runs `spec.body` can offer the shared path too.
- **`VERSION`** -- the package version constant, three-place synced with `package.json` and `CHANGELOG.md`.

Full types ship in [`WorkerPool.d.ts`](./WorkerPool.d.ts). Every export is documented.

---

## How map, the queue, and the scratch fit together

### Two paths: shared memory or messages

`map()` has two ways to get items to the workers. Results come back in input order on both.

- **Shared memory.** The main thread copies the items into a shared array and sends one start message to each of `min(size, n)` workers. A worker takes the next item number from a counter in shared memory, computes, stores the result at that number, and takes another. When the last item is done, one worker sends one message and the main thread copies the results out. There is no message per item.
- **Messages.** The path of 1.1.x: each item goes to a worker and back in that worker's transferable scratch buffer.

**Which one runs.** `pool.transport` says `"shared"` or `"transfer"`. It is decided once, when the pool is built. Under the default `transport: "auto"` it is `"shared"` when all of this holds, else `"transfer"`:

- `crossOriginIsolated` is not `false` (a host with no such global, such as Node, passes this test);
- the host has `SharedArrayBuffer` and `Atomics`;
- the pool's two shared counters could be allocated;
- every worker's transport declares `runsBody: true` (it runs `spec.body`) and has `post` and `onPost` ([Injecting a transport](#injecting-a-transport)). The default factory does.

**To get shared memory in a browser,** serve the page cross-origin isolated, with these two response headers:

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

**To insist,** pass `transport: "shared"`: if one of the four conditions above is missing, the constructor throws and names it. **To refuse,** pass `transport: "transfer"`. `"auto"` decides from what the host says and tries no batch first; where shared memory does not reach the workers although the host says so, pass `transport: "transfer"`.

A `"shared"` value on the pool does not promise every batch. If the shared arrays for a batch cannot be allocated, `"auto"` runs that batch over messages, and `"shared"` rejects it (nothing was sent; the pool stays usable).

**What a caller can see:**

1. On every page, both paths (since 1.1.1): the items are copied when `map()` is called. Changing your array afterwards does not change the batch.
2. Shared memory only: a worker does not return to its event loop inside a batch. A timer or promise callback that the transform started waits until that worker runs out of items.
3. Shared memory only: a worker error that arrives after the last item is done (a timer in the transform that throws, say) does not reject the batch. It resolves, and the next `map()` rejects.
4. Shared memory only: memory stays held between batches, 16 bytes per item of room. The room grows when a batch needs more and can be larger than your largest batch. When the room grows, a worker can keep the earlier arrays until its own engine next collects garbage, and an idle worker does not collect. Until then the pool usually holds up to about twice its room, and more on a host that refuses the larger arrays. `dispose()` frees all of it.
5. Shared memory only: the main thread copies the items in and the results out, each in one piece.

The counter is a plain atomic ticket counter. The vocabulary and the reference design are Dmitry Vyukov's [bounded MPMC queue](https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue); his queue is NOT used here. The design, the rules it keeps and its limits are in [`research/map-counter.md`](./research/map-counter.md).

<details>
<summary>The dispatch loop, the ownership ping-pong, and why ordering is free.</summary>

**One transform, bound once.** `createWorkerPool(workerFn)` turns `workerFn` into source text (`.toString()`) inside the worker body, `spec.body`, at construction. Because the body crosses a thread boundary, it cannot close over anything -- it must be self-contained. There is no way to hand a different transform to `map`; a pool IS its transform. Need two transforms? Build two pools.

**The saturating queue.** `map(items)` first copies the items (into a private `Float64Array`, or into the shared array), so changing your array afterwards does not change the batch. Over messages it then seeds each worker with its first item, and every time a worker returns a result the pool hands it the next unassigned index -- until the queue drains. Over shared memory each worker takes the next number itself. Either way a slow item never blocks a fast worker from taking more. `stats().queued` is the count not yet taken and `stats().active` the count taken and not yet counted as done; both return to 0 when the batch resolves.

**The ownership ping-pong (messages).** Each worker owns exactly ONE transferable scratch `ArrayBuffer`, allocated once at pool construction. To dispatch, the main side writes `[index, value]` into the scratch's two `Float64` slots and TRANSFERS the buffer to the worker (transfer moves memory, it does not copy). The worker applies the transform to the value slot and transfers the same buffer back. The main side reads the result, files it under `index`, and immediately reuses that buffer for the next queued item. The buffer count is conserved at exactly `size` -- a buffer always comes to rest back at its worker when the queue drains.

**Why ordering is free.** Over messages the job index rides in slot 0 of the scratch and round-trips untouched; over shared memory an item's number is its result's place. Either way the pool keeps no per-item bookkeeping: results go into a preallocated `Array(items.length)` by index, so out-of-order completion produces in-order output.

**What the dispatch loop allocates.** Over messages it reuses a single one-element transfer list across every `send`, and reuses each worker's scratch buffer for the life of the pool. The only per-hop cost is one transient `Float64Array` view header rebuilt over the returned buffer (a transfer mints a fresh `ArrayBuffer` identity each hop, so the view cannot be cached) -- transient, GC'd, never retained. `map()` itself makes a copy of the items (8 bytes each), the results array and one Promise per batch; that is cold, once per batch. Over shared memory the items and results live in arrays the pool keeps between batches; the results array, the Promise and the start messages are still made per batch.

</details>

---

## Service mode: `createWorkerSet` (1.1.0)

`map()` is a batch: workers pull the next item themselves, and one failure rejects the batch. A **service** needs
the opposite: the CALLER chooses the worker for each job (a load balancer such as
[`@zakkster/lite-pick`](https://www.npmjs.com/package/@zakkster/lite-pick), a key hash, any policy), a few jobs queue
behind a busy worker, and one dead worker must not take the others down. `createWorkerSet` is that mode. It is a
separate object -- the two never share a queue (a shared work-stealing queue and targeted dispatch exclude each
other; Akka's `BalancingPool` and `ConsistentHashingPool` make the same split).

```js
import { createWorkerSet } from '@zakkster/lite-worker-pool';

// ctl = this worker's control values (set.control), an empty Float64Array until set
const set = createWorkerSet((item, ctl) => heavyWork(item, ctl), { size: 8, slots: 2, queue: 32 });
await set.ready();                                   // every worker has said READY

const result = await set.submit(3, 42);              // run 42 on worker 3
```

With lite-pick choosing the worker (lite-pick selects, the set executes; neither imports the other):

```js
import { P2cBalancer } from '@zakkster/lite-pick';
import { Pool } from '@zakkster/lite-pick/pool';

const inflight = new Uint32Array(8);
const pool = new Pool(new P2cBalancer(8, eligible, inflight), inflight);
const out = await pool.run((i, signal) => set.submit(i, job, { signal }), { tries: 2 });
// a full queue or a dead worker rejects the attempt -> /pool fails over to a different worker
```

What it guarantees:

- **Per-worker FIFO.** Jobs sent to the same worker settle in the order they were submitted -- so routing a key
  to one worker gives per-key ordering. A reply out of order is a protocol violation: the worker goes DOWN, a
  result is never misfiled.
- **Two jobs in flight per worker by default (`slots`, 1-8), a capped queue behind them (`queue`, default 32).**
  Measured, 4 `worker_threads` workers: one job in flight 207k jobs/s, two 397k (empty transform); with ~0.1 ms
  of work 34k -> 39k. A full queue rejects at once with `LWP_QUEUE_FULL` -- never an unbounded queue.
- **Failure isolation.** A transform throw fails only that job (`LWP_TRANSFORM`, with the message); the worker
  stays READY. A worker death or `kill(i)` fails only that worker's jobs (`LWP_WORKER_DOWN`). `respawn(i)` puts a
  fresh worker in the same slot (stable index, so a key's mapping stays valid) and re-applies its control values.
- **READY handshake.** A worker is STARTING until its first message; it accepts no work before that.
- **Probes for health checks, 0-alloc:** `isReady(i)`, `load(i)` (executing + queued), `busySince(i)` (the send
  time of the oldest job in flight -- a job stuck in the thread shows up here; `kill` + `respawn` recover).
- **Abort.** A queued job is removed and rejects with the signal's reason (it never runs). A job already
  executing cannot be interrupted inside the thread: it rejects at once with `LWP_ABORTED`, its late result is
  discarded, and its slot frees when the worker replies.
- **Two completion paths.** `submit()` returns a Promise (one per job, like any async API). `post(i, value, tag)`
  plus the `onSettle(i, tag, ok, value, code)` option creates no Promise and no closure per job, and nothing it
  creates is kept: `< 8 B/op` retained over the loopback (torture TS5). That gate sees memory that is KEPT, not
  memory that is allocated and collected again; over real threads each reply also needs one new `Float64Array`
  view (see "What a job costs in memory" in the design notes).
- **Codes, not messages:** every error carries `code` -- `LWP_INDEX`, `LWP_ARGUMENT`, `LWP_OPTION`,
  `LWP_TRANSPORT`, `LWP_NOT_READY`, `LWP_WORKER_DOWN`, `LWP_QUEUE_FULL`, `LWP_TRANSFORM`, `LWP_ABORTED`,
  `LWP_DISPOSED`.

| Method | |
|---|---|
| `submit(i, value, { signal }?) -> Promise<number>` | run on worker `i` |
| `post(i, value, tag) -> boolean` | no Promise, no closure, nothing kept per job; completion via `onSettle` |
| `state(i)`, `isReady(i)`, `load(i)`, `busySince(i)` | `WORKER_STATE.STARTING / READY / DOWN`; 0-alloc reads |
| `ready()`, `kill(i)`, `respawn(i)`, `control(i, Float64Array)` | lifecycle |
| `stats()`, `dispose()` | cold snapshot; teardown (every pending job fails `LWP_DISPOSED`) |

A custom transport (`opts.spawn`) for set mode is the map-mode surface plus `onPost(fn(type, data)) -> off` (the
worker's READY and transform-error messages) and `post(type, data)` (control values); see
`test/torture/harness.mjs` `realThreadSetSpawn` for a `node:worker_threads` one.

The design, the measurements and the prior art (Akka/Pekko, Orleans, Piscina, poolifier, HAProxy, Join-Idle-Queue)
are in [`research/worker-set.md`](./research/worker-set.md).

---

## API reference

### The factory

```ts
createWorkerPool(workerFn, opts?): Pool
```

- **`workerFn`** -- the per-item transform `(item: number) => number`. Serialized ONCE into every worker; MUST be self-contained (no closure over module scope, no bare `import`). There is no per-`map` transform.
- **`opts.size`** -- worker count. Fail-closed: a missing / NaN / negative / zero value floors to `navigator.hardwareConcurrency`, then to 1. Never 0.
- **`opts.scratchBytes`** -- per-worker scratch byte length. Floors to 16 (two `Float64` slots: index + value). The value is cut to an integer; above 16 that must be a multiple of 8, else `createWorkerPool` throws a `RangeError`. Used by the message path.
- **`opts.name`** -- pool name, used for worker naming. Default `"lite-worker-pool"`.
- **`opts.spawn`** -- injectable worker factory `(spec) => PoolWorker`. Defaults to a real lite-worker over a Blob URL. See [Injecting a transport](#injecting-a-transport).
- **`opts.transport`** -- `"auto"` (default), `"shared"` or `"transfer"`. Any other value, `null` too, throws a `TypeError`. See [Two paths](#two-paths-shared-memory-or-messages).
- An **unknown option key throws** at construction with a did-you-mean hint -- misconfiguration fails loud, never silently defaults.

Returns a `Pool`. The factory validates the config and allocates every scratch buffer and worker up front. If it throws, the workers it had already started are terminated.

### The pool

```ts
pool.map(items): Promise<number[]>     // dispatch all items; results in INPUT order
pool.stats(): PoolStats                // { size, queued, active, done }
pool.size: number                      // resolved worker count
pool.dispose(): void                   // terminate all workers; idempotent
pool.transport: "shared" | "transfer"  // what the pool was built with
```

- **`map(items)`** -- `items` is an `ArrayLike<number>` (a plain array or a typed array). Resolves with a `number[]` the length of `items`, `results[i]` === `workerFn(items[i])`. The items are copied when you call it. One batch at a time: a second concurrent `map` rejects. An empty array resolves to `[]`. See [Fail-closed behavior](#fail-closed-behavior) for every rejection path.
- **`stats()`** -- a cold snapshot (allocates one small object per call). `queued` is items not yet taken (0 when idle), `active` is items taken and not yet counted as done, `done` is items finished in the current or last batch. In a shared batch `active` is an upper bound of the items being computed: it can be larger than `size` for a moment, and after a throw until the batch rejects. Once its items are copied and until it settles, `queued + active + done` is the length of the batch. After a batch over messages rejects, `active` keeps its last value, also after `dispose()`.
- **`dispose()`** -- terminates every worker, detaches every handler, drops the shared memory, and rejects an in-flight batch. Idempotent: a second call is a no-op and never throws.

### Injecting a transport

The pool never talks to a `Worker` directly -- it drives a minimal `PoolWorker` surface, so you can run the same pool logic over any transport. This is what lets the torture suites prove the pool over real threads with no browser.

```ts
interface PoolWorker {
  send(buffer: ArrayBuffer, transfer?: Transferable[]): void;
  onRaw(handler: (buffer: ArrayBuffer) => void): () => void;   // returns off()
  onError(handler: (error: Error) => void): () => void;        // returns off()
  terminate(): void;
  // optional, all three needed for shared memory:
  runsBody?: true;
  post?(type: string, data: unknown): void;
  onPost?(handler: (type: string, data: unknown) => void): () => void;
}

createWorkerPool(workerFn, {
  spawn(spec) {                 // spec: { workerFn, index, name, scratchBytes, body }
    // build a PoolWorker over node:worker_threads, a mock, or anything else
    return { send, onRaw, onError, terminate };   // messages only
  },
});
```

`onError` is **required and load-bearing**: the pool subscribes to it so a worker throw or death fails the batch closed instead of hanging. An injected factory that omits `onError` reintroduces the hang -- forward the transport's uncaught-error / thread `error` events to it. The default factory (over `defineWorker`) wires all of this for you.

**To offer shared memory,** a factory runs `spec.body` as its worker body, `new Function("ctx", spec.body)(ctx)`, with a `ctx` that has `onRaw`, `on`, `send` and `post`. It declares `runsBody: true`, its `post` sends a typed message to `ctx.on(type)` and keeps a `SharedArrayBuffer` shared (as `postMessage` does), and its `onPost` delivers the worker's `ctx.post` messages. Declare `runsBody` only if the worker really runs that text: a worker with a body of its own would never answer. Without the flag the pool uses messages, so a factory written for 1.1.1 works as before. `test/torture/harness.mjs` `sharedThreadSpawn` is one over `node:worker_threads`.

### Contract values

| Value                      | Kind               | Meaning                                                                 |
| -------------------------- | ------------------ | ----------------------------------------------------------------------- |
| `VERSION`                  | exported constant  | Package version string, three-place synced with package.json + CHANGELOG. |
| default worker count       | behavior           | `navigator.hardwareConcurrency` when `size` is missing, NaN, below 1 or Infinity. |
| minimum worker count       | behavior           | `1` -- floored, never 0 (fail closed).                                   |
| scratch floor              | behavior           | `16` bytes = two `Float64` slots (index + value); `scratchBytes` floors here. |
| transport default          | behavior           | `"auto"`.                                                                 |
| shared room                | behavior           | 16 bytes per item of capacity, kept from batch to batch until `dispose()`. After the room grows, a worker can keep the earlier arrays until its engine next collects garbage. |
| batches in flight          | behavior           | `1` -- a second concurrent `map()` rejects.                              |

---

## Fail-closed behavior

When the pool hears of an error, `map()` does not hang. It returns a promise that REJECTS in each of these cases; the last one names one exception, over shared memory. The pool's own errors start with `lite-worker-pool:`; an error from an item, an allocation, the transform or the transport keeps its own text:

- **Disposed pool.** Calling `map()` after `dispose()` rejects immediately.
- **Bad input.** `map(null)`, `map(undefined)`, or anything not array-like rejects (uniform with the disposed/busy paths) rather than throwing a raw synchronous `TypeError`. So does an item whose conversion to a number throws (`1n`, a Symbol), and a length too large to allocate. Nothing was sent, and the pool stays usable.
- **Concurrent batch.** A second `map()` while one is in flight rejects -- one batch at a time; await the first.
- **No shared memory under `transport: "shared"`.** If the shared arrays for a batch cannot be allocated, that batch rejects. Nothing was sent, and the pool stays usable.
- **Worker throw or death.** If the transform throws on an item, a worker crashes mid-batch, or an injected transport's `send` or `post` throws, the batch rejects with the underlying error. A thrown transform is deterministic, so the item is NOT reassigned (it would just throw again). The error also **poisons** the pool: every later `map()` rejects until you `dispose()` and recreate. Over shared memory, a throw also stops the other workers: they finish the item they hold and take no more. One exception there: if every item was already done when the error arrived, the batch resolves; the pool is poisoned all the same.

Sizing is fail-closed too: a missing / NaN / negative / zero `size` floors to `hardwareConcurrency`, then to 1 -- an absent count is one worker, never a silent no-op pool. `null` is not zero.

---

## Composability with the ecosystem

The core and the pool are two answers to two different shapes of off-thread work -- use each for what it is:

```js
import { defineWorker }     from '@zakkster/lite-worker';
import { createWorkerPool } from '@zakkster/lite-worker-pool';

// ONE persistent off-thread loop feeding a 60fps render -- use the CORE.
// A single worker, a frameChannel, latest-wins frames, zero per-frame alloc.
const sim = defineWorker((ctx) => { /* tick a simulation, post frames */ }).spawn();

// A BATCH fanned across every core, collected in order -- use the POOL.
// Embarrassingly parallel numeric work: one transform, N workers, index-ordered.
const pool = createWorkerPool((n) => {
  let x = n; for (let i = 0; i < 4000; i++) x = (x * 1.0000001 + 1) % 4294967296;
  return x;
});
const results = await pool.map(new Float64Array(200000));  // saturates all cores
pool.dispose();
```

For tests and Node, inject a `worker_threads`-backed `spawn` so the same pool logic runs cross-core without a browser -- the pool does not care what a `PoolWorker` is made of, only that it exposes `{ send, onRaw, onError, terminate }` (and, for shared memory, `runsBody`, `post` and `onPost`). The rule of thumb: reach for **`lite-worker`** when one worker owns a long-lived loop, and for **`lite-worker-pool`** when a finite batch should be spread across all the cores and gathered back in order.

---

## Zero-GC design notes

<details>
<summary>What the hot path allocates, and how it stays that way.</summary>

One `createWorkerPool` makes N scratch `ArrayBuffer`s (one per worker), N workers, one reused single-element transfer list, the per-batch state slots and, for a shared pool, 256 bytes of shared counters. Over messages every dispatch moves a buffer, does arithmetic on two `Float64` slots, and files a result by index.

| Operation, over messages         | Steady-state allocations |
| -------------------------------- | ------------------------ |
| per-item dispatch (`_dispatch`)  | **0**                    |
| per-item result filing           | 1 transient `Float64` view header per hop (GC'd, never retained) |
| `map()` per batch                | copy of the items + results array + 1 Promise (cold, once per batch) |
| `stats()`                        | 1 small snapshot object per call (cold) |
| `createWorkerPool`               | once, at construction (all scratch + workers, then reused) |

| Over shared memory               | What is allocated |
| -------------------------------- | ----------------- |
| per item, main thread            | no message and no dispatch step |
| per batch                        | results array, Promise, the start message and what posting it costs (cold) |
| shared arrays                    | one `SharedArrayBuffer`, only when a batch needs more room than the pool has (a test counts 2 buffers, counters included, over 300 batches of one size) |

**What a job costs in memory (mostly outside this package's code).** This part is about messages: `map()` over
messages and `createWorkerSet`. The `map()` figures were measured on 1.1.0 and 1.1.1, which had no shared path, and
none is given here for shared memory. Node's `MessagePort` allocates for every message, on both sides. JS heap bytes
per job, main thread and workers read apart:

| Per job (no work in the transform)              | Node 26.8.2, main | workers | Node 22.23.4, main | workers |
| ----------------------------------------------- | ----------------- | ------- | ------------------ | ------- |
| the bare message there and back, no pool code   | 363 B             | 449 B   | 479 B              | 600 B   |
| `createWorkerSet`, `post()` + `onSettle`, 2 slots | 448 B           | 601 B   | 596 B              | 754 B   |
| `map()` over messages, results array included   | 465 B             | 601 B   | 600 B              | 777 B   |

In every row the worker makes one view over the buffer to read the job and write the result; the workers' columns
include it.

So about 80% of the main thread's bytes are the transport's; the rest is about the size of the one view over the
returned buffer. All of it is transient (collected by minor GCs, not retained). The gates in this package measure
its own dispatch path over an in-process loopback: Node's part does not exist there, and the pool's own part is not
seen because it is not kept. The table uses the thinnest `spawn` that works; another one adds what its handlers
allocate (the set-mode one in `test/torture` adds 96 B). `submit()` adds its Promise and the functions around it:
about 625 B per job in the E12 prototype on Node 26, the caller's `.then()` included.

*How it was measured (reported, not gated): 2026-12-22, Apple M4 Pro, 12 cores, shared host (load 3.5 to 5.6);
4 `worker_threads` workers, 60,000 jobs after 20,000 warm-up jobs; heap used after minus before with a 256 MB
semi-space, so no GC ran in between; 3 runs per row, equal within 2 B. Memory outside the JS heap is not counted:
for `map()` that is 8 B per item, the private copy. The `map()` row holds for 1.1.0 and 1.1.1;
its items were a plain array of integers. With a `Float64Array` as the items, 1.1.1 reads about 470 B and 615 B on
the main thread (same script, load 2.6 to 2.8), and 1.1.0 the same as for the plain array.
Release 1.1.0 said ~1.06 KB (Node 26) and ~1.44 KB (Node 22) for the main thread; those figures were too
high for one thread ([`research/worker-set.md`](./research/worker-set.md), E10).*

For `createWorkerSet`, a SharedArrayBuffer lane lowers this but does not remove it, because each wait allocates too. It
was built as a prototype, measured and parked ([`research/worker-set.md`](./research/worker-set.md), E12); it is not shipped.

Over messages, the transient per-hop view header is the pool's per-hop cost -- the same one lite-worker's frame pool pays, because a transfer mints a fresh `ArrayBuffer` identity each hop, so the view cannot be cached across the boundary. It is transient garbage, not retained.

The **hard, gated claim is RETENTION**, checked by scripts run by hand (heap read after forced collections, and `@zakkster/lite-leak`). No gate output is a FAIL.

- **Messages** (`npm run torture`, over an in-process loopback): the per-item dispatch path holds **`< 8 B/op`** retained over 40000 dispatch hops, the scratch `byteLength` is unchanged, and after 2048 pool create/dispose cycles at most 16 pools are still uncollected. It does not see garbage collections.
- **Shared memory** (`npm run torture:shared`, in-process): **`< 8 bytes` retained per batch** over 40000 batches of 64, and at most 16 of 2048 disposed pools still uncollected. It says nothing about garbage collections, threads or message ports.

</details>

---

## Throughput

A worker takes the next item as soon as it has finished one, so no worker sits idle while items remain. Over messages every item needs the main thread twice, to send it and to file its result, so a busy main thread holds the pool back. Over shared memory the main thread is needed at the start and the end of a batch. The speedup is **machine- and workload-dependent** -- it moves with core count, per-item cost and system load -- so this package commits **no throughput or speedup number**. Measure on your own hardware with your own transform.

---

## Design decisions worth knowing

- **One transform per pool, bound once.** `defineWorker` serializes a worker body ONCE into a Blob at construction; you cannot cheaply hand a fresh transform to every `map` call without re-serializing and re-spawning. So the pool binds the transform at creation and `map` only carries items. It is the honest shape for the underlying mechanism -- and it keeps `map`'s hot path free of any per-call serialization. Two transforms means two pools.
- **A job queue, not round-robin.** Assigning item `k` to worker `k % N` leaves fast workers idle behind one slow item. The pool gives out the next index whenever a worker frees up, so every worker stays busy until the work is gone. T2 in the torture suite proves over messages that no worker starves and the queue drains.
- **Results by index, not by push order.** A result's place is its item's number, so ordering costs no per-item wrapper and no completion-order sort. A control that files results by completion order is a deliberately-broken torture case that must fail.
- **A ticket counter, not a queue in shared memory.** The batch is known up front, so there is nothing to enqueue: a worker takes a number by compare-exchange, and only while the number belongs to the batch it was started for. One accepted limit: a worker held up while the pool gives out 2^32 more numbers would take the running batch for its own, and that batch could hang or resolve with wrong results. See [`research/map-counter.md`](./research/map-counter.md).
- **Fail closed on a worker error, and poison the pool.** A thrown transform is deterministic; reassigning the item would just throw again, so the batch rejects with that error, and later `map()` calls reject until you dispose the pool and build a new one, rather than silently running short-handed. A pool that hangs on a lost item is a fail-OPEN bug; the T3 tier proves `map()` rejects within a bounded wait instead.
- **Numeric items, by contract.** Each item and result travels as a `Float64`, in the scratch slots or in the shared arrays. Richer payloads mean extending the protocol yourself; the shipped surface is `ArrayLike<number> -> number[]`. This is a deliberate floor, not an oversight.
- **Transport-agnostic core.** The pool drives a minimal `{ send, onRaw, onError, terminate }` surface, plus three optional members for shared memory, injectable via `opts.spawn`, exactly like lite-worker's `frameChannel(transport, ...)`. That is what lets the torture suites run the shipping logic over a REAL `node:worker_threads` bridge with no browser.

---

## Testing

**225 deterministic `node:test` cases, all pass** (Node 22.23.4, 24.22.1 and 26.8.2): 115 in `test/MapCounter.test.js` for the shared path of `map()`, 31 in `test/MapEdges.test.js` for edge values, typed arrays, batch sizes and the worker text of the message path, 61 more for `map()`, 13 for `createWorkerSet`, 1 that compares the typings with the module's exports and 4 for test helpers. The torture suites add conservation, ordering and fail-closed errors over a real thread bridge, and retention in-process.

```bash
npm test                # 225 node:test cases, in-process
npm run torture         # map() over messages, real threads; retention over the loopback
npm run torture:shared  # map() over shared memory, 4 real threads; retention in-process
npm run torture:set     # createWorkerSet over real threads: conservation, isolation, FIFO, respawn; < 8 B/op retained over the loopback
npm run gate            # the fast per-item retention gate
npm run check           # node --check + tsc --strict on the .d.ts
npm run browser         # Chromium and Firefox, by hand (see below)
npm run soak            # the same command as npm run torture
```

**`npm test` and `npm run torture:shared` see different faults**, and each misses some that the other finds. The tests run the real worker text on real shared arrays, one message at a time, in any order they choose, but with no real race. The thread suite has real races but not every order of steps. A release runs both.

The shared suite (`test/torture-shared.mjs`) asserts that every pool in it really ran shared. It covers: every result right over 4 threads; a worker that hears of each batch late, or holds a number across the end of its batch; the counters passing 2^31; a throw; a thread that exits silently; `dispose()` out of an item that never ends; retained memory; and ten controls, each a deliberate break that its gate must catch. The limits of the memory gate are checked on plain numbers as well.

The torture suite (`test/torture.mjs`) covers the message path. It runs over a REAL `node:worker_threads` bridge injected through `opts.spawn` (the retention tier over an in-process loopback):

- **T0 conservation** -- 10000 items over 4 real threads: exactly 10000 results, `results[i] === transform(items[i])`, every item processed exactly once (no drops, no doubles), filed by index.
- **T1 ordering** -- staggered, out-of-order completion; output stays in input index order.
- **T2 saturation** -- every worker completes `> 0` jobs (no starvation), the queue drains to 0, and `active` returns to 0.
- **T3 worker-error** -- a transform that throws on one item makes `map()` REJECT within a bounded wait (not resolve, not hang) -- fail-closed, no lost item -- proven over the real bridge.
- **T6 retention** -- `< 8 B/op` retained over 40000 dispatch hops, scratch `byteLength` stable, and after 2048 create/dispose cycles `@zakkster/lite-leak` `tracker.size()` is at most 16.
- **T9 controls** -- deliberately-broken variants proving each gate can fail: a misrouting dispatch (conservation), a completion-order collector (ordering), a dispatch that keeps one new buffer per job (retention), and an error-swallowing worker (worker-error). Each exits non-zero when armed; all are OFF in the normal run.

A normal `node --expose-gc test/torture.mjs` prints exactly `ok` and exits 0. No gate output is a FAIL.

The set-mode suite (`test/torture-set.mjs`) runs over real `node:worker_threads` too:

- **TS0 conservation** -- 40000 jobs over 8 threads, worker 3 killed mid-stream and respawned: every job settles exactly once, every job on another worker returns the right result, the killed worker's jobs fail only with `LWP_WORKER_DOWN`, per-worker order holds, and the respawned worker serves again.
- **TS1 transform throw** -- a throwing item fails only itself; every worker stays READY.
- **TS2 crash + respawn** -- a thread that exits takes only its worker down; then 50 kill/respawn cycles.
- **TS3 hung worker** -- a job stuck in the thread shows up in `busySince`; `kill` + `respawn` recover.
- **TS4 control values** -- reach only their worker and survive respawn.
- **TS5 retention** -- over the loopback, the `post`/`onSettle` hop at `< 8 B/op` retained over 40000 hops (it does not see garbage that is collected again), 1000 respawns, and 1024 create/dispose cycles with a finalization residual `<= 16`.
- **TS9 controls** -- a dropped reply and out-of-order replies both fail TS0, a hop that keeps one view fails TS5; `TORTURE_BREAK=set-drop|set-reorder|set-leak|set-retain` breaks the real tier (each exits non-zero).

### In real browsers

`npm run browser` (`test/browser.mjs`) runs `map()` and the worker set with the DEFAULT factory, a Blob worker, in headless Chromium and Firefox. It is a local check run by hand before a release; it is not part of `npm test`, and no CI runs it. Set `LW_PLAYWRIGHT` to the absolute path of a `playwright-core` `index.mjs` whose browsers are installed; nothing is downloaded, and without it the run fails.

It uses three kinds of page: cross-origin isolated (must run shared), not isolated (must run over messages), and one whose Content-Security-Policy forbids Blob workers (everything must end with an error). Chromium runs 25 rows, then 49 controls that must fail for a stated reason; Firefox runs 23 and 43, without the row that disposes a pool while its workers are starting. The last run passed on Playwright's Chromium 151 and Firefox 153.0, with `@zakkster/lite-worker` 1.6.1 and with 1.4.0. Exit 0: all held. Exit 1: a failure. Exit 3: a browser content process died under a page, so there is no verdict.

It does not see: Safari / WebKit (the script does not cover it; apart from the script, one run of a small probe on 2026-12-24, Safari 27.2 on macOS 27.2.1, passed on an isolated page and on a plain page); a worker script that does not load for another reason than that policy; a window on a screen or a hidden tab; memory; speed; a browser with 1 or 2 cores; two threads that meet in a bad moment other than by chance; how far a worker has come in its start when `dispose()` ends it (a row in Chromium calls it at once, one microtask later and after a `setTimeout` 0); in Firefox, `dispose()` of a pool whose worker is still starting.

**An early `dispose()` of a pool in Firefox.** Playwright's build of Firefox 153.0 can lose the page's content process when workers are terminated early, also with bare workers and no library; `map()` of one item and then `dispose()` is enough. The same test page, run on 2026-12-23, lost no page in release Firefox 162.0.2 (288 page loads, 192 of them in the four cases that Playwright's build loses) and none in Firefox ESR 153.9.0 (240, 160 of them). That was on one Mac, without a window; other versions and systems were not tried.

---

## What this is not

- **Not a replacement for `@zakkster/lite-worker`.** The core is one persistent off-thread loop with a clean main thread (frameChannel, adoptCanvas, RPC). The pool is a batch fanned across cores. The pool depends on the core; the core never depends on the pool. Use the core for a long-lived single worker.
- **Not a general RPC or actor system.** There is no `call`, no general message protocol, no bidirectional streaming. One transform, applied to numbers, results back (`createWorkerSet` adds per-worker control values, not RPC). For request/response to a single worker, use the core's `call`/`post`/`on`.
- **Not for non-numeric payloads out of the box.** Both paths move `Float64` values. Items and results are numbers; extend the protocol yourself for structured payloads.
- **Not tied to cross-origin isolation.** COOP/COEP are not required: without them `map()` uses messages. `createWorkerSet` uses messages only. The shared counter waits nowhere (no `Atomics.wait`): between batches a worker sits in its event loop. (The core has shared-memory modes, `frameChannel` and `mailbox()` (from 1.5.0); the pool does not use them. Shared lanes for `createWorkerSet` were tried and parked: [`research/worker-set.md`](./research/worker-set.md), E12.)
- **Not a task scheduler.** No priorities and no retry policy. `map()` runs one batch at a time, to completion or reject; `createWorkerSet` adds per-job abort and a capped queue, but choosing the worker is the caller's job (or a load balancer's) -- the set never steals work between workers, which would break per-key placement.
- **Not a GUI or a benchmark harness.** Bring your own workload and your own measurement; the pool is the fan-out kernel underneath.

---

## Ecosystem

Part of the **@zakkster** zero-GC stack:

- [`lite-worker`](https://www.npmjs.com/package/@zakkster/lite-worker) -- zero-GC per-frame Web Worker channel with frameChannel + adoptCanvas (this package's peer dep)
- [`lite-leak`](https://www.npmjs.com/package/@zakkster/lite-leak) -- retention / leak tracker (torture peer)
- **`lite-worker-pool`** -- this package

---

## License

MIT (c) Zahary Shinikchiev <shinikchiev@yahoo.com>
