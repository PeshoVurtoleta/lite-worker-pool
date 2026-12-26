# Research: how `map()` hands out items -- a ticket counter in shared memory

**Status:** DECIDED 2026-12-22 (maintainer: the counter only; used by default on isolated pages) and BUILT:
`WorkerPool.js`, `test/MapCounter.test.js`, `test/torture-shared.mjs` (`npm run torture:shared`),
`test/browser.mjs` (`npm run browser`). Not published: CHANGELOG.md lists it under [Unreleased].

**Credit:** the vocabulary and the reference design are Dmitry Vyukov's
[bounded MPMC queue](https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue). His queue is NOT
used here: the counter is a plain atomic ticket counter.

## 1. Context

Up to 1.1.1, `map()` gives each worker one item at a time over messages. Every item needs the main thread twice: once
to send it and once to file the result. A page that is busy rendering therefore starves its own pool.

Where the main thread and the workers can share memory, the main thread is needed only at the start and at the end of
a batch. A batch is known up front, so nothing has to be queued: a counter says which item is next.

## 2. Decision

- Shared memory, where the pool can use it: items and results in one `SharedArrayBuffer`, two counters (next ticket,
  items done) in another, 128 bytes apart. One start message to each of `min(size, n)` workers, one end message from
  the worker that finishes the last item.
- Everywhere else, the messages of 1.1.x. The option `transport` is `"auto"` (default), `"shared"` or `"transfer"`.
- The path is used when `crossOriginIsolated` is not `false`, `SharedArrayBuffer` and `Atomics` exist, the counters
  could be allocated and every worker's transport declares that it runs the pool's worker body (`spec.body`) and has
  `post` and `onPost`.
- `createWorkerSet` is not touched.
- The worker waits between batches in its event loop, for a message. No `Atomics.wait`, no `waitAsync`.

## 3. The rules, and the fault each one prevents

The counts below are what a prototype showed on 2026-12-22, when a rule was broken on purpose. They are not counts of
the shipped code.

| Rule | Without it |
|---|---|
| The counters are never reset. Each batch owns a range of tickets. | A worker can be late by a batch. With add-and-reset it takes tickets of the next batch, which hung within the first 30 batches. |
| A ticket is taken by compare-exchange, and only if `((t - base) >>> 0) < n`. | An add would use up a ticket of a later batch. A signed compare hung across 2^31. `(t - end) \| 0` gave 2,763 wrong results of 20,000 (counters moved by hand). |
| The start message carries the arrays of this batch. | The arrays grow between batches: a worker that kept the old ones gave 125,027 wrong results of 125,037. |
| A worker whose transform throws moves the next-ticket counter to the end itself. | The others keep taking items while the main thread has not heard of the throw: with the main thread blocked 30 ms, about 3,500 more items ran. |
| On a worker error, look at the done count first. If all items are done, resolve. | The worker that finished last can die before it says so: without the look the batch rejected 20 of 20 times, with it 20 of 20 resolved. The pool is poisoned either way. |
| Which path runs is decided per batch as well as per pool. | When the arrays for a bigger batch cannot be had, that batch runs over messages. A look at the pool's mode there can resolve a batch whose item threw, with the results of the batch before. |
| A transport must declare that it runs `spec.body`; having a message channel is not enough. | A transport with its own copy of the worker body never answers, and `map()` hangs. |
| The pool is marked busy before the items are copied. | An item's `valueOf` can call `map()` (the inner call hung) or `dispose()`. |
| The shared arrays are kept and reused. | A new buffer for each batch was not freed within 300 batches. The price: 16 bytes per item of room stay until `dispose()`, and after the room grows a worker can keep the earlier arrays too. |
| The counters are allocated before the first worker is started. | A `"shared"` pool that cannot have them would start every worker only to end it again. |

Also in the design: the main thread accepts the end message only for the running shared batch, with that batch's own
end value and after it has read the done count itself; `dispose()` and a rejected batch move the next-ticket counter
to the end, so a worker that is still alive takes no more items.

### What changes for a caller

On every page, items are copied when `map()` is called (since 1.1.1). On the shared path only: a worker does not return
to its event loop inside a batch; a worker error after the last item resolves that batch and the next `map()` rejects;
the shared memory stays held until `dispose()` (after the room grows, a worker can also keep the earlier arrays until its
engine next collects garbage); the main thread copies the items in and the results out in one piece.

## 4. Parked

- **Two items in flight over messages.** It works on every page. But two long items can sit on one worker while
  another is idle: in the prototype that happened in some of 20 rounds, and never with one item in flight or with the
  counter.
- **Two in flight with a guard** (the second item goes out only while items are short). The guard lowers that risk and
  does not remove it. It also needs a 24-byte scratch buffer, so a transport written for 16 bytes does not carry over.
- **Chunks** (many items per message). It leaves two long items on one worker, and it changes what a transport must
  speak: the prototype failed the conservation tier and hung the unit tests.

The maintainer chose the counter alone.

## 5. Accepted limits

- **2^32.** A worker that is held up while the pool gives out 2^32 more tickets takes the running batch for its own.
  Shown with counters set by hand: the batch hangs, or, if the arrays grew in between, it resolves with wrong items.
- **A broken or synchronous transport** can still do this:
  - a duplicate reply delivered by a getter while the items are copied rejects that `map()` and poisons the pool;
  - a synchronous transport deep enough to overflow the stack: `map()` rejects, but Node prints
    "Exception in PromiseRejectCallback" and raises no `unhandledRejection`;
  - a stray raw reply with a negative index in a shared batch leaves a named property on the results array;
  - a stray raw reply in a running shared batch poisons the pool: the batch rejects, or resolves if all its items
    were done.
- Over shared memory, `map({ length: 2**32 - 1 })` whose item 0 throws keeps a 64 GiB reservation of address space until `dispose()`.

## 6. What proves it

- `npm test`, `test/MapCounter.test.js`: the real worker body on real shared arrays, in one thread, one message at a
  time, in any order, also from inside a transform. Each lane runs on the build and on a broken copy that must fail.
- `npm run torture:shared`: 4 real threads. Conservation, a late worker, a ticket held across the end of its batch,
  batches across 2^31, a throw, a silent thread exit, `dispose()` out of an endless item, retained bytes and
  uncollected pools in-process, and controls that must fail. A counter that is not atomic can pass every in-process
  lane; the threads are there for it.
- Each of the two misses faults that the other finds. A release runs both.
- `npm run browser`, by hand: Chromium and Firefox, on an isolated page (shared), a plain page (messages) and a page
  that forbids Blob workers, with the default factory.

## 7. What nothing sees

- Safari / WebKit: `npm run browser` does not cover it. One run of a small probe on 2026-12-24, Safari 27.2 on macOS
  27.2.1, passed on an isolated page and on a plain page.
- Speed: no gate. The prototype's timings were preliminary (shared host) and none is quoted here.
- Real threads on a host with 2 or 3 cores. The shared path's gates passed on Node 22, 24 and 26 on one Mac, and on
  Node 22 in a Linux virtual machine with 4 CPUs on that Mac. Other versions and systems were not run.
- Memory held by a real thread or its message port: no gate sees it. One thing is known, from a probe: after the room
  grows, a worker can keep the earlier arrays until its engine next collects garbage.
- Major garbage collections on the shared path.
- A transport that does not report a silent thread exit: `map()` hangs, on either path. The transport contract says to
  report it.

## 8. Firefox: a content process lost at `terminate()`

Seen in Playwright's build of Firefox 153.0 only. Release Firefox 162.0.2 and Firefox ESR 153.9.0 did not do it.

First probes, 2026-12-23, Playwright's build, bare workers and no library:

- Three workers, each sent a message, all terminated right after the first of them replied (15 rounds on each page): the content process died
  on 120 of 120 pages (60 with idle workers, 60 with workers then busy in a loop). The others are then likely still
  starting, with a message waiting. Three workers terminated at once, with no message sent: 0 of 60 pages.
- Two workers, terminated right after the first of them replied (a second probe, 4 rounds on each page): 12 of 48 pages.
- The 14 other settings of that second probe (all replies first, one worker, an older worker, or a later
  `terminate()`): 0 of 336 pages.

The exact conditions are not settled. In a later run, a deliberately broken copy of the pool whose worker set ends its
workers one task later also lost two Firefox pages, so the fault may be wider than "has a message waiting".

Then one test page in three builds, 2026-12-23: 3 workers, 15 rounds on each page, half of the pages cross-origin
isolated, WorkerPool.js of this change on lite-worker 1.6.1. macOS, headless, a busy host. Pages lost, of pages loaded:

| Case | Playwright's 153.0 | ESR 153.9.0 | Release 162.0.2 |
|---|---|---|---|
| Bare workers, terminated after the first reply | 54 of 54 | 0 of 40 | 0 of 48 |
| The same, each worker then busy in a loop | 54 of 54 | 0 of 40 | 0 of 48 |
| Bare workers, terminated at once, no message sent | 0 of 54 | 0 of 40 | 0 of 48 |
| Pool: an item throws, `map()` rejects, `dispose()` | 53 of 54 | 0 of 40 | 0 of 48 |
| Pool: `map()` of one item resolves, `dispose()` | 51 of 54 | 0 of 40 | 0 of 48 |
| Pool: `map()`, then `dispose()` in the same task | 0 of 54 | 0 of 40 | 0 of 48 |

The Playwright column was measured through Playwright. Started as a plain program, as the other two were, that build
stopped on 16 of 16 pages in the four cases it loses, and finished 8 of 8 in the other two. No crash report was seen
there, so that the process died is inferred. Not settled: whether the plain release 153.0 had the fault. Not tried:
another version, another system, a window on a screen.

What follows for this package: no change to the pool. In Firefox the pool rows of `test/browser.mjs` first wait until the
workers are up, because they run in Playwright's build.
