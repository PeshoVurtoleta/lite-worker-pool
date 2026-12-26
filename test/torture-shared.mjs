// test/torture-shared.mjs -- node --expose-gc test/torture-shared.mjs
//
// The torture suite for the shared-memory path of map(). Runs its tiers in order; prints
// exactly "ok" to stdout on success (exit 0) and a diagnostic + exit 1 on any failure.
// Tier progress and the gate summary go to stderr so stdout stays clean.
//
// In a shared batch the workers take item numbers ("tickets") from a counter in shared
// memory: one "lwp:go" message per worker starts the batch, one "lwp:end" ends it. S0 to
// S5 run that over real node:worker_threads, S6 and S7 in-process. Every pool in here is
// asserted to have run shared: "lwp:go" is counted at the transport, and raw sends (the
// message path, one per item) must be 0.
//
// Tiers, and what each one cannot see:
//   S0 conservation -- 4 threads, 20 batches of 10,000: every result right by index and
//      value, the counts add up, every ticket taken once and done once.
//      Cannot see: how the items were split; one thread may have done nearly all of them.
//   S1 late worker  -- 200 batches of 64 and 5 items in turn, worker 0 hears of each one
//      15 ms late: 0 wrong, 0 hangs, and the late worker takes no ticket of a later batch.
//      Both sizes are needed: with one size, counters that start again at 0 for every
//      batch pass. Then 50 pairs of batches: in the first of each, worker 0 holds still
//      between its look at a ticket and taking it, until a later batch has begun (at most
//      50 waits of 1 ms): it must not take it.
//      Cannot see: every order of steps; MapCounter.test.js has the exact ones.
//   S2 across 2^31  -- 100 batches of 64 while the int32 counters go from positive to
//      negative inside a batch. Cannot see: the wrap at 2^32 (MapCounter.test.js).
//   S3 a throw      -- one item throws: map() rejects with its text, the next map() says
//      that the pool is poisoned, the counts add up.
//      Cannot see: that no item STARTED after the throw (MapCounter.test.js counts calls).
//   S4 silent death -- one item ends its thread: map() rejects, the pool is poisoned.
//      Cannot see: a browser, where a dead worker may tell nobody.
//   S5 dispose      -- out of an item that never ends: map() rejects, 4 threads exit.
//   S6 memory       -- in-process, bytes retained per batch of 64: more than -8, less than 8.
//      See the note there.
//   S7 residual     -- 2048 pools, one batch each, disposed: they are collected.
//      S6 and S7 cannot see: memory held by a real thread, or by the message port.
//   S9 controls     -- each gate above, deliberately broken, MUST be caught, by its own
//      tier and for its own reason.
//
// No tier measures speed. Every wait has a limit, and a map() that does not settle is
// reported as a HANG with its tier and batch. What a limit cannot stop is an endless loop
// on this thread (S6, S7): run the file under a time limit.
//
// Proof-of-teardown: TORTURE_BREAK injects a break into the REAL tier, which must exit 1:
//   reset -- S1 runs on a copy of WorkerPool.js whose counters start at 0 for each batch.
//   alloc -- S6 pins the results of every batch.
//   leak  -- S7 pins every disposed pool.
// Any other value is an error, exit 1. No output is a FAIL.

import { fileURLToPath, pathToFileURL } from "node:url";
import { createWorkerPool } from "../WorkerPool.js";
import { sharedThreadSpawn, makeResidualTracker, NOOP_CLEANUP } from "./torture/harness.mjs";
import { sharedLoopback, spliceText } from "./torture/shared-loopback.mjs";
import { splice } from "./torture/splice.mjs";

const log = (s) => process.stderr.write(s + "\n");
const BREAKS = ["reset", "leak", "alloc"];
const BREAK = process.env.TORTURE_BREAK || "";
const SOURCE = fileURLToPath(new URL("../WorkerPool.js", import.meta.url));

const SIZE = 4;                 // threads per pool
const BATCH_MS = 20000;         // limit for one map() to settle
const STOP_MS = 10000;          // limit for the threads to exit
const CONTROL_MS = 3000;        // the same limit in S9, where a hang is the expected result
const CYCLES = 2048;
const RES = Math.max(16, (CYCLES / 1000) | 0);   // residual ceiling, as in torture.mjs
const MAX_BYTES = 8;            // retained per batch, and the limit downwards too (see S6)

const metrics = { leakSize: "n/a", findings: "n/a", warnings: "n/a", bytesPerBatch: "n/a" };
let threadsLeft = 0;

// The transforms. They are sent to the workers as text, so they close over nothing.
const f = (x) => x * 3 + 1;
// About 20 microseconds per item, so that the 200 batches of S1 last longer than the late
// worker is late.
const slowF = (x) => { let s = 1; for (let k = 0; k < 20000; k++) s = (s * 31 + k) | 0; return x * 3 + 1 + (s === 0.5 ? 1 : 0); };
// What the results must be. Written again, so that a transform is not its own judge.
const want = (x) => 3 * x + 1;

// A failure of a gate. Anything else that is thrown is a bug in this file or in the pool,
// and S9 does not count it as a broken gate that was caught.
class GateError extends Error {}
const fail = (msg) => new GateError(msg);

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

function range(n, from) {
  const a = new Array(n);
  for (let i = 0; i < n; i++) a[i] = from + i;
  return a;
}

function outcome(promise, ms) {
  return new Promise((resolve) => {
    const t = setTimeout(() => resolve({ state: "pending", value: null, text: "" }), ms);
    promise.then(
      (value) => { clearTimeout(t); resolve({ state: "resolved", value, text: "" }); },
      (e) => { clearTimeout(t); resolve({ state: "rejected", value: null, text: String((e && e.message) || e) }); });
  });
}

const hang = (where, ms) => fail(where + ": HANG, map() still pending after " + ms + " ms");

async function mustResolve(where, promise, ms) {
  const r = await outcome(promise, ms);
  if (r.state === "pending") throw hang(where, ms);
  if (r.state === "rejected") throw fail(where + ": map() rejected: " + r.text);
  return r.value;
}

async function mustReject(where, promise, ms) {
  const r = await outcome(promise, ms);
  if (r.state === "pending") throw hang(where, ms);
  if (r.state === "resolved") throw fail(where + ": map() resolved, a rejection was due");
  return r.text;
}

// Every result by index and value.
function checkResults(where, results, items) {
  if (!Array.isArray(results)) throw fail(where + ": the results are not an array");
  if (results.length !== items.length) throw fail(where + ": " + results.length + " results for " + items.length + " items");
  let wrong = 0;
  let first = -1;
  for (let i = 0; i < items.length; i++) {
    if (results[i] !== want(items[i])) { wrong++; if (first < 0) first = i; }
  }
  if (wrong > 0) {
    throw fail(where + ": " + wrong + " of " + items.length + " results wrong, the first at " + first +
      ": " + results[first] + ", not " + want(items[first]));
  }
}

function checkStats(where, pool, queued, active, done) {
  const s = pool.stats();
  if (s.queued !== queued || s.active !== active || s.done !== done) {
    throw fail(where + ": stats queued/active/done " + s.queued + "/" + s.active + "/" + s.done +
      ", not " + queued + "/" + active + "/" + done);
  }
}

function checkShared(where, spawn, go) {
  if (spawn.go !== go || spawn.raw !== 0) {
    throw fail(where + ": " + spawn.go + " go and " + spawn.raw + " raw sends, not " + go + " and 0 -- not every batch ran shared");
  }
}

async function checkPoisoned(where, pool, text, ms) {
  const next = await mustReject(where + ", the next map()", pool.map([1]), ms);
  if (next.indexOf("pool poisoned by a worker error (" + text + ")") < 0) {
    throw fail(where + ": the next map() is not refused as poisoned: " + next);
  }
}

// A pool on real threads, for the length of run(). Afterwards every thread is stopped,
// also after a failure and also when the pool's own dispose() does not do it.
//   o.make  another createWorkerPool        o.body    the broken-body hook of the harness
//   o.wrap  changes each transport          o.lateMs, o.stallMs  see the harness
async function onThreads(tier, workerFn, o, run) {
  const spawn = sharedThreadSpawn({ lateMs: o.lateMs, stallMs: o.stallMs, body: o.body });
  let pool = null;
  try {
    pool = (o.make || createWorkerPool)(workerFn, {
      size: SIZE,
      spawn: o.wrap ? (spec) => o.wrap(spawn(spec)) : spawn,
      transport: o.transport || "shared",
    });
    await run(pool, spawn);
  } finally {
    let left = 0;
    try { if (pool) pool.dispose(); }
    finally { left = await spawn.stop(STOP_MS); }
    if (left > 0) { threadsLeft += left; log("    " + tier + ": " + left + " threads still running after " + STOP_MS + " ms"); }
  }
}

// Dispose, wait for the threads, then read the counters: nobody writes them any more.
async function finalCounters(where, pool, spawn) {
  const h = pool._h;
  pool.dispose();
  const left = await spawn.gone(STOP_MS);
  if (left > 0) throw fail(where + ": " + left + " threads still running after dispose()");
  return { next: Atomics.load(h, 0), done: Atomics.load(h, 32) };
}

function checkCounters(where, c, end) {
  if (c.next !== end || c.done !== end) {
    throw fail(where + ": the counters ended at " + c.next + " taken and " + c.done + " done, not " + end +
      " -- a ticket was taken or counted outside its batch");
  }
}

// GC entries and finalizers arrive late: >= 10 rounds before the tracker is read, or it
// counts pools that are only waiting for their finalizer.
async function settleHard() {
  for (let i = 0; i < 10; i++) {
    globalThis.gc();
    await new Promise((r) => setTimeout(r, 15));
  }
}

// WorkerPool.js with counters that start again at 0 for each batch. A worker that comes
// late then takes the tickets of the batch that is running for its own.
async function resetBuild() {
  const copy = splice(SOURCE, [[
    "const base = this._end;",
    "const base = 0; Atomics.store(this._h, NEXT, 0); Atomics.store(this._h, DONE, 0);",
  ]]);
  try { return (await import(pathToFileURL(copy.path).href)).createWorkerPool; }
  finally { copy.cleanup(); }
}

// ---------------------------------------------------------------------------
// S0 -- conservation. The values differ from batch to batch, so a result left over from
// the batch before (the arrays are kept) is wrong too.
// ---------------------------------------------------------------------------
async function s0(o) {
  const N = 10000;
  const batches = o.batches || 20;
  await onThreads("S0", f, o, async (pool, spawn) => {
    for (let k = 0; k < batches; k++) {
      const where = "S0: batch " + k;
      const items = range(N, k * N);
      const p = pool.map(items);
      const s = pool.stats();
      const live = s.queued >= 0 && s.active >= 0 && s.done >= 0 && s.queued + s.active + s.done === N;
      const results = await mustResolve(where, p, o.limit || BATCH_MS);
      if (!live) throw fail(where + ": stats inside the batch " + JSON.stringify(s) + " do not add up to " + N);
      checkResults(where, results, items);
      checkStats(where, pool, 0, 0, N);
    }
    checkShared("S0", spawn, batches * SIZE);
    checkCounters("S0", await finalCounters("S0", pool, spawn), batches * N);
    log("    S0: " + batches + " batches of " + N + " over " + SIZE + " threads, 0 wrong, " + spawn.go + " go, 0 raw");
  });
}

// ---------------------------------------------------------------------------
// S1 -- the late worker. The other three finish each batch without it, so it comes with
// the start message of a batch that is long over, often in the middle of another one.
// ---------------------------------------------------------------------------
async function s1(o) {
  const BATCHES = 200;
  const MIN_PAST = 20;
  const limit = o.limit || BATCH_MS;
  await onThreads("S1", slowF, { ...o, lateMs: 15 }, async (pool, spawn) => {
    let total = 0;
    for (let k = 0; k < BATCHES; k++) {
      const where = "S1: batch " + k;
      const n = k % 2 === 0 ? 64 : 5;
      const items = range(n, k * 100);
      checkResults(where, await mustResolve(where, pool.map(items), limit), items);
      checkStats(where, pool, 0, 0, n);
      total += n;
    }
    const during = spawn.late;
    checkShared("S1", spawn, BATCHES * SIZE);
    // Let the late worker handle all it was sent: on an idle pool it must take nothing.
    await lateHandled("S1", spawn, BATCHES, limit);
    checkCounters("S1", await finalCounters("S1", pool, spawn), total);
    // The lane is empty if worker 0 was never late, or only after the last batch.
    if (during === 0 || spawn.latePast < MIN_PAST) {
      throw fail("S1: worker 0 was not late: " + during + " late starts while batches ran, " + spawn.latePast +
        " after a later batch had begun (>= 1 and >= " + MIN_PAST + " needed)");
    }
    log("    S1: " + BATCHES + " batches of 64 and 5, 0 wrong, 0 hangs; worker 0 came after a later batch had begun " +
      spawn.latePast + " times, " + during + " starts handled while batches ran");
  });
}

async function lateHandled(where, spawn, count, limit) {
  const start = Date.now();
  while (spawn.late < count) {
    if (Date.now() - start > limit) throw fail(where + ": the late worker handled " + spawn.late + " of " + count + " starts in " + limit + " ms");
    await new Promise((r) => setTimeout(r, 1));
  }
}

// Second half of S1: worker 0 is late between the look and the taking. In each pair it
// looks at a ticket of the first batch and waits, at most 50 times 1 ms, until the others
// have finished that batch and the second one has begun. A worker that then takes a ticket
// without comparing takes one of the wrong batch, and that batch, or the next, never ends.
// Worker 0 has handled both starts before the next pair, or it would only ever see batches
// long over.
async function s1stall(o) {
  const PAIRS = 50;
  const N = 64;
  const MIN_STALE = 20;
  const limit = o.limit || BATCH_MS;
  await onThreads("S1", slowF, { ...o, stallMs: 50 }, async (pool, spawn) => {
    for (let k = 0; k < 2 * PAIRS; k++) {
      const where = "S1: stalled, batch " + k;
      const items = range(N, k * 100);
      checkResults(where, await mustResolve(where, pool.map(items), limit), items);
      checkStats(where, pool, 0, 0, N);
      if (k % 2 === 1) await lateHandled(where, spawn, k + 1, limit);
    }
    checkShared("S1: stalled", spawn, 2 * PAIRS * SIZE);
    checkCounters("S1: stalled", await finalCounters("S1: stalled", pool, spawn), 2 * PAIRS * N);
    if (spawn.stale < MIN_STALE) {
      throw fail("S1: worker 0 held a ticket across the end of its batch only " + spawn.stale + " times, >= " + MIN_STALE + " needed");
    }
    // One ticket at most per pair: more means that the count counts something else.
    if (spawn.stale > PAIRS) throw fail("S1: " + spawn.stale + " tickets counted as held in " + PAIRS + " pairs, at most 1 per pair");
    log("    S1: " + PAIRS + " pairs of batches, worker 0 held a ticket until a later batch had begun " + spawn.stale + " times and took none of them");
  });
}

// ---------------------------------------------------------------------------
// S2 -- across 2^31. The counters are int32 and run on for the life of a pool; they are
// set by hand here, before the first batch, because 2^31 items take too long.
// ---------------------------------------------------------------------------
async function s2(o) {
  const BATCHES = 100;
  const N = 64;
  const START = 2 ** 31 - 700;
  await onThreads("S2", f, o, async (pool, spawn) => {
    Atomics.store(pool._h, 0, START);
    Atomics.store(pool._h, 32, START);
    pool._end = START;
    let crossed = -1;
    for (let k = 0; k < BATCHES; k++) {
      const where = "S2: batch " + k;
      const items = range(N, k * 1000);
      const before = pool._end;
      checkResults(where, await mustResolve(where, pool.map(items), o.limit || BATCH_MS), items);
      checkStats(where, pool, 0, 0, N);
      if (before > 0 && pool._end < 0) crossed = k;
    }
    // 700 = 10 x 64 + 60: the sign must change inside batch 10, not between two batches.
    if (crossed !== 10) throw fail("S2: _end became negative in batch " + crossed + ", not 10 -- the lane did not cross 2^31 inside a batch");
    checkShared("S2", spawn, BATCHES * SIZE);
    checkCounters("S2", await finalCounters("S2", pool, spawn), (START + BATCHES * N) | 0);
    log("    S2: " + BATCHES + " batches of " + N + " from 2^31 - 700, 0 wrong, the sign changed inside batch " + crossed);
  });
}

// ---------------------------------------------------------------------------
// S3, S4 -- one item throws, one item ends its thread. Item 137 of 300 in both, in the
// second batch: the first is a good one, so that the threads are up and share the work,
// and the counts below do not start at 0.
//
// The counts afterwards: tickets are given out in order, so 0 to 136 were taken before
// 137, and at most three of those were still in hand; item 137 itself is never done.
// So 134 <= done <= 299. NEXT was moved to the end, by the thrower or by the pool, and at
// most three items were finished after the pool had taken its numbers.
// ---------------------------------------------------------------------------
async function oneBadItem(tier, workerFn, o, textOk, run) {
  const N = 300;
  const AT = 137;
  const limit = o.limit || BATCH_MS;
  await onThreads(tier, workerFn, o, async (pool, spawn) => {
    const good = range(N, 1000);
    checkResults(tier + ": batch 0", await mustResolve(tier + ": batch 0", pool.map(good), limit), good);
    const text = await mustReject(tier + ": batch 1", pool.map(range(N, 0)), limit);
    if (!textOk(text)) throw fail(tier + ": rejected with another text: " + text);
    const s = pool.stats();
    if (s.queued !== 0 || s.active !== 0 || !(s.done >= AT - (SIZE - 1) && s.done <= N - 1)) {
      throw fail(tier + ": stats after the reject " + JSON.stringify(s) + ", not 0 queued, 0 active, 134 to 299 done");
    }
    await checkPoisoned(tier, pool, text, limit);
    checkShared(tier, spawn, 2 * SIZE);
    if (run) run(spawn);
    const c = await finalCounters(tier, pool, spawn);
    const inEnd = c.done - N;          // of the second batch
    if (c.next !== 2 * N) throw fail(tier + ": NEXT is " + c.next + " after the reject, not " + 2 * N + " -- the workers were not stopped");
    if (!(inEnd >= s.done && inEnd <= Math.min(N - 1, s.done + SIZE - 1))) {
      throw fail(tier + ": " + inEnd + " items done in the end, " + s.done + " when the batch was given up");
    }
    checkStats(tier + ": after dispose()", pool, 0, 0, s.done);
    log("    " + tier + ": rejected with \"" + text + "\", poisoned, " + s.done + " of " + N + " done");
  });
}

async function s3(o) {
  const throwing = (x) => {
    if (x === 137) throw new Error("lwp-torture: boom at 137");
    let s = 1; for (let k = 0; k < 20000; k++) s = (s * 31 + k) | 0;     // as slowF
    return x * 3 + 1 + (s === 0.5 ? 1 : 0);
  };
  await oneBadItem("S3", throwing, o, (t) => t === "lwp-torture: boom at 137", null);
}

async function s4(o) {
  const dying = (x) => {
    if (x === 137) process.exit(3);                                      // ends the thread only
    let s = 1; for (let k = 0; k < 20000; k++) s = (s * 31 + k) | 0;     // as slowF
    return x * 3 + 1 + (s === 0.5 ? 1 : 0);
  };
  await oneBadItem("S4", dying, o, (t) => t === "worker thread exited with code 3", (spawn) => {
    if (spawn.deaths !== 1) throw fail("S4: " + spawn.deaths + " silent deaths, not 1");
  });
}

// ---------------------------------------------------------------------------
// S5 -- dispose() out of an item that never ends. The wait is for a condition: the other
// 49 items are done, read from stats(), so one worker is certainly inside the endless one.
// ---------------------------------------------------------------------------
async function s5(o) {
  const N = 50;
  const endless = (x) => { if (x === 7) for (;;) { /* never ends */ } return x * 3 + 1; };
  const limit = o.limit || BATCH_MS;
  await onThreads("S5", endless, o, async (pool, spawn) => {
    const p = pool.map(range(N, 0));
    p.catch(() => {});                 // it is looked at below, after the wait
    const start = Date.now();
    while (pool.stats().done !== N - 1) {
      if (Date.now() - start > limit) throw fail("S5: HANG at batch 0, stats " + JSON.stringify(pool.stats()) + " after " + limit + " ms, 49 done expected");
      await new Promise((r) => setTimeout(r, 5));
    }
    checkStats("S5: before dispose()", pool, 0, 1, N - 1);
    checkShared("S5", spawn, SIZE);
    if (spawn.exits !== 0) throw fail("S5: " + spawn.exits + " threads exited before dispose()");
    pool.dispose();
    const text = await mustReject("S5: batch 0", p, limit);
    if (text !== "lite-worker-pool: pool disposed mid-batch") throw fail("S5: rejected with another text: " + text);
    const left = await spawn.gone(o.limit || STOP_MS);
    if (left !== 0) throw fail("S5: " + (SIZE - left) + " of " + SIZE + " threads exited after dispose()");
    if (spawn.deaths !== 0) throw fail("S5: " + spawn.deaths + " exits that dispose() did not ask for");
    checkStats("S5: after dispose()", pool, 0, 0, N - 1);
    log("    S5: 49 of 50 done, 1 endless; dispose() rejected the batch, " + spawn.exits + " thread exits");
  });
}

// ---------------------------------------------------------------------------
// S6 -- memory of a batch, in-process.
//
// What it covers: everything the pool itself does for a shared batch (the copy, the start
// messages, the tickets, the end, the results array, the Promise), over the real worker
// text on real shared arrays, with 2 workers on this thread. The number is bytes RETAINED
// per batch: the used heap after the window minus before it, each read after two forced
// collections. The results array and the Promise are made for each batch and are garbage
// afterwards; that is not a fault.
//
// Why the limit has two sides: that heap is not still. In a process that keeps nothing it
// moves by up to about 27 KB either way per 10,000 batches on Node 24 and 26. So a small
// loss is a reading of "nothing kept". A loss of the limit or more is no reading: it could
// hide what the batches kept.
//
// What it does not cover: the threads and their message ports, and garbage collections.
// The window is synchronous, and GC entries are delivered asynchronously, so none could be
// seen in it. So nothing is claimed or asserted about majors here.
// ---------------------------------------------------------------------------
function settledHeap() {
  globalThis.gc();
  globalThis.gc();
  return process.memoryUsage().heapUsed;
}

// The verdict on that number. NaN is no reading.
function judgeRetained(bytes) {
  const text = bytes.toFixed(2) + " bytes retained per batch, ";
  if (!(bytes > -MAX_BYTES)) throw fail("S6: no reading, " + text + "> -" + MAX_BYTES + " needed: such a loss could hide what the batches kept");
  if (!(bytes < MAX_BYTES)) throw fail("S6: retention gate fail, " + text + "< " + MAX_BYTES + " needed");
}

async function s6(o) {
  const N = 64;
  const OPS = o.ops || 40000;
  const WARM = o.warm || 5000;
  const loop = sharedLoopback();
  const pool = createWorkerPool(f, { size: 2, spawn: loop.factory, transport: "shared" });
  try {
    const items = range(N, 0);
    const pinned = [];
    let stuck = 0;
    const op = () => {
      const p = pool.map(items);
      if (o.pin) pinned.push(p);       // a settled promise holds its results
      loop.drain();
      // No handler on a batch that ended: its microtask would wait for the end of the window.
      if (pool._busy || pool._poison) { stuck++; p.catch(() => {}); }
    };
    for (let i = 0; i < WARM; i++) op();
    const before = settledHeap();
    for (let i = 0; i < OPS; i++) op();
    const bytes = (settledHeap() - before) / OPS;
    if (!o.quiet) metrics.bytesPerBatch = bytes.toFixed(2);

    // Did the window measure shared batches that ended? Two starts for each, no raw send.
    if (stuck !== 0) throw fail("S6: " + stuck + " batches did not end well");
    checkShared("S6", loop, 2 * (OPS + WARM));
    checkStats("S6", pool, 0, 0, N);
    const last = range(N, 7);
    const p = pool.map(last);
    loop.drain();
    checkResults("S6: the batch after the window", await mustResolve("S6: the batch after the window", p, BATCH_MS), last);

    judgeRetained(bytes);
    log("    S6: " + bytes.toFixed(2) + " B/batch retained over " + OPS + " shared batches of " + N);
  } finally {
    pool.dispose();
  }
}

// ---------------------------------------------------------------------------
// S7 -- residual. As T6 of torture.mjs: each disposed pool is tracked and never untracked;
// one that was released is collected and leaves the tracker, one that leaked stays.
// ---------------------------------------------------------------------------
async function s7(o) {
  const cycles = o.cycles || CYCLES;
  const { tracker, warns } = makeResidualTracker();
  const pinned = [];
  const items = [1, 2, 3];
  for (let i = 0; i < cycles; i++) {
    const where = "S7: pool " + i;
    const loop = sharedLoopback();
    const pool = createWorkerPool(f, { size: 2, spawn: loop.factory, transport: "shared" });
    const p = pool.map(items);
    loop.drain();
    checkResults(where, await mustResolve(where, p, BATCH_MS), items);
    checkShared(where, loop, 2);
    if (!pool._a || !pool._r || !pool._h) throw fail(where + ": no shared memory before dispose(), so the next check would be empty");
    pool.dispose();
    if (pool._a !== null || pool._r !== null || pool._h !== null) throw fail(where + ": shared memory still held after dispose()");
    tracker.track(pool, NOOP_CLEANUP, i);
    if (o.pin) pinned.push(pool);
  }
  await settleHard();
  const live = tracker.size();
  const findings = tracker.audit().length;
  if (!o.quiet) { metrics.leakSize = live; metrics.findings = findings; metrics.warnings = warns.length; }
  if (live > RES) throw fail("S7: residual " + live + " of " + cycles + " disposed pools, <= " + RES + " needed -- " + pinned.length + " pinned by this file");
  if (findings !== 0) throw fail("S7: " + findings + " leak findings");
  log("    S7: " + cycles + " shared pools, one batch each, disposed: residual " + live + "/" + RES + ", findings 0");
}

// ---------------------------------------------------------------------------
// S9 -- controls. Each gate runs again on something broken, and must fail with the message
// of that break. A gate that passes, or fails for another reason, is decorative. The limits
// of S6 are checked on numbers as well: a heap cannot be told to shrink.
// ---------------------------------------------------------------------------
async function caught(name, message, run) {
  let e = null;
  try { await run(); } catch (x) { e = x; }
  if (e === null) throw fail("S9 " + name + ": the gate passed -- decorative");
  if (!(e instanceof GateError) || !message.test(e.message)) {
    throw fail("S9 " + name + ": failed for another reason: " + (e instanceof GateError ? e.message : e.stack));
  }
  log("    S9 " + name + ": caught -- " + e.message);
}

const bodyWith = (anchor, text) => (body) => spliceText(body, [[anchor, text]]);

async function s9() {
  const limit = CONTROL_MS;

  await caught("one result not stored", /^S0: batch 0: 1 of 10000 results wrong, the first at 4321/, () => s0({
    batches: 1, limit, body: bodyWith("try { r[i] = __fn(a[i]); }", "try { m = __fn(a[i]); if (i !== 4321) r[i] = m; }"),
  }));

  await caught("a pool that runs over messages", /^S0: 0 go and 10000 raw sends/, () => s0({
    batches: 1, limit, transport: "transfer",
  }));

  // Which batch it hits, and how, depends on the threads: wrong results, wrong counts, a
  // hang, or at the latest the tickets the late worker takes from the idle pool.
  const reset = await resetBuild();
  await caught("counters that start again at 0", /^S1: (batch \d+: (HANG|\d+ of \d+ results wrong|stats )|the counters ended at)/, () => s1({ limit, make: reset }));

  await caught("tickets taken without comparing", /^S1: stalled, batch \d+: HANG/, () => s1stall({
    limit, body: bodyWith("if (Atomics.compareExchange(h, 0, t, (t + 1) | 0) !== t) continue;",
      "i = (Atomics.add(h, 0, 1) - base) >>> 0; if (i >= n) { return; }"),
  }));

  await caught("tickets compared by their sign", /^S2: batch 10: HANG/, () => s2({
    limit, body: bodyWith("if (i >= n) return;", "if (t >= end) return;"),
  }));

  await caught("a throw nobody reports", /^S3: batch 1: HANG/, () => s3({
    limit, body: bodyWith("ctx.post('lwp:err', { message: m, index: i });", ""),
  }));

  await caught("a death nobody reports", /^S4: batch 1: HANG/, () => s4({
    limit, wrap: (t) => ({ ...t, onError: () => () => {} }),
  }));

  await caught("a terminate() that does nothing", /^S5: 0 of 4 threads exited/, () => s5({
    limit, wrap: (t) => ({ ...t, terminate: () => {} }),
  }));

  await caught("results that stay pinned", /^S6: retention gate fail, 6\d\d\.\d\d bytes/, () => s6({ ops: 4000, warm: 1000, pin: true, quiet: true }));

  // The judgement of S6 on numbers written here: both limits fail, just inside them passes.
  await caught("a heap that lost the limit", /^S6: no reading, -8\.00 bytes/, () => judgeRetained(-8));
  await caught("a retention that is not a number", /^S6: no reading, NaN bytes/, () => judgeRetained(NaN));
  await caught("a retention of the limit", /^S6: retention gate fail, 8\.00 bytes/, () => judgeRetained(8));
  for (const bytes of [-7.99, 7.99]) {
    try { judgeRetained(bytes); } catch (e) { throw fail("S9 " + bytes + " bytes per batch must pass: " + e.message); }
  }

  await caught("disposed pools that stay pinned", /^S7: residual \d+ of 64 disposed pools/, () => s7({ cycles: 64, pin: true, quiet: true }));
}

// ---------------------------------------------------------------------------
// Tier registry.
// ---------------------------------------------------------------------------
const TIERS = [
  { name: "S0", run: () => s0({}) },
  { name: "S1", run: async () => { await s1(BREAK === "reset" ? { make: await resetBuild() } : {}); await s1stall({}); } },
  { name: "S2", run: () => s2({}) },
  { name: "S3", run: () => s3({}) },
  { name: "S4", run: () => s4({}) },
  { name: "S5", run: () => s5({}) },
  { name: "S6", run: () => s6({ pin: BREAK === "alloc" }) },
  { name: "S7", run: () => s7({ pin: BREAK === "leak" }) },
  { name: "S9", run: s9 },
];

let failed = false;
if (BREAK !== "" && BREAKS.indexOf(BREAK) < 0) {
  log("  unknown TORTURE_BREAK '" + BREAK + "'; known: " + BREAKS.join(", "));
  failed = true;
} else if (typeof globalThis.gc !== "function") {
  log("  run with node --expose-gc");
  failed = true;
} else {
  for (const tier of TIERS) {
    try {
      await tier.run();
      if (threadsLeft > 0) throw fail(tier.name + ": " + threadsLeft + " threads left running");
      log("  " + tier.name + " ok");
    } catch (e) {
      log("  " + tier.name + " FAIL: " + (e instanceof GateError ? e.message : (e && e.stack) || String(e)));
      failed = true;
      break;
    }
  }
}

log(
  "GATE leak=size " + metrics.leakSize + "/" + RES + " findings=" + metrics.findings +
  " warnings=" + metrics.warnings +
  " | gc not measured (see S6) | retained=" + metrics.bytesPerBatch + " B/batch" +
  " | threads left=" + threadsLeft + " | " + (failed ? "FAIL" : "ok")
);

if (failed) {
  process.exitCode = 1;
  process.stderr.write("", () => process.exit(1));
} else {
  process.stdout.write("ok\n", () => process.exit(0));
}
