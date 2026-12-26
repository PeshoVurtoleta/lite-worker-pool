// test/MapCounter.test.js -- node --test test/MapCounter.test.js
//
// The shared-memory path of map(): workers take item numbers from a counter in
// shared memory (SPEC C-6 to C-19b, VARIANTS table).
//
// A "lane" is one scenario that runs against a given createWorkerPool and returns
// a plain record of what a caller saw. It runs on the build under test, and once
// more on a broken copy of it (a count-checked text splice of WorkerPool.js, or of
// the worker body text), whose record must show the stated outcome. A variant that
// fails for another reason is caught that way. "not a table row" marks a variant
// that the SPEC's table does not list.
//
// The workers are test/torture/shared-loopback.mjs: the real body text on the real
// shared arrays, delivered one message at a time. These lanes see no real race, no
// real thread and no browser.
//
// LWP_BUILD=<absolute file> runs the lanes on that build instead of
// ../WorkerPool.js; the variants are then left out. Expected values come from the
// SPEC; f(x) = 3x + 1 is computed by hand.

import { test } from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath, pathToFileURL } from "node:url";
import { splice } from "./torture/splice.mjs";
import { sharedLoopback, spliceText } from "./torture/shared-loopback.mjs";

const OWN_BUILD = fileURLToPath(new URL("../WorkerPool.js", import.meta.url));
const OTHER_BUILD = process.env.LWP_BUILD || "";
const { createWorkerPool } = await import(pathToFileURL(OTHER_BUILD || OWN_BUILD).href);

const f = (x) => x * 3 + 1;
// Serialized into the worker, where it can see nothing of this file but a global.
const hooked = (x) => globalThis.__lwpHook(x);
const POISONED = "lite-worker-pool: pool poisoned by a worker error (";
const DISPOSED_MID = "lite-worker-pool: pool disposed mid-batch";
const BUSY = "lite-worker-pool: map() already in progress; await it first";
const NEXT = 0;
const DONE = 32;

// --- rig ------------------------------------------------------------------

const seq = (n, from = 0) => Array.from({ length: n }, (_, i) => i + from);

// A pool of 2 over the loopback. `extra` holds the body variant of a lane.
function mk(create, extra, dopts, popts, fn = f) {
  const d = sharedLoopback(Object.assign({}, dopts, extra));
  const pool = create(fn, Object.assign({ size: 2, spawn: d.factory }, popts));
  return { pool, d };
}

// Never hangs: a promise still open after a few macrotask turns is "pending".
async function settle(p) {
  let state = null;
  p.then((value) => { state = { kind: "resolved", value }; },
    (error) => { state = { kind: "rejected", error }; });
  for (let i = 0; i < 20 && state === null; i++) await new Promise((r) => setImmediate(r));
  return state || { kind: "pending" };
}

// map() that throws is told apart from map() that rejects.
function call(pool, items) {
  try {
    return settle(pool.map(items));
  } catch (error) {
    return Promise.resolve({ kind: "threw", error });
  }
}

// The whole text of a rejection.
function said(o) {
  if (o.kind === "resolved" || o.kind === "pending") return o.kind;
  return o.kind + ": " + (o.error instanceof Error ? o.error.message : "a non-Error");
}

// "right", or "3 of 10 wrong at 2, 3, 4", or what happened instead of a result.
function grade(o, expected) {
  if (o.kind !== "resolved") return said(o);
  if (o.value.length !== expected.length) return "length " + o.value.length;
  const bad = [];
  for (let i = 0; i < expected.length; i++) if (!Object.is(o.value[i], expected[i])) bad.push(i);
  if (bad.length === 0) return "right";
  return bad.length + " of " + expected.length + " wrong" + (bad.length <= 8 ? " at " + bad.join(", ") : "");
}

const tripled = (items) => items.map(f);

async function withHook(hook, fn) {
  globalThis.__lwpHook = hook;
  try { return await fn(); } finally { delete globalThis.__lwpHook; }
}

// Run `fn` while `name` on globalThis is `value`; the old property comes back.
async function withGlobal(name, value, fn) {
  const before = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
  try {
    return await fn();
  } finally {
    if (before) Object.defineProperty(globalThis, name, before);
    else delete globalThis[name];
  }
}

// A SharedArrayBuffer that notes every size asked for and refuses those `refuse` picks.
function withBuffers(refuse, log, fn) {
  const Real = globalThis.SharedArrayBuffer;
  return withGlobal("SharedArrayBuffer", function (n) {
    log.push(n);
    if (refuse(n)) throw new RangeError("stub: no memory for " + n + " bytes");
    return new Real(n);
  }, fn);
}

// map() with no shared memory to be had. The allocation happens inside map().
function mapRefused(pool, items) {
  const Real = globalThis.SharedArrayBuffer;
  globalThis.SharedArrayBuffer = function () { throw new RangeError("stub: no memory"); };
  try {
    return pool.map(items);
  } finally {
    globalThis.SharedArrayBuffer = Real;
  }
}

function setCounters(pool, v) {
  pool._h[NEXT] = v;
  pool._h[DONE] = v;
  pool._end = v | 0;
}

const counts = (s) => s.queued + "/" + s.active + "/" + s.done;

// --- lanes of the VARIANTS table ------------------------------------------

// B1: a worker that starts an old batch late must take nothing.
async function laneB1(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(4));
  d.step(0);
  d.main();
  const first = grade(await settle(a), tripled(seq(4)));
  const b = pool.map(seq(2));
  d.step(1);                                   // worker 1 handles the OLD start first
  d.drain();
  const second = grade(await settle(b), tripled(seq(2)));
  const done = pool._h[DONE];                  // 4 + 2 tickets
  pool.dispose();
  return { first, second, done, go: d.go, raw: d.raw };
}

// B2 signed: a batch whose tickets cross 2^31.
async function laneSigned(create, extra) {
  const { pool, d } = mk(create, extra);
  setCounters(pool, 2 ** 31 - 2);
  const p = pool.map(seq(4));
  d.drain();
  const out = grade(await settle(p), tripled(seq(4)));
  pool.dispose();
  return { out, go: d.go, raw: d.raw };
}

// B2 far: a late worker whose old end lies ahead of the counter as a signed difference.
async function laneFar(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(2));
  d.step(0);
  d.main();
  const first = grade(await settle(a), tripled(seq(2)));
  setCounters(pool, -3);
  const b = pool.map(seq(10, 10));
  d.step(1);                                   // worker 1's OLD start first
  d.drain();
  const second = grade(await settle(b), tripled(seq(10, 10)));
  pool.dispose();
  return { first, second, go: d.go, raw: d.raw };
}

// B3: the arrays grow between two batches; a worker must use this batch's arrays.
async function laneGrown(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(2));
  d.drain();
  const first = grade(await settle(a), tripled(seq(2)));
  const b = pool.map(seq(65));
  d.drain();
  const second = grade(await settle(b), tripled(seq(65)));
  pool.dispose();
  return { first, second, go: d.go, raw: d.raw };
}

// B4: after a throw no other worker takes an item, even before main has heard.
async function laneThrowStops(create, extra) {
  let calls = 0;
  return withHook((x) => { calls++; if (x === 3) throw new Error("bad 3"); return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, {}, hooked);
    const p = pool.map(seq(10));
    p.catch(() => {});
    d.step(0);
    d.step(1);
    d.main();
    const outcome = said(await settle(p));
    pool.dispose();
    return { calls, outcome, go: d.go, raw: d.raw };
  });
}

// B5: a worker dies when every item is already done: nothing is lost, resolve.
async function laneDoneThenDies(create, extra) {
  const { pool, d } = mk(create, extra, { holdEnd: true });
  const p = pool.map(seq(3));
  d.step(0);
  d.worker(0).die(new Error("exit 9"));
  const first = grade(await settle(p), tripled(seq(3)));
  const next = said(await call(pool, [1]));
  pool.dispose();
  return { first, next, go: d.go, raw: d.raw };
}

// B6: a batch over messages after a shared one; its error is judged as its own.
async function laneModeOfBatch(create, extra) {
  return withHook((x) => { if (x === 5) throw new Error("bad 5"); return 3 * x + 1; }, async () => {
    const { pool, d } = mk(create, extra, {}, {}, hooked);
    const a = pool.map(seq(2));
    d.drain();
    const first = grade(await settle(a), tripled(seq(2)));
    const b = mapRefused(pool, seq(100));
    b.catch(() => {});
    d.drain();
    const big = said(await settle(b));
    pool.dispose();
    return { first, big, ranOverMessages: d.raw > 0, go: d.go };
  });
}

// B7: a transport with a channel but without the runsBody flag stays on messages.
async function laneNoFlag(create, extra) {
  const { pool, d } = mk(create, extra, { runsBody: false, ignoresGo: true });
  const transport = pool.transport;
  const p = pool.map(seq(10));
  d.drain();
  const out = grade(await settle(p), tripled(seq(10)));
  pool.dispose();
  return { transport, out, go: d.go, raw: d.raw };
}

// B8: a valueOf that calls map() during the copy.
async function laneReenter(create, extra) {
  const { pool, d } = mk(create, extra);
  let inner = null;
  const p = pool.map([1, { valueOf() { inner = pool.map([7]); inner.catch(() => {}); return 2; } }, 3]);
  d.drain();
  const outer = grade(await settle(p), [4, 7, 10]);
  const nested = inner === null ? "not called" : said(await settle(inner));
  pool.dispose();
  return { inner: nested, outer, go: d.go, raw: d.raw };
}

// B9: batches of one size take memory once (counters, then arrays).
async function laneReuse(create, extra) {
  const log = [];
  return withBuffers(() => false, log, async () => {
    const { pool, d } = mk(create, extra);
    let wrong = 0;
    for (let k = 0; k < 300; k++) {
      const p = pool.map(seq(1000));
      d.drain();
      const o = await settle(p);
      if (o.kind !== "resolved" || o.value[999] !== 2998) wrong++;
    }
    pool.dispose();
    return { buffers: log.length, wrong, go: d.go, raw: d.raw };
  });
}

// B10: "shared" without counters starts no worker.
async function laneNoCounters(create, extra) {
  return withBuffers(() => true, [], async () => {
    const d = sharedLoopback(extra);
    let outcome = "built";
    try {
      create(f, { size: 2, spawn: d.factory, transport: "shared" }).dispose();
    } catch (e) {
      outcome = /'shared' is not possible: .*counters/.test(e.message) ? "refused: counters" : e.message;
    }
    return { outcome, spawned: d.spawned, running: d.spawned - d.terminated };
  });
}

// C-1b: an item's valueOf makes a worker report an error during the copy.
async function laneErrorInCopy(create, extra) {
  const { pool, d } = mk(create, extra);
  const o = await call(pool, [1, { valueOf() { d.worker(1).die(new Error("died")); return 2; } }]);
  const next = said(await call(pool, [0]));
  pool.dispose();
  return { outcome: said(o), next, go: d.go, raw: d.raw };
}

// C-3 c: the first start message makes its worker report an error at once.
async function laneErrorAtStart(create, extra) {
  const { pool, d } = mk(create, extra, { errorOnPostAt: 1 });
  const p = pool.map(seq(5));
  d.drain();
  const outcome = said(await settle(p));
  pool.dispose();
  return { posts: d.posts, outcome, raw: d.raw };
}

// C-7: a page that is not cross-origin isolated.
async function laneNotIsolated(create, extra) {
  return withGlobal("crossOriginIsolated", false, async () => {
    const { pool, d } = mk(create, extra);
    const transport = pool.transport;
    const p = pool.map(seq(3));
    d.drain();
    const auto = grade(await settle(p), tripled(seq(3)));
    pool.dispose();
    const strict = sharedLoopback(extra);
    let shared = "built";
    try {
      create(f, { size: 2, spawn: strict.factory, transport: "shared" }).dispose();
    } catch (e) {
      shared = /isolated/.test(e.message) ? "refused: isolation" : e.message;
    }
    return { transport, auto, shared, spawned: strict.spawned, go: d.go, raw: d.raw };
  });
}

// C-9 a: a batch refused during the copy must not move the end of the counter.
async function laneRefusedCopy(create, extra) {
  const { pool, d } = mk(create, extra);
  const first = await call(pool, [1n, 2]);
  const b = pool.map([1, 2]);
  d.drain();
  const second = grade(await settle(b), [4, 7]);
  pool.dispose();
  return { first: first.kind + " " + (first.error && first.error.name), second, go: d.go, raw: d.raw };
}

// C-9 b: nor must a batch that ran over messages.
async function laneMixed(create, extra) {
  const { pool, d } = mk(create, extra);
  const out = [];
  for (const [n, refused] of [[2, false], [100, true], [2, false]]) {
    const p = refused ? mapRefused(pool, seq(n)) : pool.map(seq(n));
    d.drain();
    out.push(grade(await settle(p), tripled(seq(n))));
  }
  pool.dispose();
  return { batches: out.join(" / "), go: d.go, raw: d.raw };
}

// C-10: the result is stored before the item is counted as done.
async function laneStoreFirst(create, extra) {
  const { pool, d } = mk(create, extra, { syncReply: true });
  const p = pool.map(seq(4));
  d.step(0);
  const out = grade(await settle(p), tripled(seq(4)));
  pool.dispose();
  return { out, go: d.go, raw: d.raw };
}

// C-13: "shared" rejects a batch it has no memory for. The counters take 256 bytes
// and the first arrays 1024, so map 2 fits under the 1024 byte limit and 100 does not.
async function laneStrictNoMemory(create, extra) {
  return withBuffers((n) => n > 1024, [], async () => {
    const { pool, d } = mk(create, extra, {}, { transport: "shared" });
    const out = [];
    for (const n of [2, 100, 3]) {
      const p = pool.map(seq(n));
      p.catch(() => {});
      d.drain();
      const o = await settle(p);
      out.push(o.kind === "resolved" ? grade(o, tripled(seq(n))) : o.kind);
    }
    pool.dispose();
    return { first: out[0], big: out[1], next: out[2], go: d.go, raw: d.raw };
  });
}

// C-14 a: the true end value before the items are done is ignored.
async function laneEarlyEnd(create, extra) {
  const { pool, d } = mk(create, extra);
  const p = pool.map(seq(4));
  d.worker(0).say("lwp:end", 4);
  const early = grade(await settle(p), tripled(seq(4)));
  d.drain();
  const out = grade(await settle(p), tripled(seq(4)));
  pool.dispose();
  return { early, out, go: d.go, raw: d.raw };
}

// C-14 b: an end value does not end a batch that runs over messages.
async function laneEndDuringMessages(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(2));
  d.drain();
  await settle(a);
  const b = mapRefused(pool, seq(100));
  d.worker(0).say("lwp:end", 2);               // the counter still stands at 2
  const early = (await settle(b)).kind;
  d.drain();
  const out = grade(await settle(b), tripled(seq(100)));
  pool.dispose();
  return { early, out, go: d.go, raw: d.raw };
}

// C-14 c: a stray raw reply during a shared batch does not lengthen the results.
async function laneStrayReply(create, extra) {
  const { pool, d } = mk(create, extra, { holdEnd: true });
  const p = pool.map(seq(2));
  d.step(0);
  const buf = new ArrayBuffer(16);
  new Float64Array(buf).set([9, 5]);           // item 9 of a batch of 2
  d.worker(0).raw(buf);
  d.release();
  d.drain();
  const o = await settle(p);
  pool.dispose();
  return {
    kind: o.kind, length: o.value && o.value.length, head: o.value && o.value.slice(0, 2).join(","),
    go: d.go, raw: d.raw,
  };
}

// C-15: a worker dies early; main stops the others with the counter.
async function laneDeathStops(create, extra) {
  let calls = 0;
  return withHook((x) => { calls++; return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, {}, hooked);
    const p = pool.map(seq(10));
    p.catch(() => {});
    d.worker(0).die(new Error("exit 9"));
    const outcome = said(await settle(p));
    d.step(1);
    pool.dispose();
    return { calls, outcome, go: d.go, raw: d.raw };
  });
}

// C-16: a "transfer" pool hears a transform's throw on onPost, its only report here.
async function laneTransferThrow(create, extra) {
  return withHook((x) => { if (x === 1) throw new Error("bad 1"); return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, { transport: "transfer" }, hooked);
    const transport = pool.transport;
    const p = pool.map(seq(4));
    p.catch(() => {});
    d.drain();
    const outcome = said(await settle(p));
    pool.dispose();
    return { transport, outcome, go: d.go, ranOverMessages: d.raw > 0 };
  });
}

// C-17: stats() while a worker runs between its two loads.
async function laneStatsRace(create, extra) {
  const { pool, d } = mk(create, extra);
  const p = pool.map(seq(4));
  const load = Atomics.load;
  let loads = 0;
  let inside;
  Atomics.load = function (h, i) {
    const v = load.call(Atomics, h, i);
    if (loads++ === 0) d.step(0);              // worker 0 runs all 4 items here
    return v;
  };
  try {
    inside = pool.stats();
  } finally {
    Atomics.load = load;
  }
  d.drain();
  const out = grade(await settle(p), tripled(seq(4)));
  const after = counts(pool.stats());
  pool.dispose();
  return { active: inside.active, queued: inside.queued, done: inside.done, out, after };
}

// C-18: dispose() of a live batch stops a worker whose terminate() fails.
async function laneDisposeStops(create, extra) {
  let calls = 0;
  return withHook((x) => { calls++; return x; }, async () => {
    const { pool, d } = mk(create, extra, { terminateThrows: true }, {}, hooked);
    const p = pool.map(seq(1000));
    p.catch(() => {});
    pool.dispose();
    d.drain();
    return { calls, outcome: said(await settle(p)), go: d.go, raw: d.raw };
  });
}

// S4: a thrown value without a text is still reported.
async function laneNoText(create, extra) {
  return withHook((x) => { if (x === 1) throw Object.create(null); return x; }, async () => {
    const { pool, d } = mk(create, extra, { swallowTyped: true }, {}, hooked);
    const p = pool.map(seq(4));
    p.catch(() => {});
    d.drain();
    const outcome = said(await settle(p));
    pool.dispose();
    return { outcome, swallowed: d.swallowed, go: d.go, raw: d.raw };
  });
}

// --- lanes that are not rows of the table ---------------------------------

// C-11: the start message goes to min(size, n) workers.
async function laneStartCount(create, extra) {
  const { pool, d } = mk(create, extra, {}, { size: 4 });
  const go = [];
  const out = [];
  for (const n of [1, 2, 3, 4, 9]) {
    const before = d.go;
    const p = pool.map(seq(n));
    d.drain();
    out.push(grade(await settle(p), tripled(seq(n))));
    go.push(d.go - before);
  }
  pool.dispose();
  return { go: go.join(","), out: out.join(","), raw: d.raw };
}

// C-17: queued / active / done at every stage of a batch.
async function laneStats(create, extra) {
  const out = {};

  // live, not started; all done, end not heard; resolved
  {
    const { pool, d } = mk(create, extra);
    const p = pool.map(seq(10));
    out.fresh = counts(pool.stats());
    d.step(0);
    out.unheard = counts(pool.stats());
    d.drain();
    await settle(p);
    out.resolved = counts(pool.stats()) + " go " + d.go + " raw " + d.raw;
    pool.dispose();
  }

  // a shared batch that throws at item 3: 3 items counted
  await withHook((x) => { if (x === 3) throw new Error("bad 3"); return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, {}, hooked);
    const p = pool.map(seq(10));
    p.catch(() => {});
    d.step(0);
    out.beforeHeard = counts(pool.stats());    // the thrower moved the counter to the end
    d.drain();
    await settle(p);
    out.rejected = counts(pool.stats()) + " go " + d.go + " raw " + d.raw;
    pool.dispose();
  });

  // dispose() from inside item 4: 4 items counted, and the number stays
  let live = null;
  await withHook((x) => { if (x === 4) live.dispose(); return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, {}, hooked);
    live = pool;
    const p = pool.map(seq(10));
    p.catch(() => {});
    d.step(0);
    d.drain();
    await settle(p);
    out.disposed = counts(pool.stats()) + " go " + d.go + " raw " + d.raw;
  });

  // a MESSAGE batch keeps the numbers of 1.1: by the drain order items 0 to 2 are
  // filed, item 3 threw and was never answered and item 4 is in flight: 0 / 2 / 3.
  await withHook((x) => { if (x === 3) throw new Error("bad 3"); return x; }, async () => {
    const { pool, d } = mk(create, extra, {}, { transport: "transfer" }, hooked);
    const p = pool.map(seq(10));
    p.catch(() => {});
    d.drain();
    await settle(p);
    out.messages = counts(pool.stats()) + " go " + d.go;
    pool.dispose();
  });

  return out;
}

// C-12: the arrays grow to max(n, 2 x capacity, 64), else to n exactly.
async function laneGrowth(create, extra) {
  const log = [];
  return withBuffers((n) => n === 2048, log, async () => {
    const { pool, d } = mk(create, extra);
    const a = pool.map(seq(2));
    d.drain();
    const first = grade(await settle(a), tripled(seq(2)));
    const b = pool.map(seq(100));
    d.drain();
    const second = grade(await settle(b), tripled(seq(100)));
    pool.dispose();
    return { first, second, asked: log.join(","), go: d.go, raw: d.raw };
  });
}

// C-12: with no memory at all the old arrays stay and the next small batch is shared.
async function laneNoGrowth(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(2));
  d.drain();
  const first = grade(await settle(a), tripled(seq(2)));
  const items = pool._a;
  const b = mapRefused(pool, seq(100));
  d.drain();
  const big = grade(await settle(b), tripled(seq(100)));
  const kept = pool._a === items && items !== null;
  const rawBefore = d.raw;
  const c = pool.map(seq(2));
  d.drain();
  const next = grade(await settle(c), tripled(seq(2)));
  pool.dispose();
  return { first, big, kept, next, go: d.go, bigRaw: rawBefore, nextRaw: d.raw - rawBefore };
}

// C-12: 100 items with no memory, then 100 others with memory. If the pool took the
// refused room for its own, this batch would run past the end of the old arrays.
async function memoryBack(create, extra, hasRoom) {
  const { pool, d } = mk(create, extra);
  let first = "none";
  if (hasRoom) {
    const a = pool.map(seq(2));            // makes room for 64
    d.drain();
    first = grade(await settle(a), tripled(seq(2)));
  }
  const b = mapRefused(pool, seq(100));
  d.drain();
  const refused = grade(await settle(b), tripled(seq(100)));
  const rawBefore = d.raw;
  const c = pool.map(seq(100, 7));
  d.drain();
  const after = grade(await settle(c), tripled(seq(100, 7)));
  pool.dispose();
  return { first, refused, after, go: d.go, refusedRaw: rawBefore, afterRaw: d.raw - rawBefore };
}

const laneRoomAfterRefusal = (create, extra) => memoryBack(create, extra, true);
const laneFirstRoomRefused = (create, extra) => memoryBack(create, extra, false);

// C-14: the array a batch resolved with is the caller's: no later batch of the same
// length changes it. Three batches under each option, all looked at after the last one.
async function laneResultsAreOwn(create, extra) {
  const out = {};
  for (const transport of ["auto", "shared", "transfer"]) {
    const { pool, d } = mk(create, extra, {}, { transport });
    const got = [];
    for (const from of [0, 100, 200]) {
      const p = pool.map(seq(5, from));
      d.drain();
      got.push(await settle(p));
    }
    pool.dispose();
    out[transport] = got.map((o, k) => grade(o, tripled(seq(5, 100 * k)))).join(", ") + " go " + d.go + " raw " + d.raw;
  }
  return out;
}

// C-1: an empty batch in each transport: nothing is sent, the pool stays free.
async function laneEmpty(create, extra) {
  const out = {};
  for (const transport of ["shared", "auto", "transfer"]) {
    const { pool, d } = mk(create, extra, {}, { transport });
    const empty = await call(pool, []);
    const sent = d.go + d.raw;
    const next = pool.map(seq(2));
    next.catch(() => {});
    d.drain();
    const after = grade(await settle(next), tripled(seq(2)));
    out[transport] = (empty.kind === "resolved" ? "[" + empty.value + "]" : said(empty)) +
      " sent " + sent + ", next " + after + " go " + d.go + " raw " + d.raw;
    pool.dispose();
  }
  return out;
}

// C-6: the option, and what the pool says it was built with.
async function laneOption(create, extra) {
  const built = (popts, dopts) => {
    const d = sharedLoopback(Object.assign({}, dopts, extra));
    try {
      const pool = create(f, Object.assign({ size: 2, spawn: d.factory }, popts));
      const t = pool.transport;
      pool.dispose();
      return t;
    } catch (e) {
      return e.name + " spawned " + d.spawned;
    }
  };
  // does the message repeat the value back?
  const echoes = (value, text) => {
    try {
      create(f, { size: 2, spawn: sharedLoopback(extra).factory, transport: value }).dispose();
    } catch (e) {
      return e.message.includes(text);
    }
    return "built";
  };
  return {
    absent: built({}),
    undef: built({ transport: undefined }),
    noChannel: built({}, { channel: false }),
    transfer: built({ transport: "transfer" }),
    auto: built({ transport: "auto" }),
    shared: built({ transport: "shared" }),
    nul: built({ transport: null }),
    capital: built({ transport: "Shared" }),
    one: built({ transport: 1 }),
    echoCapital: echoes("Shared", "Shared"),
    echoWord: echoes("ZEBRA-77", "ZEBRA"),
  };
}

// C-7: "shared" with a transport that lacks a member names the worker and the member.
// Each worker in turn is the one that lacks it: every worker is asked.
async function laneMissingMember(create, extra) {
  const out = {};
  for (const index of [0, 1]) {
    for (const [member, text] of [["runsBody", "runsBody: true"], ["post", "post()"], ["onPost", "onPost()"]]) {
      const lacks = { worker: index, member };
      const d = sharedLoopback(Object.assign({ lacks }, extra));
      let strict = "built";
      try {
        create(f, { size: 2, spawn: d.factory, transport: "shared" }).dispose();
      } catch (e) {
        strict = "worker " + e.message.includes("worker " + index) + " member " + e.message.includes(text);
      }
      const running = d.spawned - d.terminated;
      const loose = sharedLoopback(Object.assign({ lacks }, extra));
      const pool = create(f, { size: 2, spawn: loose.factory });
      out[member + " of " + index] = strict + ", spawned " + d.spawned + " running " + running + ", auto " + pool.transport;
      pool.dispose();
    }
  }
  return out;
}

// C-18: dispose() drops the shared memory and rejects a live batch.
async function laneDispose(create, extra) {
  const { pool, d } = mk(create, extra);
  const p = pool.map(seq(4));
  p.catch(() => {});
  pool.dispose();
  const outcome = said(await settle(p));
  return {
    outcome,
    dropped: pool._a === null && pool._r === null && pool._h === null,
    stats: counts(pool.stats()),
    again: said(await call(pool, [1])),
    go: d.go,
    raw: d.raw,
  };
}

// C-9: a batch across 2^31 (the counter turns negative) and one across 0.
async function laneWrap(create, extra) {
  const out = {};
  for (const [name, start] of [["high", 2 ** 31 - 3], ["zero", -3]]) {
    let live = null;
    let inside = "none";
    await withHook((x) => { if (x === 5) inside = counts(live.stats()); return 3 * x + 1; }, async () => {
      const { pool, d } = mk(create, extra, {}, {}, hooked);
      live = pool;
      setCounters(pool, start);
      const p = pool.map(seq(8));
      d.drain();
      out[name] = grade(await settle(p), tripled(seq(8))) + " stats " + inside +
        " end negative " + (pool._end < 0) + " go " + d.go + " raw " + d.raw;
      pool.dispose();
    });
  }
  return out;
}

// C-7: what a pool that must be shared says here, and how many workers it started.
function sharedRefusal(create, extra) {
  const d = sharedLoopback(extra);
  let text = "built";
  try {
    create(f, { size: 2, spawn: d.factory, transport: "shared" }).dispose();
  } catch (e) {
    if (/isolated/.test(e.message)) text = "refused: isolation";
    else if (/Atomics/.test(e.message)) text = "refused: SharedArrayBuffer or Atomics";
    else text = e.message;
  }
  return text + ", spawned " + d.spawned;
}

// C-7: a host without Atomics. Atomics is back before dispose(), so that a broken copy
// which went shared can still be torn down.
async function laneNoAtomics(create, extra) {
  let pool = null;
  let record = null;
  try {
    await withGlobal("Atomics", undefined, async () => {
      const rig = mk(create, extra);
      pool = rig.pool;
      const transport = pool.transport;
      const p = pool.map(seq(3));
      p.catch(() => {});
      let delivery = "done";
      try { rig.d.drain(); } catch (e) { delivery = "a worker threw " + e.name; }
      const out = grade(await settle(p), tripled(seq(3)));
      const shared = sharedRefusal(create, extra);
      record = { transport, delivery, out, shared, go: rig.d.go, raw: rig.d.raw };
    });
  } finally {
    if (pool) pool.dispose();
  }
  return record;
}

// C-7: a page that is not isolated has no SharedArrayBuffer either: isolation is named.
async function laneIsolationFirst(create, extra) {
  return withGlobal("crossOriginIsolated", false, () => withGlobal("SharedArrayBuffer", undefined, async () => {
    const shared = sharedRefusal(create, extra);
    const { pool, d } = mk(create, extra);
    const transport = pool.transport;
    const p = pool.map(seq(3));
    d.drain();
    const out = grade(await settle(p), tripled(seq(3)));
    pool.dispose();
    return { shared, transport, out, go: d.go, raw: d.raw };
  }));
}

// C-7: "auto" whose counters cannot be allocated is a "transfer" pool.
async function laneAutoNoCounters(create, extra) {
  return withBuffers(() => true, [], async () => {
    const d = sharedLoopback(extra);
    let pool;
    try {
      pool = create(f, { size: 2, spawn: d.factory });
    } catch (e) {
      return { transport: "the constructor threw " + e.name };
    }
    const transport = pool.transport;
    const p = pool.map(seq(3));
    d.drain();
    const o = await settle(p);
    pool.dispose();
    return { transport, result: o.kind === "resolved" ? o.value.join(",") : said(o), go: d.go, raw: d.raw };
  });
}

// C-9, C-10: a batch of 8 whose end value is exactly 2^31 (int32: -2^31), or exactly 0.
async function laneEndsOnTheEdge(create, extra) {
  const out = {};
  for (const [name, start] of [["at 2^31", 2 ** 31 - 8], ["at 0", -8]]) {
    const { pool, d } = mk(create, extra);
    setCounters(pool, start);
    const p = pool.map(seq(8));
    p.catch(() => {});
    d.drain();
    out[name] = grade(await settle(p), tripled(seq(8))) + ", end " + pool._end + ", go " + d.go + " raw " + d.raw;
    pool.dispose();
  }
  return out;
}

// C-14, C-15: a death across 2^31 with nothing done. DONE is not at the end: reject.
async function laneDiesAcross(create, extra) {
  const { pool, d } = mk(create, extra);
  setCounters(pool, 2 ** 31 - 3);
  const p = pool.map(seq(8));
  p.catch(() => {});
  d.worker(0).die(new Error("exit 9"));
  const outcome = said(await settle(p));
  const next = said(await call(pool, [1]));
  pool.dispose();
  return { outcome, next, go: d.go, raw: d.raw };
}

// C-3, C-15: a start message that cannot be posted. 4 workers, so that a post after the
// failed one would be counted.
async function lanePostThrows(create, extra) {
  const out = {};
  for (const at of [1, 2]) {
    const { pool, d } = mk(create, extra, { failPostAt: at }, { size: 4 });
    const p = pool.map(seq(5));
    p.catch(() => {});
    const outcome = said(await settle(p));
    const next = said(await call(pool, [1]));
    d.drain();
    out["at " + at] = outcome + " | next " + next + " | posts " + d.posts + " raw " + d.raw;
    pool.dispose();
  }
  return out;
}

// S5, C-15: the 2nd post() throws, and worker 0 has done every item inside the 1st.
async function lanePostThrowsAllDone(create, extra) {
  const { pool, d } = mk(create, extra, { failPostAt: 2, sync: true });
  const p = pool.map(seq(3));
  p.catch(() => {});
  const out = grade(await settle(p), tripled(seq(3)));
  const next = said(await call(pool, [1]));
  pool.dispose();
  return { out, next, go: d.go, raw: d.raw };
}

// C-16: a transport without post() runs over messages and reports a throw by onPost.
// One worker: item 0 is sent and answered, item 1 is sent and throws.
async function laneThrowWithoutPost(create, extra) {
  return withHook((x) => { if (x === 1) throw new Error("bad 1"); return x; }, async () => {
    const { pool, d } = mk(create, extra, { lacks: { worker: 0, member: "post" } }, { size: 1 }, hooked);
    const transport = pool.transport;
    const p = pool.map(seq(4));
    p.catch(() => {});
    d.drain();
    const outcome = said(await settle(p));
    pool.dispose();
    return { transport, outcome, go: d.go, raw: d.raw };
  });
}

// C-16: the same failure heard a second time changes nothing.
async function laneSecondReport(create, extra) {
  const { pool, d } = mk(create, extra);
  const p = pool.map(seq(4));
  p.catch(() => {});
  d.worker(0).say("lwp:err", { message: "first" });
  d.worker(0).die(new Error("second"));
  const outcome = said(await settle(p));
  const next = said(await call(pool, [1]));
  pool.dispose();
  return { outcome, next, go: d.go, raw: d.raw };
}

// C-16: a throw inside the onPost handler is a worker error, not the transport's.
async function laneUnreadableReport(create, extra) {
  const { pool, d } = mk(create, extra);
  const p = pool.map(seq(4));
  p.catch(() => {});
  let thrown = "nothing";
  try {
    d.worker(0).say("lwp:err", { get message() { throw new Error("unreadable"); } });
  } catch (e) {
    thrown = e.message;
  }
  const outcome = said(await settle(p));
  const next = said(await call(pool, [1]));
  pool.dispose();
  return { thrown, outcome, next, go: d.go, raw: d.raw };
}

// C-1b, C-14: an "lwp:end" while no batch is live is ignored.
async function laneIdleEnd(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(4));
  d.drain();
  const first = grade(await settle(a), tripled(seq(4)));
  d.worker(1).say("lwp:end", 4);               // the true end value, a second time
  const b = pool.map(seq(2));
  b.catch(() => {});
  d.drain();
  const o = await settle(b);
  const poisoned = o.kind === "rejected" && o.error.message.startsWith(POISONED);
  const next = poisoned ? "poisoned" : grade(o, tripled(seq(2)));
  pool.dispose();
  return { first, next, go: d.go, raw: d.raw };
}

// C-18: dispose() takes back every onPost subscription.
async function laneDisposeUnsubscribes(create, extra) {
  const d = sharedLoopback(extra);
  let live = 0;
  const spawn = (spec) => {
    const transport = d.factory(spec);
    const onPost = transport.onPost;
    transport.onPost = (fn) => {
      const off = onPost(fn);
      live++;
      return () => { live--; off(); };
    };
    return transport;
  };
  const pool = create(f, { size: 2, spawn });
  const built = pool.transport;
  const before = live;
  pool.dispose();
  return { built, before, after: live };
}

// C-15: the 2nd post() throws before worker 0 has run its start. Main moves the counter
// to the end, so worker 0 takes no item when its start is delivered.
async function lanePostThrowsStops(create, extra) {
  let calls = 0;
  return withHook((x) => { calls++; return x; }, async () => {
    const { pool, d } = mk(create, extra, { failPostAt: 2 }, {}, hooked);
    const p = pool.map(seq(5));
    p.catch(() => {});
    d.drain();
    const outcome = said(await settle(p));
    pool.dispose();
    return { calls, outcome, go: d.go, raw: d.raw };
  });
}

// C-18: a "transfer" pool, which has no counters, takes back onPost too.
async function laneDisposeUnsubscribesTransfer(create, extra) {
  const d = sharedLoopback(extra);
  let live = 0;
  const spawn = (spec) => {
    const transport = d.factory(spec);
    const onPost = transport.onPost;
    transport.onPost = (fn) => {
      const off = onPost(fn);
      live++;
      return () => { live--; off(); };
    };
    return transport;
  };
  const pool = create(f, { size: 2, spawn, transport: "transfer" });
  const built = pool.transport;
  const before = live;
  pool.dispose();
  return { built, before, after: live, go: d.go, raw: d.raw };
}

// C-17: stats() after a resolved batch across 2^31, where the counter turns negative:
// done is still the batch's length.
async function laneStatsAfterWrap(create, extra) {
  const { pool, d } = mk(create, extra);
  setCounters(pool, 2 ** 31 - 3);
  const p = pool.map(seq(8));
  p.catch(() => {});
  d.drain();
  const out = grade(await settle(p), tripled(seq(8)));
  const stats = counts(pool.stats());
  pool.dispose();
  return { out, stats, go: d.go, raw: d.raw };
}

// C-1b: an "lwp:end" that arrives while map() is still copying is ignored, although it
// carries the end value of the batch before, which is where the counters still stand.
async function laneEndInCopy(create, extra) {
  const { pool, d } = mk(create, extra);
  const a = pool.map(seq(4));
  d.drain();
  const first = grade(await settle(a), tripled(seq(4)));
  const b = pool.map([1, { valueOf() { d.worker(0).say("lwp:end", 4); return 2; } }]);
  b.catch(() => {});
  d.drain();
  const o = await settle(b);
  const poisoned = o.kind === "rejected" && o.error.message.startsWith(POISONED);
  const second = poisoned ? "poisoned" : grade(o, [4, 7]);
  pool.dispose();
  return { first, second, go: d.go, raw: d.raw };
}

// S4: a message that is a Symbol leaves the worker as text; structured clone, which the
// loopback does not do, would refuse the Symbol itself.
async function laneSymbolMessage(create, extra) {
  return withHook((x) => { if (x === 1) throw { message: Symbol("t") }; return x; }, async () => {
    const d = sharedLoopback(Object.assign({ swallowTyped: true }, extra));
    const sent = [];
    const spawn = (spec) => {
      const transport = d.factory(spec);
      const onPost = transport.onPost;
      transport.onPost = (fn) => onPost((type, data) => {
        if (type === "lwp:err") sent.push(typeof data.message);
        fn(type, data);
      });
      return transport;
    };
    const pool = create(hooked, { size: 2, spawn });
    const p = pool.map(seq(4));
    p.catch(() => {});
    d.drain();
    const outcome = said(await settle(p));
    pool.dispose();
    return { sent: sent.join(","), outcome, swallowed: d.swallowed, go: d.go, raw: d.raw };
  });
}

// --- C-19b, S11: the DEFAULT spawn, in process -----------------------------
//
// Worker, Blob and the two URL functions are stubs around the real
// @zakkster/lite-worker: the stub Worker evaluates the text lite-worker made, with
// a stand-in `self`. Messages wait in one queue until pump().
// It cannot see: a real thread, a real structured clone or transfer, a browser,
// a content security policy, or a script that fails to load.

async function withStubWorkers(fn) {
  const sys = { queue: [], workers: [], terminated: 0, raw: 0, go: 0, revoked: 0 };
  const blobs = new Map();
  let made = 0;
  const copy = (m) => {
    if (m instanceof ArrayBuffer) return m;
    const d = m.d !== null && typeof m.d === "object" ? Object.assign({}, m.d) : m.d;
    return { t: m.t, i: m.i, d };
  };
  function StubBlob(parts) { this.text = parts.join(""); }
  function StubWorker(url) {
    const main = this;
    let dead = false;
    const self = {
      onmessage: null,
      postMessage(m) {
        const data = copy(m);
        sys.queue.push(() => { if (!dead && main.onmessage) main.onmessage({ data }); });
      },
      close() { dead = true; },
    };
    new Function("self", blobs.get(url))(self);
    main.postMessage = (m) => {
      const data = copy(m);
      if (data instanceof ArrayBuffer) sys.raw++;
      else if (data.t === "lwp:go") sys.go++;
      sys.queue.push(() => { if (!dead) self.onmessage({ data }); });
    };
    main.terminate = () => { dead = true; sys.terminated++; };
    sys.workers.push(main);
  }
  sys.pump = () => {
    for (let n = 0; sys.queue.length; n++) {
      if (n > 10000) throw new Error("stub workers: still delivering after 10000 messages");
      sys.queue.shift()();
    }
  };
  const create = URL.createObjectURL;
  const revoke = URL.revokeObjectURL;
  URL.createObjectURL = (blob) => { const url = "blob:stub-" + (++made); blobs.set(url, blob.text); return url; };
  URL.revokeObjectURL = () => { sys.revoked++; };
  try {
    return await withGlobal("Blob", StubBlob, () => withGlobal("Worker", StubWorker, () => fn(sys)));
  } finally {
    URL.createObjectURL = create;
    URL.revokeObjectURL = revoke;
  }
}

async function laneDefaultSpawn(create) {
  const out = {};

  // shared batches, then dispose
  await withStubWorkers(async (sys) => {
    const pool = create(f, { size: 2 });
    const transport = pool.transport;
    const got = [];
    for (const n of [5, 100]) {
      const p = pool.map(seq(n));
      sys.pump();
      got.push(grade(await settle(p), tripled(seq(n))));
    }
    pool.dispose();
    out.run = transport + " " + got.join(",") + " go " + sys.go + " raw " + sys.raw + " terminated " + sys.terminated;
  });

  // a transform's throw rejects and poisons
  for (const [name, thrown] of [["error", new Error("bad 1")], ["textless", Object.create(null)]]) {
    await withHook((x) => { if (x === 1) throw thrown; return x; }, () => withStubWorkers(async (sys) => {
      const pool = create(hooked, { size: 2 });
      const p = pool.map(seq(4));
      p.catch(() => {});
      sys.pump();
      const outcome = said(await settle(p));
      const next = await call(pool, [0]);
      pool.dispose();
      out[name] = outcome + " | next poisoned " + said(next).includes(POISONED) + " raw " + sys.raw;
    }));
  }

  // A throw out of the worker's typed handler (here: its first Atomics.load) is
  // caught by lite-worker and posted on "error"; the pool has to listen there.
  // One worker only: a second one would finish the batch, and then it resolves (C-15).
  await withStubWorkers(async (sys) => {
    const pool = create(f, { size: 1 });
    const p = pool.map(seq(4));
    p.catch(() => {});
    const load = Atomics.load;
    Atomics.load = () => { Atomics.load = load; throw new Error("broken load"); };
    try {
      sys.pump();
    } finally {
      Atomics.load = load;
    }
    out.handler = said(await settle(p)) + " raw " + sys.raw;
    pool.dispose();
  });

  // a worker that crashes
  await withStubWorkers(async (sys) => {
    const pool = create(f, { size: 2 });
    const p = pool.map(seq(4));
    p.catch(() => {});
    sys.workers[0].onerror({ type: "error", message: "boom crash" });
    out.crash = said(await settle(p));
    pool.dispose();
    out.crash += " terminated " + sys.terminated;
  });

  return out;
}

// --- the table ------------------------------------------------------------

const B5_LINE = "if (this._shared && this._landed()) { this._finishShared(); return; }";
const END_LINE = "if (!this._shared || end !== this._end || !this._landed()) return;";
const LOAD_DONE = "const done = (Atomics.load(this._h, DONE) - base) >>> 0;";
const LOAD_TAKEN = "const taken = (Atomics.load(this._h, NEXT) - base) >>> 0;";
const SEED_CATCH = "catch (err) { self._onWorkerError(err); }";
// The two environment branches of the constructor, to swap them.
const ISOLATED = '(typeof crossOriginIsolated === "boolean" && !crossOriginIsolated) {\n' +
  '        why = "the page is not cross-origin isolated";';
const NO_HOST = '(typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined") {\n' +
  '        why = "this host has no SharedArrayBuffer or no Atomics";';
const branches = (first, second) => "if " + first + "\n      } else if " + second;

// The record of laneMissingMember: C-7, whichever worker lacks whichever member.
const MISSING = {};
for (const key of ["runsBody of 0", "post of 0", "onPost of 0", "runsBody of 1", "post of 1", "onPost of 1"]) {
  MISSING[key] = "worker true member true, spawned 2 running 0, auto transfer";
}

// `right` is the whole record of the lane on the build. `mod` splices
// WorkerPool.js, `body` splices the worker text; `shows` holds the fields that the
// broken copy must have.
const LANES = [
  {
    row: "B1: a late worker takes nothing from the next batch", lane: laneB1,
    right: { first: "right", second: "right", done: 6, go: 4, raw: 0 },
    mod: [["const base = this._end;",
      "const base = 0; Atomics.store(this._h, NEXT, 0); Atomics.store(this._h, DONE, 0);"]],
    shows: { second: "pending", done: 4 },
  },
  {
    row: "B2 signed: tickets across 2^31", lane: laneSigned,
    right: { out: "right", go: 2, raw: 0 },
    body: [["if (i >= n) return;", "if (t >= end) return;"]],
    shows: { out: "pending" },
  },
  {
    row: "B2 far: a late worker far behind in ticket numbers", lane: laneFar,
    right: { first: "right", second: "right", go: 4, raw: 0 },
    body: [["if (i >= n) return;", "if (((t - end) | 0) >= 0) return;"]],
    shows: { second: "3 of 10 wrong at 2, 3, 4" },
  },
  {
    row: "B3: grown arrays reach the workers", lane: laneGrown,
    right: { first: "right", second: "right", go: 4, raw: 0 },
    body: [["var a = d.a, r = d.r;", "if (!ctx.__p) ctx.__p = [d.a, d.r]; var a = ctx.__p[0], r = ctx.__p[1];"]],
    shows: { first: "right", second: "65 of 65 wrong" },
  },
  {
    row: "B4: the thrower stops the other workers", lane: laneThrowStops,
    right: { calls: 4, outcome: "rejected: bad 3", go: 2, raw: 0 },
    body: [["Atomics.store(h, 0, end);", ""]],
    shows: { calls: 10 },
  },
  {
    row: "B5: all done, then a worker error: resolve", lane: laneDoneThenDies,
    right: { first: "right", next: "rejected: " + POISONED + "exit 9); dispose and recreate", go: 2, raw: 0 },
    mod: [[B5_LINE, ""]],
    shows: { first: "rejected: exit 9" },
  },
  {
    row: "B6: the mode belongs to the batch", lane: laneModeOfBatch,
    right: { first: "right", big: "rejected: bad 5", ranOverMessages: true, go: 2 },
    mod: [[B5_LINE, B5_LINE.replace("this._shared", 'this._transport === "shared"')]],
    shows: { big: "resolved" },
  },
  {
    row: "B7: no runsBody flag, no shared batch", lane: laneNoFlag,
    right: { transport: "transfer", out: "right", go: 0, raw: 10 },
    mod: [["transport.runsBody === true && ", ""]],
    shows: { out: "pending", go: 2, raw: 0 },
  },
  {
    row: "B8: map() from inside the copy", lane: laneReenter,
    right: { inner: "rejected: lite-worker-pool: map() already in progress; await it first", outer: "right", go: 2, raw: 0 },
    mod: [["this._busy = true;", ""], ["this._total = n;", "this._total = n; this._busy = true;"]],
    shows: { inner: "pending" },
  },
  {
    row: "B9: 300 batches of one size take 2 buffers", lane: laneReuse,
    right: { buffers: 2, wrong: 0, go: 600, raw: 0 },
    mod: [["if (n > this._cap) {", "if (n > 0) { this._cap = 0;"]],
    shows: { buffers: 301 },
  },
  {
    row: "B10: \"shared\" without counters starts no worker", lane: laneNoCounters,
    right: { outcome: "refused: counters", spawned: 0, running: 0 },
    mod: [["if (this._strict && this._h === null) throw noShare(why);", ""]],
    shows: { spawned: 2 },
  },
  {
    row: "C-1b: a worker error during the copy only poisons", lane: laneErrorInCopy,
    right: {
      outcome: "rejected: " + POISONED + "died); dispose and recreate",
      next: "rejected: " + POISONED + "died); dispose and recreate", go: 0, raw: 0,
    },
    mod: [["if (this._resolve === null) return;\n    " + B5_LINE, "if (!this._busy) return;\n    " + B5_LINE]],
    shows: { outcome: "rejected: reject is not a function" },
  },
  {
    row: "C-3 c: the seed loop stops with its batch", lane: laneErrorAtStart,
    right: { posts: 1, outcome: "rejected: at once", raw: 0 },
    mod: [["self._resolve === resolve && ", ""]],
    shows: { posts: 2 },
  },
  {
    row: "C-7: not isolated means messages", lane: laneNotIsolated,
    right: { transport: "transfer", auto: "right", shared: "refused: isolation", spawned: 0, go: 0, raw: 3 },
    mod: [['typeof crossOriginIsolated === "boolean" && !crossOriginIsolated', "false"]],
    shows: { transport: "shared", shared: "built", spawned: 2 },
  },
  {
    row: "C-9 a: a refused batch leaves the counter end", lane: laneRefusedCopy,
    right: { first: "rejected TypeError", second: "right", go: 2, raw: 0 },
    mod: [["return this._refuse(e);", "this._end = (this._end + 2) | 0; return this._refuse(e);"]],
    shows: { second: "pending" },
  },
  {
    row: "C-9 b: a message batch leaves the counter end", lane: laneMixed,
    right: { batches: "right / right / right", go: 4, raw: 100 },
    mod: [["this._items = own;", "this._items = own; this._end = (this._end + n) | 0;"]],
    shows: { batches: "right / right / pending" },
  },
  {
    row: "C-10: the result is stored before it is counted", lane: laneStoreFirst,
    right: { out: "right", go: 2, raw: 0 },
    body: [["try { r[i] = __fn(a[i]); }", "var v; try { v = __fn(a[i]); }"],
      ["ctx.post('lwp:end', end);", "ctx.post('lwp:end', end); r[i] = v;"]],
    shows: { out: "1 of 4 wrong at 3" },
  },
  {
    row: "C-13: \"shared\" rejects a batch without memory", lane: laneStrictNoMemory,
    right: { first: "right", big: "rejected", next: "right", go: 4, raw: 0 },
    mod: [["if (!shared && this._strict) {", "if (false) {"]],
    shows: { big: "right", raw: 100 },
  },
  {
    row: "C-14 a: an early end value is ignored", lane: laneEarlyEnd,
    right: { early: "pending", out: "right", go: 2, raw: 0 },
    mod: [[END_LINE, "if (!this._shared || end !== this._end) return;"]],
    shows: { early: "4 of 4 wrong at 0, 1, 2, 3" },
  },
  {
    row: "C-14 b: an end value does not end a message batch", lane: laneEndDuringMessages,
    right: { early: "pending", out: "right", go: 2, raw: 100 },
    mod: [[END_LINE, "if (end !== this._end || !this._landed()) return;"]],
    shows: { early: "resolved" },
  },
  {
    row: "C-14 c: the results keep the batch's length", lane: laneStrayReply,
    right: { kind: "resolved", length: 2, head: "1,4", go: 2, raw: 0 },
    mod: [["results.length = n;", ""]],
    shows: { length: 10 },
  },
  {
    row: "C-15: main stops the workers after a death", lane: laneDeathStops,
    right: { calls: 0, outcome: "rejected: exit 9", go: 2, raw: 0 },
    mod: [["Atomics.store(this._h, NEXT, this._end);", ""]],
    shows: { calls: 10 },
  },
  {
    row: "C-16: a transfer pool hears lwp:err", lane: laneTransferThrow,
    right: { transport: "transfer", outcome: "rejected: bad 1", go: 0, ranOverMessages: true },
    mod: [["if (channel) w.offPost", "if (channel && this._h !== null) w.offPost"]],
    shows: { outcome: "pending" },
  },
  {
    row: "C-17: DONE is loaded before NEXT", lane: laneStatsRace,
    right: { active: 4, queued: 0, done: 0, out: "right", after: "0/0/4" },
    mod: [[LOAD_DONE + "\n      " + LOAD_TAKEN, LOAD_TAKEN + "\n      " + LOAD_DONE]],
    shows: { active: -4 },
  },
  {
    row: "C-18: dispose() stops a worker that will not die", lane: laneDisposeStops,
    right: { calls: 0, outcome: "rejected: " + DISPOSED_MID, go: 2, raw: 0 },
    mod: [["if (this._shared && this._resolve !== null) this._freeze();", ""]],
    shows: { calls: 1000 },
  },
  {
    row: "S4: a thrown value without a text is reported", lane: laneNoText,
    right: { outcome: "rejected: lite-worker-pool: the thrown value has no text", swallowed: 0, go: 2, raw: 0 },
    body: [["try { m = String((e && e.message) || e); } catch (x) { m = 'lite-worker-pool: the thrown value has no text'; }",
      "m = (e && e.message) || String(e);"]],
    shows: { outcome: "pending", swallowed: 1 },
  },

  // --- not table rows: the lanes and their variants are this file's own ------
  {
    row: "C-11: min(size, n) workers are started (not a table row)", lane: laneStartCount,
    right: { go: "1,2,3,4,4", out: "right,right,right,right,right", raw: 0 },
    mod: [["(shared ? i : self._next) < n", "(shared ? 0 : self._next) < n"]],
    shows: { go: "4,4,4,4,4" },
  },
  {
    row: "C-17: stats() at every stage (not a table row)", lane: laneStats,
    right: {
      fresh: "10/0/0",
      unheard: "0/0/10",
      resolved: "0/0/10 go 2 raw 0",
      beforeHeard: "0/7/3",                    // all 10 count as taken, 3 as done
      rejected: "0/0/3 go 2 raw 0",
      disposed: "0/0/4 go 2 raw 0",
      messages: "0/2/3 go 0",
    },
    mod: [["this._done = (Atomics.load(this._h, DONE) - this._base) >>> 0;", ""]],
    shows: { resolved: "0/0/0 go 2 raw 0", rejected: "0/0/0 go 2 raw 0" },
  },
  {
    row: "C-12: growth asks for more, then for n (not a table row)", lane: laneGrowth,
    right: { first: "right", second: "right", asked: "256,1024,2048,1600", go: 4, raw: 0 },
    mod: [["if (cap === n) return false;\n          cap = n;", "return false;"]],
    shows: { asked: "256,1024,2048", raw: 100 },
  },
  {
    row: "C-12: no memory keeps the old arrays (not a table row)", lane: laneNoGrowth,
    right: { first: "right", big: "right", kept: true, next: "right", go: 4, bigRaw: 100, nextRaw: 0 },
    mod: [["if (cap === n) return false;", "if (cap === n) { this._a = null; this._cap = 0; return false; }"]],
    shows: { kept: false },
  },
  {
    row: "C-12: refused growth leaves the old room (not a table row)", lane: laneRoomAfterRefusal,
    right: { first: "right", refused: "right", after: "right", go: 4, refusedRaw: 100, afterRaw: 0 },
    mod: [["let cap = Math.max(n, 2 * this._cap, MIN_CAPACITY);",
      "let cap = Math.max(n, 2 * this._cap, MIN_CAPACITY); this._cap = this._a ? cap : 0;"]],
    shows: { first: "right", refused: "right", after: "36 of 100 wrong" },
  },
  {
    row: "C-12: room refused at first use is no room (not a table row)", lane: laneFirstRoomRefused,
    right: { first: "none", refused: "right", after: "right", go: 2, refusedRaw: 100, afterRaw: 0 },
    mod: [["if (cap === n) return false;", "if (cap === n) { this._cap = n; return false; }"]],
    shows: { refused: "right", after: "rejected: Cannot set properties of null (setting '0')" },
  },
  {
    row: "C-14: a later batch leaves an earlier result alone (not a table row)", lane: laneResultsAreOwn,
    right: { auto: "right, right, right go 6 raw 0", shared: "right, right, right go 6 raw 0", transfer: "right, right, right go 0 raw 15" },
    mod: [["results = new Array(n);",
      "results = this._last && this._last.length === n ? this._last : (this._last = new Array(n));"]],
    shows: {
      shared: "5 of 5 wrong at 0, 1, 2, 3, 4, 5 of 5 wrong at 0, 1, 2, 3, 4, right go 6 raw 0",
      transfer: "5 of 5 wrong at 0, 1, 2, 3, 4, 5 of 5 wrong at 0, 1, 2, 3, 4, right go 0 raw 15",
    },
  },
  {
    row: "C-1: map([]) in every transport (not a table row)", lane: laneEmpty,
    right: {
      shared: "[] sent 0, next right go 2 raw 0",
      auto: "[] sent 0, next right go 2 raw 0",
      transfer: "[] sent 0, next right go 0 raw 2",
    },
    mod: [["if (n === 0) {\n      this._busy = false;", "if (n === 0) {"]],
    shows: { shared: "[] sent 0, next rejected: lite-worker-pool: map() already in progress; await it first go 0 raw 0" },
  },
  {
    row: "C-6: the transport option (not a table row)", lane: laneOption,
    right: {
      absent: "shared", undef: "shared", noChannel: "transfer", transfer: "transfer", auto: "shared", shared: "shared",
      nul: "TypeError spawned 0", capital: "TypeError spawned 0", one: "TypeError spawned 0",
      echoCapital: false, echoWord: false,
    },
    mod: [['if (want === undefined) want = "auto";', 'if (want === undefined || want === null) want = "auto";']],
    shows: { nul: "shared" },
  },
  {
    row: "C-7: the error names worker and member (not a table row)", lane: laneMissingMember,
    right: MISSING,
    mod: [['"the transport of worker " + i + " has no "', '"the transport has no "']],
    shows: { "post of 1": "worker false member true, spawned 2 running 0, auto transfer" },
  },
  {
    row: "C-7: every worker is asked (not a table row)", lane: laneMissingMember,
    right: MISSING,
    mod: [['if (why === "" && !(channel', 'if (this._h !== null) why = "";\n        if (why === "" && !(channel']],
    shows: { "runsBody of 0": "built, spawned 2 running 0, auto shared" },
  },
  {
    row: "C-7: no Atomics means messages (not a table row)", lane: laneNoAtomics,
    right: {
      transport: "transfer", delivery: "done", out: "right",
      shared: "refused: SharedArrayBuffer or Atomics, spawned 0", go: 0, raw: 3,
    },
    mod: [['typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined"',
      'typeof SharedArrayBuffer === "undefined"']],
    shows: { transport: "shared", shared: "built, spawned 2" },
  },
  {
    row: "C-7: isolation is named before SharedArrayBuffer (not a table row)", lane: laneIsolationFirst,
    right: { shared: "refused: isolation, spawned 0", transport: "transfer", out: "right", go: 0, raw: 3 },
    mod: [[branches(ISOLATED, NO_HOST), branches(NO_HOST, ISOLATED)]],
    shows: { shared: "refused: SharedArrayBuffer or Atomics, spawned 0" },
  },
  {
    row: "C-7: \"auto\" without counters runs over messages (not a table row)", lane: laneAutoNoCounters,
    right: { transport: "transfer", result: "1,4,7", go: 0, raw: 3 },
    mod: [['catch (e) { why = "the shared counters could not be allocated"; }',
      'catch (e) { if (!this._strict) throw e; why = "the shared counters could not be allocated"; }']],
    shows: { transport: "the constructor threw RangeError" },
  },
  {
    row: "C-9, C-10: a batch that ends exactly at 2^31, or at 0 (not a table row)", lane: laneEndsOnTheEdge,
    right: {
      "at 2^31": "right, end -2147483648, go 2 raw 0",
      "at 0": "right, end 0, go 2 raw 0",
    },
    body: [["((Atomics.add(h, 32, 1) + 1) | 0) === end", "(Atomics.add(h, 32, 1) + 1) === end"]],
    shows: { "at 2^31": "pending, end -2147483648, go 2 raw 0" },
  },
  {
    row: "C-14, C-15: a death across 2^31 with nothing done rejects (not a table row)", lane: laneDiesAcross,
    right: {
      outcome: "rejected: exit 9",
      next: "rejected: " + POISONED + "exit 9); dispose and recreate", go: 2, raw: 0,
    },
    mod: [["return Atomics.load(this._h, DONE) === this._end;", "return Atomics.load(this._h, DONE) >= this._end;"]],
    shows: { outcome: "resolved" },
  },
  {
    row: "C-3, C-15: a shared post() that throws (not a table row)", lane: lanePostThrows,
    right: {
      "at 1": "rejected: post boom | next rejected: " + POISONED + "post boom); dispose and recreate | posts 1 raw 0",
      "at 2": "rejected: post boom | next rejected: " + POISONED + "post boom); dispose and recreate | posts 2 raw 0",
    },
    mod: [[SEED_CATCH, "catch (err) { if (shared) throw err; self._onWorkerError(err); }"]],
    shows: {
      "at 1": "rejected: post boom | next rejected: " + BUSY + " | posts 1 raw 0",
      "at 2": "rejected: post boom | next rejected: " + BUSY + " | posts 2 raw 0",
    },
  },
  {
    row: "S5, C-15: a post() throws when every item is done (not a table row)", lane: lanePostThrowsAllDone,
    right: { out: "right", next: "rejected: " + POISONED + "post boom); dispose and recreate", go: 2, raw: 0 },
    mod: [[SEED_CATCH, "catch (err) { if (shared && self._landed()) { self._freeze(); self._poison = err; " +
      "self._busy = false; self._results = null; self._resolve = null; self._reject = null; reject(err); } " +
      "else self._onWorkerError(err); }"]],
    shows: { out: "rejected: post boom" },
  },
  {
    row: "C-16: without post() a throw is still heard on onPost (not a table row)", lane: laneThrowWithoutPost,
    right: { transport: "transfer", outcome: "rejected: bad 1", go: 0, raw: 2 },
    mod: [["if (channel) w.offPost", "if (channel && typeof transport.post === \"function\") w.offPost"]],
    shows: { outcome: "pending" },
  },
  {
    row: "C-16: a second report changes nothing (not a table row)", lane: laneSecondReport,
    right: { outcome: "rejected: first", next: "rejected: " + POISONED + "first); dispose and recreate", go: 2, raw: 0 },
    mod: [["if (!this._poison) this._poison = e;", "this._poison = e;"]],
    shows: { next: "rejected: " + POISONED + "second); dispose and recreate" },
  },
  {
    row: "C-16: a throw inside the onPost handler is a worker error (not a table row)", lane: laneUnreadableReport,
    right: {
      thrown: "nothing", outcome: "rejected: unreadable",
      next: "rejected: " + POISONED + "unreadable); dispose and recreate", go: 2, raw: 0,
    },
    mod: [["try { self._onPost(type, d); } catch (e) { self._onWorkerError(e); }", "self._onPost(type, d);"]],
    shows: { thrown: "unreadable", outcome: "pending" },
  },
  {
    row: "C-1b, C-14: an end value with no live batch is ignored (not a table row)", lane: laneIdleEnd,
    right: { first: "right", next: "right", go: 4, raw: 0 },
    mod: [['if (type !== "lwp:end" || this._disposed || this._resolve === null) return;',
      'if (type !== "lwp:end" || this._disposed) return;']],
    shows: { next: "poisoned" },
  },
  {
    row: "C-18: dispose() unsubscribes onPost (not a table row)", lane: laneDisposeUnsubscribes,
    right: { built: "shared", before: 2, after: 0 },
    mod: [["if (w.offPost) { try { w.offPost(); } catch (e) { /* detach is best-effort */ } }", ""]],
    shows: { after: 2 },
  },
  {
    row: "S4: a message that is a Symbol arrives as text (not a table row)", lane: laneSymbolMessage,
    right: { sent: "string", outcome: "rejected: Symbol(t)", swallowed: 0, go: 2, raw: 0 },
    body: [["String((e && e.message) || e)", "(e && e.message) || String(e)"]],
    shows: { sent: "symbol" },
  },
  {
    row: "C-18: dispose() drops the shared memory (not a table row)", lane: laneDispose,
    right: {
      outcome: "rejected: " + DISPOSED_MID, dropped: true, stats: "0/0/0",
      again: "rejected: lite-worker-pool: pool disposed", go: 2, raw: 0,
    },
    mod: [["this._r = null;\n    this._cap = 0;", "this._cap = 0;"]],
    shows: { dropped: false },
  },
  {
    row: "C-9: batches across 2^31 and across 0 (not a table row)", lane: laneWrap,
    // item 5 of 8 is running: 6 taken, 5 done
    right: {
      high: "right stats 2/1/5 end negative true go 2 raw 0",
      zero: "right stats 2/1/5 end negative false go 2 raw 0",
    },
    mod: [["this._end = (base + n) | 0;", "this._end = base + n;"]],
    shows: { high: "pending stats 2/1/5 end negative false go 2 raw 0" },
  },
  {
    row: "C-15: a failed 2nd post() stops worker 0 (not a table row)", lane: lanePostThrowsStops,
    right: { calls: 0, outcome: "rejected: post boom", go: 2, raw: 0 },
    mod: [[SEED_CATCH, "catch (err) { if (shared && !self._landed()) self._shared = false; self._onWorkerError(err); }"]],
    shows: { calls: 5 },
  },
  {
    row: "C-18: a \"transfer\" pool unsubscribes onPost (not a table row)", lane: laneDisposeUnsubscribesTransfer,
    right: { built: "transfer", before: 2, after: 0, go: 0, raw: 0 },
    mod: [["if (w.offPost) { try {", "if (w.offPost && this._h !== null) { try {"]],
    shows: { after: 2 },
  },
  {
    row: "C-17: stats() after a batch across 2^31 (not a table row)", lane: laneStatsAfterWrap,
    // 2^31 - 3 + 8 reads back as 2^31 + 5 - 2^32; only an unsigned difference gives 8
    right: { out: "right", stats: "0/0/8", go: 2, raw: 0 },
    mod: [["this._done = (Atomics.load(this._h, DONE) - this._base) >>> 0;",
      "this._done = Atomics.load(this._h, DONE) - this._base;"]],
    shows: { stats: "0/0/-4294967288" },
  },
  {
    row: "C-1b: an end value during the copy is ignored (not a table row)", lane: laneEndInCopy,
    right: { first: "right", second: "right", go: 4, raw: 0 },
    mod: [['if (type !== "lwp:end" || this._disposed || this._resolve === null) return;',
      'if (type !== "lwp:end" || this._disposed || !this._busy) return;']],
    shows: { second: "poisoned" },
  },
  {
    row: "C-19b, S11: the default spawn (not a table row)", lane: laneDefaultSpawn,
    right: {
      run: "shared right,right go 4 raw 0 terminated 2",
      error: "rejected: bad 1 | next poisoned true raw 0",
      textless: "rejected: lite-worker-pool: the thrown value has no text | next poisoned true raw 0",
      handler: "rejected: broken load raw 0",
      crash: "rejected: boom crash terminated 2",
    },
    mod: [[/handle\.on\("error", function \(d\) \{\r?\n[^\n]*\r?\n[ \t]*\}\);/, ""]],
    shows: { handler: "pending raw 0" },
  },
];

for (const l of LANES) {
  test(l.row, async () => {
    assert.deepEqual(await l.lane(createWorkerPool), l.right);
  });
}

// A regression pin of the test helper itself: it does not depend on the build.
test("spliceText: an anchor with 0 or 2 matches throws (regression pin)", () => {
  assert.throws(() => spliceText("aa", [["b", ""]]), /matched 0 times/);
  assert.throws(() => spliceText("aa", [["a", ""]]), /matched 2 times/);
  assert.throws(() => spliceText("aa", [[/a/, ""]]), /matched 2 times/);
  assert.equal(spliceText("ab", [["b", "$&"]]), "a$&");
});

// --- variants (C-20) ------------------------------------------------------

if (OTHER_BUILD) {
  test("variants", { skip: "LWP_BUILD is set: the variants splice anchors of ../WorkerPool.js" }, () => {});
} else {
  for (const l of LANES) {
    test("variant of " + l.row, async () => {
      let create = createWorkerPool;
      let extra = {};
      if (l.mod) {
        const copy = splice(OWN_BUILD, l.mod);
        try { create = (await import(pathToFileURL(copy.path).href)).createWorkerPool; } finally { copy.cleanup(); }
      } else {
        extra = { body: (text) => spliceText(text, l.body) };
      }
      const record = await l.lane(create, extra);
      const seen = {};
      for (const key of Object.keys(l.shows)) seen[key] = record[key];
      assert.deepEqual(seen, l.shows);
    });
  }
}
