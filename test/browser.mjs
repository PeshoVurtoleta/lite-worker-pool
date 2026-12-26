// browser.mjs -- `npm run browser`: map() and the worker set in real browsers, with the DEFAULT spawn (a Blob worker).
// By hand, before a release; it is not part of `npm test`. Correctness only: nothing is timed.
//
// It serves the real WorkerPool.js and the real lite-worker to headless Chromium and Firefox, through an import map, on three kinds of page:
//   isolated  cross-origin isolated: a pool must run over shared memory
//   plain     not isolated: a pool must run over messages
//   csp       plain, and a Content-Security-Policy forbids Blob workers: everything must END with an error
// Every row runs in a fresh page. The page counts the Workers made and ended, the "lwp:go" messages and the raw buffers sent to workers, so each
// map() shows on which path it ran. After the rows come the controls: a broken copy of WorkerPool.js (or the wrong page) on which a row must fail,
// for the reason written beside it.
//
// Exit codes
//   0  every row held and every control failed for its reason
//   1  anything else: also no Playwright, a browser that does not start, a hang, a control whose text is no longer in WorkerPool.js exactly once
//   3  no failure, but a content process (or the whole browser) died under a page: no verdict. Never a pass, never tried again. 1 wins over 3, also
//      when the page of a row has an error (uncaught, or on the console) that does not belong to the row and its process dies then
//
// Variables
//   LW_PLAYWRIGHT   needed: the absolute path of a playwright-core index.mjs whose browsers are installed. Nothing is downloaded, nothing else is tried.
//   LW_LITE_WORKER  another lite-worker file (default: the installed @zakkster/lite-worker)
//   LW_POOL         another WorkerPool.js (default: ../WorkerPool.js)
//   BROWSER_BREAK   crash: kills the content process under one row, in each browser, to show exit code 3
//                   error-crash: the page of that row throws an uncaught error first, to show that exit code 1 wins
//                   any other value is refused, exit code 1
//
// What it does not see: Safari / WebKit; a worker script that does not load for another reason than the CSP; a window on a screen or a hidden tab;
// memory; speed; a browser with 1 or 2 cores; two threads that meet in a bad moment other than by chance (npm run torture:shared does that);
// how far a worker has come in its start when dispose() ends it: the row "map(), then dispose() at once" tries three moments and knows no more;
// in Firefox, dispose() of a pool while a worker is still starting and has a message waiting. Playwright's Firefox 153 can lose its content
// process when such a worker is terminated, also with bare workers and no library. So that row runs in Chromium only, and in Firefox the other
// pool rows first wait for all workers: started(). A set that is disposed at once is run in Firefox too.

import http from "node:http";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

// Kept by hand, for each browser: a row or a control that drops out of the lists below is seen.
const ROWS_DUE = { chromium: { isolated: 12, plain: 12, csp: 1 }, firefox: { isolated: 11, plain: 11, csp: 1 } };
const CONTROLS_DUE = { chromium: { isolated: 23, plain: 22, csp: 4 }, firefox: { isolated: 20, plain: 19, csp: 4 } };

const KINDS = ["isolated", "plain", "csp"];
const BROWSERS = ["chromium", "firefox"];
const PAGES_AT_ONCE = 4;       // in each browser
const ROW_MS = 40000;          // one row; a guard against a hang, not a budget
const HANG_MS = 8000;          // the same for a control that must hang
const RUN_MS = 300000;         // the whole run, after the browsers have started
const GONE_MS = 10000;         // a terminated worker is gone from the browser; Chromium needs seconds to stop an endless loop

// ---------------------------------------------------------------------------------------------------------------------------------------------
// The page side. These functions are sent to the page as text, so they use nothing from this file.
// ---------------------------------------------------------------------------------------------------------------------------------------------

// Runs first on every page, before any module.
function installCounters() {
  const W = globalThis.__workers = { tried: 0, list: [], go: 0, raw: 0 };
  const RealWorker = globalThis.Worker;
  globalThis.Worker = class Worker extends RealWorker {
    constructor(url, options) {
      W.tried++;                                       // also when the browser refuses it
      super(url, options);
      this.ended = false;
      W.list.push(this);
    }
    terminate() { this.ended = true; super.terminate(); }
    postMessage(message, transfer) {
      if (message instanceof ArrayBuffer) W.raw++;
      else if (message && message.t === "lwp:go") W.go++;
      super.postMessage(message, transfer);
    }
  };
  // What the row waits for, so that a hang can be named from outside.
  const row = globalThis.__row = { step: "the start", checks: 0, problems: [], notes: [] };
  addEventListener("unhandledrejection", (e) => { row.problems.push("unhandled rejection: " + (e.reason && e.reason.message || e.reason)); });
}

// What a row works with. `lib` is the package. A wait has no limit of its own: the runner reports a row that does not end, with its last step.
function makeTools(kind, softMs, lib) {
  const W = globalThis.__workers, row = globalThis.__row;
  const overShared = new Map();                        // pool -> must it use shared memory?
  const t = {
    kind, softMs, lib, workers: W,
    check(ok, text) { row.checks++; if (!ok) row.problems.push(text); },
    note(text) { row.notes.push(text); },
    // Wait for a promise. { ok, value } or { ok, text, code }: `said` is one of the two as text.
    async end(step, promise) {
      row.step = step;
      const r = await promise.then((value) => ({ ok: true, value, said: "resolved" }),
        (e) => ({ ok: false, code: e && e.code, said: String(e && e.message || e) }));
      row.step = "what comes after: " + step;
      return r;
    },
    async until(step, condition) {
      row.step = step;
      while (!condition()) await new Promise((next) => setTimeout(next, 2));
      row.step = "what comes after: " + step;
    },
    // Firefox only, before a dispose() that could meet a worker which is still starting (see the top of the file); Chromium goes on at once.
    // lite-worker answers a call of an unknown type with an error, so the answer shows that the worker runs. Nobody else listens for it.
    async started() {
      if (!/Firefox/.test(navigator.userAgent)) return;
      row.step = "an answer from every worker";
      await Promise.all(W.list.filter((w) => !w.ended).map((w) => new Promise((done) => {
        w.addEventListener("message", (e) => { if (e.data && e.data.i === 1 && e.data.e) done(); });
        w.postMessage({ t: "browser.mjs: do you run?", i: 1, d: null });
      })));
    },
    // A pool with the default spawn. `shared`: which path it must take, by default the one of this kind of page.
    // Without `size` it must make one Worker for each core that the browser tells of.
    pool(fn, options, shared = kind === "isolated") {
      const size = options && options.size !== undefined ? options.size : navigator.hardwareConcurrency;
      const before = W.list.length, pool = lib.createWorkerPool(fn, options), want = shared ? "shared" : "transfer";
      t.check(pool.transport === want, "pool.transport is " + pool.transport + ", not " + want);
      t.check(pool.size === size, "pool.size is " + pool.size + ", not " + size);
      t.check(W.list.length - before === size, W.list.length - before + " Workers made for a pool of size " + size);
      overShared.set(pool, shared);
      return pool;
    },
    // One map(), and how it ran. Shared memory: min(size, n) start messages and no buffer. Messages: no start message and one buffer for each item
    // (fewer if the batch fails on the way). A batch that a poisoned or disposed pool refuses sends nothing.
    async map(pool, items, what) {
      const go = W.go, raw = W.raw, n = items.length, size = pool.size;
      const r = await t.end("map(), " + what, pool.map(items));
      const gone = W.go - go, sent = W.raw - raw, how = what + ": " + gone + " go and " + sent + " raw";
      const refused = !r.ok && /poisoned|pool disposed$/.test(r.said), wantGo = !refused && overShared.get(pool) ? Math.min(size, n) : 0;
      const most = refused || overShared.get(pool) ? 0 : n, least = r.ok ? most : Math.min(most, 1);
      t.check(gone === wantGo && sent >= least && sent <= most, how + ", not " + wantGo + " go and " + (least === most ? most : least + " to " + most) + " raw");
      t.note(how);
      return r;
    },
    // Every slot, told apart as Object.is does (-0 and NaN count).
    same(r, want, what) {
      if (!r.ok) return t.check(false, what + ": rejected: " + r.said);
      const got = r.value, wrong = [];
      t.check(Array.isArray(got) && got.length === want.length, what + ": not an array of " + want.length);
      for (let i = 0; i < want.length; i++) if (!Object.is(got[i], want[i])) wrong.push(i);
      const i = wrong[0], show = (v) => (Object.is(v, -0) ? "-0" : String(v));
      t.check(wrong.length === 0, what + ": slot " + i + " is " + show(got[i]) + ", not " + show(want[i]) + " (" + wrong.length + " of " + want.length + " wrong)");
    }
  };
  return t;
}

async function runInPage(name, kind, softMs) {
  const row = globalThis.__row, isolated = kind === "isolated";
  const pageIs = (when) => {
    if (crossOriginIsolated === isolated) return true;
    row.problems.push("crossOriginIsolated is " + crossOriginIsolated + " " + when + " the row, on a page of the kind " + kind);
    return false;
  };
  if (!pageIs("before")) return row;
  try { await rows[name](makeTools(kind, softMs, lib)); }
  catch (e) { row.problems.push("the row threw: " + (e && e.message || e)); }
  const all = globalThis.__workers.list, left = all.filter((w) => !w.ended).length;   // before the wait: a terminate() that comes later is a fault
  await new Promise((next) => setTimeout(next, 20));   // the browser tells of an unhandled rejection of the row's last call in a later task
  pageIs("after");
  if (left > 0) row.problems.push(left + " of " + all.length + " Workers were not terminated");
  return row;
}

// ---------------------------------------------------------------------------------------------------------------------------------------------
// The rows: one function each, run in the page.
// ---------------------------------------------------------------------------------------------------------------------------------------------

async function resultsByIndex(t) {
  // The result is not the item, the item is not its index, and no two batches have an item in common: a value that was left over is seen.
  const pool = t.pool((x) => -x, { size: 3 });
  let first = 7;
  for (const n of [1, 5, 64, 10000]) {
    for (const turn of ["first", "second"]) {
      const what = n + " items, " + turn + " batch", items = Array.from({ length: n }, (_, i) => first + 2 * i);
      t.same(await t.map(pool, items, what), items.map((x) => -x), what);
      first += 100000;
    }
  }
  t.same(await t.map(pool, [], "no items"), [], "no items");
  t.same(await t.map(pool, [0.5, -0, 0, 1e300, NaN], "doubles"), [-0.5, 0, -0, -1e300, NaN], "doubles");
  await t.started();
  pool.dispose();
}

async function anItemThrows(t) {
  const fn = (x) => { if (x === 7) throw new Error("no sevens"); return x + 1; };
  const pool = t.pool(fn, { size: 2 });
  const r = await t.map(pool, [1, 2, 7, 4, 5], "an item that throws");
  t.check(!r.ok && /no sevens/.test(r.said), "an item that throws: map() must reject with its text: " + r.said);
  const next = await t.map(pool, [1], "the next map()");
  t.check(!next.ok && /poisoned/.test(next.said), "the next map() must say that the pool is poisoned: " + next.said);
  await t.started();
  pool.dispose();
  const fresh = t.pool(fn, { size: 2 });
  t.same(await t.map(fresh, [1, 2, 3], "a new pool"), [2, 3, 4], "a new pool");
  await t.started();
  fresh.dispose();
}

async function anUncaughtError(t) {
  // A browser worker lives on after an uncaught error, and the timer fires only when the worker has no item left. So the batch may still resolve,
  // and so may the next ones: go on until the pool has heard of the error.
  const pool = t.pool((x) => { if (x === 3) setTimeout(() => { throw new Error("late death"); }, 0); return x + 1; }, { size: 1 });
  let r = await t.map(pool, [1, 2, 3, 4], "the batch that sets the timer");
  if (r.ok) t.same(r, [2, 3, 4, 5], "the batch that sets the timer");
  const limit = Date.now() + t.softMs;
  while (r.ok && Date.now() < limit) {
    r = await t.map(pool, [1], "one more map()");
    if (r.ok) t.same(r, [2], "one more map()");
  }
  t.check(!r.ok, "the pool never heard of the uncaught error, map() still resolves");
  if (r.ok) return pool.dispose();
  t.check(/late death/.test(r.said), "map() must reject with the uncaught error: " + r.said);
  const next = await t.map(pool, [1], "map() after it");
  t.check(!next.ok && /poisoned.*late death/.test(next.said), "map() after it must say that the pool is poisoned, and by what: " + next.said);
  pool.dispose();
}

async function disposeInABatch(t) {
  const n = 3000, pool = t.pool((x) => { const end = Date.now() + 5; while (Date.now() < end); return x; }, { size: 3 });
  await t.started();
  const batch = t.map(pool, new Array(n).fill(1), "a batch that dispose() cuts");
  await t.until("a first item of a live batch", () => pool.stats().done > 0);
  const live = pool.stats();
  t.check(live.done > 0 && live.done < n, "the batch was not live at dispose(): " + live.done + " of " + n + " done");
  pool.dispose();
  pool.dispose();
  const r = await t.end("the end of a batch that dispose() cuts", batch);
  t.check(!r.value.ok && /disposed mid-batch/.test(r.value.said), "dispose() in a batch: map() must reject with its text: " + r.value.said);
  const next = await t.map(pool, [1], "map() after dispose()");
  t.check(!next.ok && /pool disposed$/.test(next.said), "map() after dispose() must reject: " + next.said);
  t.note(live.done + " of " + n + " done at dispose()");
}

async function disposeInAnEndlessItem(t) {
  // One worker never comes back from item 5, the other does the rest. The runner then looks whether the browser still has the worker.
  const items = Array.from({ length: 20 }, (_, i) => i + 1), pool = t.pool((x) => { if (x === 5) for (;;); return x; }, { size: 2 });
  const batch = t.map(pool, items, "a batch with an endless item");
  await t.until("all items but the endless one", () => { const s = pool.stats(); return s.done === items.length - 1 && s.active === 1; });
  pool.dispose();
  const r = await t.end("the end of a batch with an endless item", batch);
  t.check(!r.value.ok && /disposed mid-batch/.test(r.value.said), "dispose() in an endless item: map() must reject with its text: " + r.value.said);
}

async function disposeAtOnce(t) {
  // Nobody waits for the workers, so dispose() meets them while they start. A reply comes in a task of its own: at once and one microtask later
  // the batch cannot have ended. After a setTimeout 0 it may have, and then its results must be right.
  const whens = [
    ["at once", null],
    ["one microtask later", () => Promise.resolve()],
    ["a setTimeout 0 later", () => new Promise((next) => setTimeout(next, 0))]
  ];
  let first = 1, cut = 0, whole = 0;
  for (let round = 0; round < 2; round++) for (const [size, n] of [[1, 1], [3, 2], [4, 5000]]) for (const [when, wait] of whens) {
    const what = n + " items, " + size + " workers, dispose() " + when, items = Array.from({ length: n }, (_, i) => first + i);
    first += n;
    const pool = t.pool((x) => -x, { size });
    let ended = false;
    const batch = t.map(pool, items, what);
    batch.then(() => { ended = true; });
    if (wait) await wait();
    const before = ended;
    pool.dispose();
    const r = (await t.end("the end of: " + what, batch)).value;
    if (before && when === "a setTimeout 0 later") { whole++; t.same(r, items.map((x) => -x), what); }
    else { cut++; t.check(!r.ok && /disposed mid-batch$/.test(r.said), what + ": map() must reject with its text: " + r.said); }
    const next = await t.map(pool, [1], "map() after it");
    t.check(!next.ok && /pool disposed$/.test(next.said), what + ": map() after it must reject: " + next.said);
  }
  t.note(cut + " batches cut by dispose(), " + whole + " ended before it");
}

async function madeWithoutSize(t) {
  const cores = navigator.hardwareConcurrency, items = Array.from({ length: 10 * cores }, (_, i) => i + 3);
  t.check(Number.isInteger(cores) && cores > 0, "navigator.hardwareConcurrency is " + cores + ", so this row proves nothing");
  const pool = t.pool((x) => x * 2);
  t.same(await t.map(pool, items, "a pool without size"), items.map((x) => x * 2), "a pool without size");
  await t.started();
  pool.dispose();
  const before = t.workers.list.length, set = t.lib.createWorkerSet((x) => x * 3), made = t.workers.list.length - before;
  t.check(set.size === cores, "set.size is " + set.size + ", not " + cores);
  t.check(made === cores, made + " Workers made for a set of size " + cores);
  t.check((await t.end("ready()", set.ready())).ok, "ready() must resolve");
  // Two jobs for each worker, by its number.
  const jobs = await t.end("the jobs of a set without size", Promise.all(items.slice(0, 2 * cores).map((x, i) => set.submit(i % cores, x))));
  t.same(jobs, items.slice(0, 2 * cores).map((x) => x * 3), "a set without size");
  set.dispose();
  t.note(cores + " cores");
}

async function optionTransport(t) {
  const fn = (x) => x + 1, isolated = t.kind === "isolated";
  if (!isolated) {
    const before = t.workers.tried;
    let said = "it did not throw";
    try { t.lib.createWorkerPool(fn, { size: 2, transport: "shared" }).dispose(); } catch (e) { said = String(e && e.message || e); }
    t.check(/isolat/.test(said), "transport \"shared\" must throw and name the isolation: " + said);
    t.check(t.workers.tried === before, "transport \"shared\" must throw before it makes a worker: " + (t.workers.tried - before) + " made");
  }
  const cases = [["transfer", false], ["auto", isolated], [undefined, isolated]];
  if (isolated) cases.push(["shared", true]);
  for (const [transport, shared] of cases) {
    const pool = t.pool(fn, { size: 2, transport }, shared), what = "transport " + transport;
    t.same(await t.map(pool, [10, 20, 30, 40, 50], what), [11, 21, 31, 41, 51], what);
    await t.started();
    pool.dispose();
  }
}

async function setServes(t) {
  // The transform multiplies by the worker's control value, once it has one.
  const settled = [], S = t.lib.WORKER_STATE;
  const set = t.lib.createWorkerSet((x, ctl) => x * (ctl.length ? ctl[0] : 1), { size: 3, slots: 2, queue: 64, onSettle: (...a) => settled.push(a) });
  t.check(set.state(0) === S.STARTING, "a new worker is STARTING, not " + set.state(0));
  t.check((await t.end("ready()", set.ready())).ok, "ready() must resolve");
  t.check([0, 1, 2].every((i) => set.isReady(i) && set.state(i) === S.READY), "after ready() all workers are READY");
  const sixty = Array.from({ length: 60 }, (_, i) => i);
  t.same(await t.end("60 results of submit()", Promise.all(sixty.map((i) => set.submit(i % 3, i)))), sixty, "60 results of submit()");
  set.control(1, new Float64Array([10]));
  t.same(await t.end("two jobs after control()", Promise.all([set.submit(1, 4), set.submit(0, 4)])), [40, 4], "control() must reach worker 1, and only that one");
  for (let i = 0; i < 30; i++) t.check(set.post(i % 3, i, 100 + i) === true, "post() " + i + " was not accepted");
  await t.until("30 calls of onSettle", () => settled.length >= 30);
  t.check(new Set(settled.map((a) => a[1])).size === 30 && settled.length === 30, "onSettle: 30 calls, one for each tag");
  const wrong = settled.filter(([w, tag, ok, value, code]) => !(ok === true && code === null && w === (tag - 100) % 3 && value === (tag - 100) * (w === 1 ? 10 : 1)));
  t.check(wrong.length === 0, "onSettle: " + wrong.length + " of 30 calls are wrong, the first is " + wrong[0]);
  set.dispose();
}

async function setJobThrows(t) {
  const set = t.lib.createWorkerSet((x) => { if (x < 0) throw new Error("negative"); return x + 1; }, { size: 2 });
  await t.end("ready()", set.ready());
  const r = await t.end("a job that throws", set.submit(0, -1));
  t.check(!r.ok && r.code === "LWP_TRANSFORM" && /negative/.test(r.said), "a job that throws must reject with LWP_TRANSFORM and its text: " + r.code + ", " + r.said);
  t.same(await t.end("the next job of the same worker", set.submit(0, 1).then((x) => [x])), [2], "the next job of the same worker");
  t.check(set.isReady(0) && set.stats().workers[0].failed === 1, "a job that throws: its worker stays READY and counts 1 failed job");
  set.dispose();
}

async function setCrashAndRespawn(t) {
  const DOWN = t.lib.WORKER_STATE.DOWN, one = (r) => r.ok ? r.value : r.code;
  const set = t.lib.createWorkerSet((x, ctl) => {
    if (x === 13) setTimeout(() => { throw new Error("worker crashed"); }, 0);
    return x * (ctl.length ? ctl[0] : 1);
  }, { size: 2 });
  await t.end("ready()", set.ready());
  // Whether these two still come back depends on when the timer fires. They must end.
  const a = set.submit(0, 13), b = set.submit(0, 14), ends = [one(await t.end("the job that crashes", a)), one(await t.end("the job behind it", b))];
  t.check(ends.every((x, i) => x === 13 + i || x === "LWP_WORKER_DOWN"), "the crashing job and the one behind it: " + ends);
  await t.until("DOWN after an uncaught error", () => set.state(0) === DOWN);
  t.check(one(await t.end("a job for a worker that is DOWN", set.submit(0, 1))) === "LWP_WORKER_DOWN", "a job for a worker that is DOWN must reject with LWP_WORKER_DOWN");
  t.check(one(await t.end("a job of the other worker", set.submit(1, 5))) === 5, "the other worker must go on");
  await t.end("respawn(0)", set.respawn(0));
  t.check(set.isReady(0) && one(await t.end("a job after respawn(0)", set.submit(0, 6))) === 6, "respawn() must serve again");
  set.control(1, new Float64Array([10]));
  for (let i = 1; i <= 3; i++) {
    const job = set.submit(1, i);
    set.kill(1);
    t.check(set.state(1) === DOWN && one(await t.end("a job that kill() cuts", job)) === "LWP_WORKER_DOWN", "kill() must take the worker DOWN and end its job");
    await t.end("respawn(1)", set.respawn(1));
    t.check(one(await t.end("a job after respawn(1)", set.submit(1, i))) === 10 * i, "respawn() after kill() must serve again, with the control values of before");
  }
  t.check(t.workers.list.length === 6, t.workers.list.length + " Workers made, not 2 and 4 by respawn()");
  set.dispose();
}

async function setDisposeWithWork(t) {
  const set = t.lib.createWorkerSet((x) => { const end = Date.now() + 10; while (Date.now() < end); return x; }, { size: 2 });
  await t.end("ready()", set.ready());
  const jobs = Array.from({ length: 20 }, (_, i) => set.submit(i & 1, i).then((x) => (x === i ? "right" : "wrong"), (e) => e.code));
  await t.until("a first job", () => set.stats().workers.some((w) => w.done > 0));
  set.dispose();
  set.dispose();
  const r = await t.end("20 jobs after dispose()", Promise.all(jobs)), right = r.value.filter((x) => x === "right").length;
  t.check(right > 0 && right < 20 && r.value.every((x) => x === "right" || x === "LWP_DISPOSED"), "every job ends, right or with LWP_DISPOSED, and there are both: " + r.value);
  t.check((await t.end("submit() after dispose()", set.submit(0, 1))).code === "LWP_DISPOSED", "submit() after dispose() must reject with LWP_DISPOSED");
  t.note(right + " of 20 jobs done at dispose()");
  const early = t.lib.createWorkerSet((x) => x, { size: 2 }), ready = early.ready();
  early.dispose();
  const e = await t.end("ready() of a set that is disposed at once", ready);
  t.check(e.code === "LWP_DISPOSED", "ready() of a set that is disposed at once must reject with LWP_DISPOSED: " + e.said);
}

async function workersForbidden(t) {
  // The error comes from the browser, so its text is not checked. That a worker was tried is: else a lite-worker that only throws would pass.
  for (const [what, start] of [
    ["map()", () => { const pool = t.lib.createWorkerPool((x) => x, { size: 2 }); return [pool, pool.map([1, 2])]; }],
    ["ready()", () => { const set = t.lib.createWorkerSet((x) => x, { size: 2 }); return [set, set.ready()]; }]
  ]) {
    const before = t.workers.tried;
    let r;
    try {
      const [made, promise] = start();
      r = await t.end(what + " where workers are forbidden", promise);
      made.dispose();
    } catch (e) { r = { ok: false, said: "the constructor threw: " + (e && e.message || e) }; }
    t.check(!r.ok, what + " resolved where workers are forbidden");
    t.check(t.workers.tried > before, what + ": no worker was tried, it ended with: " + r.said);
    t.note(what + ": " + r.said);
  }
}

// on: the kinds of page. browsers: where it runs, if not in all. noise: errors of the page or the console that belong to the row; any other one is
// a problem.
const BOTH = ["isolated", "plain"];
const CHROMIUM = ["chromium"];
const runsIn = (x, name) => (x.browsers || BROWSERS).includes(name);     // x: a row or a control
const rows = [
  { name: "results by index", on: BOTH, run: resultsByIndex },
  { name: "an item throws", on: BOTH, run: anItemThrows },
  { name: "an uncaught error in the worker", on: BOTH, run: anUncaughtError, noise: /late death/ },
  { name: "dispose() in a live batch", on: BOTH, run: disposeInABatch },
  { name: "dispose() in an endless item", on: BOTH, run: disposeInAnEndlessItem },
  { name: "map(), then dispose() at once", on: BOTH, browsers: CHROMIUM, run: disposeAtOnce },
  { name: "made without size", on: BOTH, run: madeWithoutSize },
  { name: "option transport", on: BOTH, run: optionTransport },
  { name: "set: serves", on: BOTH, run: setServes },
  { name: "set: a job throws", on: BOTH, run: setJobThrows },
  { name: "set: crash, respawn() and kill()", on: BOTH, run: setCrashAndRespawn, noise: /worker crashed/ },
  { name: "set: dispose() with work", on: BOTH, run: setDisposeWithWork },
  { name: "workers are forbidden", on: ["csp"], run: workersForbidden, noise: /Content.Security.Policy/i }
];

// ---------------------------------------------------------------------------------------------------------------------------------------------
// The controls. `from` must be in WorkerPool.js exactly once and becomes `to`; `page` serves another kind of page under the name of the first.
// want: every problem of the row matches one of these, and each of these is matched. hang: the row must not end, `want` then names the step.
// on, browsers: as for a row. A control does not take them from its row, it says them itself, and checkLists() compares.
// They edit WorkerPool.js, never lite-worker, so that they hold on every lite-worker of the peer range.
// ---------------------------------------------------------------------------------------------------------------------------------------------

const raw = String.raw;
const NOT_ENDED = [/Workers were not terminated$/, /still in the browser$/];
const controls = [
  { name: "no worker says that the batch is done", row: "results by index", on: ["isolated"], hang: true, want: [/map\(\), 1 items, first batch$/],
    from: "if (((Atomics.add(h, 32, 1) + 1) | 0) === end) ctx.post('lwp:end', end);", to: "Atomics.add(h, 32, 1);" },
  { name: "the reply of an item is not sent", row: "results by index", on: ["plain"], hang: true, want: [/map\(\), 1 items, first batch$/],
    from: raw`    "  ctx.send(buf);\n" +
    "});\n";
  return body + GO_BODY;`, to: raw`    "});\n";
  return body + GO_BODY;` },
  { name: "shared results move by one", row: "results by index", on: ["isolated"], want: [/: slot 0 is .* wrong\)$/],
    from: "results[i] = r[i];", to: "results[i] = r[(i + 1) % n];" },
  { name: "one shared result is dropped", row: "results by index", on: ["isolated"], want: [/: slot 3 is .*\(1 of \d+ wrong\)$/],
    from: "try { r[i] = __fn(a[i]); }", to: "try { var v = __fn(a[i]); if (i !== 3) r[i] = v; }" },
  { name: "results over messages move by one", row: "results by index", on: ["plain"], want: [/: slot 0 is .* wrong\)$/],
    from: "this._results[idx] = view[1];", to: "this._results[(idx + 1) % this._total] = view[1];" },
  { name: "-0 becomes 0", row: "results by index", on: BOTH, want: [/^doubles: slot 1 is -0, not 0 \(1 of 5 wrong\)$/],
    from: "own[i] = items[i];", to: "own[i] = items[i] + 0;" },
  { name: "no pool is ever shared", row: "results by index", on: ["isolated"], want: [/^pool\.transport is transfer, not shared$/, /: 0 go and \d+ raw, not \d+ go and 0 raw$/],
    from: "if (this._h !== null && why === \"\") this._transport = \"shared\";", to: "if (false) this._transport = \"shared\";" },
  { name: "the page is not isolated", row: "results by index", on: ["isolated"], page: "plain", want: [/^crossOriginIsolated is false before the row/] },
  { name: "the page is isolated", row: "results by index", on: ["plain"], page: "isolated", want: [/^crossOriginIsolated is true before the row/] },

  { name: "a throw is not reported (shared)", row: "an item throws", on: ["isolated"], hang: true, want: [/map\(\), an item that throws$/],
    from: "ctx.post('lwp:err', { message: m, index: i });", to: "" },
  { name: "a throw is not reported (messages)", row: "an item throws", on: ["plain"], hang: true, want: [/map\(\), an item that throws$/],
    from: "ctx.post('lwp:err', { message: (e && e.message) || String(e), index: f[0] });", to: "" },
  { name: "a worker error does not poison the pool", row: "an item throws", on: ["plain"], want: [/^the next map\(\)/],
    from: "if (!this._poison) this._poison = e;", to: "" },
  // Here the next batch can never end: the item that threw was not counted, so the count of the items done stays one behind.
  { name: "a worker error does not poison the pool", row: "an item throws", on: ["isolated"], hang: true, want: [/map\(\), the next map\(\)$/],
    from: "if (!this._poison) this._poison = e;", to: "" },

  { name: "the pool does not listen to worker errors", row: "an uncaught error in the worker", on: BOTH, want: [/^the pool never heard of the uncaught error/],
    from: "w.offError = transport.onError(function (err) { self._onWorkerError(err); });", to: "w.offError = transport.onError(function (err) {});" },

  { name: "dispose() forgets the live batch", row: "dispose() in a live batch", on: BOTH, hang: true, want: [/the end of a batch that dispose\(\) cuts$/],
    from: "reject(new Error(\"lite-worker-pool: pool disposed mid-batch\"));", to: "" },

  { name: "terminate() of the default spawn does nothing", row: "dispose() in an endless item", on: BOTH, want: NOT_ENDED,
    from: "return function () { postHandlers.delete(fn); }; },\n    terminate: function () { handle.terminate(); },",
    to: "return function () { postHandlers.delete(fn); }; },\n    terminate: function () {}," },

  { name: "dispose() forgets the live batch", row: "map(), then dispose() at once", on: BOTH, browsers: CHROMIUM, hang: true,
    want: [/the end of: 1 items, 1 workers, dispose\(\) at once$/],
    from: "reject(new Error(\"lite-worker-pool: pool disposed mid-batch\"));", to: "" },
  { name: "dispose() ends the batch with another text", row: "map(), then dispose() at once", on: BOTH, browsers: CHROMIUM,
    want: [/: map\(\) must reject with its text: lite-worker-pool: pool disposed, batch cut$/], from: "pool disposed mid-batch", to: "pool disposed, batch cut" },
  { name: "terminate() of the default spawn does nothing", row: "map(), then dispose() at once", on: BOTH, browsers: CHROMIUM, want: NOT_ENDED,
    from: "return function () { postHandlers.delete(fn); }; },\n    terminate: function () { handle.terminate(); },",
    to: "return function () { postHandlers.delete(fn); }; },\n    terminate: function () {}," },

  { name: "the default size is one too many", row: "made without size", on: BOTH,
    want: [/^pool\.size is \d+, not \d+$/, /Workers made for a pool of size/, /^set\.size is \d+, not \d+$/, /Workers made for a set of size/],
    from: "if (hc > 0) return hc;", to: "if (hc > 0) return hc + 1;" },

  { name: "\"shared\" looks at the counters too late", row: "option transport", on: ["plain"], want: [/must throw before it makes a worker: 2 made$/],
    from: "if (this._strict && this._h === null) throw noShare(why);", to: "" },
  { name: "the isolation is not asked for", row: "option transport", on: ["plain"], want: [/must throw and name the isolation: /],
    from: "typeof crossOriginIsolated === \"boolean\" && !crossOriginIsolated", to: "false" },
  { name: "\"transfer\" is ignored", row: "option transport", on: ["isolated"], want: [/^pool\.transport is shared, not transfer$/, /^transport transfer: 2 go and 0 raw, not/],
    from: "if (want !== \"transfer\") {", to: "if (true) {" },

  { name: "a set worker sends no reply", row: "set: serves", on: BOTH, hang: true, want: [/60 results of submit\(\)$/],
    from: raw`    "  ctx.send(buf);\n" +
    "});\n" +
    "ctx.post('lwp:ready', null);\n";`, to: raw`    "});\n" +
    "ctx.post('lwp:ready', null);\n";` },
  { name: "control() sends nothing", row: "set: serves", on: BOTH, want: [/^control\(\) must reach worker 1, .*: slot 0 is 4, not 40/, /^onSettle: 10 of 30 calls are wrong/],
    from: "t.post(\"lwp:ctl\", copy);", to: "" },

  { name: "a throw is not flagged", row: "set: a job throws", on: BOTH, want: [/^a job that throws must reject with LWP_TRANSFORM/, /^a job that throws: its worker/],
    from: "f[2] = 1;", to: "f[2] = 0;" },

  { name: "the set does not hear of a dead worker", row: "set: crash, respawn() and kill()", on: BOTH, hang: true, want: [/DOWN after an uncaught error$/],
    from: "self._onDeath(i, gen, err);", to: "" },
  { name: "respawn() starts nothing", row: "set: crash, respawn() and kill()", on: BOTH, hang: true, want: [/respawn\(0\)$/],
    from: "self._start(i);", to: "" },

  { name: "terminate() of the set's default spawn does nothing", row: "set: dispose() with work", on: BOTH, want: NOT_ENDED,
    from: "post: function (type, data) { handle.post(type, data); },\n    terminate: function () { handle.terminate(); },",
    to: "post: function (type, data) { handle.post(type, data); },\n    terminate: function () {}," },
  { name: "dispose() forgets the queued jobs", row: "set: dispose() with work", on: BOTH, hang: true, want: [/20 jobs after dispose\(\)$/],
    from: "for (let k = 0; k < this._qCount[i]; k++) failed.push(", to: "for (let k = 0; k < 0; k++) failed.push(" },

  { name: "the pool does not listen to worker errors", row: "workers are forbidden", on: ["csp"], hang: true, want: [/map\(\) where workers are forbidden$/],
    from: "w.offError = transport.onError(function (err) { self._onWorkerError(err); });", to: "w.offError = transport.onError(function (err) {});" },
  { name: "the set does not hear of a dead worker", row: "workers are forbidden", on: ["csp"], hang: true, want: [/ready\(\) where workers are forbidden$/],
    from: "self._onDeath(i, gen, err);", to: "" },
  { name: "the pool throws and tries no worker", row: "workers are forbidden", on: ["csp"], want: [/^map\(\): no worker was tried/],
    from: "? o.spawn : defaultSpawn;", to: "? o.spawn : function () { throw new Error(\"nothing was tried\"); };" },
  { name: "the page allows workers", row: "workers are forbidden", on: ["csp"], page: "plain", want: [/^map\(\) resolved/, /^ready\(\) resolved/] }
];

/** The text with the control's splice, or null if `from` is not there exactly once. */
function splice(text, c) {
  const at = text.indexOf(c.from);
  if (at < 0 || text.indexOf(c.from, at + 1) >= 0) return null;
  return text.slice(0, at) + c.to + text.slice(at + c.from.length);
}

/** "" if the row failed as the control says, else what is wrong with the control. */
function judge(c, r) {
  if (r.problems.length === 0) return "the row passes on it, so the row does not check this";
  if (Boolean(c.hang) !== r.hung) return (r.hung ? "the row hangs, it should fail: " : "the row ends, it should hang: ") + r.problems[0];
  const other = r.problems.find((p) => !c.want.some((w) => w.test(p))), missing = c.want.find((w) => !r.problems.some((p) => w.test(p)));
  if (other !== undefined) return "the row fails for another reason: " + other;
  if (missing !== undefined) return "no problem matches " + missing + ", the first is: " + r.problems[0];
  return "";
}

// ---------------------------------------------------------------------------------------------------------------------------------------------
// The runner.
// ---------------------------------------------------------------------------------------------------------------------------------------------

let failures = 0, dead = 0;
let late = false;              // the run did not end in RUN_MS: no page is reported after that
function fail(text) { failures++; console.log("FAIL " + text); }
const running = new Set();     // the jobs that report() has started and visit() has not ended, by the name it prints

const after = (ms, value) => new Promise((done) => setTimeout(done, ms, value));
const firstLine = (e) => String(e && e.message || e).split("\n")[0].slice(0, 300);

const ISOLATION = { "Cross-Origin-Opener-Policy": "same-origin", "Cross-Origin-Embedder-Policy": "require-corp" };
const HEADERS = { isolated: ISOLATION, plain: {}, csp: { "Content-Security-Policy": "worker-src 'self'" } };

// /<kind>?/pool.js is a page of that kind with that pool; everything else is a file by its name.
function serve(files) {
  const server = http.createServer((request, response) => {
    const [path, pool] = request.url.split("?"), headers = HEADERS[path.slice(1)], text = files.get(path);
    if (headers) {
      const imports = { "@zakkster/lite-worker": "/lite-worker.js", "@zakkster/lite-worker-pool": pool };
      response.writeHead(200, { ...headers, "Cache-Control": "no-store", "Content-Type": "text/html" });
      response.end("<!doctype html><title>lite-worker-pool</title><link rel=\"icon\" href=\"data:,\"><script src=\"/counters.js\"></script>" +
        "<script type=\"importmap\">" + JSON.stringify({ imports }) + "</script><body></body>");
    } else {
      response.writeHead(text === undefined ? 404 : 200, { "Cache-Control": "no-store", "Content-Type": "text/javascript" });
      response.end(text);
    }
  });
  return new Promise((ok, no) => { server.on("error", no); server.listen(0, "127.0.0.1", () => ok(server)); });
}

// Run one row in a page of its own. { problems, notes, checks, hung, dead }
async function visit(b, origin, job) {
  const { row, kind, control } = job, outside = [];
  const limit = control && control.hang ? HANG_MS : ROW_MS;
  const context = await b.browser.newContext(), page = await context.newPage();
  const close = () => Promise.race([context.close().catch(() => {}), after(GONE_MS)]);
  let died = false;
  const death = new Promise((done) => {
    const on = () => { died = true; done({ end: "dead" }); };
    page.on("crash", on);
    b.gone.then(on);
  });
  page.on("pageerror", (e) => outside.push("page error: " + firstLine(e)));
  page.on("console", (m) => { if (m.type() === "error") outside.push("console: " + firstLine(m.text())); });

  const url = origin + "/" + (control && control.page || kind) + "?" + job.pool;
  const run = page.goto(url, { timeout: ROW_MS }).then(() => {
    // The page holds the promise of the row in __end. Else nothing holds the promise of a row that never ends, the browser may collect it, and
    // evaluate() then rejects: the hang would be reported as an error of the page, without the step it waits for.
    // Under a page that is to be killed the end of the row does not count: only the death ends it.
    const ended = page.evaluate((a) => (globalThis.__end = import("/rows.js").then((m) => m.runInPage(...a))), [row.name, kind, control ? 3000 : 15000])
      .then((state) => (job.breakIt ? new Promise(() => {}) : { end: "row", state }));
    if (job.breakIt) job.breakIt(KILL[b.name], context, page);
    return Promise.race([ended, after(limit, { end: "hang" })]);
  }).catch((e) => ({ end: "error", text: firstLine(e) }));
  let r = await Promise.race([run, death]);
  if (r.end === "error") r = await Promise.race([death, after(2000, r)]);      // the news of a death can come a little later

  const result = { problems: [], notes: [], checks: 0, hung: r.end === "hang", dead: false };
  if (r.end === "error") result.problems.push("the page: " + r.text);
  if (r.end === "hang") {
    const state = await Promise.race([page.evaluate(() => globalThis.__row).catch(() => null), after(3000, null)]);
    result.problems.push("no end in " + limit + " ms, it waits for: " + (state ? state.step : "the page itself, which does not answer"), ...(state ? state.problems : []));
  }
  if (r.end === "row") {
    result.problems.push(...r.state.problems);
    result.notes = r.state.notes;
    result.checks = r.state.checks;
    if (r.state.checks === 0 && r.state.problems.length === 0) result.problems.push("the row checked nothing");
    const end = Date.now() + (control ? 4000 : GONE_MS);
    while (page.workers().length > 0 && Date.now() < end && !died) await after(20);
    if (page.workers().length > 0) result.problems.push(page.workers().length + " worker(s) still in the browser");
  }
  const errors = outside.filter((x) => !(row.noise && row.noise.test(x)));
  result.problems.push(...errors);
  result.dead = died;
  // A row that has failed stays a failure when its process dies afterwards: a failure (exit 1) wins over no verdict (exit 3).
  result.failed = !control && (r.end === "hang" || (r.end === "row" && r.state.problems.length > 0) || errors.length > 0);
  await close();
  return result;
}

// Equal lines once, with their number.
function times(list) {
  const n = new Map();
  for (const x of list) n.set(x, (n.get(x) || 0) + 1);
  return [...n].map(([x, k]) => x + (k > 1 ? " (" + k + " times)" : ""));
}

// Run a job and print its line.
async function report(b, origin, job) {
  const { row, kind, control } = job, where = b.name + " " + kind + " " + (control ? "control \"" + control.name + "\" (" + row.name + ")" : row.name);
  let r;
  running.add(where);
  try { r = await visit(b, origin, job); }
  catch (e) { r = { problems: ["the page did not open: " + firstLine(e)], notes: [], checks: 0, hung: false, dead: !b.browser.isConnected() }; }
  finally { running.delete(where); }
  // The run is over time: the browsers are being closed, and a page cut by that is not a content process that died.
  if (late) return;
  if (r.failed && r.dead) fail(where + ", before its process died" + times(r.problems).map((x) => "\n       " + x).join(""));
  if (r.dead) { dead++; b.count.dead++; return console.log("DEAD CONTENT PROCESS " + where); }
  if (control) {
    const wrong = judge(control, r);
    if (wrong) return fail(where + ": " + wrong);
    b.count.controls[kind]++;
    return console.log("ok   " + where + " fails: " + r.problems[0]);
  }
  b.count.rows[kind]++;
  if (r.problems.length === 0) return console.log("ok   " + where + " [" + r.checks + " checks]" + times(r.notes).map((x) => "\n       " + x).join(""));
  fail((r.hung ? "HANG " : "") + where + times(r.problems).map((x) => "\n       " + x).join(""));
}

// End the content process of a page, by the browser's own means. No process is looked up or signalled.
const KILL = {
  chromium: (context, page) => { context.newCDPSession(page).then((s) => s.send("Page.crash")).catch(() => {}); },
  firefox: (context, page) => { page.goto("about:crashcontent").catch(() => {}); }
};

// The values of BROWSER_BREAK: what happens to the page of one row, in each browser.
const BREAKS = {
  "crash": (kill, context, page) => kill(context, page),
  // visit() listens to the errors of the page before this does, so it has the error when the process dies.
  "error-crash": (kill, context, page) => {
    page.once("pageerror", () => kill(context, page));
    page.evaluate(() => { setTimeout(() => { throw new Error("BROWSER_BREAK: an error before the crash"); }, 0); }).catch(() => {});
  }
};

// One browser: all rows, then all controls, PAGES_AT_ONCE at a time.
async function runBrowser(b, origin, spliced, breakIt) {
  const jobs = [];
  for (const row of rows) if (runsIn(row, b.name)) for (const kind of row.on) jobs.push({ row, kind, pool: "/pool.js" });
  if (breakIt) jobs.find((j) => j.row.run === disposeInABatch).breakIt = breakIt;
  controls.forEach((control, i) => {
    const row = rows.find((r) => r.name === control.row);
    if (spliced[i] && runsIn(control, b.name)) for (const kind of control.on) jobs.push({ row, kind, control, pool: control.page ? "/pool.js" : "/pool-" + i + ".js" });
  });
  let next = 0;
  b.notStarted = () => jobs.length - next;
  await Promise.all(Array.from({ length: PAGES_AT_ONCE }, async () => { while (next < jobs.length && !late) await report(b, origin, jobs[next++]); }));
}

// The lists themselves: every row has a control on every kind of page and in every browser it runs on, every control names a row that runs there.
function checkLists() {
  if (new Set(rows.map((r) => r.name)).size !== rows.length) fail("two rows have one name");
  for (const x of [...rows, ...controls]) {
    const at = x.browsers || BROWSERS;
    if (at.length === 0 || at.some((name) => !BROWSERS.includes(name))) fail("\"" + x.name + "\" names a browser that is not run: " + at);
  }
  for (const name of BROWSERS) for (const kind of KINDS) {
    const runs = (x) => x.on.includes(kind) && runsIn(x, name);
    for (const row of rows) {
      if (runs(row) && !controls.some((c) => c.row === row.name && runs(c))) fail("no control for the row \"" + row.name + "\" on " + name + " " + kind);
    }
    for (const c of controls) {
      if (runs(c) && !rows.some((row) => row.name === c.row && runs(row))) fail("control \"" + c.name + "\" names no row that runs on " + name + " " + kind + ": " + c.row);
    }
  }
}

const servers = [], browsers = [];

async function main() {
  const { LW_PLAYWRIGHT: at, LW_LITE_WORKER, LW_POOL, BROWSER_BREAK } = process.env;
  if (!at) return fail("LW_PLAYWRIGHT is not set: it names the playwright-core index.mjs to use, as an absolute path");
  if (!isAbsolute(at)) return fail("LW_PLAYWRIGHT is not an absolute path: " + at);
  if (BROWSER_BREAK !== undefined && !Object.hasOwn(BREAKS, BROWSER_BREAK)) return fail("BROWSER_BREAK can only be " + Object.keys(BREAKS).join(" or ") + ", not " + BROWSER_BREAK);
  let playwright;
  try { playwright = await import(pathToFileURL(at).href); } catch (e) { return fail("LW_PLAYWRIGHT does not load: " + firstLine(e)); }

  const paths = {
    "/WorkerPool.js": LW_POOL ? resolve(LW_POOL) : fileURLToPath(new URL("../WorkerPool.js", import.meta.url)),
    "/lite-worker.js": LW_LITE_WORKER ? resolve(LW_LITE_WORKER) : fileURLToPath(import.meta.resolve("@zakkster/lite-worker"))
  };
  const pool = readFileSync(paths["/WorkerPool.js"], "utf8");
  const files = new Map([
    ["/pool.js", pool],
    ["/lite-worker.js", readFileSync(paths["/lite-worker.js"], "utf8")],
    ["/counters.js", "(" + installCounters + ")();"],
    ["/rows.js", "import * as lib from \"@zakkster/lite-worker-pool\";\nconst rows = {" + rows.map((r) => JSON.stringify(r.name) + ": " + r.run).join(",\n") + "};\n" +
      makeTools + "\nexport " + runInPage]
  ]);
  checkLists();
  const spliced = controls.map((c, i) => {
    if (c.page) return true;
    const text = splice(pool, c);
    if (text === null) { fail("source drifted: control \"" + c.name + "\" (" + c.row + ") does not find its text exactly once in WorkerPool.js"); return false; }
    files.set("/pool-" + i + ".js", text);
    return true;
  });
  const server = await serve(files), origin = "http://127.0.0.1:" + server.address().port;
  servers.push(server);

  // Which build runs: the hash of what the server gives out.
  for (const [url, path] of [["/pool.js", paths["/WorkerPool.js"]], ["/lite-worker.js", paths["/lite-worker.js"]]]) {
    const bytes = Buffer.from(await (await fetch(origin + url)).arrayBuffer());
    console.log("served " + createHash("sha256").update(bytes).digest("hex").slice(0, 8) + "  " + path);
  }
  for (const name of BROWSERS) {
    try {
      const browser = await playwright[name].launch({ headless: true, timeout: 30000 });
      const b = { name, browser, count: { rows: { isolated: 0, plain: 0, csp: 0 }, controls: { isolated: 0, plain: 0, csp: 0 }, dead: 0 } };
      b.gone = new Promise((done) => browser.on("disconnected", done));
      browsers.push(b);
    } catch (e) { fail(name + " does not start: " + firstLine(e)); }
  }
  console.log("node " + process.version + browsers.map((b) => ", " + b.name + " " + b.browser.version()).join(""));
  console.log("limits: a row " + ROW_MS / 1000 + " s, a control that must hang " + HANG_MS / 1000 + " s, the run " + RUN_MS / 1000 + " s\n");

  const all = Promise.all(browsers.map((b) => runBrowser(b, origin, spliced, BREAKS[BROWSER_BREAK]))).then(() => "done");
  if (await Promise.race([all, after(RUN_MS, "late")]) === "late") {
    late = true;
    // Read now: the close of the browsers below ends the pages.
    const still = running.size === 0 ? ["no page was running"] : [...running].map((x) => "still running: " + x);
    fail("the run did not end in " + RUN_MS / 1000 + " s; the counts below say what is missing" +
      still.map((x) => "\n       " + x).join("") + "\n       jobs not started: " + browsers.map((b) => b.name + " " + b.notStarted()).join(", "));
  }

  console.log("");
  for (const b of browsers) for (const kind of KINDS) {
    const ran = b.count.rows[kind], held = b.count.controls[kind], ranDue = ROWS_DUE[b.name][kind], heldDue = CONTROLS_DUE[b.name][kind];
    console.log(b.name + " " + kind + ": " + ran + " of " + ranDue + " rows ran, " + held + " of " + heldDue + " controls failed for their reason");
    // With a dead process the counts cannot be right, and the run has no verdict anyway.
    if (b.count.dead === 0 && ran !== ranDue) fail(b.name + " " + kind + ": " + ran + " rows ran, " + ranDue + " are due");
    if (b.count.dead === 0 && held !== heldDue) fail(b.name + " " + kind + ": " + held + " controls held, " + heldDue + " are due");
  }
  if (BROWSER_BREAK) for (const b of browsers) if (b.count.dead === 0) fail("BROWSER_BREAK=" + BROWSER_BREAK + ": no content process died in " + b.name);
}

try { await main(); } catch (e) { fail("the script itself: " + (e && e.stack || e)); }
await Promise.race([Promise.all(browsers.map((b) => b.browser.close().catch(() => {}))), after(10000)]);
for (const server of servers) server.close();
console.log(failures > 0 ? "FAILED: " + failures : dead > 0 ? "NO VERDICT: a content process died under " + dead + " page(s)" : "PASSED: every row held, every control failed for its reason");
process.exit(failures > 0 ? 1 : dead > 0 ? 3 : 0);
