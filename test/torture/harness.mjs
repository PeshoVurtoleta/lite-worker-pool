// test/torture/harness.mjs
//
// Shared scaffolding for the lite-worker-pool torture suite: two injectable
// worker-factory shapes for createWorkerPool(workerFn, { spawn }) --
//
//   - realThreadSpawn: spins an ACTUAL node:worker_threads Worker per pool
//     worker, running the identical per-item body over real ArrayBuffer
//     transfer. This is what proves conservation/ordering/saturation without a
//     browser (the seqlock-of-this-package: transfer across a real OS thread).
//   - syncLoopbackSpawn: a synchronous, iterative in-process worker used by the
//     retention gate so measureOps can wrap one deterministic dispatch hop, and
//     by the T9 controls so a fault can be injected in plain JS.
//
// All scratch a hot loop touches is allocated by the CALLER once, outside the
// loop -- this file only builds factories and stateless helpers.

import { Worker as NodeWorker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { createLeakTracker } from "@zakkster/lite-leak";

const THREAD_ENTRY = fileURLToPath(import.meta.resolve("./thread-entry.mjs"));

// Build the worker body the real thread evaluates. A transform throw is caught
// and reported on the reserved "lwp:err" channel (matching WorkerPool's own
// default body) so the pool can fail the batch closed. `fault` optionally
// corrupts the body the same way a broken pool would, so a control can prove a
// gate is not decorative:
//   "misroute" -- clobbers the job index in slot [0] to a fixed wrong slot,
//                 dropping one output (conservation break).
//   "clobber"  -- overwrites slot [0] with a per-worker completion counter, so
//                 the pool files results in completion order (ordering break).
// `swallow` makes a caught throw report NOTHING (no error, no reply) so the batch
// hangs -- the deliberately-broken worker-error case. `delayMod` (>0) staggers
// the reply by (index % delayMod) ms via setTimeout so workers finish out of order.
export function buildBody(workerFn, opts) {
  const o = opts || {};
  const src = workerFn.toString();
  const fault = o.fault || "";
  const delayMod = o.delayMod | 0;
  const swallow = !!o.swallow;

  let indexLine = "";           // mutate slot [0] before the reply
  if (fault === "misroute") {
    indexLine = "  if ((idx | 0) === " + (o.at | 0) + ") f[0] = " + (o.to | 0) + ";\n";
  } else if (fault === "clobber") {
    indexLine = "  f[0] = (__seq++);\n";
  }

  const onThrow = swallow
    ? "    return;\n"   // swallow: never report, never reply -> the batch hangs
    : "    ctx.post('lwp:err', { message: (e && e.message) || String(e), index: idx });\n    return;\n";

  let replyBody;
  if (delayMod > 0) {
    replyBody =
      "  var val;\n" +
      "  try { val = __fn(f[1]); } catch (e) {\n" + onThrow + "  }\n" +
      "  var d = (idx % " + delayMod + ");\n" +
      indexLine +
      "  setTimeout(function () { f[1] = val; ctx.send(buf); }, d);\n";
  } else {
    replyBody =
      "  try { f[1] = __fn(f[1]); } catch (e) {\n" + onThrow + "  }\n" +
      indexLine +
      "  ctx.send(buf);\n";
  }

  return (
    "var __fn = (" + src + ");\n" +
    "var __seq = 0;\n" +
    "ctx.onRaw(function (buf) {\n" +
    "  var f = new Float64Array(buf);\n" +
    "  var idx = f[0];\n" +
    replyBody +
    "});\n"
  );
}

// A spawn factory that runs each pool worker on a real OS thread. Returns a
// factory closing over the shared body options; the pool calls it per worker.
export function realThreadSpawn(workerFn, opts) {
  const body = buildBody(workerFn, opts);
  const workers = [];
  const factory = function () {
    const worker = new NodeWorker(THREAD_ENTRY, { workerData: { body } });
    workers.push(worker);
    const handlers = new Set();
    const errHandlers = new Set();
    let err = null;
    const emit = (e) => { err = e; errHandlers.forEach((fn) => fn(e)); };
    // A thread crash (uncaught error) and a message-deserialization error both
    // fail the batch closed; a caught transform throw arrives as an "lwp:err"
    // typed message on the same port.
    worker.on("error", (e) => emit(e instanceof Error ? e : new Error(String(e))));
    worker.on("messageerror", (e) => emit(new Error("lite-worker-pool: worker messageerror: " + String(e))));
    worker.on("message", (msg) => {
      if (msg instanceof ArrayBuffer || ArrayBuffer.isView(msg)) {
        handlers.forEach((fn) => fn(msg));
        return;
      }
      if (msg && msg.t === "lwp:err") {
        emit(new Error((msg.d && msg.d.message) || "lite-worker-pool: worker transform threw"));
      }
    });
    return {
      send(buf, transfer) {
        const ab = buf instanceof ArrayBuffer ? buf : (ArrayBuffer.isView(buf) ? buf.buffer : null);
        worker.postMessage(buf, transfer || (ab ? [ab] : []));
      },
      onRaw(fn) { handlers.add(fn); return () => handlers.delete(fn); },
      onError(fn) { errHandlers.add(fn); return () => errHandlers.delete(fn); },
      terminate() { worker.terminate(); },
      err() { return err; },
    };
  };
  factory.workers = workers;
  return factory;
}

// A synchronous, iterative loopback worker. send() stashes the job; a job is only
// executed when the caller pumps it via the returned driver's step(). Because the
// reply is delivered on a later step() rather than reentrantly inside send(), a
// whole map drains iteratively with no stack recursion -- and each step() is one
// deterministic dispatch hop measureOps can wrap. `alloc` makes each hop retain a
// fresh ArrayBuffer (a scratch-reallocation break -> retention gate). `misrouteAt`/
// `misrouteTo` drop an output (conservation break). A transform throw is reported
// on onError unless `swallow` is set, in which case the job neither replies nor
// reports -- the batch hangs (the worker-error control). `clobber` files results
// by a per-worker completion counter instead of by index (ordering break).
export function syncLoopbackSpawn(workerFn, opts) {
  const o = opts || {};
  const driver = { queue: [], lastBuf: null, sink: null };
  if (o.alloc) driver.sink = [];

  const factory = function () {
    const rawHandlers = new Set();
    const errHandlers = new Set();
    const state = { seq: 0 };
    return {
      send(buf) { driver.queue.push({ buf, rawHandlers, errHandlers, state }); },
      onRaw(fn) { rawHandlers.add(fn); return () => rawHandlers.delete(fn); },
      onError(fn) { errHandlers.add(fn); return () => errHandlers.delete(fn); },
      terminate() { rawHandlers.clear(); errHandlers.clear(); },
    };
  };

  // Execute exactly one stashed job -> reply (or error). Returns false if nothing
  // is pending. Reentrancy is impossible: replies fire here, not inside send().
  driver.step = function () {
    const job = driver.queue.shift();
    if (!job) return false;
    const buf = job.buf;
    const f = new Float64Array(buf);
    const idx = f[0];
    let val;
    try {
      val = workerFn(f[1]);
    } catch (e) {
      if (!o.swallow) {
        const err = e instanceof Error ? e : new Error(String(e));
        job.errHandlers.forEach((fn) => fn(err));
      }
      return true; // swallow: no reply, no error -> the batch hangs
    }
    f[1] = val;
    if (o.clobber) f[0] = job.state.seq++;
    if (o.misrouteAt !== undefined && (idx | 0) === (o.misrouteAt | 0)) f[0] = o.misrouteTo | 0;
    if (o.alloc) driver.sink.push(new ArrayBuffer(16)); // retained: reallocation break
    driver.lastBuf = buf;
    job.rawHandlers.forEach((fn) => fn(buf));
    return true;
  };
  driver.factory = factory;
  return driver;
}

// Pump the event loop until pred() is truthy or the deadline passes.
export function waitFor(pred, timeoutMs, label) {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      if (pred()) return resolve();
      if (Date.now() - start > timeoutMs) return reject(new Error(label + ": timed out after " + timeoutMs + "ms"));
      setImmediate(tick);
    };
    tick();
  });
}

// GC entries arrive asynchronously; await a settle tick before reading a tracker
// size or heap figure, or the window is empty and the gate falsely passes.
export function settle(ms) {
  globalThis.gc?.();
  return new Promise((r) => setTimeout(r, ms || 50));
}

// Finalization-authority tracker for the T6 retention soak: a PLAIN lite-leak
// tracker with NO kernels. The owner-cascade / async-retention kernels flag any
// still-tracked object as suspicious -- but the finalization pattern deliberately
// HOLDS each disposed pool (no untrack) across the settle so GC can decide its
// fate, so those kernels would misfire on every held pool. onLeak is likewise
// omitted: it fires on COLLECTION (a pool that was released), the opposite of a
// leak. The authority here is tracker.size() read after a hard settle -- a
// collected pool decrements it, a leaked one does not -- with audit() (no
// kernels) staying 0 and onWarning counting any pre-FR anomaly.
export function makeResidualTracker() {
  const warns = [];
  const tracker = createLeakTracker({
    name: "lite-worker-pool-torture",
    onWarning: (w) => warns.push(w.kind + ":" + w.reason),
  });
  return { tracker, warns };
}

// Held-value contract: the cleanup passed to tracker.track MUST NOT close over
// the tracked target, or finalization is defeated. A shared no-op captures nothing.
export const NOOP_CLEANUP = function () {};

// ---------------------------------------------------------------------------
// Set mode (1.1.0): transports for createWorkerSet. A set-mode transport adds
// onPost(fn(type, data)) -- READY and transform-error messages in -- and
// post(type, data) -- control values out -- to the map-mode surface.
// ---------------------------------------------------------------------------

// The set-mode worker body (mirrors WorkerPool.js buildSetModule), with optional
// faults so a control can prove a gate is not decorative:
//   "crash"   -- the thread exits (process.exit) when the item equals `at`.
//   "hang"    -- busy-loops `ms` milliseconds when the item equals `at`.
//   "reorder" -- holds every EVEN job id's reply until the next job's reply has been
//                sent (replies leave out of order; the set must fail closed).
//   "drop"    -- never replies to the item equal to `at` (a lost job).
export function buildSetBody(workerFn, opts) {
  const o = opts || {};
  const fault = o.fault || "";
  const at = Number(o.at === undefined ? NaN : o.at);
  return (
    "var __fn = (" + workerFn.toString() + ");\n" +
    "var __ctl = new Float64Array(0);\n" +
    "var __held = null;\n" +
    "ctx.on('lwp:ctl', function (d) { __ctl = d instanceof Float64Array ? d : new Float64Array(0); });\n" +
    "ctx.onRaw(function (buf) {\n" +
    "  var f = new Float64Array(buf);\n" +
    (fault === "crash" ? "  if (f[1] === " + at + ") process.exit(3);\n" : "") +
    (fault === "hang" ? "  if (f[1] === " + at + ") { var t0 = Date.now(); while (Date.now() - t0 < " + (o.ms | 0) + ") {} }\n" : "") +
    (fault === "drop" ? "  if (f[1] === " + at + ") return;\n" : "") +
    "  try { f[1] = __fn(f[1], __ctl); f[2] = 0; }\n" +
    "  catch (e) { f[2] = 1; ctx.post('lwp:terr', { message: (e && e.message) || String(e) }); }\n" +
    (fault === "reorder"
      ? "  if (__held === null && (f[0] % 2) === 0) { __held = buf; return; }\n" +
        "  ctx.send(buf);\n  if (__held !== null && __held !== buf) { var h = __held; __held = null; ctx.send(h); }\n"
      : "  ctx.send(buf);\n") +
    "});\n" +
    "ctx.post('lwp:ready', null);\n"
  );
}

// Each set worker on a real OS thread. An unexpected thread exit is a death
// (onError); a terminate() we asked for is not.
export function realThreadSetSpawn(workerFn, opts) {
  const body = buildSetBody(workerFn, opts);
  const workers = [];
  const factory = function () {
    const worker = new NodeWorker(THREAD_ENTRY, { workerData: { body } });
    workers.push(worker);
    const raw = new Set();
    const errs = new Set();
    const posts = new Set();
    let terminating = false;
    const emitErr = (e) => errs.forEach((fn) => fn(e));
    worker.on("error", (e) => emitErr(e instanceof Error ? e : new Error(String(e))));
    worker.on("exit", (code) => { if (!terminating) emitErr(new Error("worker thread exited with code " + code)); });
    worker.on("message", (msg) => {
      if (msg instanceof ArrayBuffer || ArrayBuffer.isView(msg)) { raw.forEach((fn) => fn(msg)); return; }
      if (msg && typeof msg.t === "string") posts.forEach((fn) => fn(msg.t, msg.d));
    });
    return {
      send(buf, transfer) { worker.postMessage(buf, transfer || [buf]); },
      onRaw(fn) { raw.add(fn); return () => raw.delete(fn); },
      onError(fn) { errs.add(fn); return () => errs.delete(fn); },
      onPost(fn) { posts.add(fn); return () => posts.delete(fn); },
      post(type, data) { worker.postMessage({ t: type, d: data }); },
      terminate() { terminating = true; worker.terminate(); },
    };
  };
  factory.workers = workers;
  return factory;
}

// A synchronous, step-driven set-mode loopback. Jobs run only when the caller pumps
// driver.step() (one job) or driver.drain(); READY is delivered on a microtask after
// the transport is built (so the set has wired onPost). driver.die(index) makes that
// worker's transport report a death. `reorder: true` swaps the first two pending
// replies of a worker (the set must fail closed); `drop: value` never replies to it.
export function setLoopbackSpawn(workerFn, opts) {
  const o = opts || {};
  const driver = { queue: [], transports: [], lastBuf: null };
  const factory = function (spec) {
    const raw = new Set();
    const errs = new Set();
    const posts = new Set();
    const tr = { index: spec.index, ctl: new Float64Array(0), dead: false, raw, errs, posts };
    driver.transports[spec.index] = tr;
    queueMicrotask(() => { if (!tr.dead) posts.forEach((fn) => fn("lwp:ready", null)); });
    return {
      send(buf) { driver.queue.push({ buf, tr }); },
      onRaw(fn) { raw.add(fn); return () => raw.delete(fn); },
      onError(fn) { errs.add(fn); return () => errs.delete(fn); },
      onPost(fn) { posts.add(fn); return () => posts.delete(fn); },
      post(type, data) { if (type === "lwp:ctl") tr.ctl = new Float64Array(data); },
      terminate() { tr.dead = true; raw.clear(); errs.clear(); posts.clear(); },
    };
  };
  driver.step = function () {
    let k = 0;
    if (o.reorder && driver.queue.length >= 2 && driver.queue[0].tr === driver.queue[1].tr) k = 1;
    const job = driver.queue.splice(k, 1)[0];
    if (!job) return false;
    if (job.tr.dead) return true;
    const f = new Float64Array(job.buf);
    if (o.drop !== undefined && f[1] === o.drop) return true;
    try { f[1] = workerFn(f[1], job.tr.ctl); f[2] = 0; }
    catch (e) { f[2] = 1; job.tr.posts.forEach((fn) => fn("lwp:terr", { message: (e && e.message) || String(e) })); }
    driver.lastBuf = job.buf;
    job.tr.raw.forEach((fn) => fn(job.buf));
    return true;
  };
  driver.drain = function () { let n = 0; while (driver.step()) n++; return n; };
  driver.die = function (index) {
    const tr = driver.transports[index];
    tr.errs.forEach((fn) => fn(new Error("loopback worker " + index + " died")));
  };
  driver.factory = factory;
  return driver;
}

// ---------------------------------------------------------------------------
// Shared mode of map(): a transport for createWorkerPool on real OS threads.
// ---------------------------------------------------------------------------

// Text put before the pool's own body in worker 0, when the caller wants it late: each
// "lwp:go" is handled `ms` milliseconds after it arrived. When it has been handled, the
// worker says so on "lwt:late", a type of this harness that the pool never sees. `past`
// is true when a later batch had already given out tickets before this one was handled.
// With `stall`, in the 1st, 3rd, 5th ... batch it handles (the first of each pair of S1),
// the worker also holds still after every look at a ticket of its own batch (word 0),
// before it can take it: it waits 1 ms at a time, at most `stall` times, until a later
// batch has given out tickets. In the other batches nothing follows that it could wait
// for. `stale` counts the looks at a ticket of its own batch after which a later batch
// had begun: such a ticket must not be taken.
function lateGoText(ms, stall) {
  return (
    "var __stale = 0, __end = 0, __first = false;\n" +
    (stall > 0
      ? "var __real = globalThis.Atomics, __cell = new Int32Array(new SharedArrayBuffer(4));\n" +
        "var Atomics = Object.create(__real);\n" +      // seen by this worker's text only
        "Atomics.load = function (h, k) {\n" +
        "  var v = __real.load(h, k);\n" +
        "  if (k !== 0 || !__first) return v;\n" +
        "  for (var s = 0; s < " + stall + " && ((v - __end) | 0) < 0 && ((__real.load(h, 0) - __end) | 0) <= 0; s++) {\n" +
        "    __real.wait(__cell, 0, 0, 1);\n" +
        "  }\n" +
        "  if (((v - __end) | 0) < 0 && ((__real.load(h, 0) - __end) | 0) > 0) __stale++;\n" +
        "  return v;\n" +
        "};\n"
      : "") +
    "var __on = ctx.on;\n" +
    "ctx.on = function (type, fn) {\n" +
    "  if (type !== 'lwp:go') return __on(type, fn);\n" +
    "  return __on(type, function (d) {\n" +
    "    var run = function () {\n" +
    "      __end = (d.base + d.n) | 0; __stale = 0; __first = !__first;\n" +
    "      var past = ((globalThis.Atomics.load(d.h, 0) - __end) | 0) > 0;\n" +
    "      fn(d);\n" +
    "      ctx.post('lwt:late', { past: past, stale: __stale });\n" +
    "    };\n" +
    (ms > 0 ? "    setTimeout(run, " + ms + ");\n" : "    run();\n") +
    "  });\n" +
    "};\n"
  );
}

// Each pool worker on a real OS thread that runs the pool's OWN text, spec.body: nothing
// of the algorithm is written here. A transform's throw ("lwp:err") and the end of a
// batch ("lwp:end") reach the pool by onPost only, as the pool's contract says. A thread
// that exits without being asked is a worker error (onError), so a silent death is heard.
// opts (all optional):
//   lateMs  -- worker 0 handles every "lwp:go" this many milliseconds late.
//   stallMs -- worker 0 holds still up to this long between its look at a ticket and
//              taking it (see lateGoText).
//   body    -- (text) => text, to run a deliberately broken body.
// The factory counts: go, raw (raw sends, one per item of a message batch), exits,
// deaths (exits nobody asked for), late, latePast and stale (see lateGoText).
export function sharedThreadSpawn(opts) {
  const o = opts || {};
  const lateMs = o.lateMs | 0;
  const stallMs = o.stallMs | 0;
  const threads = [];
  const factory = function (spec) {
    if (typeof spec.body !== "string") throw new Error("sharedThreadSpawn: this build gives no spec.body");
    const own = o.body ? o.body(spec.body) : spec.body;
    const body = (spec.index === 0 && (lateMs > 0 || stallMs > 0) ? lateGoText(lateMs, stallMs) : "") + own;
    const worker = new NodeWorker(THREAD_ENTRY, { workerData: { body } });
    const raw = new Set();
    const errs = new Set();
    const posts = new Set();
    const emitErr = (e) => errs.forEach((fn) => fn(e));
    const thread = { asked: false, exited: null, stop() { thread.asked = true; worker.terminate(); } };
    thread.exited = new Promise((resolve) => {
      worker.on("exit", (code) => {
        factory.exits++;
        resolve();
        if (thread.asked) return;
        factory.deaths++;
        emitErr(new Error("worker thread exited with code " + code));
      });
    });
    threads.push(thread);
    worker.on("error", (e) => emitErr(e instanceof Error ? e : new Error(String(e))));
    worker.on("messageerror", (e) => emitErr(new Error("worker messageerror: " + String(e))));
    worker.on("message", (msg) => {
      if (msg instanceof ArrayBuffer || ArrayBuffer.isView(msg)) { raw.forEach((fn) => fn(msg)); return; }
      if (!msg || typeof msg.t !== "string") return;
      if (msg.t === "lwt:late") {
        factory.late++;
        if (msg.d.past) factory.latePast++;
        factory.stale += msg.d.stale;
        return;
      }
      posts.forEach((fn) => fn(msg.t, msg.d));
    });
    return {
      runsBody: true,
      send(buf, transfer) { factory.raw++; worker.postMessage(buf, transfer || [buf]); },
      onRaw(fn) { raw.add(fn); return () => raw.delete(fn); },
      onError(fn) { errs.add(fn); return () => errs.delete(fn); },
      post(type, data) { if (type === "lwp:go") factory.go++; worker.postMessage({ t: type, d: data }); },
      onPost(fn) { posts.add(fn); return () => posts.delete(fn); },
      terminate() { thread.stop(); },
    };
  };
  factory.go = 0;
  factory.raw = 0;
  factory.exits = 0;
  factory.deaths = 0;
  factory.late = 0;
  factory.latePast = 0;
  factory.stale = 0;
  // Wait until every thread has exited, at most ms. Resolves with the number still running.
  factory.gone = function (ms) {
    return new Promise((resolve) => {
      const end = () => { clearTimeout(timer); resolve(threads.length - factory.exits); };
      const timer = setTimeout(end, ms);
      Promise.all(threads.map((t) => t.exited)).then(end);
    });
  };
  // Stop every thread directly, also when the pool or its terminate() is broken.
  factory.stop = function (ms) {
    for (const t of threads) t.stop();
    return factory.gone(ms);
  };
  return factory;
}
