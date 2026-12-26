/**
 * @zakkster/lite-worker-pool
 * Zero-GC data-parallel worker pool over @zakkster/lite-worker (v1.1.1).
 *
 * One worker body, bound ONCE, serialized into N workers. `pool.map(items)`
 * saturates every worker with a job queue: each worker pulls the next unassigned
 * index as it finishes, so no worker idles while work remains. Results land BY
 * INDEX -- output order === input order regardless of completion order.
 *
 * The per-item dispatch path is allocation-free: one transferable scratch
 * ArrayBuffer per worker, allocated once at construction, ping-ponged in/out
 * (like lite-worker's frame pool) and a single reused transfer list. `map()`
 * itself allocates a private copy of the items, the results array and one Promise
 * per batch (cold); the loop that feeds items to workers does not.
 *
 * In a shared batch there is no message per item: the workers take item numbers from
 * a counter in shared memory. The items are copied into shared arrays that the pool
 * keeps between batches and that only grow; the results array and the Promise are
 * still made per batch, and one small start message goes to each of min(size, n) workers.
 *
 * The pool logic is transport-agnostic: `opts.spawn` injects a worker factory
 * returning `{ send, onRaw, onError, terminate }` (the raw surface of a lite-worker
 * WorkerHandle), which is what lets it be proven over a real node:worker_threads
 * bridge with no browser. This mirrors lite-worker's frameChannel(transport,...).
 * A factory that runs `spec.body` as its worker may also declare `runsBody: true`
 * and add `post` and `onPost`, the typed channel of the shared-memory mode.
 *
 * @license MIT
 * @copyright Zahary Shinikchiev
 */

import { defineWorker } from "@zakkster/lite-worker";

/** Package version. Kept in three-place sync with package.json and CHANGELOG.md. */
export const VERSION = "1.1.1";

// Scratch layout: two Float64 slots per job -- [0] = job index (round-trips so a
// worker's reply is filed under the right output slot), [1] = the item value in,
// the result value out. 16 bytes is the floor; a larger scratch is allowed but
// the dispatch protocol only touches these two slots.
const SLOT_BYTES = 16;

// Shared counters: two Int32 words, 128 bytes apart so that they share no cache line.
// NEXT is the next ticket, DONE counts the items done. The worker text has the same
// two numbers written out.
//
// The vocabulary and the reference design are Dmitry Vyukov's (bounded MPMC queue):
// https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
// His queue is NOT used here: the counter is a plain atomic ticket counter.
// Accepted limit: a worker late by 2^32 tickets takes this batch for its own.
const COUNTER_BYTES = 256;
const NEXT = 0;
const DONE = 32;

// The first shared arrays have room for at least this many items, if there is memory.
const MIN_CAPACITY = 64;

// Resolve the worker count. Fail closed: a missing/NaN/negative/zero request
// floors to >=1, never 0. Prefers an explicit size, then the host's logical core
// count (navigator.hardwareConcurrency exists on modern Node and in browsers),
// then 1. null is not zero: an absent count is 1, never a silent no-op pool.
function resolveSize(opts) {
  const req = opts.size | 0;
  if (req > 0) return req;
  const nav = globalThis.navigator;
  const hc = (nav && nav.hardwareConcurrency) | 0;
  if (hc > 0) return hc;
  return 1;
}

// The shared-memory half of the worker body: one "lwp:go" message starts a batch,
// then the workers take item numbers from a shared counter. h[0] is the next ticket,
// h[32] counts the items done (its own cache line). Both run on across batches, so a
// ticket is taken by compare-exchange and only while it belongs to this batch: a worker
// that comes late takes nothing. After a throw the thrower itself moves h[0] to the end,
// so the others finish the item they hold and take no more items. The text of the error
// is made in its own try: a value without one must still be reported.
const GO_BODY =
  "ctx.on('lwp:go', function (d) {\n" +
  "  var h = d.h, base = d.base, n = d.n, end = (base + n) | 0, t, i, m;\n" +
  "  var a = d.a, r = d.r;\n" +
  "  for (;;) {\n" +
  "    t = Atomics.load(h, 0);\n" +
  "    i = (t - base) >>> 0;\n" +
  "    if (i >= n) return;\n" +
  "    if (Atomics.compareExchange(h, 0, t, (t + 1) | 0) !== t) continue;\n" +
  "    try { r[i] = __fn(a[i]); }\n" +
  "    catch (e) {\n" +
  "      Atomics.store(h, 0, end);\n" +
  "      try { m = String((e && e.message) || e); } catch (x) { m = 'lite-worker-pool: the thrown value has no text'; }\n" +
  "      ctx.post('lwp:err', { message: m, index: i });\n" +
  "      return;\n" +
  "    }\n" +
  "    if (((Atomics.add(h, 32, 1) + 1) | 0) === end) ctx.post('lwp:end', end);\n" +
  "  }\n" +
  "});\n";

// Build the text every worker runs, given to each spawn factory as `spec.body`. It is
// one text for both modes and needs a `ctx` with onRaw, on, send and post. `workerFn`
// is the per-item transform (item) -> result; it is inlined by source so the
// body closes over nothing (it cannot -- it crosses a thread boundary). The raw handler
// applies the transform to slot [1] and transfers the scratch straight back,
// leaving slot [0] (the job index) untouched so ordering is preserved on the
// main side.
function buildWorkerBody(workerFn) {
  const src = workerFn.toString();
  // Fail closed: a throwing transform must never swallow the item. The throw is
  // caught and reported on the reserved "lwp:err" typed channel (which cannot
  // collide with a valid Float64 result on the raw channel); the buffer is not
  // sent back, and the pool rejects the batch.
  const body =
    "var __fn = (" + src + ");\n" +
    "ctx.onRaw(function (buf) {\n" +
    "  var f = new Float64Array(buf);\n" +
    "  try {\n" +
    "    f[1] = __fn(f[1]);\n" +
    "  } catch (e) {\n" +
    "    ctx.post('lwp:err', { message: (e && e.message) || String(e), index: f[0] });\n" +
    "    return;\n" +
    "  }\n" +
    "  ctx.send(buf);\n" +
    "});\n";
  return body + GO_BODY;
}

// Default worker factory: a real lite-worker over a Blob URL. Used in a browser
// or any host with Worker/Blob/URL. Torture and tests inject `opts.spawn` to run
// the identical pool logic over a real node:worker_threads bridge instead. The body
// is constructed via Function, so defineWorker's .toString() serializer gets the same
// text an injected factory gets. The returned transport adds onError to the raw
// surface: a caught transform throw arrives on the "lwp:err" typed channel, a throw
// that lite-worker itself caught in a typed handler on "error" (a plain { message }),
// a worker load/crash on the handle's onError and on "error"; all are funneled to the
// pool so a failure fails the batch closed rather than hanging it. The pool takes an
// error twice without harm.
function defaultSpawn(spec) {
  // eslint-disable-next-line no-new-func
  const mod = new Function("ctx", spec.body);
  const errHandlers = new Set();
  const postHandlers = new Set();
  const emit = function (err) { errHandlers.forEach(function (fn) { fn(err); }); };
  const handle = defineWorker(mod, {
    name: spec.name + "#" + spec.index,
    onError: function (e) { emit(e instanceof Error ? e : new Error(String(e))); },
  });
  handle.on("lwp:err", function (d) {
    emit(new Error((d && d.message) || "lite-worker-pool: worker transform threw"));
  });
  handle.on("error", function (d) {
    emit(d instanceof Error ? d : new Error((d && d.message) || "lite-worker-pool: worker error"));
  });
  handle.on("lwp:end", function (d) {
    postHandlers.forEach(function (fn) { fn("lwp:end", d); });
  });
  handle.spawn();
  return {
    runsBody: true,
    send: function (buf, transfer) { handle.send(buf, transfer); },
    onRaw: function (fn) { return handle.onRaw(fn); },
    onError: function (fn) { errHandlers.add(fn); return function () { errHandlers.delete(fn); }; },
    post: function (type, data) { handle.post(type, data); },
    onPost: function (fn) { postHandlers.add(fn); return function () { postHandlers.delete(fn); }; },
    terminate: function () { handle.terminate(); },
  };
}

// Known option keys. An unknown key is a misconfiguration, not a silent default:
// fail closed with a did-you-mean hint (Source law).
const KNOWN_OPTS = ["size", "scratchBytes", "name", "spawn", "transport"];

// transport: "shared" is a demand, so the error names what is missing.
function noShare(why) {
  return new Error("lite-worker-pool: transport 'shared' is not possible: " + why);
}

function nearestOpt(key, known) {
  const list = known || KNOWN_OPTS;
  let best = "";
  let bestD = 1e9;
  for (let i = 0; i < list.length; i++) {
    const cand = list[i];
    const d = editDistance(key, cand);
    if (d < bestD) { bestD = d; best = cand; }
  }
  // Only suggest when it is plausibly a typo (<= a third of the key length + 1).
  return bestD <= Math.max(1, (key.length / 3) | 0) + 1 ? best : "";
}

function editDistance(a, b) {
  const m = a.length;
  const n = b.length;
  const prev = new Array(n + 1);
  const cur = new Array(n + 1);
  for (let j = 0; j <= n; j++) prev[j] = j;
  for (let i = 1; i <= m; i++) {
    cur[0] = i;
    for (let j = 1; j <= n; j++) {
      const cost = a.charCodeAt(i - 1) === b.charCodeAt(j - 1) ? 0 : 1;
      let v = prev[j] + 1;
      if (cur[j - 1] + 1 < v) v = cur[j - 1] + 1;
      if (prev[j - 1] + cost < v) v = prev[j - 1] + cost;
      cur[j] = v;
    }
    for (let j = 0; j <= n; j++) prev[j] = cur[j];
  }
  return prev[n];
}

class Pool {
  constructor(workerFn, opts) {
    if (typeof workerFn !== "function") {
      throw new TypeError("lite-worker-pool: createWorkerPool(workerFn) requires a function");
    }
    const o = opts || {};
    for (const k in o) {
      if (KNOWN_OPTS.indexOf(k) === -1) {
        const hint = nearestOpt(k);
        throw new Error(
          "lite-worker-pool: unknown option '" + k + "'" +
          (hint ? " -- did you mean '" + hint + "'?" : "; known: " + KNOWN_OPTS.join(", "))
        );
      }
    }
    this._size = Math.max(1, resolveSize(o));
    const bytes = o.scratchBytes | 0;
    this._scratchBytes = bytes > SLOT_BYTES ? bytes : SLOT_BYTES;
    this._name = typeof o.name === "string" && o.name ? o.name : "lite-worker-pool";
    const spawn = typeof o.spawn === "function" ? o.spawn : defaultSpawn;
    let want = o.transport;
    if (want === undefined) want = "auto";
    if (want !== "auto" && want !== "shared" && want !== "transfer") {
      throw new TypeError("lite-worker-pool: transport must be 'auto', 'shared' or 'transfer'");
    }

    // The counters of the shared mode, taken before the first spawn: a "shared" pool that
    // cannot have them starts no worker. Isolation is asked first, because a page without
    // it has no SharedArrayBuffer either, and isolation is what its author can change.
    this._strict = want === "shared";
    this._transport = "transfer";          // until every worker is known to do more
    this._h = null;                        // the two counters; null in a "transfer" pool
    let why = "";                          // the first condition that is missing
    if (want !== "transfer") {
      if (typeof crossOriginIsolated === "boolean" && !crossOriginIsolated) {
        why = "the page is not cross-origin isolated";
      } else if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined") {
        why = "this host has no SharedArrayBuffer or no Atomics";
      } else {
        try { this._h = new Int32Array(new SharedArrayBuffer(COUNTER_BYTES)); }
        catch (e) { why = "the shared counters could not be allocated"; }
      }
    }
    if (this._strict && this._h === null) throw noShare(why);
    const body = buildWorkerBody(workerFn);

    this._disposed = false;
    this._poison = null;   // set to the Error that killed a batch; poisons future map()s

    // The shared memory. Kept between batches; the counters are never reset, and each
    // batch owns the tickets from _base up to _end. All of them are int32 and wrap.
    this._a = null;      // items
    this._r = null;      // results, in the same buffer
    this._cap = 0;       // items that fit
    this._base = 0;
    this._end = 0;

    // Per-batch state. Set by map() once nothing can refuse the batch any more. While a
    // shared batch is live its numbers are in the counters; _freeze() writes them here.
    this._shared = false;  // the mode of the batch, not of the pool
    this._items = null;    // message batch only
    this._results = null;
    this._total = 0;
    this._next = 0;      // next unassigned item index
    this._done = 0;      // replies filed
    this._active = 0;    // jobs currently in flight
    this._busy = false;
    this._resolve = null;
    this._reject = null;

    // Reused single-slot transfer list -- postMessage reads it synchronously, so
    // sharing one instance across every send() allocates nothing on the hot path.
    this._t1 = [null];

    // Build workers. Each owns one scratch buffer for the life of the pool; the
    // buffer ping-pongs main<->worker via transfer and always comes to rest back
    // at its worker, so the buffer count is conserved at exactly `size`.
    this._workers = [];
    try {
      for (let i = 0; i < this._size; i++) {
        const scratch = new ArrayBuffer(this._scratchBytes);
        const view = new Float64Array(scratch);   // can throw; no worker exists yet
        const transport = spawn({
          workerFn: workerFn,
          index: i,
          name: this._name,
          scratchBytes: this._scratchBytes,
          body: body,
        });
        const w = {
          transport: transport,
          scratch: scratch,               // owned buffer when idle; null when in flight
          view: view,
          jobs: 0,                         // jobs completed over messages (saturation proof)
          off: null,
          offError: null,
          offPost: null,
        };
        this._workers.push(w);             // before subscribing, so dispose() finds it
        const self = this;
        // Nobody else would hear of a throw in here (a send that failed, a reply that
        // cannot be read).
        w.off = transport.onRaw(function (buf) {
          try { self._onResult(w, buf); } catch (e) { self._onWorkerError(e); }
        });
        // onError is part of the PoolWorker contract; guard so an older injected
        // factory that omits it does not crash construction (it just cannot report
        // worker deaths, which is the injector's responsibility).
        if (typeof transport.onError === "function") {
          w.offError = transport.onError(function (err) { self._onWorkerError(err); });
        }
        // In a "transfer" pool too, and without post(): a transport may report a
        // transform's throw here only.
        const channel = transport.runsBody === true && typeof transport.onPost === "function";
        if (channel) w.offPost = transport.onPost(function (type, d) {
          try { self._onPost(type, d); } catch (e) { self._onWorkerError(e); }
        });
        if (why === "" && !(channel && typeof transport.post === "function")) {
          why = "the transport of worker " + i + " has no " +
            (channel ? "post()" : transport.runsBody !== true ? "runsBody: true" : "onPost()");
        }
      }
      // Decided once, for the life of the pool.
      if (this._h !== null && why === "") this._transport = "shared";
      else if (this._strict) throw noShare(why);
      else this._h = null;
    } catch (e) {                          // leave no worker running
      this.dispose();
      throw e;
    }
  }

  get size() { return this._size; }

  // What the pool was built with: "shared" | "transfer".
  get transport() { return this._transport; }

  // Dispatch every item across the pool, filling results BY INDEX. Resolves with
  // an array the length of `items`, in input order, regardless of the order
  // workers finish. One batch at a time. The items are copied before the first send or
  // post. A pool with shared memory runs a batch over it; if there is no memory for that
  // batch, "auto" runs it over messages and "shared" rejects it.
  map(items) {
    if (this._disposed) return Promise.reject(this._closedError());
    if (this._poison) return Promise.reject(this._closedError());
    if (this._busy) {
      return Promise.reject(new Error("lite-worker-pool: map() already in progress; await it first"));
    }
    // Uniform surface: bad input rejects (like the disposed/busy paths), it never
    // throws. That holds for a bad length and for whatever a getter, a valueOf or
    // an allocation throws. Those can also call map() or dispose(): so busy is set
    // first, and every way out before the batch is live clears it. A batch is live
    // once _resolve is set. Cold: runs once per map().
    this._busy = true;
    let n = 0;
    let own = null;
    let results = null;
    let shared = false;
    try {
      n = items == null ? undefined : items.length;    // read once
      if (this._disposed) return this._refuse(this._closedError());
      if (typeof n !== "number" || !Number.isInteger(n) || n < 0) {
        return this._refuse(new TypeError("lite-worker-pool: map(items) requires an array-like with a non-negative integer length"));
      }
      results = new Array(n);
      if (n > 0) {
        shared = this._transport === "shared" && this._grow(n);
        if (!shared && this._strict) {
          return this._refuse(new Error("lite-worker-pool: transport 'shared': no shared memory for a batch of " + n + " items"));
        }
      }
      own = shared ? this._a : new Float64Array(n);
      for (let i = 0; i < n; i++) own[i] = items[i];
    } catch (e) {
      return this._refuse(e);
    }
    if (this._disposed || this._poison) {              // changed during the copy
      return this._refuse(this._closedError());
    }
    if (n === 0) {
      this._busy = false;
      return Promise.resolve(results);
    }

    this._results = results;
    this._total = n;
    this._next = 0;
    this._done = 0;
    this._active = 0;
    this._shared = shared;
    let go = null;
    if (shared) {
      // Not before this point: if a refused batch moved _end, NEXT would stay behind it
      // and the next batch would never end.
      const base = this._end;
      this._base = base;
      this._end = (base + n) | 0;
      go = { h: this._h, a: this._a, r: this._r, base: base, n: n };
    } else {
      this._items = own;
    }

    const self = this;
    return new Promise(function (resolve, reject) {
      self._resolve = resolve;
      self._reject = reject;
      // Seed: give each worker its first job. The pump keeps them fed thereafter.
      // In a shared batch: tell min(size, n) workers to start; they feed themselves.
      // A send or a post can reply, report an error or throw at once, so look each
      // time whether this batch is still the live one.
      const workers = self._workers;
      try {
        for (let i = 0; self._resolve === resolve && i < workers.length && (shared ? i : self._next) < n; i++) {
          if (shared) workers[i].transport.post("lwp:go", go);
          else self._dispatch(workers[i]);
        }
      } catch (err) { self._onWorkerError(err); }
    });
  }

  // Why this pool takes no more batches.
  _closedError() {
    if (this._disposed) return new Error("lite-worker-pool: pool disposed");
    return new Error("lite-worker-pool: pool poisoned by a worker error (" + this._poison.message + "); dispose and recreate");
  }

  // map() gives up before the batch is live; nothing was sent.
  _refuse(e) {
    this._busy = false; return Promise.reject(e);
  }

  // Make room for n items in the shared arrays. false: no memory, the old arrays stay.
  // Asks for more than n first, so that slowly growing batches do not allocate each time.
  _grow(n) {
    if (n > this._cap) {
      let cap = Math.max(n, 2 * this._cap, MIN_CAPACITY);
      for (;;) {
        try {
          const buf = new SharedArrayBuffer(2 * cap * Float64Array.BYTES_PER_ELEMENT);
          const a = new Float64Array(buf, 0, cap);
          const r = new Float64Array(buf, cap * Float64Array.BYTES_PER_ELEMENT, cap);
          this._a = a;
          this._r = r;
          this._cap = cap;
          return true;
        } catch (e) {
          if (cap === n) return false;
          cap = n;
        }
      }
    }
    return true;
  }

  // --- hot path: per-item dispatch (allocation-free) -----------------------

  // Assign the next unassigned item to worker `w` using w's owned scratch buffer,
  // then transfer it. Writes the index + value into the two reused slots and
  // sends via the reused transfer list -- no allocation.
  _dispatch(w) {
    const idx = this._next++;
    const view = w.view;
    view[0] = idx;
    view[1] = this._items[idx];
    this._active++;
    const buf = w.scratch;
    w.scratch = null;                    // in flight; ownership transferred away
    const t1 = this._t1;
    t1[0] = buf;
    w.transport.send(buf, t1);
    t1[0] = null;
  }

  // A worker returned a filled scratch buffer. File the result under its own
  // index (order-independent), account the job, then either feed the worker the
  // next item or park the buffer with it as idle. A transfer mints a fresh
  // ArrayBuffer identity per hop, so the view is rebuilt here (transient, GC'd --
  // this is the ring's only per-hop cost, same as lite-worker's frame pool); the
  // buffer's byte length never changes.
  _onResult(w, buf) {
    if (this._disposed || !this._busy) return;
    const view = new Float64Array(buf);
    const idx = view[0] | 0;
    this._results[idx] = view[1];
    w.jobs++;
    this._active--;
    this._done++;
    w.scratch = buf;                     // re-owned
    w.view = view;
    if (this._next < this._total) {
      this._dispatch(w);
    }
    if (this._done === this._total) this._finish();
  }

  // Under a synchronous transport the outer _onResult frames get here again after
  // the batch has settled.
  _finish() {
    if (this._resolve === null) return;
    const resolve = this._resolve;
    const results = this._results;
    this._busy = false;
    this._items = null;
    this._results = null;
    this._resolve = null;
    this._reject = null;
    resolve(results);
  }

  // Shared batch: is every item done? This atomic load also makes the plain writes to
  // the results visible, so it comes before every read of them.
  _landed() {
    return Atomics.load(this._h, DONE) === this._end;
  }

  // The shared batch ends here, however it ends: stop the workers and take the last
  // numbers out of the counters, for stats().
  _freeze() {
    Atomics.store(this._h, NEXT, this._end);   // the workers take no more items
    this._done = (Atomics.load(this._h, DONE) - this._base) >>> 0;
    this._active = 0;
    this._next = this._total;
  }

  // Only after _landed(). Must not throw: it also runs inside _onWorkerError.
  _finishShared() {
    const r = this._r;
    const results = this._results;
    const n = this._total;
    for (let i = 0; i < n; i++) results[i] = r[i];
    results.length = n;                  // a stray raw reply may have written past the end
    this._freeze();
    this._finish();
  }

  // A worker died, its transform threw or a send or post to it threw. Fail closed: a thrown
  // transform is deterministic, so reassigning the item is pointless -- reject the whole batch
  // with the underlying error and poison the pool (its scratch buffer went down
  // with the worker; reuse is unsafe until dispose). Clears batch state like
  // _finish so dispose() can run cleanly. Errors outside a live batch are recorded
  // as poison but have no batch to reject. A shared batch whose items are all done
  // has nothing to lose: it resolves, and the pool is poisoned all the same.
  _onWorkerError(err) {
    if (this._disposed) return;
    let e;
    try {
      e = err instanceof Error ? err : new Error(String(err));
      void ("" + e.message);             // _closedError() needs it as text
    } catch (noText) {
      e = new Error("lite-worker-pool: worker error without a readable message");
    }
    if (!this._poison) this._poison = e;
    if (this._resolve === null) return;
    if (this._shared && this._landed()) { this._finishShared(); return; }
    if (this._shared) this._freeze();
    const reject = this._reject;
    this._busy = false;
    this._items = null;
    this._results = null;
    this._resolve = null;
    this._reject = null;
    reject(e);
  }

  // A typed message from a worker that runs spec.body. A transform's throw is a worker
  // error like any other, also when the same one arrives by onError. "lwp:end" counts
  // only for the live shared batch, with its own end value and with every item done.
  _onPost(type, d) {
    if (type === "lwp:err") {
      this._onWorkerError(new Error((d && d.message) || "lite-worker-pool: worker transform threw"));
      return;
    }
    if (type !== "lwp:end" || this._disposed || this._resolve === null) return;
    const end = d;
    if (!this._shared || end !== this._end || !this._landed()) return;
    this._finishShared();
  }

  // --- cold surface --------------------------------------------------------

  stats() {
    if (this._shared && this._resolve !== null) {
      // DONE first: the other order could count an item as done but not as taken.
      const base = this._base;
      const done = (Atomics.load(this._h, DONE) - base) >>> 0;
      const taken = (Atomics.load(this._h, NEXT) - base) >>> 0;
      return { size: this._size, queued: this._total - taken, active: taken - done, done: done };
    }
    return {
      size: this._size,
      queued: this._busy ? this._total - this._next : 0,
      active: this._active,
      done: this._done,
    };
  }

  // Idempotent full teardown: terminate every worker, drop handlers and the shared
  // memory, reject any in-flight batch. A second call is a no-op and never throws.
  dispose() {
    if (this._disposed) return;
    this._disposed = true;
    const workers = this._workers;
    for (let i = 0; i < workers.length; i++) {
      const w = workers[i];
      if (w.off) { try { w.off(); } catch (e) { /* detach is best-effort */ } }
      if (w.offError) { try { w.offError(); } catch (e) { /* detach is best-effort */ } }
      if (w.offPost) { try { w.offPost(); } catch (e) { /* detach is best-effort */ } }
      try { w.transport.terminate(); } catch (e) { /* teardown never throws */ }
    }
    this._workers.length = 0;
    // After the loop: a terminate() may call stats(), which reads the counters.
    if (this._shared && this._resolve !== null) this._freeze();
    this._h = null;
    this._a = null;
    this._r = null;
    this._cap = 0;
    if (this._busy && this._reject) {
      const reject = this._reject;
      this._busy = false;
      this._items = null;
      this._results = null;
      this._resolve = null;
      this._reject = null;
      reject(new Error("lite-worker-pool: pool disposed mid-batch"));
    }
  }
}

/**
 * Create a data-parallel worker pool. `workerFn` is the per-item transform,
 * `(item) => result`; it is serialized ONCE into every worker (it cannot close
 * over anything -- it crosses a thread boundary). There is no per-map worker fn.
 *
 * @param {(item: number) => number} workerFn self-contained per-item transform
 * @param {{ size?: number, scratchBytes?: number, name?: string, spawn?: Function,
 *   transport?: "auto" | "shared" | "transfer" }} [opts]
 * @returns {Pool}
 */
export function createWorkerPool(workerFn, opts) {
  return new Pool(workerFn, opts || {});
}

// ===========================================================================
// WorkerSet (1.1.0) -- the service-shaped mode (research/worker-set.md, E1-E11)
// ===========================================================================
//
// map() above is a BATCH: workers pull, one failure poisons the pool. A WorkerSet
// is a SERVICE: the caller (a load balancer such as @zakkster/lite-pick, or anyone)
// chooses the worker; each worker runs up to `slots` jobs at once (measured: two
// hide the main-thread round trip) with a capped FIFO queue behind them; a
// transform throw fails ONE job; a dead worker fails ITS jobs and goes DOWN while
// the others keep serving; respawn(i) restarts one worker in the same slot. The two
// modes never share a queue (a shared work-stealing queue and targeted dispatch
// exclude each other -- the Akka BalancingPool / ConsistentHashingPool split).
//
// Allocation: every table is preallocated at construction (job ids index flat typed
// arrays; per-worker rings are slices of shared arrays). post() + onSettle keep nothing
// per job; over a real transport each reply needs one new view. submit() adds a Promise.
// Node's own MessagePort allocates 363 B (Node 26) to 479 B (Node 22) per job on the main
// thread (research/worker-set.md section 2) -- the transport's, disclosed, not ours.

/** Worker states. A worker is only eligible for work while READY. */
export const WORKER_STATE = Object.freeze({ STARTING: 0, READY: 1, DOWN: 2 });

const ST_STARTING = 0;
const ST_READY = 1;
const ST_DOWN = 2;

// Job kinds and job states (per job id).
const K_FREE = 0;
const K_POST = 1;
const K_SUBMIT = 2;
const J_NONE = 0;
const J_QUEUED = 1;
const J_EXEC = 2;
const J_DISCARD = 3;   // executing, but already settled (aborted): its late reply is dropped

// Set-mode scratch: [0] job id, [1] value in / result out, [2] transform-error flag.
const SET_SCRATCH_BYTES = 24;
const MAX_SLOTS = 8;
const MAX_QUEUE = 65536;
const SET_OPTS = ["size", "slots", "queue", "name", "spawn", "onSettle", "now"];

function lwpError(Ctor, code, msg, cause) {
  const e = new Ctor("lite-worker-pool: " + msg);
  e.code = code;
  if (cause !== undefined) e.cause = cause;
  return e;
}

// A user callback (onSettle) must never be able to strand other jobs mid-loop: it
// runs last, guarded, and a throw is re-raised asynchronously (loud, not swallowed).
function raiseLater(e) {
  if (typeof globalThis.reportError === "function") globalThis.reportError(e);
  else queueMicrotask(function () { throw e; });
}

// The set-mode worker body. Differs from map()'s in three ways: it says READY once
// loaded; a transform throw returns the buffer FLAGGED (the job fails, the worker
// and its buffer stay); and the transform receives the per-worker control values
// as its second argument (set via WorkerSet.control).
function buildSetModule(workerFn) {
  const src = workerFn.toString();
  const body =
    "var __fn = (" + src + ");\n" +
    "var __ctl = new Float64Array(0);\n" +
    "ctx.on('lwp:ctl', function (d) { __ctl = d instanceof Float64Array ? d : new Float64Array(0); });\n" +
    "ctx.onRaw(function (buf) {\n" +
    "  var f = new Float64Array(buf);\n" +
    "  try {\n" +
    "    f[1] = __fn(f[1], __ctl);\n" +
    "    f[2] = 0;\n" +
    "  } catch (e) {\n" +
    "    f[2] = 1;\n" +
    "    ctx.post('lwp:terr', { message: (e && e.message) || String(e) });\n" +
    "  }\n" +
    "  ctx.send(buf);\n" +
    "});\n" +
    "ctx.post('lwp:ready', null);\n";
  // eslint-disable-next-line no-new-func
  return new Function("ctx", body);
}

// Default set-mode transport: a real lite-worker over a Blob URL, adding the typed
// channel the set needs -- onPost (READY + transform-error messages in) and post
// (control values out). Injected transports (tests: node:worker_threads) implement
// the same six members.
function defaultSetSpawn(spec) {
  const mod = buildSetModule(spec.workerFn);
  const errHandlers = new Set();
  const postHandlers = new Set();
  const emitErr = function (err) { errHandlers.forEach(function (fn) { fn(err); }); };
  const emitPost = function (type, data) { postHandlers.forEach(function (fn) { fn(type, data); }); };
  const handle = defineWorker(mod, {
    name: spec.name + "#" + spec.index,
    onError: function (e) { emitErr(e instanceof Error ? e : new Error(String(e))); },
  });
  handle.on("lwp:ready", function () { emitPost("lwp:ready", null); });
  handle.on("lwp:terr", function (d) { emitPost("lwp:terr", d); });
  handle.spawn();
  return {
    send: function (buf, transfer) { handle.send(buf, transfer); },
    onRaw: function (fn) { return handle.onRaw(fn); },
    onError: function (fn) { errHandlers.add(fn); return function () { errHandlers.delete(fn); }; },
    onPost: function (fn) { postHandlers.add(fn); return function () { postHandlers.delete(fn); }; },
    post: function (type, data) { handle.post(type, data); },
    terminate: function () { handle.terminate(); },
  };
}

function defaultNow() {
  const p = globalThis.performance;
  return p && typeof p.now === "function" ? p.now() : Date.now();
}

class WorkerSet {
  constructor(workerFn, opts) {
    if (typeof workerFn !== "function") {
      throw lwpError(TypeError, "LWP_ARGUMENT", "createWorkerSet(workerFn) requires a function");
    }
    const o = opts || {};
    for (const k in o) {
      if (SET_OPTS.indexOf(k) === -1) {
        const hint = nearestOpt(k, SET_OPTS);
        throw lwpError(Error, "LWP_OPTION",
          "unknown option '" + k + "'" + (hint ? " -- did you mean '" + hint + "'?" : "; known: " + SET_OPTS.join(", ")));
      }
    }
    const slots = o.slots === undefined ? 2 : o.slots;
    if (typeof slots !== "number" || !Number.isInteger(slots) || slots < 1 || slots > MAX_SLOTS) {
      throw lwpError(RangeError, "LWP_OPTION", "slots must be an integer in [1, " + MAX_SLOTS + "], got " + String(slots));
    }
    const queue = o.queue === undefined ? 32 : o.queue;
    if (typeof queue !== "number" || !Number.isInteger(queue) || queue < 0 || queue > MAX_QUEUE) {
      throw lwpError(RangeError, "LWP_OPTION", "queue must be an integer in [0, " + MAX_QUEUE + "], got " + String(queue));
    }
    if (o.onSettle !== undefined && typeof o.onSettle !== "function") {
      throw lwpError(TypeError, "LWP_OPTION", "onSettle must be a function");
    }
    if (o.now !== undefined && typeof o.now !== "function") {
      throw lwpError(TypeError, "LWP_OPTION", "now must be a function");
    }
    if (o.spawn !== undefined && typeof o.spawn !== "function") {
      throw lwpError(TypeError, "LWP_OPTION", "spawn must be a function");
    }

    const n = Math.max(1, resolveSize(o));
    this._size = n;
    this._slots = slots;
    this._queue = queue;
    this._name = typeof o.name === "string" && o.name ? o.name : "lite-worker-set";
    this._spawn = o.spawn || defaultSetSpawn;
    this._workerFn = workerFn;
    this._onSettle = o.onSettle || null;
    this._now = o.now || defaultNow;
    this._disposed = false;
    this._t1 = [null];   // reused transfer list (postMessage reads it synchronously)

    // ---- job tables (job id = index) -------------------------------------
    const cap = n * (slots + queue);
    this._jobCap = cap;
    this._jKind = new Uint8Array(cap);
    this._jState = new Uint8Array(cap);
    this._jWorker = new Int32Array(cap);
    this._jSlot = new Int32Array(cap);
    this._jValue = new Float64Array(cap);
    this._jTag = new Float64Array(cap);
    this._jSent = new Float64Array(cap);
    this._jRes = new Array(cap).fill(null);
    this._jRej = new Array(cap).fill(null);
    this._jSig = new Array(cap).fill(null);
    this._jAbort = new Array(cap).fill(null);
    this._free = new Int32Array(cap);
    for (let j = 0; j < cap; j++) this._free[j] = cap - 1 - j;
    this._freeTop = cap;

    // ---- per-worker state ------------------------------------------------
    this._state = new Uint8Array(n);
    this._gen = new Uint32Array(n);
    this._exec = new Int32Array(n);            // jobs in flight (incl. discarded ones)
    this._execHead = new Int32Array(n);        // FIFO of in-flight job ids: ring slice [i*slots, +slots)
    this._execRing = new Int32Array(n * slots);
    this._qHead = new Int32Array(n);           // FIFO of queued job ids: ring slice [i*queue, +queue)
    this._qCount = new Int32Array(n);
    this._qRing = new Int32Array(n * queue);
    this._slotBuf = new Array(n * slots).fill(null);   // owned buffer per slot; null while in flight
    this._slotView = new Array(n * slots).fill(null);
    this._freeSlots = new Int32Array(n * slots);       // stack slice [i*slots, +freeCount)
    this._freeCount = new Int32Array(n);
    this._done = new Float64Array(n);
    this._failed = new Float64Array(n);
    this._t = new Array(n).fill(null);
    this._offRaw = new Array(n).fill(null);
    this._offErr = new Array(n).fill(null);
    this._offPost = new Array(n).fill(null);
    this._terr = new Array(n).fill(null);      // the transform message that precedes a flagged buffer
    this._ctl = new Array(n).fill(null);
    this._wRes = new Array(n).fill(null);      // respawn(i) waiter
    this._wRej = new Array(n).fill(null);
    this._readyWaiters = [];

    for (let i = 0; i < n; i++) this._state[i] = ST_DOWN;
    try {
      for (let i = 0; i < n; i++) this._start(i);
    } catch (e) {
      this.dispose();                                 // fail closed: no half-built set keeps threads alive
      throw e;
    }
  }

  get size() { return this._size; }
  get slots() { return this._slots; }
  get queue() { return this._queue; }

  // --- cold: worker lifecycle ---------------------------------------------

  _start(i) {
    const gen = ++this._gen[i];
    const slots = this._slots;
    const b = i * slots;
    for (let s = 0; s < slots; s++) {
      const buf = new ArrayBuffer(SET_SCRATCH_BYTES);
      this._slotBuf[b + s] = buf;
      this._slotView[b + s] = new Float64Array(buf);
      this._freeSlots[b + s] = s;
    }
    this._freeCount[i] = slots;
    this._exec[i] = 0;
    this._execHead[i] = 0;
    this._qHead[i] = 0;
    this._qCount[i] = 0;
    this._terr[i] = null;
    this._state[i] = ST_STARTING;

    const t = this._spawn({
      workerFn: this._workerFn, index: i, name: this._name,
      scratchBytes: SET_SCRATCH_BYTES, mode: "set",
    });
    if (!t || typeof t.send !== "function" || typeof t.onRaw !== "function" ||
        typeof t.onPost !== "function" || typeof t.terminate !== "function") {
      this._state[i] = ST_DOWN;
      throw lwpError(TypeError, "LWP_TRANSPORT",
        "a set-mode transport needs send(), onRaw(), onPost() and terminate() (onError() and post() recommended)");
    }
    this._t[i] = t;
    const self = this;
    this._offRaw[i] = t.onRaw(function (buf) { self._onReply(i, gen, buf); });
    this._offPost[i] = t.onPost(function (type, data) { self._onPost(i, gen, type, data); });
    this._offErr[i] = typeof t.onError === "function"
      ? t.onError(function (err) { self._onDeath(i, gen, err); })
      : null;
    if (this._ctl[i] !== null && typeof t.post === "function") t.post("lwp:ctl", this._ctl[i]);
  }

  _onPost(i, gen, type, data) {
    if (this._disposed || gen !== this._gen[i]) return;
    if (type === "lwp:ready") {
      if (this._state[i] !== ST_STARTING) return;
      this._state[i] = ST_READY;
      const res = this._wRes[i];
      this._wRes[i] = null;
      this._wRej[i] = null;
      if (res !== null) res();
      this._checkReady();
    } else if (type === "lwp:terr") {
      this._terr[i] = (data && data.message) || "worker transform threw";
    }
  }

  _onDeath(i, gen, err) {
    if (this._disposed || gen !== this._gen[i] || this._state[i] === ST_DOWN) return;
    this._down(i, "LWP_WORKER_DOWN", err instanceof Error ? err : new Error(String(err)));
  }

  // Take worker i DOWN: detach + terminate its transport, fail every job it holds,
  // reject a pending respawn. Bookkeeping completes BEFORE any user callback runs.
  _down(i, code, cause) {
    this._state[i] = ST_DOWN;
    this._gen[i]++;                                   // late messages from the old transport are ignored
    this._detach(i);
    const slots = this._slots;
    const queue = this._queue;
    const failed = [];                                // cold path: collect, then settle
    const eb = i * slots;
    for (let k = 0; k < this._exec[i]; k++) failed.push(this._execRing[eb + ((this._execHead[i] + k) % slots)]);
    const qb = i * queue;
    for (let k = 0; k < this._qCount[i]; k++) failed.push(this._qRing[qb + ((this._qHead[i] + k) % queue)]);
    this._exec[i] = 0;
    this._qCount[i] = 0;
    this._freeCount[i] = 0;                           // in-flight buffers died with the worker
    for (let s = 0; s < slots; s++) { this._slotBuf[eb + s] = null; this._slotView[eb + s] = null; }
    const rej = this._wRej[i];
    this._wRes[i] = null;
    this._wRej[i] = null;
    const msg = code === "LWP_DISPOSED" ? "worker set disposed" : "worker " + i + " is down";
    for (let k = 0; k < failed.length; k++) {
      const id = failed[k];
      if (this._jState[id] === J_DISCARD) { this._release(id); continue; }
      this._failJob(id, code, msg, cause);
    }
    if (rej !== null) rej(lwpError(Error, code, msg + " before it was ready", cause));
    this._checkReady();
  }

  _detach(i) {
    const offs = [this._offRaw, this._offPost, this._offErr];
    for (let k = 0; k < 3; k++) {
      const off = offs[k][i];
      offs[k][i] = null;
      if (off) { try { off(); } catch (e) { /* detach is best-effort */ } }
    }
    const t = this._t[i];
    this._t[i] = null;
    if (t) { try { t.terminate(); } catch (e) { /* teardown never throws */ } }
  }

  _checkReady() {
    const w = this._readyWaiters;
    if (w.length === 0) return;
    let allReady = true;
    let anyDown = false;
    for (let i = 0; i < this._size; i++) {
      if (this._state[i] !== ST_READY) allReady = false;
      if (this._state[i] === ST_DOWN) anyDown = true;
    }
    if (!allReady && !anyDown) return;
    this._readyWaiters = [];
    for (let k = 0; k < w.length; k++) {
      if (allReady) w[k].res();
      else w[k].rej(lwpError(Error, "LWP_WORKER_DOWN", "a worker went down before the set was ready"));
    }
  }

  // --- hot: admission, dispatch, reply --------------------------------------

  // 0 when accepted, else the rejection code. Validation of i / value is done by the caller.
  _admitCode(i) {
    const st = this._state[i];
    if (st !== ST_READY) return st === ST_STARTING ? "LWP_NOT_READY" : "LWP_WORKER_DOWN";
    if (this._exec[i] < this._slots || this._qCount[i] < this._queue) return 0;
    return "LWP_QUEUE_FULL";
  }

  _alloc(i, kind, value) {
    const id = this._free[--this._freeTop];
    this._jKind[id] = kind;
    this._jWorker[id] = i;
    this._jValue[id] = value;
    return id;
  }

  _admit(i, id) {
    if (this._exec[i] < this._slots) {
      this._send(i, id);
    } else {
      const q = this._queue;
      this._qRing[i * q + ((this._qHead[i] + this._qCount[i]) % q)] = id;
      this._qCount[i]++;
      this._jState[id] = J_QUEUED;
    }
  }

  _send(i, id) {
    const slots = this._slots;
    const b = i * slots;
    const s = this._freeSlots[b + (--this._freeCount[i])];
    const buf = this._slotBuf[b + s];
    const view = this._slotView[b + s];
    view[0] = id;
    view[1] = this._jValue[id];
    view[2] = 0;
    this._slotBuf[b + s] = null;                       // in flight
    this._jSlot[id] = s;
    this._jState[id] = J_EXEC;
    this._jSent[id] = this._now();
    this._execRing[b + ((this._execHead[i] + this._exec[i]) % slots)] = id;
    this._exec[i]++;
    const t1 = this._t1;
    t1[0] = buf;
    this._t[i].send(buf, t1);
    t1[0] = null;
  }

  _onReply(i, gen, buf) {
    if (this._disposed || gen !== this._gen[i]) return;
    const slots = this._slots;
    const b = i * slots;
    // Find the slot: over an in-process loopback the same buffer object comes back
    // (reuse its view, 0 B); over a real transfer a new ArrayBuffer object arrives
    // and needs a new view (part of the measured, disclosed transport cost).
    let s = -1;
    let view = null;
    for (let k = 0; k < slots; k++) {
      const v = this._slotView[b + k];
      if (this._slotBuf[b + k] === null && v !== null && v.buffer === buf) { s = k; view = v; break; }
    }
    if (view === null) view = new Float64Array(buf);
    const id = view[0];
    const head = this._execRing[b + this._execHead[i]];
    // Per-worker FIFO is the contract (E8): the reply must be for the OLDEST job in
    // flight on this worker. Anything else is a protocol violation -> fail closed.
    if (this._exec[i] === 0 || id !== head || (s >= 0 && this._jSlot[id] !== s)) {
      this._down(i, "LWP_WORKER_DOWN", lwpError(Error, "LWP_PROTOCOL", "worker " + i + " replied out of order"));
      return;
    }
    if (s < 0) { s = this._jSlot[id]; this._slotView[b + s] = view; }
    const result = view[1];
    const failed = view[2] !== 0;
    this._execHead[i] = (this._execHead[i] + 1) % slots;
    this._exec[i]--;
    this._slotBuf[b + s] = buf;                        // re-owned
    this._freeSlots[b + (this._freeCount[i]++)] = s;

    // Feed the worker from its queue before running any user callback.
    const q = this._queue;
    while (this._exec[i] < slots && this._qCount[i] > 0) {
      const next = this._qRing[i * q + this._qHead[i]];
      this._qHead[i] = (this._qHead[i] + 1) % q;
      this._qCount[i]--;
      this._send(i, next);
    }

    if (this._jState[id] === J_DISCARD) { this._release(id); return; }
    if (failed) {
      const msg = this._terr[i] || "worker transform threw";
      this._terr[i] = null;
      this._failJob(id, "LWP_TRANSFORM", msg, undefined);
    } else {
      this._done[i]++;
      this._okJob(id, result);
    }
  }

  _release(id) {
    this._jKind[id] = K_FREE;
    this._jState[id] = J_NONE;
    this._jRes[id] = null;
    this._jRej[id] = null;
    const sig = this._jSig[id];
    if (sig !== null) {
      sig.removeEventListener("abort", this._jAbort[id]);
      this._jSig[id] = null;
      this._jAbort[id] = null;
    }
    this._free[this._freeTop++] = id;
  }

  _okJob(id, value) {
    const i = this._jWorker[id];
    if (this._jKind[id] === K_SUBMIT) {
      const res = this._jRes[id];
      this._release(id);
      res(value);
    } else {
      const tag = this._jTag[id];
      this._release(id);
      this._callSettle(i, tag, true, value, null);
    }
  }

  _failJob(id, code, msg, cause) {
    const i = this._jWorker[id];
    this._failed[i]++;
    if (this._jKind[id] === K_SUBMIT) {
      const rej = this._jRej[id];
      this._release(id);
      rej(lwpError(Error, code, msg, cause));
    } else {
      const tag = this._jTag[id];
      this._release(id);
      this._callSettle(i, tag, false, NaN, code);
    }
  }

  _callSettle(i, tag, ok, value, code) {
    const fn = this._onSettle;
    if (fn === null) return;
    try { fn(i, tag, ok, value, code); } catch (e) { raiseLater(e); }
  }

  // signal fired for job `id`
  _abort(id) {
    const st = this._jState[id];
    const sig = this._jSig[id];
    const reason = sig !== null ? sig.reason : undefined;
    const i = this._jWorker[id];
    if (st === J_QUEUED) {
      // Remove it from worker i's queue (cold: shift the ring tail left by one).
      const q = this._queue;
      const qb = i * q;
      const n = this._qCount[i];
      let k = 0;
      while (k < n && this._qRing[qb + ((this._qHead[i] + k) % q)] !== id) k++;
      for (; k < n - 1; k++) {
        this._qRing[qb + ((this._qHead[i] + k) % q)] = this._qRing[qb + ((this._qHead[i] + k + 1) % q)];
      }
      this._qCount[i] = n - 1;
      const rej = this._jRej[id];
      this._release(id);
      rej(reason !== undefined ? reason : lwpError(Error, "LWP_ABORTED", "aborted while queued"));
    } else if (st === J_EXEC) {
      // Cannot interrupt the thread: settle now, drop the late result, free the slot on reply.
      const rej = this._jRej[id];
      this._jState[id] = J_DISCARD;
      this._jRes[id] = null;
      this._jRej[id] = null;
      sig.removeEventListener("abort", this._jAbort[id]);
      this._jSig[id] = null;
      this._jAbort[id] = null;
      rej(lwpError(Error, "LWP_ABORTED", "aborted while executing on worker " + i + " (its result will be discarded)", reason));
    }
  }

  _vIdx(i) {
    if (typeof i !== "number" || !Number.isInteger(i) || i < 0 || i >= this._size) {
      throw lwpError(RangeError, "LWP_INDEX", "worker index must be an integer in [0, " + this._size + "), got " + String(i));
    }
  }

  // --- public: dispatch ------------------------------------------------------

  /**
   * Run `value` on worker `i`. Resolves with the transform's result; rejects with a
   * coded Error: LWP_INDEX, LWP_ARGUMENT, LWP_NOT_READY, LWP_WORKER_DOWN, LWP_QUEUE_FULL,
   * LWP_TRANSFORM, LWP_ABORTED, LWP_DISPOSED (or the signal's reason while queued).
   */
  submit(i, value, opts) {
    if (this._disposed) return Promise.reject(lwpError(Error, "LWP_DISPOSED", "worker set disposed"));
    try {
      this._vIdx(i);
      if (typeof value !== "number") throw lwpError(TypeError, "LWP_ARGUMENT", "value must be a number");
      if (opts !== undefined && opts !== null) {
        for (const k in opts) {
          if (k !== "signal") throw lwpError(Error, "LWP_OPTION", "unknown submit option '" + k + "'; known: signal");
        }
      }
    } catch (e) {
      return Promise.reject(e);
    }
    const signal = opts ? opts.signal : undefined;
    if (signal !== undefined && signal !== null) {
      if (signal.aborted) {
        return Promise.reject(signal.reason !== undefined ? signal.reason : lwpError(Error, "LWP_ABORTED", "aborted before dispatch"));
      }
    }
    const code = this._admitCode(i);
    if (code !== 0) return Promise.reject(lwpError(Error, code, code === "LWP_QUEUE_FULL" ? "worker " + i + " queue is full" : "worker " + i + " is not ready"));
    const self = this;
    return new Promise(function (resolve, reject) {
      const id = self._alloc(i, K_SUBMIT, value);
      self._jRes[id] = resolve;
      self._jRej[id] = reject;
      if (signal !== undefined && signal !== null) {
        const onAbort = function () { self._abort(id); };
        self._jSig[id] = signal;
        self._jAbort[id] = onAbort;
        signal.addEventListener("abort", onAbort, { once: true });
      }
      self._admit(i, id);
    });
  }

  /**
   * Dispatch with no Promise and no closure, nothing kept per job: run `value` on worker `i`, completion via the
   * `onSettle(i, tag, ok, value, code)` option. Returns false (nothing queued) when
   * the set is disposed, worker i is not READY, or its queue is full.
   */
  post(i, value, tag) {
    this._vIdx(i);
    if (typeof value !== "number") throw lwpError(TypeError, "LWP_ARGUMENT", "value must be a number");
    if (typeof tag !== "number") throw lwpError(TypeError, "LWP_ARGUMENT", "tag must be a number");
    if (this._disposed || this._admitCode(i) !== 0) return false;
    const id = this._alloc(i, K_POST, value);
    this._jTag[id] = tag;
    this._admit(i, id);
    return true;
  }

  // --- public: 0-alloc reads (health probes, a balancer's load view) ---------------

  /** WORKER_STATE of worker i. */
  state(i) { this._vIdx(i); return this._state[i]; }
  /** True iff worker i is READY. Never throws (false for a bad index). */
  isReady(i) { return (i >>> 0) === i && i < this._size && this._state[i] === ST_READY; }
  /** Jobs executing + queued on worker i. Never throws (0 for a bad index). */
  load(i) { return (i >>> 0) === i && i < this._size ? this._exec[i] + this._qCount[i] : 0; }
  /** `now()` at which worker i's oldest in-flight job was sent, or NaN when idle. Never throws. */
  busySince(i) {
    if ((i >>> 0) !== i || i >= this._size || this._exec[i] === 0) return NaN;
    return this._jSent[this._execRing[i * this._slots + this._execHead[i]]];
  }

  // --- public: cold lifecycle -----------------------------------------------------

  /** Resolves when every worker is READY; rejects if one goes DOWN first. */
  ready() {
    if (this._disposed) return Promise.reject(lwpError(Error, "LWP_DISPOSED", "worker set disposed"));
    const self = this;
    return new Promise(function (resolve, reject) {
      self._readyWaiters.push({ res: resolve, rej: reject });
      self._checkReady();
    });
  }

  /** Terminate worker i now: DOWN, its jobs fail LWP_WORKER_DOWN. Idempotent. */
  kill(i) {
    this._vIdx(i);
    if (this._disposed || this._state[i] === ST_DOWN) return;
    this._down(i, "LWP_WORKER_DOWN", lwpError(Error, "LWP_KILLED", "worker " + i + " was killed"));
  }

  /**
   * Replace worker i with a fresh one in the same slot (a live worker is killed
   * first). Resolves when it is READY; its last control values are re-applied.
   */
  respawn(i) {
    try { this._vIdx(i); } catch (e) { return Promise.reject(e); }
    if (this._disposed) return Promise.reject(lwpError(Error, "LWP_DISPOSED", "worker set disposed"));
    if (this._state[i] !== ST_DOWN) {
      this._down(i, "LWP_WORKER_DOWN", lwpError(Error, "LWP_KILLED", "worker " + i + " was respawned"));
    }
    const self = this;
    return new Promise(function (resolve, reject) {
      self._wRes[i] = resolve;
      self._wRej[i] = reject;
      try {
        self._start(i);
      } catch (e) {
        self._wRes[i] = null;
        self._wRej[i] = null;
        reject(e);
      }
    });
  }

  /**
   * Copy `values` to worker i; its transform receives them as `(item, ctl)`. Kept
   * per worker and re-applied after respawn(i).
   */
  control(i, values) {
    this._vIdx(i);
    if (!(values instanceof Float64Array)) throw lwpError(TypeError, "LWP_ARGUMENT", "control values must be a Float64Array");
    const copy = new Float64Array(values);
    this._ctl[i] = copy;
    const t = this._t[i];
    if (t !== null && this._state[i] !== ST_DOWN) {
      if (typeof t.post !== "function") throw lwpError(TypeError, "LWP_TRANSPORT", "this transport has no post(); control() needs it");
      t.post("lwp:ctl", copy);
    }
  }

  /** Cold snapshot: per-worker state, executing, queued, done, failed. Allocates. */
  stats() {
    const workers = [];
    for (let i = 0; i < this._size; i++) {
      workers.push({ state: this._state[i], executing: this._exec[i], queued: this._qCount[i], done: this._done[i], failed: this._failed[i] });
    }
    return { size: this._size, slots: this._slots, queue: this._queue, workers };
  }

  /** Idempotent: terminate every worker; every pending job fails LWP_DISPOSED. */
  dispose() {
    if (this._disposed) return;
    const w = this._readyWaiters;                     // taken first: they reject DISPOSED, not WORKER_DOWN
    this._readyWaiters = [];
    for (let i = 0; i < this._size; i++) {
      if (this._state[i] !== ST_DOWN || this._wRej[i] !== null) this._down(i, "LWP_DISPOSED", undefined);
    }
    this._disposed = true;
    for (let k = 0; k < w.length; k++) w[k].rej(lwpError(Error, "LWP_DISPOSED", "worker set disposed"));
  }
}

/**
 * Create a service-shaped worker set (1.1.0): the caller chooses the worker for each
 * job. `workerFn(item, ctl)` is serialized ONCE into every worker; `ctl` is that
 * worker's control values (WorkerSet.control), an empty Float64Array until set.
 *
 * @param {(item: number, ctl: Float64Array) => number} workerFn self-contained transform
 * @param {{ size?: number, slots?: number, queue?: number, name?: string, spawn?: Function,
 *           onSettle?: Function, now?: () => number }} [opts]
 * @returns {WorkerSet}
 */
export function createWorkerSet(workerFn, opts) {
  return new WorkerSet(workerFn, opts || {});
}

export default createWorkerPool;
