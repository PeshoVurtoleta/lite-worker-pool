// test/MapSettle.test.js -- node --test test/MapSettle.test.js
//
// map() settles whatever is thrown (SPEC C-1 to C-5, C-20; assertion 2).
//
// A "lane" is one scenario that runs against a given createWorkerPool and returns
// a plain record of what a caller saw. The same lane runs on the build under test
// and, where the SPEC's VARIANTS table has a row, on a broken copy of it, whose
// record must show the table's outcome.
//
// LWP_BUILD=<absolute file> runs the lanes on that build instead of
// ../WorkerPool.js; the variants are then left out (an old build has no anchors).
// Expected values come from the SPEC; f(x) = 3x + 1 is computed by hand.

import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { splice } from "./torture/splice.mjs";

const OWN_BUILD = fileURLToPath(new URL("../WorkerPool.js", import.meta.url));
const OTHER_BUILD = process.env.LWP_BUILD || "";
const { createWorkerPool } = await import(pathToFileURL(OTHER_BUILD || OWN_BUILD).href);

const f = (x) => x * 3 + 1;
const POISONED = "lite-worker-pool: pool poisoned by a worker error (worker died); dispose and recreate";

// --- rig ------------------------------------------------------------------

// An injected transport. A reply arrives on a microtask, or inside send() with
// `sync` (true, or a number: only the first so many sends). A throw out of a reply handler on a microtask is what a real message
// event would leave uncaught: it is recorded, and the batch is left as it is.
function rig(o = {}) {
  const sys = { calls: 0, spawned: 0, sent: 0, terminated: [], uncaught: [], workers: [] };
  sys.spawn = function () {
    const call = ++sys.calls;
    if (call === o.spawnThrowsAt) throw new Error("spawn boom");
    const index = sys.spawned++;
    const raw = new Set();
    const err = new Set();
    const reply = (buf) => {
      const view = new Float64Array(buf);
      view[1] = f(view[1]);
      raw.forEach((fn) => fn(buf));
    };
    sys.workers.push({ fail: (e) => err.forEach((fn) => fn(e)) });
    return {
      send(buf) {
        if (++sys.sent === o.sendThrowsAt) throw o.thrown;
        if (o.sync === true || sys.sent <= o.sync) {
          reply(buf);
          if (o.afterReply) o.afterReply(sys.sent);
          return;
        }
        queueMicrotask(() => { try { reply(buf); } catch (e) { sys.uncaught.push(e); } });
      },
      onRaw(fn) {
        if (call === o.onRawThrowsAt) throw new Error("onRaw boom");
        raw.add(fn);
        return () => raw.delete(fn);
      },
      onError(fn) { err.add(fn); return () => err.delete(fn); },
      terminate() { sys.terminated.push(index); raw.clear(); err.clear(); },
    };
  };
  return sys;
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
    const p = pool.map(items);
    return settle(p);
  } catch (error) {
    return Promise.resolve({ kind: "threw", error });
  }
}

// "resolved" | "pending" | "rejected in progress" | "rejected poisoned" |
// "rejected <ErrorName>" (or "threw ...").
function tag(o) {
  if (o.kind === "resolved" || o.kind === "pending") return o.kind;
  const e = o.error;
  if (!(e instanceof Error)) return o.kind + " a non-Error";
  if (/already in progress/.test(e.message)) return o.kind + " in progress";
  if (/poisoned/.test(e.message)) return o.kind + " poisoned";
  return o.kind + " " + e.name;
}

// The whole text of a rejection.
function said(o) {
  if (o.kind === "resolved" || o.kind === "pending") return o.kind;
  const m = o.error instanceof Error ? o.error.message : "a non-Error";
  return o.kind + ": " + m;
}

const values = (o) => (o.kind === "resolved" ? "resolved " + o.value.join(",") : tag(o));

// --- lanes ----------------------------------------------------------------

// C-1 a: the items are copied when map() is called; the copy is let go at the settle.
async function laneCopy(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const items = [0, 1, 2, 3, 4, 5];
  const p = pool.map(items);
  items[3] = 99;
  const o = await settle(p);
  const freed = pool._items === null;
  pool.dispose();
  return { outcome: tag(o), item3: o.kind === "resolved" ? o.value[3] : null, freed };
}

// C-1 b: a valueOf that disposes the pool during the copy.
async function laneDisposeInCopy(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const o = await call(pool, [1, { valueOf() { pool.dispose(); return 2; } }, 3]);
  pool.dispose();
  return { outcome: said(o), sent: sys.sent };
}

// C-1 c: an item that is no number.
async function laneBigInt(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const o = await call(pool, [0, 1n, 2]);
  const sent = sys.sent;
  const next = await call(pool, [0, 1, 2]);
  pool.dispose();
  return { outcome: tag(o), sent, next: values(next) };
}

// C-1: an empty batch gives busy back.
async function laneEmpty(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const empty = await call(pool, []);
  const next = await call(pool, [0, 1, 2]);
  pool.dispose();
  return { empty: values(empty), next: values(next) };
}

// C-1: a `length` getter that disposes; no memory is asked for, no item is read.
async function laneLengthDisposes(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  let reads = 0;
  const o = await call(pool, {
    get length() { pool.dispose(); return 2 ** 33; },
    get 0() { reads++; return 1; },
  });
  return { outcome: tag(o), text: said(o), reads, sent: sys.sent };
}

// C-2: the arrays for a batch cannot be allocated.
async function laneAllocation(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const big = await call(pool, { length: 2 ** 33 });
  const bigSent = sys.sent;
  const Real = globalThis.Float64Array;
  let pending;
  globalThis.Float64Array = function () { throw new RangeError("stub allocation"); };
  try {
    pending = call(pool, [1, 2]);
  } finally {
    globalThis.Float64Array = Real;
  }
  const stub = await pending;
  const stubSent = sys.sent - bigSent;
  const next = await call(pool, [0, 1, 2]);
  pool.dispose();
  return { big: tag(big), bigSent, stub: tag(stub), stubSent, next: values(next) };
}

// C-1: a `length` getter that throws.
async function laneLengthThrows(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const o = await call(pool, { get length() { throw new Error("length boom"); } });
  const sent = sys.sent;
  const next = await call(pool, [0, 1, 2]);
  pool.dispose();
  return { outcome: said(o), sent, next: values(next) };
}

// C-1: a `length` getter that calls map(); `length` is read once.
async function laneLengthReenters(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  let reads = 0;
  let inner = null;
  const items = {
    0: 5,
    1: 6,
    get length() {
      if (++reads === 1) inner = call(pool, [7]);
      return 2;
    },
  };
  const outer = await call(pool, items);
  const nested = inner === null ? "not called" : tag(await inner);
  pool.dispose();
  return { inner: nested, outer: values(outer), reads };
}

// C-3 a / C-3 b: a send that throws, at the start or later in the batch.
function sendThrowsLane(at) {
  return async function (create) {
    const sys = rig({ sendThrowsAt: at, thrown: new Error("send boom") });
    const pool = create(f, { size: 2, spawn: sys.spawn });
    const o = await call(pool, [0, 1, 2, 3, 4]);
    const next = await call(pool, [0, 1, 2]);
    pool.dispose();
    return { outcome: said(o), next: tag(next) };
  };
}
const laneLateSend = sendThrowsLane(4);
const laneFirstSend = sendThrowsLane(1);

// C-3: the thrown value has no text of its own.
function textlessSendLane(at) {
  return async function (create) {
    const sys = rig({ sendThrowsAt: at, thrown: Object.create(null) });
    const pool = create(f, { size: 2, spawn: sys.spawn });
    const o = await call(pool, [0, 1, 2, 3, 4]);
    const next = await call(pool, [0, 1, 2]);
    pool.dispose();
    const e = o.error;
    return {
      kind: o.kind,
      isError: e instanceof Error,
      hasText: e instanceof Error && typeof e.message === "string" && e.message.length > 0,
      next: tag(next),
    };
  };
}

// C-3: an idle worker error whose message cannot become text.
async function laneSymbolMessage(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  sys.workers[0].fail(Object.assign(new Error("x"), { message: Symbol("s") }));
  const o = await call(pool, [1]);
  pool.dispose();
  return { outcome: tag(o), sent: sys.sent };
}

// C-3: the last send of a batch replies at once and then calls map() itself. The
// first batch's seed loop must not go on inside the second batch.
async function laneMapInSend(create) {
  let pool = null;
  let second = null;
  const sys = rig({
    sync: 5,
    afterReply(sent) { if (sent === 5) second = call(pool, [10, 20, 30, 40]); },
  });
  pool = create(f, { size: 3, spawn: sys.spawn });
  const first = await call(pool, [1, 2, 3, 4, 5]);
  const inner = second === null ? "not called" : values(await second);
  pool.dispose();
  return { first: values(first), secondRight: inner === "resolved 31,61,91,121", sent: sys.sent };
}

// C-4: a constructor that throws leaves no worker.
function construct(create, o, extra) {
  const sys = rig(o);
  let threw = "nothing";
  try {
    create(f, Object.assign({ size: 4, spawn: sys.spawn }, extra)).dispose();
  } catch (e) {
    threw = /boom/.test(e.message) ? e.message : e.name;
  }
  return { threw, spawned: sys.spawned, terminated: sys.terminated.slice().sort() };
}
async function laneConstructor(create) {
  return {
    spawnThrows: construct(create, { spawnThrowsAt: 3 }),
    onRawThrows: construct(create, { onRawThrowsAt: 2 }),
    scratch20: construct(create, {}, { scratchBytes: 20 }),
  };
}

// S1: replies inside send(), two batches in a row.
async function laneSync(create) {
  const sys = rig({ sync: true });
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const first = await call(pool, [0, 1, 2, 3]);
  const second = await call(pool, [0, 1, 2, 3]);
  pool.dispose();
  return { first: values(first), second: values(second) };
}

// C-1b: busy is not live. A worker error during the copy only records poison.
async function laneErrorInCopy(create) {
  const sys = rig();
  const pool = create(f, { size: 2, spawn: sys.spawn });
  const item = { valueOf() { sys.workers[1].fail(new Error("worker died")); return 2; } };
  const o = await call(pool, [1, item, 3]);
  const sent = sys.sent;
  const next = await call(pool, [0]);
  pool.dispose();
  return { outcome: said(o), sent, next: said(next) };
}

// --- lanes on the build under test ----------------------------------------

test("C-1 a: a change to the array after map() does not reach the batch", async () => {
  assert.deepEqual(await laneCopy(createWorkerPool), { outcome: "resolved", item3: 10, freed: true });
});

test("C-1 b: a valueOf that disposes rejects with the disposed text, nothing sent", async () => {
  assert.deepEqual(await laneDisposeInCopy(createWorkerPool),
    { outcome: "rejected: lite-worker-pool: pool disposed", sent: 0 });
});

test("C-1 c: an item 1n rejects, nothing sent, the next map resolves", async () => {
  assert.deepEqual(await laneBigInt(createWorkerPool),
    { outcome: "rejected TypeError", sent: 0, next: "resolved 1,4,7" });
});

test("C-1: an empty batch resolves and leaves the pool free (regression pin)", async () => {
  assert.deepEqual(await laneEmpty(createWorkerPool), { empty: "resolved ", next: "resolved 1,4,7" });
});

test("C-1: a length getter that disposes rejects with the disposed text, no item read", async () => {
  assert.deepEqual(await laneLengthDisposes(createWorkerPool),
    { outcome: "rejected Error", text: "rejected: lite-worker-pool: pool disposed", reads: 0, sent: 0 });
});

test("C-2: a batch that cannot be allocated rejects, the pool stays usable", async () => {
  assert.deepEqual(await laneAllocation(createWorkerPool), {
    big: "rejected RangeError", bigSent: 0,
    stub: "rejected RangeError", stubSent: 0,
    next: "resolved 1,4,7",
  });
});

test("C-1: a length getter that throws rejects, nothing sent, the pool stays usable", async () => {
  assert.deepEqual(await laneLengthThrows(createWorkerPool),
    { outcome: "rejected: length boom", sent: 0, next: "resolved 1,4,7" });
});

test("C-1: a length getter that calls map() -- inner rejects, outer is right, one read", async () => {
  assert.deepEqual(await laneLengthReenters(createWorkerPool),
    { inner: "rejected in progress", outer: "resolved 16,19", reads: 1 });
});

test("C-3 a: a 4th send that throws rejects the batch and poisons the pool", async () => {
  assert.deepEqual(await laneLateSend(createWorkerPool),
    { outcome: "rejected: send boom", next: "rejected poisoned" });
});

test("C-3 b: a 1st send that throws rejects the batch and poisons the pool", async () => {
  assert.deepEqual(await laneFirstSend(createWorkerPool),
    { outcome: "rejected: send boom", next: "rejected poisoned" });
});

for (const at of [1, 4]) {
  test("C-3: send " + at + " throws Object.create(null) -- an Error with a text, poisoned", async () => {
    assert.deepEqual(await textlessSendLane(at)(createWorkerPool),
      { kind: "rejected", isError: true, hasText: true, next: "rejected poisoned" });
  });
}

test("C-3: an idle worker error with a Symbol as message -- map() rejects, never throws", async () => {
  assert.deepEqual(await laneSymbolMessage(createWorkerPool), { outcome: "rejected poisoned", sent: 0 });
});

test("C-3: a map() called from inside the last send of a batch gets its own results", async () => {
  assert.deepEqual(await laneMapInSend(createWorkerPool),
    { first: "resolved 4,7,10,13,16", secondRight: true, sent: 9 });
});

test("C-4: a constructor that throws leaves no worker", async () => {
  assert.deepEqual(await laneConstructor(createWorkerPool), {
    spawnThrows: { threw: "spawn boom", spawned: 2, terminated: [0, 1] },
    onRawThrows: { threw: "onRaw boom", spawned: 2, terminated: [0, 1] },
    scratch20: { threw: "RangeError", spawned: 0, terminated: [] },
  });
});

test("S1: a synchronous transport, two maps in a row both resolve (regression pin)", async () => {
  assert.deepEqual(await laneSync(createWorkerPool),
    { first: "resolved 1,4,7,10", second: "resolved 1,4,7,10" });
});

test("C-1b: a worker error during the copy rejects with the poisoned text", async () => {
  assert.deepEqual(await laneErrorInCopy(createWorkerPool),
    { outcome: "rejected: " + POISONED, sent: 0, next: "rejected: " + POISONED });
});

// --- the splice helper itself (not the build under test: these pin the helper)

function withSource(text, fn) {
  const dir = mkdtempSync(join(tmpdir(), "lwp-splice-src-"));
  const file = join(dir, "source.js");
  writeFileSync(file, text);
  try { fn(file); } finally { rmSync(dir, { recursive: true, force: true }); }
}

test("splice: an anchor with 0 matches throws, naming the anchor and the count", () => {
  withSource("export const a = 1;\n", (file) => {
    assert.throws(() => splice(file, [["const b", "const c"]]), /"const b" matched 0 times/);
    assert.throws(() => splice(file, [[/const\s+b/, "const c"]]), /matched 0 times/);
  });
});

test("splice: an anchor with 2 matches throws, naming the anchor and the count", () => {
  withSource("let x = 1;\nlet y = 1;\n", (file) => {
    assert.throws(() => splice(file, [["= 1;", "= 2;"]]), /"= 1;" matched 2 times/);
    assert.throws(() => splice(file, [[/=\s1;/, "= 2;"]]), /matched 2 times/);
  });
});

test("splice: one match is replaced literally, the import is made absolute, cleanup removes", () => {
  const src = 'import { defineWorker } from "@zakkster/lite-worker";\nexport const a = 1;\n';
  withSource(src, (file) => {
    const out = splice(file, [["a = 1", "a = '$&'"]]);
    const text = readFileSync(out.path, "utf8");
    out.cleanup();
    assert.ok(text.includes("a = '$&'"));
    assert.match(text, /from "file:\/\/\//);
    assert.equal(existsSync(out.path), false);
    assert.equal(readFileSync(file, "utf8"), src);
  });
});

// --- variants (C-20) ------------------------------------------------------

// `shows` holds the record fields the VARIANTS table's "Variant shows" names.
const VARIANTS = [
  {
    row: "C-1 a", lane: laneCopy,
    edits: [["this._items = own;", "this._items = items;"]],
    shows: { item3: 298 },
  },
  {
    row: "C-1 b", lane: laneDisposeInCopy,
    edits: [["if (this._disposed || this._poison) {", "if (false) {"]],
    shows: { outcome: "pending" },
  },
  {
    row: "C-1 c", lane: laneBigInt,
    edits: [["this._busy = false; return Promise.reject(e);", "return Promise.reject(e);"]],
    shows: { next: "rejected in progress" },
  },
  {
    row: "C-1 n=0", lane: laneEmpty,
    edits: [["if (n === 0) {\n      this._busy = false;", "if (n === 0) {"]],
    shows: { next: "rejected in progress" },
  },
  {
    row: "C-1 d", lane: laneLengthDisposes,
    edits: [["if (this._disposed) return this._refuse(this._closedError());", ""]],
    shows: { outcome: "rejected RangeError" },
  },
  {
    row: "C-2", lane: laneAllocation,
    edits: [["return this._refuse(e);", "this._busy = false; throw e;"]],
    shows: { big: "threw RangeError", stub: "threw RangeError" },
  },
  {
    row: "C-3 a", lane: laneLateSend,
    edits: [["try { self._onResult(w, buf); } catch (e) { self._onWorkerError(e); }",
      "self._onResult(w, buf);"]],
    shows: { outcome: "pending" },
  },
  {
    row: "C-3 b", lane: laneFirstSend,
    edits: [["catch (err) { self._onWorkerError(err); }", "catch (err) { throw err; }"]],
    shows: { next: "rejected in progress" },
  },
  {
    row: "C-3 d", lane: laneSymbolMessage,
    edits: [["void (\"\" + e.message);", ""]],
    shows: { outcome: "threw TypeError" },
  },
  {
    row: "C-3 e", lane: laneMapInSend,
    edits: [["self._resolve === resolve && ", ""]],
    shows: { secondRight: false },
  },
  {
    row: "S1", lane: laneSync,
    edits: [["_finish() {\n    if (this._resolve === null) return;", "_finish() {"]],
    shows: { first: "resolved 1,4,7,10", second: "rejected poisoned" },
  },
  {
    row: "C-4", lane: laneConstructor,
    edits: [[/this\.dispose\(\);\r?\n[ \t]*throw e;/, "throw e;"]],
    shows: {
      spawnThrows: { threw: "spawn boom", spawned: 2, terminated: [] },
      onRawThrows: { threw: "onRaw boom", spawned: 2, terminated: [] },
      scratch20: { threw: "RangeError", spawned: 0, terminated: [] },
    },
  },
];

if (OTHER_BUILD) {
  test("variants", { skip: "LWP_BUILD is set: the variants splice anchors of ../WorkerPool.js" }, () => {});
} else {
  for (const v of VARIANTS) {
    test("variant " + v.row + " shows the table's outcome", async () => {
      const copy = splice(OWN_BUILD, v.edits);
      let mod;
      try { mod = await import(pathToFileURL(copy.path).href); } finally { copy.cleanup(); }
      const record = await v.lane(mod.createWorkerPool);
      const seen = {};
      for (const key of Object.keys(v.shows)) seen[key] = record[key];
      assert.deepEqual(seen, v.shows);
    });
  }
}
