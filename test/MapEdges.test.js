// test/MapEdges.test.js -- node --test test/MapEdges.test.js
//
// The edges of map(): numbers, typed arrays and batch sizes on both paths
// ("shared" and "transfer"), and the worker text of the message path.
//
// A "lane" is one scenario that runs against a given createWorkerPool and returns
// a plain record of what a caller saw. It runs on the build under test, and once
// more on each broken copy of it (a count-checked text splice of WorkerPool.js, or
// of the worker body text), whose record must show the stated outcome.
//
// The workers are test/torture/shared-loopback.mjs: the real body text in this
// thread, delivered one message at a time. No real thread, clone or transfer.
//
// LWP_BUILD=<absolute file> runs the lanes on that build instead of
// ../WorkerPool.js; the variants are then left out. Expected values come from the
// inputs; f(x) = 3x + 1 is computed by hand.
// The lanes are regression pins: the build passes them, the broken copies do not.

import { test } from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath, pathToFileURL } from "node:url";
import { splice } from "./torture/splice.mjs";
import { sharedLoopback, spliceText } from "./torture/shared-loopback.mjs";

const OWN_BUILD = fileURLToPath(new URL("../WorkerPool.js", import.meta.url));
const OTHER_BUILD = process.env.LWP_BUILD || "";
const { createWorkerPool } = await import(pathToFileURL(OTHER_BUILD || OWN_BUILD).href);

const PATHS = ["shared", "transfer"];
const SIZE = 4;

// The transforms. They are sent to the workers as text, so they close over nothing.
const id = (x) => x;
const f = (x) => x * 3 + 1;

// --- rig ------------------------------------------------------------------

function mk(create, path, body, fn) {
  const d = sharedLoopback(body ? { body: (text) => spliceText(text, body) } : {});
  const pool = create(fn, { size: SIZE, spawn: d.factory, transport: path });
  assert.equal(pool.transport, path);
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

// map(), deliver everything, and say what became of it.
async function run(rig, items) {
  const p = rig.pool.map(items);
  const out = settle(p);
  rig.d.drain();
  assert.equal(rig.pool.transport === "shared" ? rig.d.raw : rig.d.go, 0);
  return out;
}

// "right", or "1 of 10 wrong at 2", or what happened instead of a result.
function grade(o, expected) {
  if (o.kind === "pending") return "pending";
  if (o.kind === "rejected") return "rejected: " + o.error.message;
  if (o.value.length !== expected.length) return "length " + o.value.length;
  const bad = [];
  for (let i = 0; i < expected.length; i++) if (!Object.is(o.value[i], expected[i])) bad.push(i);
  if (bad.length === 0) return "right";
  return bad.length + " of " + expected.length + " wrong" + (bad.length <= 8 ? " at " + bad.join(", ") : "");
}

// --- B1a: numeric edges ---------------------------------------------------

const EDGES = [
  -0, 0, NaN, Infinity, -Infinity, 5e-324, -5e-324,
  2.2250738585072014e-308, Number.MAX_VALUE, -Number.MAX_VALUE,
  2147483647, 2147483648, 4294967295, 4294967296,
  9007199254740991, 9007199254740992, -9007199254740992, 1 + Number.EPSILON,
];

async function laneNumbers(create, path, body) {
  const rig = mk(create, path, body, id);
  const plain = grade(await run(rig, EDGES.slice()), EDGES);
  const typed = grade(await run(rig, Float64Array.from(EDGES)), EDGES);
  rig.pool.dispose();
  return { plain, typed };
}

// --- B1b: typed arrays ----------------------------------------------------

// Six values per kind, all different, all exact in that kind, none of them 7.
const KINDS = [
  [Int8Array, [-128, -1, 0, 1, 126, 127]],
  [Uint8Array, [0, 1, 2, 128, 254, 255]],
  [Uint8ClampedArray, [0, 1, 2, 128, 254, 255]],
  [Int16Array, [-32768, -1, 0, 1, 32766, 32767]],
  [Uint16Array, [0, 1, 2, 32768, 65534, 65535]],
  [Int32Array, [-2147483648, -1, 0, 1, 2147483646, 2147483647]],
  [Uint32Array, [0, 1, 2, 2147483648, 4294967294, 4294967295]],
  [Float32Array, [-0, 1.5, 3.4028234663852886e38, 2 ** -149, -Infinity, NaN]],
  [Float64Array, [-0, 1.5, Number.MAX_VALUE, 5e-324, -Infinity, NaN]],
];
if (typeof globalThis.Float16Array === "function") {
  KINDS.push([globalThis.Float16Array, [-0, 1.5, 65504, 2 ** -24, -Infinity, NaN]]);
}
const BIG = [BigInt64Array, BigUint64Array];

async function laneTyped(create, path) {
  const rig = mk(create, path, null, id);
  const out = {};
  for (const [Kind, values] of KINDS) {
    out[Kind.name + " whole"] = grade(await run(rig, new Kind(values)), values);
    const sub = new Kind([7, 7, ...values, 7]).subarray(2, 2 + values.length);
    out[Kind.name + " sub"] = grade(await run(rig, sub), values);
    out[Kind.name + " empty"] = grade(await run(rig, new Kind(0)), []);
  }
  for (const Kind of BIG) {
    const o = await run(rig, new Kind([BigInt(1), BigInt(2)]));
    out[Kind.name] = o.kind === "rejected" ? "rejected " + o.error.name : o.kind;
    out["after " + Kind.name] = grade(await run(rig, [5, 6, 7]), [5, 6, 7]);
  }
  rig.pool.dispose();
  return out;
}

function typedRight() {
  const out = {};
  for (const [Kind] of KINDS) {
    for (const part of [" whole", " sub", " empty"]) out[Kind.name + part] = "right";
  }
  for (const Kind of BIG) {
    out[Kind.name] = "rejected TypeError";
    out["after " + Kind.name] = "right";
  }
  return out;
}

// --- B1c: sizes -----------------------------------------------------------

// Grows and shrinks: around the pool size (4) and around each doubling from 64.
const SIZES = [
  1, 3, 4, 5, 63, 1, 64, 2, 65, 3, 0, 127, 4, 128, 5, 129, 1, 255, 2, 256, 3, 257, 4,
  511, 5, 512, 1, 513, 2,
  1023, 5, 1024, 1, 1025, 2,
];

// Batch b has the items (b + 1) * 10000 + i, so no two batches share a value.
async function laneSizes(create, path, body) {
  const rig = mk(create, path, body, f);
  const out = { wrong: [], live: [], after: [] };
  for (let b = 0; b < SIZES.length; b++) {
    const n = SIZES[b];
    const items = Array.from({ length: n }, (_, i) => (b + 1) * 10000 + i);
    const expected = items.map((x) => x * 3 + 1);
    const p = rig.pool.map(items);
    const settled = settle(p);
    if (n > 0) {
      const sum = () => { const s = rig.pool.stats(); return s.queued + s.active + s.done; };
      const first = sum();
      rig.d.step(0);                 // worker 0 takes what it can; main hears nothing yet
      const second = sum();
      if (first !== n || second !== n) out.live.push("n=" + n + ": " + first + "," + second);
    }
    rig.d.drain();
    const g = grade(await settled, expected);
    if (g !== "right") out.wrong.push("n=" + n + ": " + g);
    // An empty batch is never live: stats() still shows the batch before it.
    if (n > 0) {
      const s = rig.pool.stats();
      const seen = s.queued + "/" + s.active + "/" + s.done;
      if (seen !== "0/0/" + n) out.after.push("n=" + n + ": " + seen);
    }
  }
  rig.pool.dispose();
  return out;
}

const NONEMPTY = SIZES.filter((n) => n > 0);
const lastWrong = (n) => "n=" + n + ": 1 of " + n + " wrong at " + (n - 1);
// The batches that do not fill the shared arrays. The room is 64, 128, 256, 512, 1024
// and 2048 in turn, so only the batch of 64, 128, 256, 512 and 1024 fills it.
const UNFILLED_SHARED = NONEMPTY.filter((n) => ![64, 128, 256, 512, 1024].includes(n));
// The batches smaller than one before them.
const SHRUNK = SIZES.filter((n, b) => n > 0 && n < Math.max(...SIZES.slice(0, b + 1)));

// --- B2: the message path's worker text -----------------------------------

const T1 = (x) => x * 3 + 1;
const T2 = function sq(x) { if (x < 0) throw new Error("neg"); return Math.sqrt(x); };
const T3 = (x) => { let s = 0; for (let i = 0; i < 8; i++) s += (x + i) % 7; return s; };
const TRANSFORMS = [T1, T2, T3];

// The 1.1.0 worker text, written out.
const RAW_HANDLER =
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
const PREFIXES = [
  "var __fn = ((x) => x * 3 + 1);\n" + RAW_HANDLER,
  "var __fn = (function sq(x) { if (x < 0) throw new Error(\"neg\"); return Math.sqrt(x); });\n" + RAW_HANDLER,
  "var __fn = ((x) => { let s = 0; for (let i = 0; i < 8; i++) s += (x + i) % 7; return s; });\n" + RAW_HANDLER,
];

// One "lwp:go" handler and nothing more: the first line that closes at column 0 ends it.
function isGoHandler(text) {
  return text.startsWith("ctx.on('lwp:go', function (d) {\n") &&
    text.indexOf("\n});\n") === text.length - 5 &&
    text.split("ctx.on(").length === 2 && text.split("ctx.onRaw(").length === 1;
}

function specBody(create, fn) {
  let body = "";
  const d = sharedLoopback();
  create(fn, { size: 1, spawn: (spec) => { body = String(spec.body); return d.factory(spec); } }).dispose();
  return body;
}

async function laneSpecBody(create) {
  const bodies = TRANSFORMS.map((fn) => specBody(create, fn));
  const rests = bodies.map((b, k) => b.slice(PREFIXES[k].length));
  return {
    starts: bodies.map((b, k) => b.startsWith(PREFIXES[k])),
    goHandler: rests.map(isGoHandler),
    same: rests[0] === rests[1] && rests[0] === rests[2],
  };
}

// The text the default spawn gives to its Blob, with stub globals.
function blobText(create, fn) {
  const texts = [];
  const keep = ["Blob", "Worker"].map((k) => [k, Object.getOwnPropertyDescriptor(globalThis, k)]);
  const make = URL.createObjectURL;
  const revoke = URL.revokeObjectURL;
  try {
    Object.defineProperty(globalThis, "Blob", {
      configurable: true, writable: true,
      value: class { constructor(parts) { texts.push(parts.join("")); } },
    });
    Object.defineProperty(globalThis, "Worker", {
      configurable: true, writable: true,
      value: class { postMessage() {} terminate() {} addEventListener() {} },
    });
    URL.createObjectURL = () => "blob:stub";
    URL.revokeObjectURL = () => {};
    create(fn, { size: 1 }).dispose();
  } finally {
    URL.createObjectURL = make;
    URL.revokeObjectURL = revoke;
    for (const [k, d] of keep) {
      if (d) Object.defineProperty(globalThis, k, d);
      else delete globalThis[k];
    }
  }
  assert.equal(texts.length, 1);
  return texts[0];
}

// The Blob holds more than the body, so the body is found in it: the literal 1.1.0
// text once, then up to the "\n});\n" that closes the go handler.
async function laneBlobText(create) {
  const found = [];
  const opens = [];
  const goHandler = [];
  const rests = [];
  TRANSFORMS.forEach((fn, k) => {
    const parts = blobText(create, fn).split(PREFIXES[k]);
    found.push(parts.length - 1);
    // Before the body comes the head of the function around it, and no statement.
    opens.push(/\(ctx\s*\) \{\n$/.test(parts[0]));
    const tail = parts.length === 2 ? parts[1] : "";
    const end = tail.indexOf("\n});\n");
    const rest = end < 0 ? "" : tail.slice(0, end + 5);
    rests.push(rest);
    // After the handler comes only the closing brace of the function around the body.
    goHandler.push(isGoHandler(rest) && /^\s*\}/.test(tail.slice(end + 5)));
  });
  return { found, opens, goHandler, same: rests[0] === rests[1] && rests[0] === rests[2] };
}

// --- the table ------------------------------------------------------------

const COPY = "for (let i = 0; i < n; i++) own[i] = items[i];";
const copyAs = (value) => "for (let i = 0; i < n; i++) own[i] = " + value + ";";
const EMPTY = "return Promise.resolve(results);";
const REFUSE = "this._busy = false; return Promise.reject(e);";
const RETURN_BODY = "return body + GO_BODY;";

// shared: the flag of map() and the pool's path are the same there.
const on = (path) => (path === "shared" ? "shared" : "!shared");

function typedVariants(path) {
  const subs = {};
  const empties = {};
  for (const [Kind] of KINDS) {
    subs[Kind.name + " sub"] = "6 of 6 wrong at 0, 1, 2, 3, 4, 5";
    subs[Kind.name + " whole"] = "right";
    empties[Kind.name + " empty"] = "length 1";
  }
  return [
    {
      what: "the offset of a subarray is lost",
      mod: [[COPY, copyAs(on(path) + " && items.byteOffset ? new items.constructor(items.buffer)[i] : items[i]")]],
      shows: subs,
    },
    {
      what: "an empty batch gives one result",
      mod: [[EMPTY, "return Promise.resolve(this._transport === \"" + path + "\" ? [0] : results);"]],
      shows: empties,
    },
    {
      what: "a BigInt is taken",
      mod: [[COPY, copyAs(on(path) + " && typeof items[i] === \"bigint\" ? Number(items[i]) : items[i]")]],
      shows: { BigInt64Array: "resolved", BigUint64Array: "resolved" },
    },
    {
      what: "a refused batch leaves the pool busy",
      mod: [[REFUSE, "this._busy = this._transport === \"" + path + "\"; return Promise.reject(e);"]],
      shows: {
        "after BigInt64Array": "rejected: lite-worker-pool: map() already in progress; await it first",
      },
    },
  ];
}

const SIZE_VARIANTS = {
  shared: [
    {
      what: "the last item of a batch that does not fill the arrays is not copied",
      mod: [[COPY, "const upto = shared && n < this._cap ? n - 1 : n; for (let i = 0; i < upto; i++) own[i] = items[i];"]],
      shows: { wrong: UNFILLED_SHARED.map(lastWrong) },
    },
    {
      what: "live stats() count one item too many",
      mod: [["active: taken - done,", "active: taken - done + 1,"]],
      shows: { live: NONEMPTY.map((n) => "n=" + n + ": " + (n + 1) + "," + (n + 1)) },
    },
    {
      what: "done is one too many after the batch",
      mod: [["this._done = (Atomics.load(this._h, DONE) - this._base) >>> 0;",
        "this._done = ((Atomics.load(this._h, DONE) - this._base) >>> 0) + 1;"]],
      shows: { after: NONEMPTY.map((n) => "n=" + n + ": 0/0/" + (n + 1)) },
    },
  ],
  transfer: [
    {
      what: "a kept item array, and the last item of a shrunk batch is not copied",
      mod: [
        ["own = shared ? this._a : new Float64Array(n);",
          "own = shared ? this._a : (this._kept && this._kept.length >= n ? this._kept : (this._kept = new Float64Array(n)));"],
        [COPY, "const upto = !shared && n < own.length ? n - 1 : n; for (let i = 0; i < upto; i++) own[i] = items[i];"],
      ],
      shows: { wrong: SHRUNK.map(lastWrong) },
    },
    {
      what: "live stats() count one item too many",
      mod: [["queued: this._busy ? this._total - this._next : 0,",
        "queued: this._busy ? this._total - this._next + 1 : 0,"]],
      shows: { live: NONEMPTY.map((n) => "n=" + n + ": " + (n + 1) + "," + (n + 1)) },
    },
    {
      what: "done is one too many after the batch",
      mod: [["done: this._done,", "done: this._done + (this._transport === \"transfer\" && !this._busy),"]],
      shows: { after: NONEMPTY.map((n) => "n=" + n + ": 0/0/" + (n + 1)) },
    },
  ],
};

const NUMBER_VARIANTS = {
  shared: [{
    what: "the worker loses the sign of -0",
    body: [["r[i] = __fn(a[i]);", "r[i] = __fn(a[i]) + 0;"]],
    shows: { plain: "1 of 18 wrong at 0", typed: "1 of 18 wrong at 0" },
  }],
  transfer: [{
    what: "the worker loses the sign of -0",
    body: [["f[1] = __fn(f[1]);", "f[1] = __fn(f[1]) + 0;"]],
    shows: { plain: "1 of 18 wrong at 0", typed: "1 of 18 wrong at 0" },
  }],
};

const LANES = [];
for (const path of PATHS) {
  LANES.push({
    row: "B1a: numeric edges, " + path,
    lane: (create, body) => laneNumbers(create, path, body),
    right: { plain: "right", typed: "right" },
    variants: NUMBER_VARIANTS[path],
  }, {
    row: "B1b: typed arrays, " + path,
    lane: (create) => laneTyped(create, path),
    right: typedRight(),
    variants: typedVariants(path),
  }, {
    row: "B1c: sizes that grow and shrink, " + path,
    lane: (create, body) => laneSizes(create, path, body),
    right: { wrong: [], live: [], after: [] },
    variants: SIZE_VARIANTS[path],
  });
}

LANES.push({
  row: "B2: spec.body starts with the 1.1.0 text",
  lane: laneSpecBody,
  right: { starts: [true, true, true], goHandler: [true, true, true], same: true },
  variants: [
    {
      what: "the message handler changes",
      mod: [['"    f[1] = __fn(f[1]);\\n"', '"    f[1] = +__fn(f[1]);\\n"']],
      shows: { starts: [false, false, false] },
    },
    {
      what: "a second statement before the go handler",
      mod: [[RETURN_BODY, 'return body + "var __x = 0;\\n" + GO_BODY;']],
      shows: { starts: [true, true, true], goHandler: [false, false, false] },
    },
    {
      what: "the go handler depends on the transform",
      mod: [[RETURN_BODY, 'return body + GO_BODY.replace("var h = d.h,", "var L = " + src.length + ", h = d.h,");']],
      shows: { goHandler: [true, true, true], same: false },
    },
  ],
}, {
  row: "B2: the Blob of the default spawn holds the same text",
  lane: laneBlobText,
  right: { found: [1, 1, 1], opens: [true, true, true], goHandler: [true, true, true], same: true },
  variants: [
    {
      what: "the default spawn changes the message handler",
      mod: [['const mod = new Function("ctx", spec.body);',
        'const mod = new Function("ctx", spec.body.replace("  ctx.send(buf);", "  ctx.send(buf) ;"));']],
      shows: { found: [0, 0, 0] },
    },
    {
      what: "the default spawn adds a statement before the body",
      mod: [['const mod = new Function("ctx", spec.body);',
        'const mod = new Function("ctx", "var __x = 0;\\n" + spec.body);']],
      shows: { found: [1, 1, 1], opens: [false, false, false], goHandler: [true, true, true] },
    },
    {
      what: "the default spawn adds a statement after the go handler",
      mod: [['const mod = new Function("ctx", spec.body);',
        'const mod = new Function("ctx", spec.body + "var __x = 0;\\n");']],
      shows: { found: [1, 1, 1], goHandler: [false, false, false] },
    },
    {
      what: "the default spawn makes the go handler depend on the transform",
      mod: [['const mod = new Function("ctx", spec.body);',
        'const mod = new Function("ctx", spec.body.replace("var h = d.h,", "var L = " + spec.body.length + ", h = d.h,"));']],
      shows: { goHandler: [true, true, true], same: false },
    },
  ],
});

for (const l of LANES) {
  test(l.row, async () => {
    assert.deepEqual(await l.lane(createWorkerPool), l.right);
  });
}

// --- variants -------------------------------------------------------------

if (OTHER_BUILD) {
  test("variants", { skip: "LWP_BUILD is set: the variants splice anchors of ../WorkerPool.js" }, () => {});
} else {
  for (const l of LANES) {
    for (const v of l.variants) {
      test("variant of " + l.row + ": " + v.what, async () => {
        let create = createWorkerPool;
        if (v.mod) {
          const copy = splice(OWN_BUILD, v.mod);
          try { create = (await import(pathToFileURL(copy.path).href)).createWorkerPool; } finally { copy.cleanup(); }
        }
        const record = await l.lane(create, v.body);
        const seen = {};
        for (const key of Object.keys(v.shows)) seen[key] = record[key];
        assert.deepEqual(seen, v.shows);
      });
    }
  }
}
