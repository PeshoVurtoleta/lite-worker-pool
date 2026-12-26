// bench/gc-gate.mjs -- node --expose-gc bench/gc-gate.mjs
//
// Release retention gate for @zakkster/lite-worker-pool. Measures the per-item
// dispatch loop over a synchronous loopback worker (one hop per op, so the window
// holds the real WorkerPool.js dispatch path with no per-map cost) and asserts that
// it retains more than -8 and less than 8 B/op. What that number is, and why it has
// two limits: test/torture/retention.mjs. Collections are not counted. Prints a
// GATE line and exits nonzero on a violation. The exhaustive proof (conservation,
// ordering, saturation over real threads, plus the deliberately-broken controls)
// is test/torture.mjs; this is the fast release check.

import { createWorkerPool } from "../WorkerPool.js";
import { syncLoopbackSpawn } from "../test/torture/harness.mjs";
import { retainedPerOp, judgeRetained } from "../test/torture/retention.mjs";

const f = (x) => x * 3 + 1;
const OPS = 40000;
const WARM = 4000;
const NN = OPS + WARM + 64;

const drv = syncLoopbackSpawn(f, {});
const pool = createWorkerPool(f, { size: 1, spawn: drv.factory, scratchBytes: 16 });
const items = new Array(NN);
for (let i = 0; i < NN; i++) items[i] = i;
pool.map(items).catch(() => {});

const bytes = retainedPerOp(() => { drv.step(); }, OPS, WARM);
const scratchBytes = drv.lastBuf ? drv.lastBuf.byteLength : -1;
const done = pool.stats().done;
pool.dispose();

const problems = [];
const verdict = judgeRetained(bytes, "op");
if (verdict !== null) problems.push(verdict);
if (scratchBytes !== 16) problems.push("scratch byteLength drifted to " + scratchBytes);
if (done !== OPS + WARM) problems.push("the window ran " + done + " hops, not " + (OPS + WARM));
// The two limits, on numbers written here. test/torture.mjs T9(c) drives the reading itself past both.
const lost = judgeRetained(-8, "op");
if (lost === null || !lost.startsWith("no reading, -8.00 bytes")) problems.push("a loss of 8 bytes per op must be no reading, got: " + lost);
const kept = judgeRetained(8, "op");
if (kept === null || !kept.startsWith("retention gate fail, 8.00 bytes")) problems.push("8 bytes kept per op must fail, got: " + kept);

process.stderr.write(
  "GATE retained=" + (Number.isFinite(bytes) ? bytes.toFixed(2) : "n/a") + " B/op | scratch=" + scratchBytes +
  " B | verdict=" + (problems.length === 0 ? "pass" : "fail") + "\n"
);
for (const p of problems) process.stderr.write("  " + p + "\n");

if (problems.length === 0) process.stdout.write("ok\n", () => process.exit(0));
else { process.exitCode = 1; process.stderr.write("", () => process.exit(1)); }
