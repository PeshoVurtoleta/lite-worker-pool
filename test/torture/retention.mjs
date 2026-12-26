// test/torture/retention.mjs
//
// The memory reading of the torture suites and of bench/gc-gate.mjs, and its limits.
//
// The number is bytes RETAINED per call: the used JS heap after a window of calls minus
// before it, divided by the calls. Each reading of the heap follows two forced collections,
// so it needs node --expose-gc.
//
// Why the limit has two sides: that heap is not still. In a process that keeps nothing it
// moves by up to about 27 KB either way per 10,000 batches on Node 24 and 26. So a small
// loss is a reading of "nothing kept". A loss of the limit or more is no reading: it could
// hide what the calls kept.
//
// Why the windows are long: a window also has a fixed cost, up to about 66 KB on Node 22,
// whatever the number of calls. Over 4,000 calls that alone would be 16 bytes per call.
//
// What it cannot see: garbage that is collected again, the collections themselves, other
// threads, memory outside the JS heap (the bytes of an ArrayBuffer), and a keep that stops:
// up to 320 KB in a window of 40,000 calls passes. A leak of exactly the limit can read a
// little below it and pass (TS5 7.90 on Node 24; S6 7.41 on Node 24, 7.67 on Node 26); with
// 9 bytes per call every gate failed.

export const MAX_BYTES = 8;     // retained per call, and the limit downwards too

export function settledHeap() {
  if (typeof globalThis.gc !== "function") throw new Error("no memory reading: run with node --expose-gc");
  globalThis.gc();
  globalThis.gc();
  return process.memoryUsage().heapUsed;
}

// Bytes retained per call of op, over `ops` calls after `warm` calls that are not counted.
export function retainedPerOp(op, ops, warm) {
  for (let i = 0; i < warm; i++) op();
  const before = settledHeap();
  for (let i = 0; i < ops; i++) op();
  return (settledHeap() - before) / ops;
}

// The verdict on that number: null when it is inside both limits, else the text of the
// failure. A value that is not a number is no reading. `unit` names one call.
export function judgeRetained(bytes, unit) {
  const isNumber = typeof bytes === "number";
  const text = (isNumber ? bytes.toFixed(2) : String(bytes)) + " bytes retained per " + unit + ", ";
  const units = unit + (unit.endsWith("ch") ? "es" : "s");
  if (!isNumber || !(bytes > -MAX_BYTES)) return "no reading, " + text + "> -" + MAX_BYTES + " needed: such a loss could hide what the " + units + " kept";
  if (!(bytes < MAX_BYTES)) return "retention gate fail, " + text + "< " + MAX_BYTES + " needed";
  return null;
}
