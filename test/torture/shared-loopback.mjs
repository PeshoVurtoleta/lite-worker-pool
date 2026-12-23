// test/torture/shared-loopback.mjs
//
// A step-driven, in-process stand-in for the workers of a shared-memory pool.
// Each worker runs the REAL spec.body text the pool hands to spawn() (built with
// new Function), on the REAL shared arrays; nothing here rewrites the algorithm.
// What a test controls is the ORDER: which message is delivered next, to whom.
//
// What it cannot show: a real race. Only one side runs at a time, there is no
// thread, no structured clone of the bytes and no transfer (a raw buffer is
// handed over as the same object). test/torture-shared.mjs covers real threads.
//
// The driver keeps nothing per batch: its queues empty as they are delivered.
//
// A transform is serialized into the body, so it reaches a test's state only
// through a global: by convention globalThis.__lwpHook, set and removed by the test.

// A loop bound: a drain that is still moving after this many rounds is stuck.
const LIMIT = 1000000;

// opts (all optional):
//   body(text)       the variant hook: returns the text the workers run instead
//   runsBody: false  leave the runsBody flag out
//   channel: false   leave out post() and onPost()
//   lacks            { worker, member }: one member ("runsBody", "post", "onPost") is left out of one worker
//   ignoresGo        "lwp:go" is counted and dropped (a worker that does not run the pool's body)
//   swallowTyped     a throw out of a typed handler is swallowed and counted, as lite-worker does
//   holdEnd          "lwp:end" is kept in driver.held until release()
//   sync             a message to a worker runs it inside send() / post()
//   syncReply        a reply reaches main inside ctx.post() / ctx.send()
//   failPostAt: k    the k-th post() throws failWith (default: Error "post boom")
//   errorOnPostAt: k at the k-th post() the worker reports an error and the message is not delivered
//   terminateThrows  terminate() throws and the worker lives on
export function sharedLoopback(opts = {}) {
  const workers = [];
  const toMain = [];
  const uncaught = [];            // only under `sync`: a throw no caller could have seen

  const driver = {
    go: 0,              // "lwp:go" posted by main
    raw: 0,             // raw sends by main
    posts: 0,           // all post() calls by main
    spawned: 0,
    terminated: 0,      // terminate() calls
    swallowed: 0,
    held: [],
    factory,
    step,
    main,
    mainOne,
    drain,
    release,
    worker,
  };

  function surface() {
    if (uncaught.length) throw uncaught.shift();
  }

  function deliver(m) {
    const w = m.w;
    if (m.type === null) w.raw.forEach((fn) => fn(m.data));
    else w.posted.forEach((fn) => fn(m.type, m.data));
  }

  function run(w, m) {
    if (m.type === null) {
      w.onRawBody(m.data);
      return;
    }
    try {
      w.typed.get(m.type)(m.data);
    } catch (e) {
      if (!opts.swallowTyped) throw e;
      driver.swallowed++;
    }
  }

  // main -> worker
  function toWorker(w, type, data) {
    if (w.dead) return;
    const m = { type, data };
    if (!opts.sync) {
      w.box.push(m);
      return;
    }
    try { run(w, m); } catch (e) { uncaught.push(e); }
  }

  // worker -> main
  function reply(w, type, data) {
    const m = { w, type, data };
    if (opts.holdEnd && type === "lwp:end") driver.held.push(m);
    else if (opts.syncReply) deliver(m);
    else toMain.push(m);
  }

  function step(i) {
    surface();
    const w = workers[i];
    if (!w || w.box.length === 0) return false;
    run(w, w.box.shift());
    return true;
  }

  function mainOne() {
    surface();
    if (toMain.length === 0) return false;
    deliver(toMain.shift());
    return true;
  }

  function main() {
    let n = 0;
    while (mainOne()) {
      if (++n > LIMIT) throw new Error("sharedLoopback: main() is still delivering after " + LIMIT + " replies");
    }
    return n;
  }

  function drain() {
    for (let round = 0; round < LIMIT; round++) {
      let moved = false;
      for (let i = 0; i < workers.length; i++) if (step(i)) moved = true;
      if (main() > 0) moved = true;
      if (!moved) return;
    }
    throw new Error("sharedLoopback: drain() is still busy after " + LIMIT + " rounds");
  }

  // Let the held "lwp:end" replies go to main's queue, in order.
  function release() {
    while (driver.held.length) toMain.push(driver.held.shift());
  }

  // Calls into main from outside the protocol.
  function worker(i) {
    const w = workers[i];
    return {
      die(e) { w.errors.forEach((fn) => fn(e)); },
      say(type, data) { w.posted.forEach((fn) => fn(type, data)); },
      raw(buf) { w.raw.forEach((fn) => fn(buf)); },
    };
  }

  function factory(spec) {
    if (typeof spec.body !== "string") {
      throw new Error("sharedLoopback: the spec has no body text (a build before the shared mode gives none)");
    }
    const index = driver.spawned++;
    const w = {
      box: [], raw: new Set(), errors: new Set(), posted: new Set(), typed: new Map(),
      onRawBody: null, dead: false,
    };
    const ctx = {
      onRaw(fn) { w.onRawBody = fn; },
      on(type, fn) { w.typed.set(type, fn); },
      send(buf) { reply(w, null, buf); },
      post(type, data) {
        reply(w, type, data !== null && typeof data === "object" ? Object.assign({}, data) : data);
      },
    };
    new Function("ctx", opts.body ? opts.body(spec.body) : spec.body)(ctx);
    workers[index] = w;

    const lacks = (member) => !!opts.lacks && opts.lacks.worker === index && opts.lacks.member === member;
    const transport = {
      send(buf) {
        driver.raw++;
        toWorker(w, null, buf);
      },
      onRaw(fn) { w.raw.add(fn); return () => w.raw.delete(fn); },
      onError(fn) { w.errors.add(fn); return () => w.errors.delete(fn); },
      terminate() {
        driver.terminated++;
        if (opts.terminateThrows) throw new Error("terminate boom");
        w.dead = true;
        w.box.length = 0;
        w.raw.clear();
        w.errors.clear();
        w.posted.clear();
      },
    };
    if (opts.runsBody !== false && !lacks("runsBody")) transport.runsBody = true;
    if (opts.channel !== false && !lacks("post")) {
      transport.post = function (type, data) {
        const k = ++driver.posts;
        if (type === "lwp:go") driver.go++;
        if (k === opts.failPostAt) throw opts.failWith !== undefined ? opts.failWith : new Error("post boom");
        if (k === opts.errorOnPostAt) {
          w.errors.forEach((fn) => fn(new Error("at once")));
          return;
        }
        if (type === "lwp:go" && opts.ignoresGo) return;
        // As a structured clone would: a fresh plain object around the SAME shared arrays.
        toWorker(w, type, Object.assign({}, data));
      };
    }
    if (opts.channel !== false && !lacks("onPost")) {
      transport.onPost = function (fn) { w.posted.add(fn); return () => w.posted.delete(fn); };
    }
    return transport;
  }

  return driver;
}

// The count check of splice.mjs on a string, for edits of the body text.
// edits: [[anchor, replacement], ...], applied in order; an anchor is a literal
// string or a RegExp, the replacement is literal. 0 or 2 matches throws.
export function spliceText(text, edits) {
  for (const [anchor, replacement] of edits) {
    let parts;
    if (anchor instanceof RegExp) {
      const flags = anchor.flags.includes("g") ? anchor.flags : anchor.flags + "g";
      parts = [];
      let from = 0;
      for (const m of text.matchAll(new RegExp(anchor.source, flags))) {
        parts.push(text.slice(from, m.index));
        from = m.index + m[0].length;
      }
      parts.push(text.slice(from));
    } else {
      parts = text.split(anchor);
    }
    if (parts.length !== 2) {
      throw new Error("spliceText: anchor " + JSON.stringify(String(anchor)) + " matched " +
        (parts.length - 1) + " times (exactly 1 required)");
    }
    text = parts[0] + replacement + parts[1];
  }
  return text;
}
