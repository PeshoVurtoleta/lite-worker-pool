# lite-worker-pool roadmap

Baseline: `main` is 1.2.0, with `createWorkerSet` service mode (from 1.1.0, `f53c98c`)
and the shared-memory path of `map()` (track S, row 1; from 1.2.0).
Depends on `@zakkster/lite-worker` ^1.4.0.

Positioning: zero-GC data-parallel fan-out over lite-worker. `map()` runs a
batch, one item at a time to each free worker. `createWorkerSet` does targeted
submit / post with per-worker FIFO and never steals work, to keep per-key
placement (README "What this is not").

Research behind track S: `../LiteWorker/RESEARCH.md` (the authority on the
queue design, pitfalls and measurement), `../LiteWorker/ROADMAP.md` track M,
`research/worker-set.md` E10 and `../Research/BITWISE_RESEARCH.md` section 2.

## Credit

The shared-memory transport in track S rests on **Dmitry Vyukov's bounded
MPMC queue** (1024cores.net, "Bounded MPMC queue", circa 2010-2011; his C++
code is under a Simplified BSD license, (c) 2010-2011 Dmitry Vyukov). The
per-cell sequence protocol that makes a bounded SAB ring safe across lanes,
wrap and laps is his design. Even where this package ships the simpler
single-producer lanes or a ticket counter that his analysis points to, the
reference design and the vocabulary come from him. Every artifact this track
ships (README, llms.txt, CHANGELOG, source comments) names him and links his
page; see `../LiteWorker/RESEARCH.md` section 0. Single-producer lanes also
credit Leslie Lamport's SPSC ring (1983) and Paul Adenot's `ringbuf.js`.

## Settled

Ruled by the maintainer, S-D1 to S-D3 on 2026-12-22 (details under "Decisions" below):

- **S-D1** Row 2 of the table below, `createWorkerSet` over lanes, is PARKED.
  Reopen only on a new mechanism.
- **S-D2** For `map()`: `transport` defaults to `"auto"`, so an isolated page
  uses shared memory. (`createWorkerSet` has no `transport` option.)
- **S-D3** Row 1, how `map()` hands out items: the ticket counter only. Two
  items in flight over messages, with a guard, is recorded and parked
  (research/map-counter.md).
- The peer range stays `@zakkster/lite-worker` ^1.4.0: nothing that ships needs
  `mailbox()` (1.5.0).

- **S-D4** A pull-mode set (jobs keep arriving, any free worker takes the next)
  is wanted: a new, opt-in mode beside `createWorkerSet`, which still never
  steals. Not before lite-worker releases `mpmc()`. Confirmed 2026-12-26.

## Track S -- SharedArrayBuffer transport (row 1 built, row 2 parked, row 3 planned)

**Sequencing (maintainer, 2026-10-18):** the lite-signal 1.6.0 release has the highest
priority. Track S does not start before it ships, and it is blocked on lite-worker
track M in any case. Suite-wide order: `../Research/SUMMARY.md` section 1 (wave 5).
**Both conditions are met (2026-12-22):** lite-signal 1.6.0 is published, and track M's
single-producer `mailbox()` shipped in lite-worker 1.5.0.

### Problem (already disclosed by this package)

- On the message path results come back as transferred ArrayBuffers: a per-worker scratch buffer
  ping-pongs, through `handle.send` of the default transport.
- This package's own dispatch code is gated < 8 B/op over the loopback. The
  real-thread cost is mostly Node's MessagePort: on the main thread 363 B/job
  on Node 26 and 479 B/job on Node 22 for the bare message, 448 B and 596 B for
  a whole `createWorkerSet` job (re-measured 2026-12-22,
  `research/worker-set.md` section 2; the ~1.1 and ~1.4 KB given here before
  were too high).
- E10 names the fix, "a SharedArrayBuffer ring transport", as a separate
  research item. This track is that item. It was to make the pool the **first
  consumer** that lite-worker's mailbox needs (lite-worker M-D4); with row 2
  parked, it does not.

### The right structure per mode

Applying `../LiteWorker/RESEARCH.md` section 3 (pick the weakest structure
that covers the topology):

Status 2026-12-26: row 1 is built and part of 1.2.0, row 2 is PARKED (E12),
row 3 is planned, after lite-worker's `mpmc()` is released (S-D4).

| Mode | Topology | Structure | Why not Vyukov MPMC here |
|---|---|---|---|
| `map(items)` | a fixed batch of K items -> any of N workers | an **atomic ticket counter**: a ticket is taken by compare-exchange over a shared `Float64Array` of items; results written by index into a shared results array; a done counter | The batch is known up front, so there is nothing to enqueue. A counter needs no per-cell protocol. |
| `createWorkerSet` submit / post | targeted job -> worker i; result worker i -> main | **one SPSC lane per worker, per direction** (lite-worker `mailbox()`) | Placement is fixed and stealing is forbidden, so each end has exactly one claimant. Per-worker FIFO (E8) is the lane order itself. |
| (planned) pull-mode service set | streaming jobs -> any free worker | **Vyukov bounded MPMC**, with recovery | This is the one mode his queue exists for. It is a mode of its own, since `createWorkerSet` never steals, and it needs the death recovery in `../LiteWorker/RESEARCH.md` 4.1. |

### Failure contract (must not regress)

Written for rows 1 and 2 together. The `createWorkerSet` point belongs to
row 2, which is parked.

- `map()`: a worker throw or death **rejects the batch** today. Keep that
  contract (a shared batch whose items were all done when the error arrived
  resolves, and the pool is poisoned). The ticket counter needs no in-flight recovery, because the batch
  fails closed.
- `createWorkerSet`: per-worker isolation, kill and respawn. On respawn, the
  main side resets that worker's lanes, which is safe because the only other
  party is dead. A job claimed but not published is invisible in an SPSC lane
  and is rejected like today's in-flight job. This avoids the Vyukov
  claim-then-die wedge, measured in `../LiteWorker/RESEARCH.md` 7.2.
- Without cross-origin isolation, `map()` falls back to the transfer path with
  the same results. The option mirrors frameChannel's mode:
  `transport: "auto" | "shared" | "transfer"`, where `"shared"` throws without
  isolation and `"auto"` degrades (S-D2).

### Gates (planned)

Written for rows 1 and 2 together, before the work. What row 1 has:
`test/MapCounter.test.js` in `npm test`, `npm run torture:shared` and
`npm run browser`; no timing gate. research/map-counter.md says what each sees.

DETERMINISTIC tier, in `npm test`:

- ~~**Allocation over real threads**, not only the loopback: the ~1.1-1.4
  KB/job falls to 0 B/job on the shared path (a count, so it gates).~~
  STRUCK 2026-12-22, refuted by measurement: each wait on the main thread
  allocates about 280 B (about 365 B with 100 us jobs), and waits per job depend on
  timing. Bytes per job over real threads are REPORTED, never a gate
  (`research/worker-set.md` E12).
- The existing conservation torture (40,000-job kill / respawn, FIFO, crash,
  hang, retention, break controls) re-run over the shared transport.
- Parity: identical results to the transfer path for the same inputs.
- The torture lanes from lite-worker track M (wrap start near 2^31, slow
  consumer, termination, racy control failing in the contended lane).

STATISTICAL tier, once per release, under `quiet-lock.mjs`:

- Interleaved A/B, transfer vs shared, for short jobs (where transport
  dominates), K rounds, a HOST verdict. CPU time reported.

REPORTED tier:

- Jobs/s tables with provenance only.

### Order

1. DONE: lite-worker track M shipped `mailbox()` (1.5.0).
2. DONE: research on `createWorkerSet` over SPSC lanes. Result: PARKED (E12).
3. DONE: research on how `map()` hands out items (S-D3): the ticket counter,
   two items in flight over messages, and chunks. Ruled: the counter only.
4. DONE (1.2.0): the ticket counter in `map()`, its ADR
   (research/map-counter.md), its gates and docs. The counter needs no
   `mailbox()`, so the peer range stays.
5. WAITS for a lite-worker release with `mpmc()`: the pull-mode set (S-D4). First
   a research burst with a proposal: API, what happens to the jobs of a dead
   worker, pages without isolation, the peer range. No code before its ruling.

## Decisions

- **S-D1** Adopt track S at all, given that it ties the pool's isolation
  story to COOP/COEP. On GitHub Pages that means a service-worker header shim
  (E10). RULED 2026-12-22 for `createWorkerSet` over lanes: "Park it".
- **S-D2** Default `transport`: `"auto"` (degrades) or `"transfer"` (opt-in
  only). RULED 2026-12-22 with S-D1: parked, so no `transport` option then.
  RULED later on 2026-12-22, for the `map()` counter: `"auto"`.
- **S-D3** `map()` ticket counter first (independent, recommended) or wait
  and ship the `map()` counter and the `createWorkerSet` lanes together. RULED
  2026-12-22: "Research both next", the ticket counter beside two items in
  flight over messages. RULED later on 2026-12-22, after that research:
  "Counter only".
- **S-D4** Whether a pull-mode service set (the true Vyukov MPMC use) is ever
  wanted. RULED: yes, as a new opt-in mode, after lite-worker releases `mpmc()`
  (maintainer, 2026-10-18 as M-D2a in `../LiteWorker/ROADMAP.md`, confirmed
  here 2026-12-26). `createWorkerSet` stays as it is: it never steals.
