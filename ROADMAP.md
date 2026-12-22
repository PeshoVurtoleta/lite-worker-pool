# lite-worker-pool roadmap

Baseline: `main` is 1.1.0 (`f53c98c`), with `createWorkerSet` service mode.
Tree clean on 2026-10-18. Depends on `@zakkster/lite-worker` ^1.4.0.

Positioning: zero-GC data-parallel fan-out over lite-worker. `map()` runs a
batch through a saturating job queue. `createWorkerSet` does targeted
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

Nothing in track S is settled. Decisions S-D1 to S-D4 below wait on the
maintainer.

## Track S -- SharedArrayBuffer transport (proposal, not scheduled)

**Sequencing (maintainer, 2026-10-18):** the lite-signal 1.6.0 release has the highest
priority. Track S does not start before it ships, and it is blocked on lite-worker
track M in any case. Suite-wide order: `../Research/SUMMARY.md` section 1 (wave 5).

### Problem (already disclosed by this package)

- Results come back as transferred ArrayBuffers: a per-worker scratch buffer
  ping-pongs (`WorkerPool.js:177`, `:535`, through `handle.send` at `:98`,
  `:480`).
- This package's own dispatch code is gated < 8 B/op over the loopback. The
  real-thread cost is Node's MessagePort: ~1.1 KB/job on Node 26 and
  ~1.4 KB/job on Node 22 (`research/worker-set.md` E10, `README.md:319-321`).
- E10 names the fix, "a SharedArrayBuffer ring transport", as a separate
  research item. This track is that item. It makes the pool the **first
  consumer** that lite-worker's mailbox needs (lite-worker M-D4).

### The right structure per mode

Applying `../LiteWorker/RESEARCH.md` section 3 (pick the weakest structure
that covers the topology):

| Mode | Topology | Structure | Why not Vyukov MPMC here |
|---|---|---|---|
| `map(items)` | a fixed batch of K items -> any of N workers | an **atomic ticket counter**: `i = Atomics.add(next, 0, 1)` over a shared `Float64Array` of items; results written by index into a shared results array; a done counter | The batch is known up front, so there is nothing to enqueue. A counter is wait-free and needs no per-cell protocol. |
| `createWorkerSet` submit / post | targeted job -> worker i; result worker i -> main | **one SPSC lane per worker, per direction** (lite-worker `mailbox()`) | Placement is fixed and stealing is forbidden, so each end has exactly one claimant. Per-worker FIFO (E8) is the lane order itself. |
| (hypothetical) pull-mode service set | streaming jobs -> any free worker | **Vyukov bounded MPMC**, with recovery | This is the one mode his queue exists for. It contradicts "never steals" and needs the death recovery in `../LiteWorker/RESEARCH.md` 4.1. Not proposed. |

### Failure contract (must not regress)

- `map()`: a worker throw or death **rejects the batch** today. Keep that
  contract. The ticket counter needs no in-flight recovery, because the batch
  fails closed.
- `createWorkerSet`: per-worker isolation, kill and respawn. On respawn, the
  main side resets that worker's lanes, which is safe because the only other
  party is dead. A job claimed but not published is invisible in an SPSC lane
  and is rejected like today's in-flight job. This avoids the Vyukov
  claim-then-die wedge, measured in `../LiteWorker/RESEARCH.md` 7.2.
- Without cross-origin isolation, everything falls back to today's transfer
  path with the same results. The option mirrors frameChannel's mode:
  `transport: "auto" | "shared" | "transfer"`, where `"shared"` throws without
  isolation and `"auto"` degrades (S-D2).

### Gates (planned)

DETERMINISTIC tier, in `npm test`:

- **Allocation over real threads**, not only the loopback: the ~1.1-1.4
  KB/job falls to 0 B/job on the shared path (a count, so it gates).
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

1. **Blocked on** lite-worker track M (M1 ADR and M3 SPSC lanes): the pool
   consumes `mailbox()` and does not grow its own ring.
2. **S1:** ADR for the transport option and the per-mode structures above,
   crediting Vyukov.
3. **S2:** `map()` ticket counter (independent of `mailbox()`; it can start
   after the S1 ADR).
4. **S3:** `createWorkerSet` over SPSC lanes.
5. **S4:** gates, docs, and the README update:
   - `README.md:390` ("Not a SharedArrayBuffer pool") becomes "SAB transport
     is opt-in under cross-origin isolation".
   - `README.md:319-321` and `research/worker-set.md` E10 get the measured
     result.
   - Bump the dependency to the lite-worker version that ships `mailbox()`.

## Decisions waiting on the maintainer

- **S-D1** Adopt track S at all, given that it ties the pool's isolation
  story to COOP/COEP. On GitHub Pages that means a service-worker header shim
  (E10).
- **S-D2** Default `transport`: `"auto"` (degrades) or `"transfer"` (opt-in
  only).
- **S-D3** `map()` ticket counter first (independent, recommended) or wait
  and ship S2 + S3 together.
- **S-D4** Whether a pull-mode service set (the true Vyukov MPMC use) is ever
  wanted. Today's answer in README is no: the set never steals.
