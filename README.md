# Idempotency under failure: where duplicate charges come from

A payment request crosses several hops before money moves: client → HTTP API →
Postgres → Kafka → consumer → payment provider. Each hop delivers **at least once**
when something fails, so each one can turn a single logical request into two
charges. Idempotency keys, unique constraints, outboxes and Kafka's
"exactly-once" are the usual answers, and each covers some hops and not others.

This experiment injects failures at every hop and counts what each design lets
through. The main metric is simple, and its definition does not depend on the
machine (its value does, wherever a timeout or a lease races the provider's
latency; those runs sweep the ratio instead of fixing one):

> **charges at the payment provider per logical request.** The right answer is 1.

## Design

```
client ──HTTP──▶ API ──▶ Postgres (+ outbox) ──▶ Kafka ──▶ consumer ──▶ payment provider (fake)
```

The payment provider is a fake that records every charge it accepts. It can be
told to honour idempotency keys, like real providers do, or to ignore them.

**Phase 1 — HTTP and Postgres.** The API charges the provider directly. Designs:

| Id  | Design                                                                                                                                  |
| --- | --------------------------------------------------------------------------------------------------------------------------------------- |
| A   | No idempotency key (baseline)                                                                                                           |
| B   | Check-then-insert: look the key up, charge, then record it                                                                              |
| C   | Reserve first: insert the key (unique constraint), then charge; an expired reservation can be taken over, fenced by a generation number |
| D   | Transactional insert: insert the key, charge, record and commit in one transaction                                                      |
| E   | Advisory lock on the key's hash for the whole call                                                                                      |
| F   | C, plus the key forwarded to the provider                                                                                               |
| G   | C, plus a lookup at the provider on takeover: if a charge for the reference exists, record it instead of charging                       |

G is a common production answer when the provider does not honour keys but can be
queried (search by reference or metadata). A takeover is the only moment an earlier
attempt may have charged, so that is when G asks.

A key identifies one payment, but how firmly each design holds that binding
differs, and the weak designs are left weak on purpose. Every keyed design
(B–G) refuses (422) a key reused with a different amount or reference **once a
durable record of the key exists**. C, F and G create that record before charging
and keep it after an ambiguous provider failure (the lease is expired, not
deleted); the provider fake also refuses a forwarded key with another payload,
as real providers do. B, D and E have no record until a result is committed, so
two concurrent requests with one key and different payloads can both proceed in
B, and B, D and E lose the binding when a provider call fails. The experiment
always sends the same payload for every attempt of a logical request, so the
measured rates do not depend on this.

**Phase 2 — Kafka.** The API records the request and a consumer charges the
provider. Designs: dual write (commit, then publish) versus transactional outbox;
consumer committing offsets before or after processing; Kafka transactions with
`sendOffsets`; deduplication in the consumer's own Postgres transaction; key
forwarded to the provider.

**Faults.** Client timeout with retry; concurrent duplicates of one request;
process killed (`SIGKILL`) at chosen points (after the charge, before recording;
after publishing, before marking the outbox row; after processing, before the
offset commit); provider slow or timing out _after_ charging; consumer group
rebalance during processing; a provider that forgets idempotency keys after a
retention period; a provider request that is slow to _start_ charging, so that a
retry finds nothing yet. Crash points are explicit in the code and selected by
configuration, so every run can be reproduced.

In phase 1 the only network between the API and the provider is one HTTP call,
and its faults are injected at the provider fake itself: an answer delayed
until after the API gave up, or cut off mid-body, after the charge is
committed; or a request held before it charges. From the API's side that is what a slow or broken network looks
like, and it keeps the moment of the fault exact. Phase 2 has connections that
no fake stands behind (the API and the consumer to Kafka and Postgres); their
faults go through [Toxiproxy](https://github.com/Shopify/toxiproxy), which is
already part of `compose.yaml` and of the service smoke tests.

**Metrics, defined before any run.** Every rate is over **all** logical
requests of a run, including those that ended with no charge at all.

- **Safety:** share of requests with more than one provider charge.
- **Liveness:** share of requests with no `201` by the end of the client's retry
  budget (stranded), split by provider charges: 0, 1 or more than 1 (a request
  can be stranded and charged twice when every retry charges but every answer
  is lost).
- **Ledger consistency:** recorded payments whose charge id is missing from the
  provider's ledger or belongs to another request, and provider charges that no
  recorded payment points to (orphans).
- **Replay consistency:** retries answered `201` with a different payment or
  charge id than an earlier `201` for the same request.
- **Latency** (p50, p99) of the first `201` per request, which some designs pay
  for the guarantee.

The client's retry policy (attempts, backoff, timeout) and the provider's key
retention (forever, in the fake) are stated with each run, since every rate
depends on them.

## Predictions, recorded before any result

Written before the code, so the results can show which ones were wrong.
Confidence: **certain** (follows from the design), **likely**, or **guess**.

1. **A** charges twice on every retry after a timeout whose first attempt
   succeeded. _Certain; this is the baseline._
2. **B** charges twice under concurrent duplicates, more often as concurrency
   grows, and never under sequential retries. _Likely._
3. **C** stops concurrent duplicates, but a crash after the charge and before
   recording leaves the key reserved with no result. Retries then either fail
   forever (stranded) or, if the reservation expires so they can proceed, charge
   again. With the provider ignoring keys, no design that lives only in Postgres
   avoids both outcomes. _Likely._
4. **D** and **E** behave like C under crashes, and hold a lock for the whole
   provider call: when the provider is slow, latency and connection pool use grow
   with it. _Likely; the size of the effect is a guess._
5. **F** gives exactly one charge per request under every phase 1 fault. _Likely._
6. Dual write loses events when the process dies between commit and publish; the
   outbox loses none but publishes duplicates when the publisher dies after
   sending and before marking. _Certain for the mechanism; rates are what is
   measured._
7. A consumer that commits offsets after processing, with no deduplication,
   charges twice on a crash before the commit and on rebalances. _Certain for the
   mechanism._
8. Kafka transactions do not change 7: they make reading and writing **Kafka
   topics** atomic, and the charge is not a Kafka write. _Likely; the experiment
   checks it with the transactional consumer next to the plain one._
9. Deduplication in the consumer's Postgres transaction, plus the key forwarded
   to the provider, gives exactly one charge under every phase 2 fault. _Likely._

Added on 2026-11-27, with design G and before its code:

10. **G** gives one charge under every phase 1 fault where the earlier attempt's
    charge reached the provider before the takeover's lookup, with a provider that
    ignores keys. It charges twice when the earlier request is still in flight
    (sent, not yet committed) at lookup time: the lookup is check-then-act against
    the provider. Against a real provider whose search lags behind its writes, the
    window grows by that lag. _Certain for the mechanism; how often is measured._
11. **F** charges twice when a retry arrives after the provider has forgotten the
    key, even with everything else working; G does not depend on key retention.
    _Certain for the mechanism._

## Findings so far

Recorded as they turn up, before the full runs.

- **`FOR UPDATE` is redundant in design D.** D was first written with the usual
  `SELECT … FOR UPDATE` on the key row. Removing it changed no test: a second
  transaction already blocks on its `INSERT … ON CONFLICT`, waiting on the unique
  index for the first transaction's uncommitted row. The lock that serialises D
  is the insert, not the select.
- **The mechanism tests (`tests/integration/designs.test.ts`) match predictions
  1–5 so far**, at the level of single deterministic faults; how often each
  failure happens under random faults is for the fault runner. They also show
  what prediction 4 got wrong: D and E do **not** behave like C under a crash.
  C's reservation is committed on its own, so a crash after charging strands the
  request (or charges twice once the reservation expires); D's and E's state dies
  with the transaction, so the retry charges again at once.

- **A lease is not only a crash-recovery tool; it is also a second source of
  duplicates.** In C, if the provider is slower than the reservation lease, a
  retry takes the reservation over while the first attempt is still charging,
  and both charge. Fencing (a generation number checked on completion and
  release) keeps the stale attempt from overwriting the new holder's result or
  deleting its reservation, which an earlier version did. It cannot undo the
  second charge: the provider has already accepted both. That needs F.
- **F's guarantee has conditions.** The provider fake keeps idempotency keys
  forever. With a real provider, at most one charge per key holds only while the
  provider retains the key and the client keeps the key stable across retries;
  exactly one also requires that some attempt eventually gets through. With no
  reservation expiry, F strands a request after a crash just as C does.
- **Prediction 3 was incomplete.** "No design that lives only in Postgres avoids
  both outcomes" holds, but G does not live only in Postgres: asking the provider on
  takeover turns C's double charges after a crash or a late provider answer into
  one, with a provider that ignores keys (mechanism tests). Its remaining window is
  the in-flight request of prediction 10.
- **"Whether the provider charged" is unknown for longer than it looks.** `fetch`
  resolves when the headers arrive, so a response cut off mid-body, or a body
  that is not a charge, must be treated like a timeout. An earlier version turned
  both into a 500.

## Limits of the setup

- **Kafka is a single KRaft node.** Enough for the outbox, offset commits,
  rebalances and transactions; it cannot show leader elections, lost replicas or
  `acks` settings, which change what "published" means.
- **The provider fake answers lookups from the same database it writes to.** A real
  provider's search can lag its writes, which widens G's window (prediction 10).
- **Rates depend on the fault probabilities chosen.** The fault runner reports them
  as functions of those probabilities, not as frequencies to expect in production:
  the slow provider and the crash after the charge also run at 5 % and 20 %, and
  the lease against the slow provider at 0.375, 0.75 and 1.5 times its delay.
  The robust result is the mechanism: which design can produce a duplicate, and
  under which fault.

## Phase 1 results

One run of the matrix by the `Experiment` workflow: 500 logical requests per
cell, 10 in flight at once, seed 1, on a GitHub-hosted runner with Postgres 17.
Client policy: 8 attempts, 2 s per attempt, backoff from 100 ms to 2 s. Full
report, with every scenario's settings: [`results/phase1-seed1.json`](./results/phase1-seed1.json).

**Requests charged more than once, in percent of all requests:**

| Fault                       |    A |    B |    C | C (no expiry) |    D |    E |    F |    G |
| --------------------------- | ---: | ---: | ---: | ------------: | ---: | ---: | ---: | ---: |
| none                        |  0.0 |  0.0 |  0.0 |           0.0 |  0.0 |  0.0 |  0.0 |  0.0 |
| crash after reserve         |  0.0 | 11.4 |  3.6 |           0.0 | 11.0 |  8.8 |  0.0 |  0.0 |
| crash after charge          | 27.0 | 21.8 | 13.4 |           0.0 | 21.8 | 22.0 |  0.0 |  0.0 |
| crash after record          | 24.2 | 13.2 |  7.2 |           0.0 | 10.4 | 10.8 |  0.0 |  0.0 |
| slow provider               | 11.0 | 10.8 | 11.2 |          10.4 | 10.8 | 10.6 |  0.0 |  0.0 |
| provider forgets keys       | 10.8 | 10.4 | 10.8 |          11.2 | 10.6 | 11.0 | 10.6 |  0.0 |
| provider slow to commit     | 10.8 | 10.8 | 10.8 |          11.0 | 11.0 | 10.2 |  0.0 | 10.6 |
| concurrent duplicates       | 29.8 | 29.8 |  0.0 |           0.0 |  0.0 |  0.0 |  0.0 |  0.0 |
| lease shorter than provider | 20.6 | 21.4 | 21.2 |           0.0 |  0.0 |  0.0 |  0.0 |  0.0 |

**Requests with no `201` by the end of the retry budget, in percent** (faults
with none are left out):

| Fault               |   A |   B |   C | C (no expiry) |   D |   E |   F |   G |
| ------------------- | --: | --: | --: | ------------: | --: | --: | --: | --: |
| crash after reserve | 0.0 | 1.6 | 2.2 |          16.0 | 1.8 | 0.8 | 2.0 | 2.2 |
| crash after charge  | 0.8 | 0.8 | 1.6 |          15.6 | 0.4 | 1.0 | 1.4 | 1.8 |
| crash after record  | 0.6 | 0.8 | 0.6 |           5.4 | 1.2 | 1.6 | 1.4 | 1.0 |

No run recorded a payment that contradicts the provider's ledger, and none
refused a request.

How to read the crash rows: a `SIGKILL` takes down every request in flight,
not only the one that reached the crash point. With 10 requests in flight, most
of the damage of a crash is to the others, killed wherever they were. That is
why "crash after reserve", a point before any charge, still shows double charges
in B, D and E: the requests killed alongside had already charged.

**Against the predictions:**

- _Prediction 1._ **Held.** A charged 11.0 % of requests twice under the slow
  provider, where one provider answer in ten arrives after the API gave up.
- _Prediction 2._ **Half wrong.** B charged twice for every request that started
  as concurrent copies (29.8 %), as predicted. "Never under sequential retries" was
  wrong: under the slow provider B charged 10.8 % of requests twice with no
  concurrency involved, because it keeps no record of an attempt whose provider
  call failed. "More often as concurrency grows" was not tested: one concurrency
  level.
- _Prediction 3._ **Held.** With a lease, C charged 13.4 % of requests twice under
  a crash after the charge; with no expiry it charged 0.0 % twice and left
  15.6 % without a `201`.
- _Prediction 4._ **Wrong on crashes, not shown on latency.** D and E did not
  behave like C under a crash after the charge: 21.8 % and 22.0 % charged twice
  against C's 13.4 %, since their state dies with the transaction and the retry
  charges at once. They did avoid the lease's own duplicates (0.0 % and 0.0 %
  against C's 21.2 % when the lease is shorter than the provider). The predicted
  cost of holding a lock through the provider call did not show at this load:
  p99 under the slow provider was 1.1 to 1.2 s for every design.
- _Prediction 5._ **Held as "at most one", not "exactly one".** F charged no
  request twice under any fault the prediction covered, nor under the provider
  that is slow to commit. Under crashes 1.4 % to 2.0 % of requests ended the
  retry budget with no `201`, some of them never charged. Under a provider that
  forgets keys, F charged 10.6 % twice (prediction 11).
- _Predictions 6 to 9._ Phase 2.
- _Prediction 10._ **Held, both halves.** G charged no request twice under every fault in which the earlier charge had reached the provider.
  When the first request is slow to _start_ charging, the takeover's lookup
  finds nothing and G charged 10.6 % of requests twice, like the designs with no
  protection at the provider (C: 10.8 %). F, whose key the provider checks when the
  late request finally arrives, charged 0.0 %.
- _Prediction 11._ **Held.** With keys forgotten after 200 ms, F charged 10.6 % of
  requests twice and G 0.0 %.

So neither provider-side protection covers everything by itself: forwarding the
key (F) fails when the provider forgets it, and asking the provider (G) fails
while the earlier request is still on its way. They fail under different
faults.

What one run does not give: an interval around any of these rates, or how they
move with the seed, the concurrency or the retry policy. The seed fixes the
choices of a run, not its timing, and timing matters most where a crash kills
whatever is in flight: an earlier run of the same seed gave crash rates up to
5.4 points away from these (E under a crash after reserve: 14.2 % then 8.8 %),
while no other cell moved by more than 0.6.

## Running

Requires Node.js 22.18+, pnpm 10 and Docker.

```sh
pnpm install
docker compose up -d --wait   # Postgres, Kafka (KRaft, single node), Toxiproxy
pnpm check                    # typecheck, lint, format, unit tests
pnpm test:integration         # needs the services above
pnpm experiment               # the phase 1 matrix; --requests, --seed, --only VARIANT,FAULT
pnpm summary                  # median and range across the seeds in results/
```

`pnpm experiment` runs every design variant under every fault in
`src/runner/matrix.ts` and writes the full reports, settings included, to
`results/`. The API runs as a child process that is killed with `SIGKILL` at its
crash points and restarted on the same port; a kill takes down every request in
flight, at whatever step it was, as a real crash does. Every random choice
(crash draws, slow provider answers, which requests are duplicated, backoff
jitter) comes from the seed, so a run's choices can be repeated; its timing
cannot. Published numbers come from the `Experiment` workflow, on clean runners
with Postgres 17. It runs the matrix once per seed, in parallel, and commits the
full report of each run to `results/` (`phase1-seed<seed>.json`, and the table it
printed as `.txt`), with a summary of all of them (`phase1-summary.md` and
`.json`): for each cell, the median across seeds and the lowest and highest seed.

The Kafka client is
[`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript),
a binding to librdkafka. pnpm 10 does not run install scripts by default, so it is
allowed explicitly in `package.json` (`pnpm.onlyBuiltDependencies`); without it the
native binary is never installed.

## Status

- [x] Services and smoke tests: Postgres transactions, Kafka transactions
      (read_committed versus read_uncommitted), Toxiproxy latency.
- [x] Phase 1: payment provider fake, designs A–G, mechanism tests.
- [x] Fault runner: subprocess API with real `SIGKILL` and restart, seeded faults, metrics.
- [x] Phase 1 results from the `Experiment` workflow: one run, seed 1, nine faults.
- [ ] Phase 1 gaps: more seeds and runs per cell (crash rates move by several
      points between runs), more than one concurrency level.
- [ ] Phase 2: outbox, consumer designs, Kafka faults, results.
- [ ] Write-up.

## License

[MIT](./LICENSE)
