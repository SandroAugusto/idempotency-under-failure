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
retention period. Crash points are explicit in the code and selected by
configuration, so every run can be reproduced.

In phase 1 the only network between the API and the provider is one HTTP call,
and its faults are injected at the provider fake itself: an answer delayed
until after the API gave up, or cut off mid-body, always after the charge is
committed. From the API's side that is what a slow or broken network looks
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
  as functions of those probabilities, not as frequencies to expect in production.
  The robust result is the mechanism: which design can produce a duplicate, and
  under which fault.

## Running

Requires Node.js 22.18+, pnpm 10 and Docker.

```sh
pnpm install
docker compose up -d --wait   # Postgres, Kafka (KRaft, single node), Toxiproxy
pnpm check                    # typecheck, lint, format, unit tests
pnpm test:integration         # needs the services above
pnpm experiment               # the phase 1 matrix; --requests, --seed, --only VARIANT,FAULT
```

`pnpm experiment` runs every design variant under every fault in
`src/runner/matrix.ts` and writes the full reports, settings included, to
`results/`. The API runs as a child process that is killed with `SIGKILL` at its
crash points and restarted on the same port; a kill takes down every request in
flight, at whatever step it was, as a real crash does. Every random choice
(crash draws, slow provider answers, which requests are duplicated, backoff
jitter) comes from the seed, so a run's choices can be repeated; its timing
cannot. Published numbers come from the `Experiment` workflow, on a clean runner
with Postgres 17: it commits the full report of each run to `results/`
(`phase1-seed<seed>.json`, and the table it printed as `.txt`).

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
- [ ] Phase 1 results from the `Experiment` workflow.
- [ ] Phase 2: outbox, consumer designs, Kafka faults, results.
- [ ] Write-up.

## License

[MIT](./LICENSE)
