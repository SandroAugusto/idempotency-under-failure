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

**Phase 2 — Kafka.** The API records the request and answers `202`; a consumer
charges the provider. Kafka sits between accepting a payment and charging it, which
is what buys a real system its availability (the provider can be down while
requests are still accepted) and its decoupling. Those benefits are not measured
here. This phase only counts what the extra hops cost in duplicate and lost charges.

The API side is fixed for the whole phase: the request key is inserted under a
unique constraint (C's reservation, with no provider call), so a client retry
never creates a second logical request and the HTTP layer does not move the
results. The payment is published to one topic, keyed by the request key, so all
messages for one request land in the same partition.

Producer and consumer are varied one at a time, never as a cross product, so that
every duplicate or loss in a series has one possible source.

_Producer series_ (consumer fixed at K5):

| Id  | Design                                                                                                                                                                           |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| DW  | Dual write: commit the request, then publish. A retry of a request already recorded answers `202` and does not publish again, because the record is what the API deduplicates on |
| OB  | Transactional outbox: the request and an outbox row are committed in one transaction; a separate relay process publishes pending rows and then marks them sent                   |

_Consumer series_ (producer fixed at OB):

| Id  | Design                                                                                                                                                                     |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| K1  | Commit the offset, then charge (at most once)                                                                                                                              |
| K2  | Charge, then commit the offset, no deduplication (at least once)                                                                                                           |
| K3  | K2, with the offset committed through a Kafka transaction (`sendOffsetsToTransaction`) together with a record on a results topic; the charge stays outside the transaction |
| K4  | Deduplication in the consumer's own Postgres transaction: insert the request key under a unique constraint, charge, record the charge and commit, then commit the offset   |
| K5  | K4, plus the request key forwarded to the provider as its idempotency key                                                                                                  |

After an ambiguous provider failure, K2–K5 do not commit the offset, so the
message is delivered again. K1 has already committed it before the call, so the
message is not retried: one charge or none, never two from that path. The topic has several partitions and two consumer instances in
one group, so a partition can change owners during a run.

**Faults.** Client timeout with retry; concurrent duplicates of one request;
process killed (`SIGKILL`) at chosen points (after the charge, before recording;
after publishing, before marking the outbox row; after processing, before the
offset commit); provider slow or timing out _after_ charging; consumer group
rebalance during processing; a provider that forgets idempotency keys after a
retention period; a provider request that is slow to _start_ charging, so that a
retry finds nothing yet. Crash points are explicit in the code and selected by
configuration, so every run can be reproduced.

Phase 2 adds, each at a named crash point or through Toxiproxy:

- **API killed after the commit, before publishing** (DW).
- **Relay killed after publishing, before marking the outbox row** (OB).
- **Consumer killed after the charge, before the offset commit** (and, in K4 and
  K5, before its Postgres transaction commits).
- **Consumer killed after the offset commit, before the charge** (separates K1).
- **Zombie consumer:** a consumer stalls in the middle of a charge for longer than
  `max.poll.interval.ms`, the group gives its partition to the other instance, and
  the stalled one then finishes its charge. It is phase 1's lease shorter than the
  provider, with the group coordinator in place of the lease.
- **Connection between the relay and Kafka cut after a send**, with the idempotent
  producer (`enable.idempotence`) on and off.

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

In phase 2 the client gets a `202`, not a `201`, and the charge happens later, so
two definitions change for that phase only. After the client is done, the run
drains before the ledger is read: the outbox is empty and consumer lag is zero (or
a stated timeout passes), then the relay and every consumer stop taking new work,
including a stalled one, and the ledger is read only after the provider is idle
(`providerIdle`). Empty queues alone are not a drain: K1 commits before charging,
and a consumer that lost its partition can still be charging.

- **Liveness (phase 2):** share of requests with no provider charge after the
  drain (lost). It replaces "no `201` by the end of the retry budget".
- **Latency (phase 2)** (p50, p99): from the first `202` to the provider's charge.

Safety and ledger consistency keep their definitions; replay consistency applies
to the `202` answers (the same request must keep one payment id).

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

Added on 2026-12-16, before Phase 2 implementation or runs:

12. **K1, crash after commit.** If the committed operation is the API's
    database write in a dual write, a crash before publishing leaves a durable
    request with no Kafka event and no charge unless recovery republishes it.
    With an outbox row committed in the same transaction, the relay can publish
    after recovery. If the commit is instead the consumer offset, a crash
    after that commit will not cause normal redelivery of that record. An offset
    committed before the charge can therefore lose the charge.
    _Certain for the stated boundaries._

    _Note (2026-12-16): written before the design names were fixed. Its first
    boundary (the API's database write, then publish) is DW; its second (offset
    committed before the charge) is K1._

13. **Zombie consumer against K2–K5.** A consumer can lose its partition
    while an external charge is still in flight. Session timeout detects lost
    heartbeats; max poll interval bounds time between polls even if heartbeats
    continue. The new owner can replay an uncommitted record while the old
    worker still completes its charge. A stale offset commit may be rejected
    without undoing the charge. Plain process-then-commit can charge twice.
    Kafka transactions with a stable transactional.id fence an older producer
    epoch and atomically commit Kafka output and offsets; read_committed hides
    aborted output. They do not fence an external payment. A database
    deduplication record protects only effects atomic with that record, or
    effects protected separately at the provider. A stable provider key
    prevents duplicate charges within the provider's retention window.
    _Certain for these mechanisms; likely that the injected interleaving
    exposes the unprotected variants. Exact K2–K5 outcomes depend on their
    design boundaries._

14. **Idempotent producer under a network cut.** If the broker appended a
    batch but its acknowledgement is lost, a retry by the same idempotent
    producer with the same producer ID, epoch and sequence is deduplicated.
    If the cut lasts beyond the delivery timeout, the caller may still see an
    ambiguous failure. Resending the logical event as a new send or from a
    restarted producer can create another record. An outbox relay can likewise
    publish twice if it crashes after sending and before marking the row.
    _Certain for the scope of producer deduplication; likely for the observed
    retry, which depends on the cut and timeout._

15. **Consumer crash after charge, before offset commit.**
    K1: one charge. The offset was committed before the charge, so the record is
    not redelivered.
    K2: duplicate charge on redelivery.
    K3: duplicate charge on redelivery. Kafka aborts the transaction, but the
    external charge persists.
    K4: duplicate charge. The PostgreSQL transaction rolls back, allowing the
    replay to charge again.
    K5: one charge, provided the provider retains the idempotency key.
    _Certain for the stated interleavings; frequency depends on fault injection._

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

- **One partition count and two consumers per group.** Rebalances are induced by a
  stalled consumer, not by scaling or deploys; the mechanism is the same.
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

Five runs of the matrix by the `Experiment` workflow, seeds 1 to 5: 500 logical
requests per cell and run, 10 in flight at once, on GitHub-hosted runners with
Postgres 17. Client policy: 8 attempts, 2 s per attempt, backoff from 100 ms to
2 s. Full reports, with every scenario's settings: `results/phase1-seed<seed>.json`;
the summary below is [`results/phase1-summary.md`](./results/phase1-summary.md),
generated from them by `pnpm summary`.

Each cell is the median across the five seeds, with the lowest and highest seed
in brackets, in percent of all requests. A plain 0 means no seed saw a single
case: with 2,500 requests per cell, that still allows a rate of up to
0.12 % at 95 % confidence (rule of three).

**Requests charged more than once:**

| Fault                       |                A |                B |                C |    C (no expiry) |                D |                E |                F |               G |
| --------------------------- | ---------------: | ---------------: | ---------------: | ---------------: | ---------------: | ---------------: | ---------------: | --------------: |
| none                        |                0 |                0 |                0 |                0 |                0 |                0 |                0 |               0 |
| crash after reserve         |                0 |  11.0 (8.8–13.8) |    4.2 (2.2–4.8) |                0 |  11.8 (8.6–12.2) |  11.4 (8.2–13.2) |                0 |               0 |
| crash after charge          | 25.4 (22.8–27.6) | 21.4 (20.8–23.0) | 14.0 (13.0–15.6) |                0 | 21.4 (20.8–22.8) | 22.4 (20.2–23.6) |                0 |               0 |
| crash after record          | 24.2 (23.4–27.0) | 14.6 (11.6–16.2) |    5.6 (5.2–8.0) |                0 | 12.4 (10.4–14.2) | 14.4 (10.6–15.8) |                0 |               0 |
| slow provider               | 10.4 (10.0–12.0) | 10.6 (10.0–11.6) | 11.0 (10.0–11.6) | 10.6 (10.2–11.6) |  10.4 (9.6–12.0) | 10.6 (10.4–11.6) |                0 |               0 |
| provider forgets keys       | 10.8 (10.0–11.4) | 10.8 (10.2–11.0) |  10.8 (9.6–12.2) | 10.6 (10.2–11.8) | 10.8 (10.6–11.6) | 11.0 (10.0–11.6) | 10.4 (10.2–12.2) |               0 |
| provider slow to commit     | 10.6 (10.4–11.6) |  10.8 (9.8–11.4) |  11.0 (9.8–11.6) | 10.8 (10.4–11.8) | 10.4 (10.4–11.8) | 11.0 (10.2–11.4) |                0 | 10.6 (9.4–12.2) |
| concurrent duplicates       | 30.0 (28.4–30.8) | 30.0 (28.4–30.8) |                0 |                0 |                0 |                0 |                0 |               0 |
| lease shorter than provider | 21.0 (17.8–22.2) | 21.4 (19.6–22.0) | 20.8 (18.6–23.2) |                0 |                0 |                0 |                0 |               0 |

**Requests with no `201` by the end of the retry budget** (faults with none in
any seed are left out):

| Fault               |             A |             B |             C |    C (no expiry) |             D |             E |             F |             G |
| ------------------- | ------------: | ------------: | ------------: | ---------------: | ------------: | ------------: | ------------: | ------------: |
| crash after reserve |             0 | 0.8 (0.8–2.2) | 1.4 (1.4–2.4) | 15.2 (13.4–16.6) | 1.6 (0.8–1.8) | 1.8 (1.4–2.2) | 2.0 (1.4–2.2) | 1.6 (0.8–2.0) |
| crash after charge  | 0.8 (0.4–1.0) | 0.8 (0.6–1.4) | 1.2 (0.6–2.0) | 15.6 (14.0–16.6) | 1.6 (0.8–2.0) | 1.0 (0.4–1.6) | 1.2 (1.0–2.2) | 1.4 (1.2–2.0) |
| crash after record  | 1.2 (0.6–1.4) | 0.6 (0.2–1.0) | 1.0 (0.2–2.4) |    5.4 (5.4–5.8) | 0.4 (0.0–1.4) | 0.4 (0.4–1.4) | 1.0 (0.6–1.8) | 0.8 (0.6–1.8) |

No run recorded a payment that contradicts the provider's ledger, and none
refused a request.

How to read the crash rows: a `SIGKILL` takes down every request in flight,
not only the one that reached the crash point. With 10 requests in flight, most
of the damage of a crash is to the others, killed wherever they were. That is
why "crash after reserve", a point before any charge, still shows double charges
in B, D and E: the requests killed alongside had already charged. It is also why
the crash rates do not follow the crash probability (below).

**Sweeps.** Three faults also ran with one setting changed, everything else
equal (a unit test checks that):

| Fault                       |                A |                B |                C |    C (no expiry) |                D |                E |   F |   G |
| --------------------------- | ---------------: | ---------------: | ---------------: | ---------------: | ---------------: | ---------------: | --: | --: |
| slow provider, 5 %          |    5.0 (3.6–7.2) |    5.0 (3.6–7.0) |    5.2 (3.8–6.6) |    5.0 (3.6–7.2) |    5.2 (3.4–6.8) |    5.2 (3.6–7.4) |   0 |   0 |
| slow provider               | 10.4 (10.0–12.0) | 10.6 (10.0–11.6) | 11.0 (10.0–11.6) | 10.6 (10.2–11.6) |  10.4 (9.6–12.0) | 10.6 (10.4–11.6) |   0 |   0 |
| slow provider, 20 %         | 21.6 (19.2–22.6) | 21.4 (18.6–21.8) | 20.2 (18.6–22.2) | 21.4 (19.6–22.4) | 21.4 (19.0–22.8) | 21.2 (19.6–22.6) |   0 |   0 |
| crash after charge, 5 %     | 18.0 (16.2–19.4) | 14.0 (13.2–14.6) |    7.6 (6.4–8.0) |                0 | 14.6 (14.0–16.2) | 14.4 (13.2–16.0) |   0 |   0 |
| crash after charge          | 25.4 (22.8–27.6) | 21.4 (20.8–23.0) | 14.0 (13.0–15.6) |                0 | 21.4 (20.8–22.8) | 22.4 (20.2–23.6) |   0 |   0 |
| crash after charge, 20 %    | 34.4 (33.4–37.6) | 32.8 (28.4–36.0) | 24.0 (22.8–25.2) |                0 | 31.2 (30.6–32.2) | 32.6 (31.4–33.8) |   0 |   0 |
| lease shorter than provider | 21.0 (17.8–22.2) | 21.4 (19.6–22.0) | 20.8 (18.6–23.2) |                0 |                0 |                0 |   0 |   0 |
| lease 0.75 × provider delay | 19.8 (18.4–21.4) | 20.6 (18.6–22.4) | 21.2 (19.2–22.6) |                0 |                0 |                0 |   0 |   0 |
| lease 1.5 × provider delay  | 20.6 (19.4–21.4) | 20.6 (18.0–21.6) |                0 |                0 |                0 |                0 |   0 |   0 |

- The slow provider's rates follow its probability: about 5, 10 and 21 % for
  every design without protection at the provider, 0 for F and G. So these rates
  are set by the fault, not found by the experiment; what the experiment finds is
  which designs are exposed.
- The crash rates grow less than the probability (A: 18.0, 25.4, 34.4 % for a
  probability of 5, 10 and 20 %), because each crash also kills the requests
  around it. The order of the designs is the same at every probability.
- The lease has a threshold. C charged about 21 % of requests twice with a lease
  of 0.375 and 0.75 times the provider's delay, and 0 with 1.5 times: a retry can
  take the reservation over only while the first attempt is still charging. A and
  B have no lease and stay near 21 % at every setting, because the client gives
  up on an attempt at 500 ms and retries while the first is still at the provider.

**Against the predictions:**

- _Prediction 1._ **Held.** A charged 10.4 % (10.0–12.0) of
  requests twice under the slow provider, where one provider answer in ten
  arrives after the API gave up.
- _Prediction 2._ **Half wrong.** B charged twice for every request that started
  as concurrent copies (30.0 %, range 28.4–30.8), as predicted.
  "Never under sequential retries" was wrong: under the slow provider B charged
  10.6 % (10.0–11.6) of requests twice with no concurrency
  involved, because it keeps no record of an attempt whose provider call failed.
  "More often as concurrency grows" was not tested: one concurrency level.
- _Prediction 3._ **Held.** With a lease, C charged 14.0 % (13.0–15.6)
  of requests twice under a crash after the charge; with no expiry it charged
  none twice and left 15.6 % (14.0–16.6) without a `201`.
- _Prediction 4._ **Wrong on crashes, not shown on latency.** D and E did not
  behave like C under a crash after the charge: 21.4 % (20.8–22.8)
  and 22.4 % (20.2–23.6) charged twice against C's
  14.0 % (13.0–15.6), since their state dies with the
  transaction and the retry charges at once. The ranges do not overlap, and the
  gap holds at a crash probability of 5 % and 20 %. They did avoid the lease's own
  duplicates (none, against C's 20.8 % (18.6–23.2) when the
  lease is shorter than the provider). The predicted cost of holding a lock
  through the provider call did not show at this load: p99 under the slow
  provider was 1.1 to 2.3 s across seeds for every design but G, D and E included.
- _Prediction 5._ **Held as "at most one", not "exactly one".** F charged no
  request twice under any fault the prediction covered, nor under the provider
  that is slow to commit. Under crashes 1.0 % (0.6–1.8) to
  2.0 % (1.4–2.2) of requests ended the retry budget with
  no `201`, some of them never charged. Under a provider that forgets keys, F
  charged 10.4 % (10.2–12.2) twice (prediction 11).
- _Predictions 6 to 9._ Phase 2.
- _Prediction 10._ **Held, both halves.** G charged no request twice under every
  fault in which the earlier charge had reached the provider. When the first
  request is slow to _start_ charging, the takeover's lookup finds nothing and G
  charged 10.6 % (9.4–12.2) of requests twice, like the
  designs with no protection at the provider (C: 11.0 % (9.8–11.6)).
  F, whose key the provider checks when the late request finally arrives,
  charged none.
- _Prediction 11._ **Held.** With keys forgotten after 200 ms, F charged
  10.4 % (10.2–12.2) of requests twice and G none.

So neither provider-side protection covers everything by itself: forwarding the
key (F) fails when the provider forgets it, and asking the provider (G) fails
while the earlier request is still on its way. They fail under different
faults.

Where the ranges of two designs overlap, the five seeds do not order them: under
a crash after reserve, B, D and E (11.0 %, 11.8 % and 11.4 %, with ranges
8.8–13.8, 8.6–12.2 and 8.2–13.2) are not distinguishable. The seed fixes the choices of a run, not its timing,
and timing matters most where a crash kills whatever is in flight, so the crash
rows move the most between seeds. What the runs do not cover: more than one
concurrency level or retry policy.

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
- [x] Phase 1 results from the `Experiment` workflow: five seeds, nine faults, three sweeps.
- [ ] Phase 1 gaps: more than one concurrency level and retry policy.
- [x] Phase 2 design and predictions (12–15).
- [ ] Phase 2: producers DW and OB, consumers K1–K5, Kafka faults, mechanism tests.
- [ ] Phase 2 results.
- [ ] Write-up.

## License

[MIT](./LICENSE)
