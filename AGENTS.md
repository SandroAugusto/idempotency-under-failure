# Instructions for agents working on this repository

Read by coding and reviewing agents (Codex, Claude Code, and similar). `README.md`
is the specification: the designs, the faults, the metrics and the predictions.
Read it first.

## What this project is

An experiment that counts **charges at the payment provider per logical request**
under injected failures, for each common idempotency design. It is not a payment
service. Two consequences shape every change and every review:

- **The designs are specimens, not products.** A (no key) and B (check-then-insert)
  are meant to charge twice; C strands or double-charges after a crash; D and E
  hold a lock across the provider call; G asks the provider before charging again
  and still misses a charge that has not reached it yet. Those behaviours are the
  result being measured. Making a design safer than the pattern it stands for destroys the
  experiment.
- **The worst defect is a wrong count that looks right**: a harness that hides a
  duplicate, a fault that does not fire, a metric with the wrong denominator. A
  crash is cheap; a plausible wrong rate ends up in the write-up.

## Working on the code

- Node.js 22.18+ runs the TypeScript directly: no build step, relative imports
  carry the `.ts` extension, and only erasable syntax is allowed (no `enum`, no
  parameter properties, no namespaces).
- pnpm 10 only. `pnpm check` (typecheck, lint, format, unit tests) must pass;
  `pnpm test:integration` needs `docker compose up -d --wait`.
- Do not weaken `tsconfig.json` or `eslint.config.js` (strict, type-checked) and
  do not add `eslint-disable` or `@ts-expect-error` to make a change pass.
- A new dependency needs a reason in the PR description. A dependency with an
  install script must also be added to `pnpm.onlyBuiltDependencies`, on purpose.
- Everything in the repository is in English.

## Code Review Rules

### Design fidelity

- Each design in `src/api/designs.ts` implements exactly the pattern in the
  README's design table, and `resetApiSchema` gives it the constraint it relies on
  and no other. Flag a change that adds or removes a lock, a unique index, a
  transaction boundary, a retry or a deduplication step in one design, unless the
  README's design table and the tests change with it.
- Do not report the intended weakness of a design as a bug ("B has a race", "A has
  no idempotency"). Report it only when the code no longer matches the pattern.
- No design may deduplicate on `reference` when charging, and the provider fake
  never does. It exists so the provider's ledger can be grouped by logical
  request. The one reader is G, by definition: on a takeover it asks the provider
  for a charge with this reference and records it instead of charging. Flag any
  other use, and a lookup in G that runs anywhere but on a takeover.

### Ambiguous provider outcomes

- After the request to the provider has been sent, every failure (timeout, reset,
  non-201 status, truncated or malformed body) is one outcome: `ProviderError`,
  meaning _unknown whether it charged_. Flag any path that treats one of them as
  "not charged": deleting a reservation, answering a definite failure, or retrying
  inside the same attempt.
- The only definite "no charge" is the provider's 422 for a forwarded key reused
  with another payload (`ProviderKeyReusedError`).
- C, F and G expire a reservation's lease after an ambiguous failure; they never
  delete the row, because the row is what binds the key to its payload.

### Crash points

- A crash stands for `SIGKILL`. On the `CrashError` path the code may do only what
  a dead process does: send no response, and lose the connection together with
  any open transaction. Flag a `catch` or `finally` that releases a reservation,
  commits, records a result or answers the client after a crash point.
- Crash points are named in `src/faults.ts` and selected by configuration. Flag a
  fault that depends on timing or on `Math.random` outside the injected `random`.

### Leases and fencing

- Completing or releasing a reservation is conditional on the `generation` the
  holder received. Flag an `UPDATE` or `DELETE` on `api.payments` in C, F or G that
  is not.
- Lease arithmetic uses the database clock (`clock_timestamp()`) on both sides of
  every comparison. Flag a comparison that mixes it with `Date.now()`.

### Measurement

- "Charges per logical request" is read from the provider fake's own table
  (`psp.charges`, `chargesPerReference`), never from what the API recorded or
  answered. Flag a test or runner that asserts on API responses alone when the
  claim is about charges.
- The provider fake commits a charge before `respondDelayMs`, `beforeRespond` or a
  broken response: those faults mean "charged, and the caller does not know".
  The one hook that runs before the commit is `beforeCharge`, for the opposite
  claim, "arrived, not charged yet". Flag a fault that fires before the commit
  while the test or the README still claims the provider had charged, and a
  ledger read that does not wait for `providerIdle`.
- Every rate is over all logical requests of a run, including those that ended
  with no charge. Flag a denominator that drops stranded or failed requests.
- The API and the provider fake use separate connection pools. Flag code that
  shares one: it lets one side starve the other and changes what is measured.

### Tests

- Interleavings are made deterministic with the provider fake's `beforeRespond`
  hook and explicit promises. Flag a new sleep used to order events; the only
  legitimate sleeps wait for a lease to expire.
- A test that claims a mechanism must fail when the mechanism is removed. Flag a
  test that only restates the implementation or passes with the design swapped.

### Record of predictions

- The README's predictions were written before any result. Flag an edit that
  changes a prediction's text or confidence. Results and corrections go under
  "Findings so far", including the ones that show a prediction was wrong.
- A metric definition changes only in a PR that says so in its title.

### SQL and money

- Values reach SQL through parameters (`$1`). The only interpolated SQL is built
  from constants and from validated numbers (the schema's index choice, the lease
  interval). Flag request-derived text concatenated into a query.
- Amounts are positive safe integers in minor units. `bigint` columns come back
  from `pg` as strings: flag a comparison or sum that treats one as a number
  without converting it.

### Out of scope for review

Do not comment on naming or style that lint and Prettier accept, on the missing
authentication, TLS or rate limiting of the test servers, or on the credentials in
`compose.yaml` (see `SECURITY.md`).

## How to report

- One finding per comment, anchored to a line, most severe first.
- State the scenario concretely: _design, fault and interleaving → charges
  observed, charges expected_.
- Say whether you ran it. A finding you did not reproduce is marked `unverified`.
- No praise and no summary of the diff. If nothing is wrong, say so in one line.
- End every comment and review with a signature line, e.g.
  `— automated review (codex)`.
