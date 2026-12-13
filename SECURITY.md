# Security

## What this repository is

A local experiment. The HTTP API and the payment provider are test fixtures that
run on a developer machine or a CI runner, next to Postgres, Kafka and Toxiproxy
from `compose.yaml`. Nothing here is deployed, no real payment provider is called,
and no real money, card data or personal data is involved.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting (the repository's **Security** tab →
**Report a vulnerability**). Do not open a public issue for something that exposes
a secret or a way to run code on a contributor's machine or on CI.

## Security review guidelines

For automated and human security review of pull requests.

### Threat model

- **Assets:** the CI token and runner, contributors' machines, and the integrity
  of the published results.
- **Trust boundaries:** pull requests from forks; npm dependencies and their
  install scripts; container images; the GitHub Actions used by the workflows.
- **Not a boundary:** the HTTP clients of the test servers. Both servers and
  every backing service listen on `127.0.0.1` only, and their only clients are
  the test harness and the experiment runner.

### Accepted by design; do not report

- No authentication, authorisation, TLS or rate limiting on the API or on the
  provider fake.
- The Postgres credentials `app` / `app` in `compose.yaml` and in the default
  `DATABASE_URL`. They belong to a throwaway local database.
- Plaintext Kafka listeners and a single-node cluster.
- `process.kill(process.pid, 'SIGKILL')` and dropped connections in
  `src/faults.ts` and the servers: that is the fault injection.
- Double charges in the designs that allow them (README, "Design"). They are the
  subject of the experiment.
- `DROP SCHEMA … CASCADE` in the schema reset functions, against the local
  database.

### Flag a change that

- Publishes a service on anything other than `127.0.0.1` (a `ports:` entry
  without the address, a server `listen` without a host, Toxiproxy bound to
  `0.0.0.0`).
- Adds a real credential, token, or a connection string to a non-local host, in
  code, tests, compose files, workflows or documentation.
- Points the code at a real payment provider or at any host other than loopback.
- Builds SQL by concatenating text that comes from a request (key, reference,
  amount, headers). Queries use parameters; the existing interpolations take
  constants and validated numbers only.
- Removes or raises the request limits in `src/http.ts` (body size, field and key
  length) without a stated reason.
- Lets the schema reset or the tests run against a database chosen by untrusted
  input, or widens what a reset drops beyond the `api` and `psp` schemas.
- Adds a dependency with an install script, or adds an entry to
  `pnpm.onlyBuiltDependencies`, without the reason in the PR description. That
  list is the allow-list for code that runs at install time.
- Replaces `pnpm install --frozen-lockfile` in CI, or changes `pnpm-lock.yaml` in
  a way the change to `package.json` does not explain.
- Changes a container image to a mutable or unofficial tag, or adds an image from
  a registry not already in use.
- Gives a job more than `contents: read`, other than the `commit` job of
  `experiment.yml`. That job publishes the results: it has `contents: write`,
  takes the report from the run job as an artifact, and executes nothing but
  git. Flag a change that makes it install dependencies or run code from the
  repository, or that gives the write token to the job that does.
- Adds `pull_request_target`, uses secrets in a job that runs code from a fork,
  or interpolates `${{ … }}` values from the event payload or from workflow
  inputs directly into a `run:` script. Inputs reach the shell through `env:`
  and are validated first.
- Broadens what a workflow commits beyond `results/`.
- Adds a download-and-execute step (`curl … | sh`) or an action from an owner not
  already in use.

### Severity

- **High:** a secret committed; code execution on CI or on a contributor's
  machine from a pull request or from a dependency; a workflow token that an
  untrusted contributor can use.
- **Medium:** a service reachable beyond loopback; SQL built from request data;
  an unpinned or unexplained supply-chain change.
- Everything listed under "Accepted by design" is not a finding.
