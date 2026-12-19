# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the node lifecycle contract: validated startup,
draining shutdown, unique identity and durable restart. Each rule carries
a positive and a negative case:

- `startup_validates_before_serving` — a bad config never serves.
- `shutdown_drains_in_flight_work` — a drain is not a kill.
- `duplicate_node_ids_are_rejected` — identity is unique.
- `a_restart_resumes_from_durable_state` — state survives the process.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/node.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

Derived from the README mission: node lifecycle — startup validation,
enrollment, drain and restart. Covered today by the cases above;
enrollment handshake details are tracked as an issue in this repo.