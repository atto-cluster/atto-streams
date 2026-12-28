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

A std-only model of the streams contract: consumer-group offsets, replay
within retention, tail eviction and at-least-once re-delivery. Each rule
carries a positive and a negative case:

- `consumer_group_offsets_advance_once_per_record` — one commit per
  consumed record.
- `replay_works_from_any_retained_offset` — rewind inside the window.
- `retention_evicts_the_tail_not_the_head` — an expired offset is told,
  not served.
- `unacked_records_are_redelivered` — no ack, no offset advance.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/streams.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

Derived from the README mission: durable partitioned streams, retention,
replay, consumer groups and explicit acknowledgment policies. Covered
today by the offset, retention and re-delivery cases; the broker/storage
integration contract is tracked as an issue in this repo.