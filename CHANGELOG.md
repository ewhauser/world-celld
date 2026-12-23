# Changelog

All notable changes to this project will be documented in this file.

## 0.13.1 (2026-12-23)

## What's Changed
* ci: retry the registry read-back until npm pack resolves the release by @ewhauser in https://github.com/ewhauser/world-celld/pull/130
* chore(deps): bump hono from 4.13.16 to 4.13.26 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/132


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.13.0...v0.13.1

## 0.13.0 (2026-12-19)

## What's Changed
* ci: wait up to ten minutes for npm to expose a published version by @ewhauser in https://github.com/ewhauser/world-celld/pull/126
* feat: choose the callback token per delivery origin (WORKFLOW_CALLBACK_TOKEN_URLS) by @ewhauser in https://github.com/ewhauser/world-celld/pull/129


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.12.0...v0.13.0

## 0.12.0 (2026-12-09)

## What's Changed
* feat: authenticate flow-route deliveries with a callback secret and declare queueAuthMode by @ewhauser in https://github.com/ewhauser/world-celld/pull/116
* feat!: upgrade to Workflow 5.8 and create spec 9 single-orchestrator runs by @ewhauser in https://github.com/ewhauser/world-celld/pull/119
* feat: live event feed (events.subscribe) for spec 9 runs by @ewhauser in https://github.com/ewhauser/world-celld/pull/118
* fix: refuse out-of-band wait_completed on spec 9 runs and update to Workflow 5.9.2 by @ewhauser in https://github.com/ewhauser/world-celld/pull/120
* feat: runs.waitForTerminalStatus long poll for run.returnValue by @ewhauser in https://github.com/ewhauser/world-celld/pull/122
* feat: events.createBatch writes a suspension's step and wait events in one fenced run-cell call by @ewhauser in https://github.com/ewhauser/world-celld/pull/123
* feat: batched Queue sends (Queue.queueBatch) over a send-batch worker route by @ewhauser in https://github.com/ewhauser/world-celld/pull/124
* feat: workload identity (OIDC) for app ↔ fleet auth, both directions by @ewhauser in https://github.com/ewhauser/world-celld/pull/121


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.11.0...v0.12.0

## 0.11.0 (2026-11-22)

## What's Changed
* chore(deps): bump hono from 4.13.11 to 4.13.16 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/107
* test: run celld with its default node lease and guard lease headroom under load by @ewhauser in https://github.com/ewhauser/world-celld/pull/115
* feat!: support atomic start hooks for Eve 1.1 by @ewhauser in https://github.com/ewhauser/world-celld/pull/112


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.10.1...v0.11.0

## 0.10.1 (2026-11-21)

## What's Changed
* chore(deps): upgrade eligible Workflow adapter packages by @ewhauser in https://github.com/ewhauser/world-celld/pull/109


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.10.0...v0.10.1

## 0.10.0 (2026-11-06)

## What's Changed
* chore: upgrade eligible Workflow packages to 5.0.4 and 5.2.2 by @ewhauser in https://github.com/ewhauser/world-celld/pull/103
* chore: upgrade World packages to 5.0.5 with replay-safe runtime by @ewhauser in https://github.com/ewhauser/world-celld/pull/104
* feat: support forced hook claims and hook token retention by @danXyu in https://github.com/ewhauser/world-celld/pull/105

## New Contributors
* @danXyu made their first contribution in https://github.com/ewhauser/world-celld/pull/105

**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.9.2...v0.10.0

## 0.9.2 (2026-10-21)

## What's Changed
* Upgrade eligible Workflow packages with restart compatibility coverage by @ewhauser in https://github.com/ewhauser/world-celld/pull/99
* test: type-check the test suite in pnpm typecheck by @ewhauser in https://github.com/ewhauser/world-celld/pull/101
* chore(deps): bump hono from 4.13.7 to 4.13.11 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/100


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.9.1...v0.9.2

## 0.9.1 (2026-10-13)

## What's Changed
* chore: qualify stable Workflow 5 packages for world-celld by @ewhauser in https://github.com/ewhauser/world-celld/pull/93
* fix: repair hook index records stranded by an interrupted creation by @ewhauser in https://github.com/ewhauser/world-celld/pull/96


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.9.0...v0.9.1

## 0.9.0 (2026-10-06)

## What's Changed
* feat: support World spec v8 and deliver demo queues by @ewhauser in https://github.com/ewhauser/world-celld/pull/90


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.8.1...v0.9.0

## 0.8.1 (2026-10-02)

## What's Changed
* fix: harden workflow fault recovery by @ewhauser in https://github.com/ewhauser/world-celld/pull/87
* chore(deps): bump hono from 4.13.2 to 4.13.7 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/88


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.8.0...v0.8.1

## 0.8.0 (2026-09-27)

## What's Changed
* test(perf): add a run-bearing mode to the MinIO queue benchmark by @ewhauser in https://github.com/ewhauser/world-celld/pull/78
* feat(queue): accept inline run-bearing Queue bodies at delivery by @ewhauser in https://github.com/ewhauser/world-celld/pull/79
* feat(queue): support run-scoped Queue idempotency claims by @ewhauser in https://github.com/ewhauser/world-celld/pull/81
* perf(queue): keep small run-bearing bodies inline in the broker by @ewhauser in https://github.com/ewhauser/world-celld/pull/80
* perf(queue): keep new runs' idempotency claims in the run cell by @ewhauser in https://github.com/ewhauser/world-celld/pull/82
* feat(streams): read, append, and expire segment-layout streams by @ewhauser in https://github.com/ewhauser/world-celld/pull/83
* perf(streams): store new streams in segment rows by @ewhauser in https://github.com/ewhauser/world-celld/pull/84
* chore(deps): bump zizmorcore/zizmor-action from 0.6.3 to 0.6.4 in the github-actions group across 1 directory by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/62
* test(smoke): keep the retention-restart Queue payload in object storage by @ewhauser in https://github.com/ewhauser/world-celld/pull/85
* Limit Dependabot to security updates by @ewhauser in https://github.com/ewhauser/world-celld/pull/63


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.7.0...v0.8.0

## 0.7.0 (2026-09-27)

## What's Changed
* test(perf): cover mixed workflows, sustained load, and node failover by @ewhauser in https://github.com/ewhauser/world-celld/pull/64
* feat!: require celld v0.6.0 by @ewhauser in https://github.com/ewhauser/world-celld/pull/67
* perf(queue): dispatch consumer batches without a fill wait by @ewhauser in https://github.com/ewhauser/world-celld/pull/69
* perf(codec): use native base64 and a faster fallback by @ewhauser in https://github.com/ewhauser/world-celld/pull/70
* perf(runs): list runs inside the fleet in one round trip by @ewhauser in https://github.com/ewhauser/world-celld/pull/74
* perf(indexes): publish run mutations to indexes inside the fleet by @ewhauser in https://github.com/ewhauser/world-celld/pull/72
* perf(runs): keep idempotent run replays read-only by @ewhauser in https://github.com/ewhauser/world-celld/pull/75
* perf(events): honor preloadEvents on lazy hook resume by @ewhauser in https://github.com/ewhauser/world-celld/pull/71
* perf(streams): negotiate 512-chunk stream batches by @ewhauser in https://github.com/ewhauser/world-celld/pull/73
* perf(retention): finish small terminal cleanups in one pass by @ewhauser in https://github.com/ewhauser/world-celld/pull/76
* perf(retention): expire streams in pages of up to 256 chunks by @ewhauser in https://github.com/ewhauser/world-celld/pull/77


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.6.0...v0.7.0

## 0.6.0 (2026-09-16)

## What's Changed
* feat!: upgrade Workflow packages and require World spec v7 by @ewhauser in https://github.com/ewhauser/world-celld/pull/59


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.5.0...v0.6.0

## 0.5.0 (unreleased)

### Breaking changes

- Internal Queue delivery now requires the `QueueDeliveryRpc` named entrypoint.
  Deploy matching consumer and primary worker scripts together; the former
  `/v1/queue/deliver` route is removed with no fallback.

- Require celld v0.5.0. Stop the entire old fleet before starting v0.5.0 nodes;
  mixed-version fleets and older runtime compatibility are not supported.
- Configure worker variables in deployment `vars`. Removed `CELLD_VAR_*` node
  overrides are not supported; both scripts must deploy the same `WORLD_SECRET`.
- Remove `CELLD_STORAGE_PROBE`, `CELLD_OUTPUT_GATE`, and `CELLD_OTEL_SINK` from
  node environments. Use `CELLD_OTEL=1` for bucket telemetry or a collector base
  URL for OTLP. Storage checks and durability gating are mandatory.

### Improvements

- Adopt the runtime's native Queue batching, alarm, storage, and recovery
  improvements with the existing World retention and payload-storage design.
- Document opt-in telemetry and development variables; verify persisted bucket
  telemetry in the native runtime smoke.
- Update runtime pins and verified downloads, and ship the
  [upgrade guide](docs/celld-v0.5-upgrade.md) in the npm package.

## 0.4.1 (2026-08-24)

## What's Changed
* fix: harden remote transport failure handling by @ewhauser in https://github.com/ewhauser/world-celld/pull/34
* test: enforce real celld restart recovery by @ewhauser in https://github.com/ewhauser/world-celld/pull/36
* test: cover index compaction alarm recovery by @ewhauser in https://github.com/ewhauser/world-celld/pull/37
* test: harden index compaction rollback coverage by @ewhauser in https://github.com/ewhauser/world-celld/pull/38
* test: harden StreamDO corruption handling by @ewhauser in https://github.com/ewhauser/world-celld/pull/39
* test: harden configuration and malformed input handling by @ewhauser in https://github.com/ewhauser/world-celld/pull/40
* fix: enforce negative apply-event contracts by @ewhauser in https://github.com/ewhauser/world-celld/pull/41


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.4.0...v0.4.1

## 0.4.0 (2026-08-22)

## What's Changed
* chore: test against celld v0.3.0 by @ewhauser in https://github.com/ewhauser/world-celld/pull/31
* feat: add configurable workflow retention by @ewhauser in https://github.com/ewhauser/world-celld/pull/33


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.3.2...v0.4.0

## 0.3.2 (2026-08-19)

## What's Changed
* fix: compact expired-run lifecycle fences by @ewhauser in https://github.com/ewhauser/world-celld/pull/29


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.3.1...v0.3.2

## 0.3.1 (2026-08-19)

## What's Changed
* perf: reduce runs.list RPC fanout by @ewhauser in https://github.com/ewhauser/world-celld/pull/21
* perf: remove unused correlation index by @ewhauser in https://github.com/ewhauser/world-celld/pull/23
* perf: bound QueueDO inflight deadline work by @ewhauser in https://github.com/ewhauser/world-celld/pull/24
* chore(deps-dev): bump @types/node from 22.20.1 to 26.1.2 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/4
* chore(deps-dev): bump the development-dependencies group across 1 directory with 2 updates by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/25
* perf: batch and long-poll stream I/O by @ewhauser in https://github.com/ewhauser/world-celld/pull/26
* perf: bound cleanup and batch Durable Object storage by @ewhauser in https://github.com/ewhauser/world-celld/pull/27
* perf: shard workflow indexes by @ewhauser in https://github.com/ewhauser/world-celld/pull/28


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.3.0...v0.3.1

## 0.3.0 (2026-08-16)

## What's Changed
* fix: split Release Please release and PR phases by @ewhauser in https://github.com/ewhauser/world-celld/pull/16
* feat: target Workflow 5 beta by @ewhauser in https://github.com/ewhauser/world-celld/pull/17
* fix: enforce Workflow 5 storage contracts by @ewhauser in https://github.com/ewhauser/world-celld/pull/19


**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.2.0...v0.3.0

## 0.2.0 (2026-08-16)

## What's Changed
* Patch vulnerable Hono test dependencies by @ewhauser in https://github.com/ewhauser/world-celld/pull/8
* chore(deps-dev): bump typescript from 5.9.3 to 7.0.2 by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/3
* Fix flaky harness teardown by @ewhauser in https://github.com/ewhauser/world-celld/pull/10
* Add terminal workflow retention by @ewhauser in https://github.com/ewhauser/world-celld/pull/11
* chore(deps): bump the production-dependencies group across 1 directory with 3 updates by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/1
* ci: automate releases with Release Please by @ewhauser in https://github.com/ewhauser/world-celld/pull/13
* chore(deps-dev): bump the development-dependencies group across 1 directory with 2 updates by @dependabot[bot] in https://github.com/ewhauser/world-celld/pull/12
* fix: exclude generated changelog from formatting by @ewhauser in https://github.com/ewhauser/world-celld/pull/15

## New Contributors
* @dependabot[bot] made their first contribution in https://github.com/ewhauser/world-celld/pull/3

**Full Changelog**: https://github.com/ewhauser/world-celld/compare/v0.1.1...v0.2.0

## 0.1.1 - 2026-08-15

- Publish through npm trusted publishing with OIDC provenance.
- Make npm registry readback the canonical, checksummed GitHub release artifact.

## 0.1.0 - 2026-08-15

- Initial `@workflow/world` implementation backed by celld Durable Objects.
- Durable workflow storage, streams, queues, retries, deduplication, and dead
  letters.
- Authenticated fleet RPC, deployable worker bundle, local development fleet,
  conformance tests, and the MinIO performance and loss harness.
