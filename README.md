# world-celld

A [Workflow DevKit](https://useworkflow.dev) `World` backed by
[celld](https://github.com/denoland/celld).

`world-celld` stores workflow runs, hooks, and streams in celld cells. Scheduled
work is delivered through celld's native Queues, with run-bearing message bodies
stored in the fleet's object store. This gives Node applications a
self-hosted alternative to platform-specific Workflow backends.

> [!WARNING]
> `world-celld` is experimental and has not been proven in production. Its API
> and storage layout may change before 1.0.

## World protocol compatibility

This adapter serves World spec v8 and v9 runs with the Workflow 5 stable
packages, and creates spec v9 (single orchestrator) runs by default; see
[Spec 9 runs](#spec-9-runs-single-orchestrator). Spec v8 was a breaking upgrade
for applications using a v7 Workflow runtime: that runtime rejects a World
advertising v8. This adapter also rejects event writes to runs stamped v7, and
to runs stamped v10 or later. Keep the v7 adapter and matching Workflow
packages in place until those runs finish, then upgrade the application and
adapter together.

Event slots are allocated in the same transaction that stores each event, so
reads see a dense log and failed writes leave no gaps. No background sealing or
`noop` events are needed.

The adapter advertises the optional `hookForceClaim` and `hookRetention`
capabilities. `createHook({ experimental_force: true })` takes a token over from
the run holding it: that run journals `hook_disposed` naming the claimer, and a
delivery that had already resolved it fails with `HookForceClaimedError`, which
`resumeHook()` follows to the new owner. A token held by a run below spec v8 is
not taken; the creation gets a `hook_conflict` marked `victim-spec-version`.
With `minRetention` (`experimental_minRetention` before Workflow 5.9), a hook's token stays reserved after its run
ends until `tokenRetentionUntil`. `hooks.getByToken` still returns that hook,
but it cannot be resumed, and a forced creation takes it over silently.
Disposing the hook releases the token at once. The protocol is described in
[docs/index-sharding.md](docs/index-sharding.md#forced-hook-claims-and-token-retention).
Forced claims need a worker that has the `/v1/index/hooks/force-reserve`,
`complete-takeover` and `settle-takeover` routes, so deploy the worker before
the application.

### Atomic start Hooks (Eve 1.1)

With a Workflow SDK that supports `start({ hook })` (named
`experimental_hook` before Workflow 5.9), the adapter can admit a run and create its initial Hook together.
A duplicate token produces a `HookConflictError` naming the owning run; the
losing candidate creates no run or Hook. The caller's candidate run ID is
preserved, including when the queue delivery reaches storage first.

Deploy the new worker across the fleet **before** enabling atomic starts in
your application. `WORKFLOW_TARGET_WORLD=@ewhauser/world-celld` uses the
asynchronous `createWorld()` factory, which checks the connected worker before
advertising the capability. When constructing a URL-based World explicitly, use
`await createWorld(options)` for atomic starts. The synchronous
`createCelldWorld(options)` remains available for ordinary starts; it cannot
probe a remote worker, so it does not advertise that capability on its own.
Keep the app and worker compatible until existing deliveries drain.

**Breaking:** `createWorld()` now returns a `Promise<CelldWorld>`; it was
previously a synchronous alias of `createCelldWorld()`. Code that called it
directly must `await` it, or switch to `createCelldWorld()`. If the capability
probe fails for any reason other than a rejected secret, the World is still
created with atomic starts disabled (a warning is logged); such starts fail
with `START_HOOK_ADMISSION_DISABLED` rather than dropping the Hook.

### Spec 9 runs (single orchestrator)

Workflow's spec 9 engine drives each run from one orchestrator at a time,
runs steps inline, and writes fewer events: a background step only runs its
body, and an inline step is created by its first `step_started`. Workflow's
own benchmarks put time to first step about 80% and per-step overhead about
90% below spec 8. Against an in-process fleet with a 5 ms hop between the
application and the fleet, a three-step sequential workflow here finishes in
about 115 ms instead of 160 ms, with about 25% fewer events and fleet calls.

The adapter mints spec 9 when the connected worker fences in-band writes:

- **Storage.** Each run cell keeps a second counter beside its event sequence,
  the positions allocated to the orchestrator's (in-band) writes. An in-band
  write carrying a stale count is refused with `InBandSupersededError` (412)
  in the same transaction, before it touches any state, and `events.list`
  returns both counters (`snapshot`) read with the page. Out-of-band writes
  (background steps, `resumeHook()`, `cancel()`) move only the event sequence.
  Only the orchestrator completes a wait: an out-of-band `wait_completed` is
  refused with a 409 `wait-completion-in-band-only` before anything is written,
  so `run.wakeUp()` sends a wake message instead. Spec 8 runs still complete
  waits out-of-band.
- **Queue.** Deliveries report `deliveryCount` and `invocationStartedAt`. On a
  spec 9 run, `{ timeoutSeconds: 0 }` hands the message off (redelivered at
  once, not counted as an attempt) and any other delay redelivers the same
  message as an attempt. The run cell admits one orchestrator delivery at a
  time: a wake that arrives while one runs is acknowledged and covered by a
  re-run of the running delivery (up to 32, then a handoff), and a start,
  legacy resume, `run.wakeUp()` or recovery message waits for its turn. The
  fence keeps an overlap the gate's lease lets through correct.
- **Live event feed.** `events.subscribe` pushes a run's newly committed
  events to its running orchestrator. The feed is a long-poll read on the run
  cell (`waitForEvents`, up to 20 s, one request at a time per feed) that
  returns as soon as a commit lands, so a background step's outcome reaches
  the orchestrator without a queue hop or a full log load. With the feed live,
  an orchestrator with nothing left to run lingers on it for
  `WORKFLOW_ORCHESTRATOR_LINGER_MS` (5 s) before acknowledging, holding its
  Queue delivery, so a burst of outcomes lands on one warm invocation. At most
  `maxEventFeeds` feeds are open per World (32 by default); past that a
  delivery polls and does not linger, and `0` turns the feed off. A failed
  read ends the feed through `onError`, and the runtime falls back to its
  log-tail poll. Hook resumes come through the feed too, so a resume a
  lingering delivery consumes does not record `workflow.resume.total_ms`.
  With a 5 ms hop and every step in the background, a three-step sequential
  workflow drops from about 375 ms to 200 ms and a 3 × 5 fan-out from 480 ms
  to 280 ms, with less than half the full log loads (see
  `scripts/bench-event-feed.mjs`). The cost is about one feed read per event
  committed while a feed is live, the orchestrator's own writes included.

**Rollout.** Deploy the worker and its queue consumer across the fleet first.
`createWorld()` (which `WORKFLOW_TARGET_WORLD=@ewhauser/world-celld` uses)
probes the worker and creates spec 9 runs only against one that fences; the
synchronous `createCelldWorld()` cannot probe, so it keeps creating spec 8
runs. Then upgrade every application process that calls `start()`, resumes
hooks, receives webhooks, cancels runs or consumes the queue. Until all of them
run this release, set `WORKFLOW_SPEC_VERSION=8` on the upgraded ones.
`WORKFLOW_SPEC_VERSION=8` is also the opt-out; runs already created as spec 9
keep the spec 9 orchestrator. Spec 8 runs are unaffected either way.

**Rollback floor.** Once spec 9 runs exist, do not roll the worker or the
application back below this release: an older worker refuses writes to spec 9
runs (`RunNotSupportedError`), and an older application cannot drive them.
Reads still work and nothing is corrupted.

**In-flight runs from Workflow 5.0.x apps.** Do not move a run that an app
built with Workflow 5.0.x (or the 5.0 betas) started, and that has already
created a hook, onto an app built with Workflow 5.8. The newer SDK replays the
hook with a different token, so replay diverges at `hook_created` and the run
fails with `CORRUPTED_EVENT_LOG`. This is a Workflow SDK change, so it affects
every World. Keep such runs on the app they were compiled with until they
finish: give each build its own `CELLD_DEPLOYMENT_ID` and set
`WORKFLOW_DEPLOYMENT_URLS`, so each run's messages reach the build that started
it (see [Use it in an application](#use-it-in-an-application)). Runs started by the
5.1 and 5.2 apps finish on their compiled app this way, and the real-celld
smoke checks both.

Spec 10 (`experimental_rateLimit()`) is not supported yet: the adapter does
not reserve rate limit slots, so `WORKFLOW_SPEC_VERSION=10` creates spec 9 runs
with a one-time warning.

Run listing accepts either a single status or an array of statuses (OR matching).
An empty status array matches no runs.

## What it provides

- Workflow run, step, event, and hook persistence
- Durable streams
- Delayed work, retries, consumer-side deduplication, and dead-letter routing
- Configurable cleanup of terminal workflow payloads
- An authenticated HTTP connection between a Node application and a celld fleet
- An in-process fleet for local development and conformance testing

## Try the example

You need Node.js 22 or later and pnpm 11.

```sh
pnpm install
pnpm build
pnpm --dir examples/demo-app build
pnpm --dir examples/demo-app demo
```

The example starts an in-memory fleet and runs an order workflow through steps,
a sleep, an approval hook, and an output stream. It uses the same worker, cell
classes, and HTTP protocol as a celld deployment; only persistence and cell
routing are emulated.

See [`examples/demo-app`](./examples/demo-app) for the application and workflow
source.

## Use it in an application

Install the package from npm:

```sh
pnpm add @ewhauser/world-celld
```

Workflow DevKit can load the package from environment variables:

```sh
WORKFLOW_TARGET_WORLD=@ewhauser/world-celld
CELLD_FLEET_URL=http://fleet.internal:8080
CELLD_WORLD_SECRET=replace-with-a-secret
CELLD_CALLBACK_SECRET=replace-with-another-secret
WORKFLOW_BASE_URL=https://workflow.example.com
```

You can also construct the World directly:

```ts
import { createCelldWorld } from '@ewhauser/world-celld';

const world = createCelldWorld({
  fleetUrl: 'http://fleet.internal:8080',
  secret: process.env.CELLD_WORLD_SECRET!,
  baseUrl: 'https://workflow.example.com',
  // Keep completed, failed, and cancelled run payloads for 30 days.
  runRetentionMs: 30 * 24 * 60 * 60 * 1000,
});
```

`WORKFLOW_BASE_URL` (or `baseUrl`) is where the native Queue bridge delivers flow
requests. It must be reachable from every celld node.

### Authenticate flow-route deliveries

The Queue consumer delivers every message to the app's
`POST /.well-known/workflow/v1/flow` route. A request that reaches that route
can start runs, fail a running one, or re-trigger its steps, so set a callback
secret in production:

- On the worker, `vars.WORKFLOW_CALLBACK_SECRET` makes the consumer send it with
  every delivery as `x-workflow-callback-secret`.
- On the app, `CELLD_CALLBACK_SECRET` (or `createCelldWorld({ callbackSecret })`)
  makes the flow route refuse, with a 401, any delivery whose header does not
  match. The check uses a constant-time compare and runs before the request
  body is read, so a refused request never reaches the Workflow runtime or
  touches a run. The World then declares `queueAuthMode: 'skip'`, which tells
  the runtime that the World authenticates its own deliveries.

The runtime's own `'loopback'` mode does not fit this World: it checks a key
that the app's processes share through a local data directory, and the fleet's
Queue consumer has no access to that directory.

When neither a callback secret nor OIDC (below) is configured, the flow route stays unauthenticated and
the World declares no `queueAuthMode`. The runtime then logs at startup that the
World "declares no queueAuthMode". That warning is accurate: protect the route
at the network edge, or set the secret. The World does not refuse to start
without a secret, because that would break every existing deployment, local
`pnpm fleet:local` setups, and tests on upgrade. Workflow SDK v6 requires a
declared mode, so expect a future major release of this package to require the
secret.

Roll the secret out in this order, so no delivery is refused along the way:

1. Set `vars.WORKFLOW_CALLBACK_SECRET` on the primary worker and redeploy it.
   An app that does not check the header ignores it.
2. Set `CELLD_CALLBACK_SECRET` to the same value on every app the fleet
   delivers to, including each build in `WORKFLOW_DEPLOYMENT_URLS`, and
   restart them.

To rotate the secret, repeat both steps. Deliveries made between the two steps
are refused with a 401, which is not a permanent status, so the consumer
retries them with backoff and they go through once both sides match. A message
that is still refused after the consumer's `max_retries` (100 in the shipped
`celld-queue-worker` config) moves to the dead-letter queue, so keep that window
short.

### Authenticate deliveries with workload identity (OIDC)

Instead of a shared secret, or alongside one, the fleet can present a
short-lived OIDC token issued to its workload, and the app can verify it
against the issuer's published keys. No long-lived secret has to be copied
into the worker config or the apps.

- On the worker, `vars.WORKFLOW_CALLBACK_TOKEN_URL` names an HTTP source of
  the token. The Queue consumer reads it, caches it for up to a minute (never
  past a minute before its `exp`), and sends it with every delivery as
  `Authorization: Bearer <token>`. When no token can be read, the delivery is
  not attempted and the message is retried.
- On the app, `CELLD_CALLBACK_OIDC_ISSUER`, `CELLD_CALLBACK_OIDC_AUDIENCE`,
  and `CELLD_CALLBACK_OIDC_SUBJECTS` (comma-separated), or
  `createCelldWorld({ callbackOidc: { issuer, audience, subjects } })`, make
  the flow route refuse, with a 401, any delivery whose token is not signed by
  the issuer's keys, does not name the audience, has expired, or carries a
  subject outside the list. Keys come from the issuer's
  `/.well-known/openid-configuration`, or from `CELLD_CALLBACK_OIDC_JWKS_URL`
  (`jwksUrl`) when set, and are cached. The World declares
  `queueAuthMode: 'skip'`.

The subject list is required. An issuer such as a Kubernetes cluster signs
tokens for every workload it runs, and each workload chooses its own token
audience, so only the subject identifies the fleet.

With both a callback secret and OIDC configured, the app accepts a delivery
that carries either one. The app needs outbound HTTPS to the issuer. Set
`WORKFLOW_DEBUG=1` on the app to log why a token was refused.

#### On EKS

celld Workers have no filesystem, so the fleet Pods' projected
ServiceAccount token reaches the worker through a sidecar that serves the
token file on loopback. This example uses a dedicated audience and a
BusyBox web server; any static file server will do:

```yaml
# Fleet Pod spec additions
volumes:
  - name: world-celld-identity
    projected:
      sources:
        - serviceAccountToken:
            path: token
            audience: world-celld-callback
            expirationSeconds: 3600
containers:
  - name: callback-token
    image: busybox:1.37
    args: ['httpd', '-f', '-p', '127.0.0.1:8099', '-h', '/var/run/world-celld']
    volumeMounts:
      - name: world-celld-identity
        mountPath: /var/run/world-celld
        readOnly: true
```

The kubelet rotates the token file before it expires. Then configure both
sides:

```sh
# Primary worker vars
WORKFLOW_CALLBACK_TOKEN_URL=http://127.0.0.1:8099/token

# App
CELLD_CALLBACK_OIDC_ISSUER=https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE
CELLD_CALLBACK_OIDC_AUDIENCE=world-celld-callback
CELLD_CALLBACK_OIDC_SUBJECTS=system:serviceaccount:celld:world-celld
```

The issuer is the cluster's OIDC issuer URL
(`aws eks describe-cluster --query cluster.identity.oidc.issuer`). The
subject is `system:serviceaccount:<namespace>:<serviceaccount>` of the fleet
Pods. The app does not need an IAM OIDC provider or any AWS credentials: it
reads the issuer's public keys directly.

#### Moving from the callback secret to OIDC

1. Deploy the token source and set `vars.WORKFLOW_CALLBACK_TOKEN_URL` on the
   primary worker, keeping `WORKFLOW_CALLBACK_SECRET`. The worker now sends
   both, and apps keep checking the secret.
2. Set `CELLD_CALLBACK_OIDC_*` on every app the fleet delivers to and restart
   them. They accept either the secret or a token.
3. Remove `CELLD_CALLBACK_SECRET` from the apps, then
   `WORKFLOW_CALLBACK_SECRET` from the worker.

For overlapping Workflow builds, give each build a distinct `CELLD_DEPLOYMENT_ID`
and keep its compiled workflow endpoints available while any of its runs remain
active. Set `WORKFLOW_DEPLOYMENT_URLS` on every app that may accept hooks for those
runs and in the primary celld worker's private `vars` to the same JSON map, for
example `{"celld-default":"https://beta.internal","stable-v1":"https://stable.internal"}`.
The equivalent `createCelldWorld({ deploymentUrls: { ... } })` option configures
an app directly. Each URL must be an absolute HTTP(S) origin or base path without
credentials, query, or fragment. Keep every mapped destination reachable from
the Queue delivery worker. A mapped run's stored deployment ID selects its
callback build, including for messages queued before this setting was added;
new messages also snapshot their destination at enqueue. Missing mappings and
unavailable destinations remain retryable rather than acknowledging the work.
Keep the map and old build in service through the last old run and pending
delivery. Do not change an existing deployment ID to point at different
compiled workflow code. The in-process test queue accepts the same map.

## Deploy the worker

Before deploying, you need a celld v0.6.0 fleet, `esbuild` on `PATH`, and an
object store that meets celld's conditional-write requirements. Refer to the
[celld documentation](https://github.com/denoland/celld) for fleet and storage
setup.

**world-celld requires celld v0.6.0.** Older runtimes and node-level
worker-variable overrides are unsupported.

For an existing fleet, follow the [v0.6.0 upgrade and feature review](docs/celld-v0.6-upgrade.md).
A multi-node fleet uses fleet durability by default; stop every old celld node
before starting v0.6.0, because that is not a rolling upgrade.

Before either deploy, set `vars.WORLD_SECRET` in both copied Wrangler configs
to the same secret from your secret manager. Set optional
`vars.WORKFLOW_CALLBACK_SECRET` (or `vars.WORKFLOW_CALLBACK_TOKEN_URL`) in the primary config and
`vars.WORKFLOW_RETENTION_MS` there to the desired maximum workflow age
(for example, `"7776000000"` for 90 days). Use private deployment copies outside
source control: celld persists these variables in the deployment stored in the
fleet bucket. celld rejects `CELLD_VAR_*`; `.dev.vars` is read only by
`celld dev`, not by `celld deploy`.

No second storage service is required for queue payloads. celld v0.6.0 serves
the `WORKFLOW_QUEUE_PAYLOADS` binding from the existing fleet bucket under
`r2/workflow-world-queue-payloads/`. `r2_buckets` is the Wrangler-compatible
configuration key for that binding; it does not require Cloudflare R2.

Deploy the Queue consumer first, then the primary HTTP worker. The consumer
binds the primary worker's `QueueDeliveryRpc` named entrypoint; deploy matching
versions of both scripts during a maintenance window. The former internal
`/v1/queue/deliver` route is removed. The order matters:
the consumer deploy creates the Queue attachment; the primary deploy must go last
so it remains the fleet's public application.

From a source checkout:

```sh
celld deploy ./celld-queue-worker --bucket s3://my-cells-bucket
celld deploy ./celld-worker --bucket s3://my-cells-bucket
```

From an installed package, first copy the deployable worker into your project:

```sh
cp -R node_modules/@ewhauser/world-celld/celld-worker ./workflow-world
cp -R node_modules/@ewhauser/world-celld/celld-queue-worker ./workflow-world-queue
celld deploy ./workflow-world-queue --bucket s3://my-cells-bucket
celld deploy ./workflow-world --bucket s3://my-cells-bucket
```

If upgrading from the former QueueDO implementation, this is a hard queue
cutover. Existing `QueueDO` messages and dead letters are
not migrated into celld's native Queue; drain or otherwise account for them
before upgrading an existing fleet. The old QueueDO cell data becomes
unreachable after the binding is removed.

The worker rejects stateful requests unless `WORLD_SECRET` is configured in its
deployment. Use that same secret for the application
(`CELLD_WORLD_SECRET`). Start nodes with the storage and listener settings:

```sh
celld --bucket s3://my-cells-bucket \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise 10.0.0.12:8081
```

Keep deployment configs containing secrets out of source control. Keep
celld's internal listener on a trusted network; the World bearer token protects
the worker RPC routes, not celld's administrative endpoints.

Setting `vars.WORKFLOW_RETENTION_MS` to `"7776000000"` enables a fleet-wide
maximum workflow age of 90 days. Leave `WORKFLOW_RETENTION_MS` at `0` to disable that policy.

More deployment detail is in [`celld-worker/README.md`](./celld-worker/README.md)
and [`celld-queue-worker/README.md`](./celld-queue-worker/README.md).

For opt-in bucket or collector telemetry and local `.dev.vars` setup, see
the [operational examples](docs/celld-v0.6-upgrade.md#adopt-telemetry).

## How it works

```text
Workflow application
  |
  | authenticated HTTP RPC + binary stream batches
  v
celld worker router
  |-- scheduled       hourly maximum-age retention discovery
  |-- WorkflowRunDO  one cell per workflow run
  |-- RunCatalogDO   16 stable run-id shards; merged ordered listing
  |-- HookTokenDO    32 stable token-ownership shards
  |-- HookIdDO       32 stable hook-id lookup shards
  |-- StreamDO       stream chunks and run/stream indexes
  |-- object storage run-bearing queue payload bodies in the fleet bucket
  `-- native Queue producer
          |
          v
native Queue --> companion consumer --> QueueDeliveryRpc.deliver()
                                                        |
                                                        v
                         Workflow application /.well-known/workflow/v1/flow
```

The application-side package implements the Workflow `World` interface and
translates its storage and queue operations into JSON RPC calls. Stream chunk
writes and bounded long-poll reads use a binary batch route; stream control and
retention operations remain fixed, authenticated RPC methods. The worker routes
each request to the named cell that owns the data.

Index routing is a versioned hard-cutover protocol. Run catalog writes hash the
`runId` across 16 shards, while hook ownership and hook-ID lookup hash their
natural keys across 32 shards each. A single stateless worker request queries
all 16 catalog shards in parallel and merges their lexicographic pages before
authoritative RunDO reads. The RunDO is also the only permanent lifecycle
authority: hook shards and queue idempotency claims consult it directly, while
catalog expiry fences compact after bounded protocol leases. Token and hook-ID admission are
each transactional inside their natural-key shards. Exact claim IDs plus a
serialized cancellation fence resolve ambiguous delivery without pretending
the two ownership shards form a cross-Durable-Object transaction. Stateless cohesive index routes keep
catalog listing, terminal commits, hook finalization, and hook release to one
public request each while exposing the internal shard work in measurements.

The routing rationale and before/after RPC, storage, latency, and contention
evidence are recorded in [`docs/index-sharding.md`](./docs/index-sharding.md).
The expiry authority, producer/consumer map, bounded horizons, and
post-compaction costs are recorded in
[`docs/lifecycle-compaction.md`](./docs/lifecycle-compaction.md).

## Configuration

Application options can be passed to `createCelldWorld()` unless an environment
variable is shown below.

| Option                  | Environment variable       | Default                  |
| ----------------------- | -------------------------- | ------------------------ |
| `fleetUrl`              | `CELLD_FLEET_URL`          | required                 |
| `secret`                | `CELLD_WORLD_SECRET`       | required with `fleetUrl` |
| `callbackSecret`        | `CELLD_CALLBACK_SECRET`    | unset (route open)       |
| `callbackOidc`          | `CELLD_CALLBACK_OIDC_*`    | unset (route open)       |
| `baseUrl`               | `WORKFLOW_BASE_URL`        | `http://localhost:$PORT` |
| `deploymentId`          | `CELLD_DEPLOYMENT_ID`      | `celld-default`          |
| `deploymentUrls`        | `WORKFLOW_DEPLOYMENT_URLS` | unset                    |
| `runRetentionMs`        | `CELLD_RUN_RETENTION_MS`   | `0` (disabled)           |
| `streamLongPollMs`      | —                          | `20000`                  |
| `streamFlushIntervalMs` | —                          | `0`                      |
| `rpcTimeoutMs`          | —                          | `30000` (max `300000`)   |
| `maxEventFeeds`         | `CELLD_MAX_EVENT_FEEDS`    | `32` (`0` disables)      |

The deployed worker also accepts these celld variables:

| Variable                        | Default | Purpose                                                                                              |
| ------------------------------- | ------- | ---------------------------------------------------------------------------------------------------- |
| `WORLD_SECRET`                  | none    | Required bearer secret for RPC routes                                                                |
| `WORKFLOW_CALLBACK_SECRET`      | none    | Sent with deliveries as `x-workflow-callback-secret`; apps check it with `CELLD_CALLBACK_SECRET`     |
| `WORKFLOW_CALLBACK_TOKEN_URL`   | none    | Source of the OIDC token sent as `Authorization: Bearer`; apps check it with `CELLD_CALLBACK_OIDC_*` |
| `WORKFLOW_DEPLOYMENT_URLS`      | unset   | JSON map of pinned deployment IDs to callback URLs                                                   |
| `WORKFLOW_RETENTION_MS`         | `0`     | Maximum run age from creation; includes active runs                                                  |
| `WORKFLOW_RETENTION_BATCH_SIZE` | `128`   | Runs admitted by each cron sweep (maximum `1000`)                                                    |

Queue deadlines use fixed-width 13-digit epoch-millisecond keys. A requested
`delaySeconds` or handler redelivery timeout is accepted only when its deadline
leaves room for the 15-minute idempotency-claim window below the absolute
`9999999999999` limit. A suspension that cannot preserve that headroom becomes
a normal broker retry instead of being clamped. celld's native
producer delay is capped at 86,400 seconds, so the consumer chains longer waits
while preserving the absolute deadline and stable message identity. Long
test-mode waits are chunked at the host timer limit without changing this
deadline contract.

## Workflow retention

### Fleet-wide maximum age

Set the deployed worker's `WORKFLOW_RETENTION_MS` variable to expire every
workflow after a maximum age measured from `createdAt`. For example,
`7776000000` is 90 days. This policy applies to pending, running, completed,
failed, and cancelled runs.

The packaged worker declares an hourly UTC celld cron trigger. Each occurrence
scans one bounded creation-time catalog page and asks the authoritative run
cells to enforce the cutoff. A run cell immediately fences reads, writes, stream
activity, and queue payload work, removes its catalog entry, then finishes the
existing bounded stream, object-store queue-payload, and run-payload cleanup phases through
its durable alarm.
Repeated cron invocations and alarm retries are idempotent.

One occurrence admits at most `WORKFLOW_RETENTION_BATCH_SIZE` runs (default
`128`, maximum `1000`). If the fleet was down or a shorter policy creates a
backlog, later occurrences continue with the next oldest entries. Edit
`triggers.crons` in the copied `celld-worker/wrangler.jsonc` if hourly discovery
does not provide the desired expiration resolution or catch-up rate.

### Terminal payload retention

When `runRetentionMs` is greater than zero, a terminal transition atomically
records the run's `expiredAt` and arms its cell alarm. The complete run, event,
step, hook, and stream data remains readable until that deadline. Active and
pending runs are never eligible for automatic cleanup.

At expiration, the run cell fences new writes and removes the run's derived
indexes, stream chunks, object-store queue payloads, and durable run payloads.
Native Queue pointer messages can remain until celld's fixed four-day retention
expires; a pointer whose object-store body was removed is acknowledged as permanently gone
and cannot resurrect the run. Cleanup is a persisted, idempotent state machine. Each alarm processes
one bounded page, persists its progress, and re-arms the next alarm; an
interrupted phase records its error and retries with capped backoff.

Terminal hook and wait disposal uses the same alarm mechanism even when run
retention is disabled, so a terminal event never performs an unbounded storage
transaction.

The final state is a metadata-only tombstone, not an empty cell. It prevents a
delayed queue delivery or stale RPC from recreating an expired run. Reads and
writes against that run return `RunExpiredError`, and the run no longer appears
in listings. Tombstones contain no workflow input, output, event, step, hook,
stream, or queue payload.

The returned World exposes authenticated operational methods:

```ts
const status = await world.retention.getStatus(runId);
await world.retention.schedule(runId); // requires runRetentionMs > 0
await world.retention.cleanupNow(runId);
await world.retention.rearm(runId); // recover a missed or abandoned alarm
```

The retention deadline is pinned when the run becomes terminal. Changing the
configuration affects newly terminal runs; call `schedule()` explicitly for
an existing terminal run that has no cleanup record. If terminal retention and
fleet-wide maximum age are both enabled, the earlier deadline wins.

## Operational notes

- Delivery is at least once. Workflow steps and other external side effects
  must be idempotent.
- A concurrent enqueue with the same idempotency key returns a retryable `503`
  while broker publication is pending. Publication confirmation starts the
  normal deduplication window. If a producer stops before publication completes,
  its pending reservation can be replaced after five minutes. Broker delivery
  also confirms publication when the producer's confirmation was interrupted.
- Native Queue operations are administered with celld's `queue info`, `peek`,
  `pause`, `resume`, `purge`, and `redrive` commands.
- Run cells expose retention status, scheduling, immediate cleanup, and alarm
  recovery through `world.retention`.
- A new application URL applies to newly enqueued messages. Existing messages
  retain the callback URL with which they were created.
- Fleet restarts can interrupt in-flight callbacks; expired claims are
  delivered again.
- Size celld's node lease (`CELLD_TTL_MS`, default 10 seconds) for your
  object store's write latency under load, not when idle. celld renews the lease
  every third of the TTL. If a renewal cannot be confirmed before the previous
  lease expires, the node fences itself and halts, and its cells move to a peer.
  A two-second lease fenced a node under a burst of 128 offloaded queue messages
  against local MinIO
  ([#114](https://github.com/ewhauser/world-celld/issues/114)). Keep the
  default unless you have measured renewal latency (celld logs each attempt as
  `node_lease_attempt` with `elapsed_ms`) well below a third of a shorter TTL.

## Development

```sh
pnpm format
pnpm check
```

`pnpm check` runs formatting, linting, type checking, the build, tests, and the
worker and npm-package checks. The package check inspects the exact tarball and
installs it in a clean temporary consumer with lifecycle scripts disabled.
Oxlint runs its correctness, suspicious, and performance categories with
type-aware checks and warnings denied. The default test suite includes the
upstream `@workflow/world-testing` conformance suite and does not require celld.
To run the live fleet tests:

```sh
CELLD_FLEET_URL=http://fleet.internal:8080 \
CELLD_WORLD_SECRET=replace-with-a-secret \
pnpm test:integration
```

### Real celld restart smoke

The required CI smoke owns native celld v0.6.0 and MinIO processes on loopback,
uses fresh temporary bucket and runtime state, and kills celld with `SIGKILL`
before deleting its local working state and starting a new process against the
bucket-backed state. celld runs with its default 10-second node lease. It checks
that:

- opt-in runtime telemetry is persisted as nonempty Parquet files in the fleet bucket;
- acknowledged run and stream state survives the process restart;
- an accepted delayed queue message that becomes due while celld is down is
  delivered once after the native broker is restored;
- the companion Queue consumer can call the named `QueueDeliveryRpc` service
  entrypoint and recover run-bearing payloads from the fleet object store;
- transient callbacks increment attempts while suspension preserves the attempt
  count and message identity;
- invalid credentials, envelopes, and attempts are rejected across real RPC;
- the former HTTP delivery route returns 404;
- multi-page retention cleanup continues from a persisted nonterminal phase;
- the node keeps its lease, with every renewal applied and at least half the
  TTL to spare, through bursts of 128 concurrent single queue sends, inline and
  offloaded;
- cancelling an in-flight HTTP long poll leaves the stream writable and
  readable.

Run the same bounded smoke locally on Linux x86-64 or macOS arm64:

```sh
pnpm test:integration:celld-smoke
```

The runner downloads celld and MinIO artifacts at pinned versions and verifies
their SHA-256 digests before use. celld performs its required storage-contract
probe at startup; the smoke runs exactly one celld process at a time. It proves the
single-process restart boundaries above, not multi-node ownership, handoff, or
failover correctness.

### Local MinIO performance and loss test

The opt-in performance harness starts a fresh MinIO bucket and a single celld
node with Docker Compose. Its queue workload verifies that every accepted
message reaches a successful callback, including forced `503` redeliveries. It
also measures a mixed run/step/hook/stream/queue lifecycle and terminal-run
cleanup. Results include throughput plus p50, p95, p99, and maximum latency and
are saved under `.perf-results/`. The harness pins celld v0.6.0 and deploys the
same two-script native Queue topology as the restart smoke.

> This harness runs a single celld node and leaves the required storage-contract
> probe enabled. Passing it does not establish multi-node fencing, ownership
> handoff, or production suitability for a particular object-store deployment.

With Docker and the Compose plugin installed, run:

```sh
pnpm test:perf:minio
```

The defaults send 1,000 messages with concurrency 32 and force every twentieth
message through one `503` redelivery. The old QueueDO/shard baseline is not
comparable to the native celld Queue path and was intentionally removed; record
a fresh machine-specific baseline before enabling budgets.

Override the workload or set machine-specific regression budgets with
environment variables:

```sh
PERF_MESSAGES=10000 \
PERF_CONCURRENCY=64 \
PERF_MIN_DELIVERY_PER_SECOND=100 \
PERF_MAX_DELIVERY_P99_MS=5000 \
pnpm test:perf:minio
```

Useful controls are `PERF_PAYLOAD_BYTES`, `PERF_RETRY_EVERY`,
`PERF_TIMEOUT_MS`,
`PERF_MIN_ENQUEUE_PER_SECOND`, `PERF_MIN_DELIVERY_PER_SECOND`, and
`PERF_MAX_DELIVERY_P99_MS`. Throughput and latency budgets default to disabled
because local machines vary. Message-loss, message-ID, callback validity, and
duplicate-success checks are always enforced.

`PERF_WORKFLOW_RUNS` and `PERF_WORKFLOW_CONCURRENCY` control the mixed workload.
Set `PERF_STEADY_SECONDS` to enable a duration-based queue run at
`PERF_STEADY_RATE` arrivals per second; its JSON records schedule lag and
one-second backlog samples. For a repeatable concurrency/payload sweep, run
`pnpm test:perf:minio:matrix`. It runs four isolated profiles and writes a
manifest with the Git commit, hardware, workload settings, and result paths.
`PERF_MATRIX_SOAK_SECONDS` changes the final steady profile's duration (60
seconds by default). Compare runs on the same host with the same profile and
without unrelated load; the harness does not set portable latency budgets.

`pnpm test:perf:minio:failover` starts one celld node, seeds a run, stream, and
queue workload (including accepted deliveries forced to retry), starts a peer
against the same bucket, kills the first node, then measures peer recovery and
delivery of both pending and new messages. Its output is
`minio-failover-latest.json`. This is a two-node local handoff test, not a
production object-store or fleet qualification.

Bug reports and focused pull requests are welcome. Please include a regression
test for behavior changes and run the checks above before submitting a PR.

## Supply-chain security

CI and release workflows start with no permissions and grant only the access a
job needs. Third-party actions are pinned to verified release commits. Release
builds do not use caches, and the exact npm tarball is checksummed, clean-room
installed, and verified again before publication.

Release Please maintains version and changelog pull requests. Releases publish
from GitHub-hosted runners through npm trusted publishing (OIDC), without a
long-lived npm token. npm records provenance for public releases. A draft
GitHub release holds the release notes while the package is verified; the Git
tag and public release are created only after npm accepts the matching tarball.
Published GitHub releases are immutable. Dependency updates use cooldowns, and
pnpm permits lifecycle scripts only for an explicit allowlist.

See [`SECURITY.md`](./SECURITY.md) to report a vulnerability and
[`RELEASING.md`](./RELEASING.md) for the release procedure.

## License

Apache-2.0. Parts of the implementation are adapted from
[`vinnymac/worlds`](https://github.com/vinnymac/worlds), also under Apache-2.0.
See [`NOTICE`](./NOTICE) for details.
