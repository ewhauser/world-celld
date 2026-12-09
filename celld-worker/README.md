# world-celld worker

The primary celld-deployable half of `@ewhauser/world-celld`: five cell classes
(WorkflowRunDO, RunCatalogDO, HookTokenDO, HookIdDO, and StreamDO) behind an
authenticated HTTP router, plus the `QueueDeliveryRpc` named entrypoint
for the companion consumer. Storage and control methods use fixed JSON RPC
routes; stream chunks use bounded binary batch writes and binary long-poll
reads. Queue producers use celld's native Queue binding, with run-bearing
payload bodies stored in the fleet's object store.

## Deploy

Copy this directory and the companion Queue consumer out of `node_modules` so
`celld deploy` can bundle them. Deploy the consumer first and this primary
worker last. Before deploying, set `vars.WORLD_SECRET` in both copied
Wrangler configs to the same secret from your secret manager, or configure
workload identity (`vars.WORLD_OIDC_*`, plus `vars.QUEUE_DELIVERY_SECRET` in
both configs) as described in the package README. Keep those
private deployment copies out of source control; celld stores their variables
in the fleet bucket. Stop the whole old fleet before starting v0.6.0 nodes:

```sh
cp -r node_modules/@ewhauser/world-celld/celld-worker ./workflow-world
cp -r node_modules/@ewhauser/world-celld/celld-queue-worker ./workflow-world-queue
celld deploy ./workflow-world-queue --bucket s3://my-cells-bucket
celld deploy ./workflow-world --bucket s3://my-cells-bucket
```

Upgrading from the former QueueDO implementation is a hard cutover. Drain or
account for its pending messages and dead letters first; they are not migrated
to the native Queue.

Requirements:

- celld v0.6.0 (the currently tested runtime baseline).
- `esbuild` on PATH (celld shells out to it).
- A bucket with conditional-write support (celld's fencing requirement).
- `WORLD_SECRET` or `WORLD_OIDC_*` set in the deployment config — the router
  fails closed with 503 while neither is configured.

Queue payloads do not require another provider or another set of credentials.
celld maps the `WORKFLOW_QUEUE_PAYLOADS` binding into the fleet bucket under
`r2/workflow-world-queue-payloads/`. The `r2_buckets` key in `wrangler.jsonc`
names the Workers-compatible binding API; it does not require Cloudflare R2.

## Fleet-wide retention

The bundled `wrangler.jsonc` declares an hourly UTC cron trigger. It does no
catalog work by default. Set `vars.WORKFLOW_RETENTION_MS` to `"7776000000"`
in the primary Wrangler config and redeploy to enable a maximum workflow age
measured from run creation. celld rejects `CELLD_VAR_*` node overrides.
`.dev.vars` overrides apply only to `celld dev`, not production deployments.

To keep in-flight runs on their original compiled Workflow build, set
`vars.WORKFLOW_DEPLOYMENT_URLS` in the private primary worker config to a JSON
object of deployment IDs and reachable HTTP(S) callback URLs. Configure the
same map in the applications with `WORKFLOW_DEPLOYMENT_URLS` or `deploymentUrls`.
The worker resolves already queued run messages from the persisted run ID, so
the map must retain old destinations until their runs and queued deliveries
finish. Keep each old compiled app available at its mapped URL. An unknown or
unavailable destination is retried, including a callback 404.

`7776000000` is 90 days. The policy includes pending and running workflows as
well as terminal ones. Each cron occurrence admits at most
`WORKFLOW_RETENTION_BATCH_SIZE` runs (default `128`); the existing per-run alarm
state machine finishes bounded index, stream, object-store queue-payload, and run-payload
cleanup. Edit `triggers.crons` in the copied config if hourly discovery is not
the desired resolution.

Point the app at any node's public listener:

```ts
import { createCelldWorld } from '@ewhauser/world-celld';

const world = createCelldWorld({
  fleetUrl: 'http://fleet.internal:8080',
  secret: process.env.CELLD_WORLD_SECRET!,
});
```
