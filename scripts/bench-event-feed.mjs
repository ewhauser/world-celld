#!/usr/bin/env node
/**
 * Spec 9 live-feed benchmark: background-step workflows through a delaying
 * HTTP proxy between the app and the dev fleet.
 *
 *   pnpm build && node scripts/bench-event-feed.mjs
 *
 * Loopback hides round trips, so every app -> fleet request waits
 * BENCH_DELAY_MS (default 5) in the proxy before it is forwarded. The app is
 * @workflow/world-testing's server with WORKFLOW_MAX_INLINE_STEPS=0, so every
 * step runs as a background step and its outcome reaches the orchestrator
 * either over the live feed (while it lingers) or through a fresh delivery.
 *
 * Environment: BENCH_DELAY_MS, BENCH_RUNS (per workflow, default 5),
 * BENCH_WORKFLOWS (comma-separated file:workflow:args), plus any WORKFLOW_*
 * or CELLD_* setting, passed through to the app. CELLD_MAX_EVENT_FEEDS=0
 * turns the live feed off for a before/after comparison. Queue requests are
 * counted by route: `/v1/queue/send` carries one message, and
 * `/v1/queue/send-batch` (Queue.queueBatch) carries a fan-out's messages.
 */
import cp from 'node:child_process';
import http from 'node:http';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { createWorld } from '../dist/index.js';
import { startDevFleet } from '../dist/testing.js';

const DELAY_MS = Number(process.env.BENCH_DELAY_MS ?? 5);
const RUNS = Number(process.env.BENCH_RUNS ?? 5);
const WORKFLOWS = (
  process.env.BENCH_WORKFLOWS ??
  [
    'workflows/inline-execution.ts:sequentialStepsWorkflow:[1]',
    'workflows/inline-execution.ts:parallelStepsWorkflow:[]',
    'workflows/inline-execution.ts:threeBatchesOfFiveWorkflow:[]',
  ].join(',')
)
  .split(',')
  .map((spec) => {
    const [file, workflow, args = '[]'] = spec.split(':');
    return { file, workflow, args: JSON.parse(args) };
  });
const SECRET = 'bench-event-feed-secret';

const require = createRequire(import.meta.url);
const serverPath = join(
  dirname(require.resolve('@workflow/world-testing/package.json')),
  'dist/src/server.mjs',
);

/** Requests the app made to the fleet, by route. */
const requests = new Map();
function countRequest(path) {
  const rpc = /^\/v1\/rpc\/([^/]+)\/[^/]+\/([^/?]+)/.exec(path);
  const key = rpc ? `${rpc[1]}.${rpc[2]}` : path.replace(/\/[^/]*\/chunks.*$/, '/chunks');
  requests.set(key, (requests.get(key) ?? 0) + 1);
}

function startProxy(target) {
  const upstream = new URL(target);
  const agent = new http.Agent({ keepAlive: true });
  const server = http.createServer((req, res) => {
    countRequest(req.url ?? '');
    setTimeout(() => {
      const forward = http.request(
        {
          host: upstream.hostname,
          port: upstream.port,
          path: req.url,
          method: req.method,
          headers: req.headers,
          agent,
        },
        (response) => {
          res.writeHead(response.statusCode ?? 502, response.headers);
          response.pipe(res);
        },
      );
      forward.on('error', () => res.destroy());
      res.on('close', () => forward.destroy());
      req.pipe(forward);
    }, DELAY_MS);
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({ url: `http://127.0.0.1:${port}`, close: () => server.close() });
    });
  });
}

function startApp(fleetUrl) {
  const proc = cp.spawn('node', [serverPath], {
    stdio: ['ignore', 'pipe', 'pipe', 'pipe'],
    env: {
      ...process.env,
      WORKFLOW_TARGET_WORLD: '@ewhauser/world-celld',
      CELLD_FLEET_URL: fleetUrl,
      CELLD_WORLD_SECRET: SECRET,
      CELLD_QUEUE_MODE: 'native',
      WORKFLOW_MAX_INLINE_STEPS: process.env.WORKFLOW_MAX_INLINE_STEPS ?? '0',
      CONTROL_FD: '3',
    },
  });
  let output = '';
  proc.stdout.on('data', (chunk) => (output += chunk));
  proc.stderr.on('data', (chunk) => (output += chunk));
  return new Promise((resolve, reject) => {
    let buffer = '';
    proc.stdio[3].on('data', (chunk) => {
      buffer += chunk;
      const line = buffer.split('\n')[0];
      if (!buffer.includes('\n')) return;
      const { info } = JSON.parse(line);
      resolve({ port: info.port, proc, output: () => output });
    });
    proc.on('exit', (code) => reject(new Error(`app exited (${code}):\n${output}`)));
  });
}

async function waitForCompletion(world, runId, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const run = await world.runs.get(runId).catch(() => null);
    if (run?.status === 'completed') return;
    if (run && ['failed', 'cancelled'].includes(run.status)) {
      throw new Error(`run ${runId} ended ${run.status}`);
    }
    if (Date.now() > deadline) throw new Error(`run ${runId} did not complete`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function percentile(sorted, p) {
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
}

const fleet = await startDevFleet({ secret: SECRET });
const proxy = await startProxy(fleet.url);
const app = await startApp(proxy.url);
// The bench reads run status straight from the fleet, outside the proxy.
const observer = await createWorld({ fleetUrl: fleet.url, secret: SECRET });

try {
  console.log(
    `delay ${DELAY_MS} ms/request, ${RUNS} runs per workflow, WORKFLOW_MAX_INLINE_STEPS=${
      process.env.WORKFLOW_MAX_INLINE_STEPS ?? '0'
    }`,
  );
  for (const { file, workflow, args } of WORKFLOWS) {
    const samples = [];
    let publicationsBefore = 0;
    // One warm-up run per workflow.
    for (let index = -1; index < RUNS; index++) {
      if (index === 0) {
        requests.clear();
        // The dev fleet's pump indexes this array: count, never truncate.
        publicationsBefore = fleet.queuePublications.length;
      }
      const started = performance.now();
      const response = await fetch(`http://127.0.0.1:${app.port}/invoke`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ file, workflow, args }),
      });
      const { runId } = await response.json();
      await waitForCompletion(observer, runId);
      const elapsed = performance.now() - started;
      if (index >= 0) samples.push(elapsed);
    }
    samples.sort((a, b) => a - b);
    const total = [...requests.values()].reduce((sum, count) => sum + count, 0);
    const perRun = (key) => ((requests.get(key) ?? 0) / RUNS).toFixed(1);
    console.log(
      [
        `${workflow}:`,
        `p50 ${percentile(samples, 50).toFixed(0)} ms`,
        `mean ${(samples.reduce((a, b) => a + b, 0) / samples.length).toFixed(0)} ms`,
        `max ${samples.at(-1).toFixed(0)} ms`,
        `| per run: ${(total / RUNS).toFixed(1)} fleet requests,`,
        `${perRun('runs.listEvents')} listEvents,`,
        `${perRun('runs.waitForEvents')} waitForEvents,`,
        `${perRun('runs.applyEvent')} applyEvent,`,
        `${perRun('/v1/queue/send')} queue sends,`,
        `${perRun('/v1/queue/send-batch')} queue batch sends,`,
        `${((fleet.queuePublications.length - publicationsBefore) / RUNS).toFixed(1)} queue publications`,
      ].join(' '),
    );
  }
} catch (error) {
  console.error(app.output().slice(-4000));
  throw error;
} finally {
  // The fleet first: it waits for deliveries still lingering in the app.
  await fleet.stop();
  app.proc.kill();
  proxy.close();
}
process.exit(0);
