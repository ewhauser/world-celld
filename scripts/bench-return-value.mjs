#!/usr/bin/env node
/**
 * `await run.returnValue` benchmark: interval polling of `runs.get` against
 * the run cell's long poll (`runs.waitForTerminalStatus`).
 *
 *   pnpm build && node scripts/bench-return-value.mjs
 *
 * The app (@workflow/world-testing's server on the dev fleet) runs each
 * workflow and its `/invoke` route is `start()`. This process then awaits the
 * run with the runtime's own `getRun(runId).returnValue` (@workflow/core),
 * through a World whose fleet requests pass a counting proxy that delays each
 * one by BENCH_DELAY_MS (default 5). "before" is that World with
 * `waitForTerminalStatus` removed, so the runtime interval-polls `get`.
 *
 * Reported per mode: completion lag (the run cell's `completedAt` to the
 * moment `returnValue` resolves; both clocks are this process) and the fleet
 * requests made while awaiting.
 *
 * Environment: BENCH_DELAY_MS, BENCH_RUNS (per workflow and mode, default 8),
 * BENCH_WORKFLOWS (semicolon-separated file:workflow:args), plus any WORKFLOW_*
 * setting the runtime reads (e.g. WORKFLOW_RETURN_VALUE_POLL_INTERVAL_MS).
 */
import cp from 'node:child_process';
import http from 'node:http';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createWorld } from '../dist/index.js';
import { startDevFleet } from '../dist/testing.js';

const DELAY_MS = Number(process.env.BENCH_DELAY_MS ?? 5);
const RUNS = Number(process.env.BENCH_RUNS ?? 8);
const WORKFLOWS = (
  process.env.BENCH_WORKFLOWS ??
  [
    'workflows/addition.ts:addition:[1,2]',
    'workflows/inline-execution.ts:sequentialStepsWorkflow:[3]',
    'workflows/inline-execution.ts:sleepWorkflow:[]',
  ].join(';')
)
  .split(';')
  .map((spec) => {
    const [file, workflow, ...args] = spec.split(':');
    return { file, workflow, args: JSON.parse(args.join(':') || '[]') };
  });
const SECRET = 'bench-return-value-secret';

const require = createRequire(import.meta.url);
const testingRoot = dirname(require.resolve('@workflow/world-testing/package.json'));
const serverPath = join(testingRoot, 'dist/src/server.mjs');
// The runtime the app itself runs, so `returnValue` is exactly its code path.
const fromTesting = createRequire(join(testingRoot, 'package.json'));
const { getRun, setWorld } = await import(
  pathToFileURL(fromTesting.resolve('@workflow/core/runtime')).href
);

/** Fleet requests the awaiting World made, by route. */
const requests = new Map();
function countRequest(path) {
  const rpc = /^\/v1\/rpc\/([^/]+)\/[^/]+\/([^/?]+)/.exec(path);
  const key = rpc ? `${rpc[1]}.${rpc[2]}` : path;
  requests.set(key, (requests.get(key) ?? 0) + 1);
}

function startProxy(target, { count }) {
  const upstream = new URL(target);
  const agent = new http.Agent({ keepAlive: true });
  const server = http.createServer((req, res) => {
    if (count) countRequest(req.url ?? '');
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

function percentile(sorted, p) {
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] ?? 0;
}

const fleet = await startDevFleet({ secret: SECRET });
const appProxy = await startProxy(fleet.url, { count: false });
const awaitProxy = await startProxy(fleet.url, { count: true });
const app = await startApp(appProxy.url);
const after = await createWorld({ fleetUrl: awaitProxy.url, secret: SECRET });
if (typeof after.runs.waitForTerminalStatus !== 'function') {
  throw new Error('the dev fleet did not offer runs.waitForTerminalStatus');
}
const before = { ...after, runs: { ...after.runs, waitForTerminalStatus: undefined } };
const reader = await createWorld({ fleetUrl: fleet.url, secret: SECRET });

async function measure(world, { file, workflow, args }) {
  setWorld(world);
  const response = await fetch(`http://127.0.0.1:${app.port}/invoke`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ file, workflow, args }),
  });
  const { runId } = await response.json();
  requests.clear();
  const awaitStarted = Date.now();
  await getRun(runId).returnValue;
  const resolvedAt = Date.now();
  const run = await reader.runs.get(runId, { resolveData: 'none' });
  return {
    lagMs: resolvedAt - run.completedAt.getTime(),
    awaitMs: resolvedAt - awaitStarted,
    requests: new Map(requests),
  };
}

try {
  console.log(
    `delay ${DELAY_MS} ms/request, ${RUNS} runs per workflow and mode, poll interval ${
      process.env.WORKFLOW_RETURN_VALUE_POLL_INTERVAL_MS ?? 1000
    } ms`,
  );
  for (const spec of WORKFLOWS) {
    for (const { mode, world } of [
      { mode: 'before (poll get)', world: before },
      { mode: 'after (long poll)', world: after },
    ]) {
      await measure(world, spec); // warm-up
      const samples = [];
      for (let index = 0; index < RUNS; index++) samples.push(await measure(world, spec));
      const lags = samples.map((sample) => sample.lagMs).toSorted((a, b) => a - b);
      const awaits = samples.map((sample) => sample.awaitMs);
      const perRun = (key) =>
        (samples.reduce((sum, sample) => sum + (sample.requests.get(key) ?? 0), 0) / RUNS).toFixed(
          1,
        );
      const total =
        samples.reduce(
          (sum, sample) => sum + [...sample.requests.values()].reduce((a, b) => a + b, 0),
          0,
        ) / RUNS;
      console.log(
        [
          `${spec.workflow} ${mode}:`,
          `lag p50 ${percentile(lags, 50)} ms, mean ${(
            lags.reduce((a, b) => a + b, 0) / RUNS
          ).toFixed(0)} ms, max ${lags.at(-1) ?? 0} ms`,
          `| await mean ${(awaits.reduce((a, b) => a + b, 0) / RUNS).toFixed(0)} ms`,
          `| per await: ${total.toFixed(1)} fleet requests`,
          `(${perRun('runs.getRun')} getRun, ${perRun('runs.waitForTerminalRun')} waitForTerminalRun)`,
        ].join(' '),
      );
    }
  }
} catch (error) {
  console.error(app.output().slice(-4000));
  throw error;
} finally {
  // The fleet first: it waits for deliveries still lingering in the app.
  await fleet.stop();
  app.proc.kill();
  appProxy.close();
  awaitProxy.close();
}
process.exit(0);
