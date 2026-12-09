#!/usr/bin/env node
/**
 * Fan-out publication benchmark: the time to publish N step messages of one
 * spec 9 run through a delaying HTTP proxy, one `queue()` per message (what
 * the runtime does without `Queue.queueBatch`) against `queueBatch` in the
 * runtime's chunks of 16 sent in parallel (core's `sendStepDispatchMessages`).
 *
 *   pnpm build && node scripts/bench-queue-batch.mjs
 *
 * The messages carry their step input, as spec 9 step messages do, so the
 * worker offloads every body to object storage and reserves each idempotency
 * key in the run's cell. The fleet is the in-process harness without a queue
 * pump, so nothing is delivered: only publication is timed.
 *
 * Environment: BENCH_DELAY_MS (default 5), BENCH_RUNS (default 20),
 * BENCH_FANOUTS (default 5,16,64), BENCH_MODES (default single,batch;
 * `single` alone runs against a dist without queueBatch).
 */
import http from 'node:http';
import { createWorld } from '../dist/index.js';
import { startHarness } from '../dist/testing.js';

process.env.CELLD_QUEUE_MODE = 'native';
const DELAY_MS = Number(process.env.BENCH_DELAY_MS ?? 5);
const RUNS = Number(process.env.BENCH_RUNS ?? 20);
const FANOUTS = (process.env.BENCH_FANOUTS ?? '5,16,64').split(',').map(Number);
const MODES = (process.env.BENCH_MODES ?? 'single,batch').split(',');
const CHUNK = 16;
const SECRET = 'bench-queue-batch-secret';
const QUEUE = '__wkf_workflow_bench';

let queueRequests = 0;
function startProxy(target) {
  const upstream = new URL(target);
  const agent = new http.Agent({ keepAlive: true });
  const server = http.createServer((req, res) => {
    if (req.url?.startsWith('/v1/queue/')) queueRequests++;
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

function percentile(sorted, p) {
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
}

const harness = await startHarness({ secret: SECRET });
const proxy = await startProxy(harness.url);
const world = await createWorld({ fleetUrl: proxy.url, secret: SECRET });
const { run } = await world.events.create(null, {
  eventType: 'run_created',
  eventData: { deploymentId: 'bench', workflowName: 'bench', input: [] },
});

let sequence = 0;
function messages(count) {
  const round = sequence++;
  return Array.from({ length: count }, (_, index) => ({
    message: {
      runId: run.runId,
      stepId: `step_${round}_${index}`,
      stepName: 'step//./workflows/bench//fanOut',
      stepInput: { input: new Uint8Array(64).fill(index % 256) },
    },
    opts: { idempotencyKey: `bench_${round}_${index}` },
  }));
}

const publish = {
  single: (batch) =>
    Promise.all(batch.map(({ message, opts }) => world.queue(QUEUE, message, opts))),
  batch: async (batch) => {
    const chunks = [];
    for (let offset = 0; offset < batch.length; offset += CHUNK) {
      chunks.push(world.queueBatch(QUEUE, batch.slice(offset, offset + CHUNK)));
    }
    const results = (await Promise.all(chunks)).flat();
    const failed = results.find((result) => result.error !== undefined);
    if (failed) throw new Error(failed.error);
  },
};

try {
  console.log(`delay ${DELAY_MS} ms/request, ${RUNS} runs per case, offloaded step messages`);
  for (const fanout of FANOUTS) {
    for (const mode of MODES) {
      if (mode === 'batch' && typeof world.queueBatch !== 'function') continue;
      await publish[mode](messages(fanout)); // warm-up
      const samples = [];
      const publicationsBefore = harness.queuePublications.length;
      queueRequests = 0;
      for (let index = 0; index < RUNS; index++) {
        const batch = messages(fanout);
        const started = performance.now();
        await publish[mode](batch);
        samples.push(performance.now() - started);
      }
      samples.sort((a, b) => a - b);
      const published = (harness.queuePublications.length - publicationsBefore) / RUNS;
      console.log(
        [
          `fan-out ${String(fanout).padStart(3)} ${mode.padEnd(6)}:`,
          `p50 ${percentile(samples, 50).toFixed(1)} ms`,
          `p90 ${percentile(samples, 90).toFixed(1)} ms`,
          `| ${(queueRequests / RUNS).toFixed(1)} queue requests,`,
          `${published.toFixed(1)} publications per fan-out`,
        ].join(' '),
      );
    }
  }
} finally {
  proxy.close();
  await harness.close();
}
process.exit(0);
