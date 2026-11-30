import { randomBytes, randomUUID } from 'node:crypto';
import { type ChildProcessByStdio, execFile, spawn } from 'node:child_process';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Readable } from 'node:stream';
import { promisify } from 'node:util';
import { HookConflictError, RunExpiredError } from '@workflow/errors';
import { SPEC_VERSION_CURRENT, startHookId } from '@workflow/world';
import { build } from 'esbuild';
import { ulid } from 'ulid';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createCelldWorld, createWorld } from '../../src/index.js';

const execFileAsync = promisify(execFile);
const CELLD_BIN = process.env.CELLD_SMOKE_CELLD_BIN;
const MINIO_BIN = process.env.CELLD_SMOKE_MINIO_BIN;
const MC_BIN = process.env.CELLD_SMOKE_MC_BIN;
const CONFIGURED = Boolean(CELLD_BIN && MINIO_BIN && MC_BIN);
const SECRET = 'world-celld-smoke-secret';
const BUCKET = 'world-celld-smoke';
const ACCESS_KEY = 'world-celld-smoke-access';
const SECRET_KEY = 'world-celld-smoke-secret-key';
const MAX_PROCESS_LOG_BYTES = 128 * 1024;
// celld's own default. The node renews every third of this TTL and fences
// itself if a renewal cannot be confirmed before the prior lease expires, so a
// single object-store write slower than about TTL/3 is enough to halt the node.
// A two-second lease fenced a node under the offloaded queue load below
// (ewhauser/world-celld#114).
const NODE_LEASE_TTL_MS = 10_000;

interface CapturedDelivery {
  body: string;
  headers: http.IncomingHttpHeaders;
  receivedAt: number;
}

interface ManagedProcess {
  child: ChildProcessByStdio<null, Readable, Readable>;
  logs: () => string;
  name: string;
}

interface NodeLeaseAttempt {
  attempt: string;
  outcome: string;
  elapsedMs: number;
  priorHeadroomMs: number;
}

interface RestartEvidence {
  oldPid: number;
  newPid: number;
  startedAt: number;
}

async function workflowManifest(directory: string): Promise<{
  steps: Record<string, Record<string, { stepId: string }>>;
}> {
  return JSON.parse(
    await readFile(join(directory, 'node_modules/.nitro/workflow/manifest.json'), 'utf8'),
  );
}

function dependencyStepIds(
  data: Awaited<ReturnType<typeof workflowManifest>>,
): Map<string, string> {
  return new Map(
    Object.entries(data.steps)
      .filter(([file]) => file.includes('node_modules/'))
      .flatMap(([, steps]) =>
        Object.entries(steps).map(([name, { stepId }]) => [name, stepId] as const),
      ),
  );
}

function nestedCheckpointStepIds(manifest: Awaited<ReturnType<typeof workflowManifest>>): string[] {
  return Object.entries(manifest.steps)
    .filter(([file]) => !file.includes('node_modules/'))
    .flatMap(([, steps]) =>
      Object.values(steps)
        .map(({ stepId }) => stepId)
        .filter((stepId) => stepId.includes('checkpoint')),
    )
    .toSorted();
}

async function startSmokeOrder(url: string, orderId: string): Promise<{ runId: string }> {
  const response = await fetch(`${url}/orders/${encodeURIComponent(orderId)}`, {
    method: 'POST',
  });
  if (!response.ok) throw new Error(`order start failed ${response.status}`);
  return (await response.json()) as { runId: string };
}

async function approveSmokeHook(url: string, token: string): Promise<void> {
  const response = await fetch(`${url}/approvals/${token}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ approved: true }),
  });
  if (!response.ok) throw new Error(`approval failed ${response.status}: ${await response.text()}`);
}

async function smokeRunStatus(url: string, runId: string | undefined): Promise<string> {
  if (!runId) return 'not started';
  return fetch(`${url}/runs/${runId}`)
    .then(async (response) => `${response.status} ${await response.text()}`)
    .catch((cause) => String(cause));
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor<T>(
  poll: () => Promise<T | null | undefined | false>,
  timeoutMs: number,
  label: string,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      const value = await poll();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await delay(100);
  }
  const suffix = lastError instanceof Error ? `: ${lastError.message}` : '';
  throw new Error(`timed out after ${timeoutMs}ms waiting for ${label}${suffix}`);
}

async function freePort(): Promise<number> {
  const server = http.createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise<void>((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );
  return port;
}

function startManaged(
  name: string,
  command: string,
  args: string[],
  env: NodeJS.ProcessEnv,
  cwd?: string,
  onLine?: (line: string) => void,
): ManagedProcess {
  const child = spawn(command, args, { env, cwd, stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  const partial = { stdout: '', stderr: '' };
  const capture = (chunk: Buffer, stream?: keyof typeof partial) => {
    // Buffer stringifies as UTF-8.
    const text = String(chunk);
    output += text;
    if (output.length > MAX_PROCESS_LOG_BYTES) output = output.slice(-MAX_PROCESS_LOG_BYTES);
    // The retained tail is bounded, so line observers see output as it
    // arrives rather than scanning what is left of it later.
    if (!onLine || !stream) return;
    const lines = (partial[stream] + text).split('\n');
    partial[stream] = lines.pop() ?? '';
    for (const line of lines) onLine(line);
  };
  child.stdout.on('data', (chunk: Buffer) => capture(chunk, 'stdout'));
  child.stderr.on('data', (chunk: Buffer) => capture(chunk, 'stderr'));
  child.on('error', (error) => capture(Buffer.from(`\nprocess error: ${String(error)}\n`)));
  return { child, logs: () => output, name };
}

async function waitForExit(
  process: ManagedProcess,
  timeoutMs: number,
): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  if (process.child.exitCode !== null || process.child.signalCode !== null) {
    return { code: process.child.exitCode, signal: process.child.signalCode };
  }
  return await new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`${process.name} did not exit within ${timeoutMs}ms`)),
      timeoutMs,
    );
    process.child.once('exit', (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal });
    });
  });
}

async function stopManaged(
  process: ManagedProcess | undefined,
  signal: NodeJS.Signals = 'SIGTERM',
): Promise<void> {
  if (!process || process.child.exitCode !== null || process.child.signalCode !== null) return;
  process.child.kill(signal);
  try {
    await waitForExit(process, 5_000);
  } catch {
    process.child.kill('SIGKILL');
    await waitForExit(process, 5_000);
  }
}

async function prepareWorker(
  destination: string,
  entryPoint: string,
  configPath: string,
): Promise<void> {
  await mkdir(destination, { recursive: true });
  await build({
    entryPoints: [entryPoint],
    bundle: true,
    format: 'esm',
    platform: 'browser',
    target: 'es2024',
    conditions: ['workerd', 'worker', 'browser'],
    external: ['cloudflare:*'],
    outfile: join(destination, 'index.js'),
    logLevel: 'silent',
  });

  let source = await readFile(configPath, 'utf8');
  if (configPath === 'celld-worker/wrangler.jsonc') {
    // Test-only HTTP driver for the named RPC boundary. Never packaged or deployed
    // outside this temporary fixture; normal delivery uses the companion script.
    await writeFile(
      join(destination, 'implementation.js'),
      await readFile(join(destination, 'index.js')),
    );
    await writeFile(
      join(destination, 'index.js'),
      `
      export * from './implementation.js';
      import worker from './implementation.js';
      export default {
        ...worker,
        async fetch(request, env) {
          if (new URL(request.url).pathname !== '/__test/queue-rpc') return worker.fetch(request, env);
          const [secret, envelope, attempt] = await request.json();
          try {
            return Response.json(await env.TEST_QUEUE_RPC.deliver(secret, envelope, attempt));
          } catch (error) {
            return Response.json({error: String(error)}, {status: 400});
          }
        },
      };
    `,
    );
    const wrapped = await build({
      entryPoints: [join(destination, 'index.js')],
      bundle: true,
      format: 'esm',
      platform: 'browser',
      target: 'es2024',
      conditions: ['workerd', 'worker', 'browser'],
      external: ['cloudflare:*'],
      write: false,
      logLevel: 'silent',
    });
    await writeFile(join(destination, 'index.js'), wrapped.outputFiles[0].contents);
    source = source.replace(
      '"vars": {',
      '"services": [{"binding":"TEST_QUEUE_RPC","service":"workflow-world","entrypoint":"QueueDeliveryRpc"}],\n  "vars": {',
    );
  }
  const main = '"main": "worker.ts",';
  if (!source.includes(main)) throw new Error(`${configPath} main entry changed`);
  await writeFile(
    join(destination, 'wrangler.jsonc'),
    source
      .replace(main, '"main": "index.js",\n  "no_bundle": true,')
      .replace('"WORLD_SECRET": ""', `"WORLD_SECRET": ${JSON.stringify(SECRET)}`),
  );
}

class NativeCelldRuntime {
  private celld: ManagedProcess | undefined;
  private readonly baseEnv: NodeJS.ProcessEnv;
  /** Node-lease attempts and self-fences reported by every celld process started here. */
  readonly leaseAttempts: NodeLeaseAttempt[] = [];
  fences = 0;

  constructor(
    private readonly binary: string,
    private readonly endpoint: string,
    private readonly publicPort: number,
    private readonly internalPort: number,
    private readonly watchDirectory: string,
  ) {
    this.baseEnv = {
      ...process.env,
      AWS_ACCESS_KEY_ID: ACCESS_KEY,
      AWS_SECRET_ACCESS_KEY: SECRET_KEY,
      AWS_REGION: 'us-east-1',
      AWS_EC2_METADATA_DISABLED: 'true',
      CELLD_DURABILITY: 'bucket',
      CELLD_MAX_RSS_MB: '0',
      CELLD_NODE: 'world-celld-smoke-node',
      CELLD_OTEL: '1',
      CELLD_OTEL_FLUSH_MS: '1000',
      CELLD_OPERATION_DEADLINE_MS: '10000',
      CELLD_TTL_MS: String(NODE_LEASE_TTL_MS),
      CELLD_WAKER_TICK_MS: '50',
      CELLD_WATCH: watchDirectory,
      RUST_LOG: 'info',
    };
  }

  get url(): string {
    return `http://127.0.0.1:${this.publicPort}`;
  }

  private spawn(): ManagedProcess {
    return startManaged(
      'celld',
      this.binary,
      [
        '--bucket',
        `s3://${BUCKET}`,
        '--endpoint',
        this.endpoint,
        '--region',
        'us-east-1',
        '--listen',
        `127.0.0.1:${this.publicPort}`,
        '--internal-listen',
        `127.0.0.1:${this.internalPort}`,
      ],
      this.baseEnv,
      undefined,
      (line) => this.observe(line),
    );
  }

  private observe(line: string): void {
    if (line.includes('node_lease_watchdog_fence') || line.includes('SELF-FENCE')) {
      this.fences++;
      return;
    }
    if (!line.includes('event="node_lease_attempt"')) return;
    const field = (name: string) => line.match(new RegExp(`\\b${name}="?([^"\\s]+)`))?.[1];
    this.leaseAttempts.push({
      attempt: field('attempt') ?? '',
      outcome: field('outcome') ?? '',
      elapsedMs: Number(field('elapsed_ms')),
      priorHeadroomMs: Number(field('prior_authority_headroom_ms')),
    });
  }

  get running(): boolean {
    return this.celld?.child.exitCode === null && this.celld.child.signalCode === null;
  }

  async start(): Promise<void> {
    if (this.celld && this.celld.child.exitCode === null && this.celld.child.signalCode === null) {
      throw new Error('celld is already running');
    }
    this.celld = this.spawn();
    await waitFor(
      async () => {
        if (this.celld?.child.exitCode !== null || this.celld?.child.signalCode !== null) {
          throw new Error(`celld exited during startup\n${this.celld?.logs() ?? ''}`);
        }
        const response = await fetch(`${this.url}/v1/health`, {
          signal: AbortSignal.timeout(1_000),
        });
        return response.ok ? true : null;
      },
      45_000,
      'celld readiness',
    );
  }

  async restart(downtimeMs: number, dropLocalState = false): Promise<RestartEvidence> {
    const current = this.celld;
    const oldPid = current?.child.pid;
    if (!current || oldPid === undefined) throw new Error('celld is not running');
    if (!current.child.kill('SIGKILL')) throw new Error('failed to SIGKILL celld');
    const exit = await waitForExit(current, 5_000);
    if (exit.signal !== 'SIGKILL') {
      throw new Error(
        `celld restart expected SIGKILL, got code=${exit.code} signal=${exit.signal}`,
      );
    }
    if (dropLocalState) {
      await rm(this.watchDirectory, { recursive: true, force: true });
      await mkdir(this.watchDirectory, { recursive: true });
    }
    await delay(downtimeMs);
    const startedAt = Date.now();
    await this.start();
    const newPid = this.celld?.child.pid;
    if (newPid === undefined) throw new Error('restarted celld has no pid');
    return { oldPid, newPid, startedAt };
  }

  async stop(): Promise<void> {
    await stopManaged(this.celld);
  }

  killNow(): void {
    if (this.celld?.child.exitCode === null && this.celld.child.signalCode === null) {
      this.celld.child.kill('SIGKILL');
    }
  }

  logs(): string {
    return this.celld?.logs() ?? '';
  }

  async deployPrimary(directory: string): Promise<void> {
    await execFileAsync(
      this.binary,
      [
        'deploy',
        directory,
        '--bucket',
        `s3://${BUCKET}`,
        '--endpoint',
        this.endpoint,
        '--region',
        'us-east-1',
      ],
      { env: this.baseEnv, maxBuffer: 4 * 1024 * 1024 },
    );
  }
}

describe.skipIf(!CONFIGURED)('real celld v0.6.0 native-services restart smoke', () => {
  const deliveries: CapturedDelivery[] = [];
  let temporaryRoot: string;
  let minio: ManagedProcess | undefined;
  let runtime: NativeCelldRuntime | undefined;
  let callbackServer: http.Server | undefined;
  let callbackBaseUrl: string;
  let firstRunId: string;

  const emergencyStop = () => {
    runtime?.killNow();
    if (minio?.child.exitCode === null && minio.child.signalCode === null) {
      minio.child.kill('SIGKILL');
    }
    callbackServer?.closeAllConnections();
  };

  beforeAll(async () => {
    const requestedRoot = process.env.CELLD_SMOKE_TEMP_ROOT;
    temporaryRoot = requestedRoot ?? (await mkdtemp(join(tmpdir(), 'world-celld-smoke-')));
    if (requestedRoot) await mkdir(temporaryRoot, { recursive: true });
    process.env.CELLD_QUEUE_MODE = 'native';
    process.once('exit', emergencyStop);

    try {
      const minioPort = await freePort();
      const minioConsolePort = await freePort();
      const celldPort = await freePort();
      const celldInternalPort = await freePort();
      const minioUrl = `http://127.0.0.1:${minioPort}`;
      const storageEnv = {
        ...process.env,
        MINIO_ROOT_USER: ACCESS_KEY,
        MINIO_ROOT_PASSWORD: SECRET_KEY,
      };

      minio = startManaged(
        'minio',
        MINIO_BIN!,
        [
          'server',
          join(temporaryRoot, 'minio-data'),
          '--address',
          `127.0.0.1:${minioPort}`,
          '--console-address',
          `127.0.0.1:${minioConsolePort}`,
        ],
        storageEnv,
      );
      await waitFor(
        async () => {
          if (minio?.child.exitCode !== null || minio?.child.signalCode !== null) {
            throw new Error(`minio exited during startup\n${minio?.logs() ?? ''}`);
          }
          const response = await fetch(`${minioUrl}/minio/health/live`, {
            signal: AbortSignal.timeout(1_000),
          });
          return response.ok ? true : null;
        },
        30_000,
        'MinIO readiness',
      );

      const mcConfig = join(temporaryRoot, 'mc-config');
      const mcEnv = { ...process.env, MC_CONFIG_DIR: mcConfig };
      await waitFor(
        async () => {
          if (minio?.child.exitCode !== null || minio?.child.signalCode !== null) {
            throw new Error(`minio exited during client initialization\n${minio?.logs() ?? ''}`);
          }
          await execFileAsync(
            MC_BIN!,
            ['alias', 'set', 'smoke', minioUrl, ACCESS_KEY, SECRET_KEY],
            { env: mcEnv },
          );
          return true;
        },
        30_000,
        'MinIO client readiness',
      );
      await execFileAsync(MC_BIN!, ['mb', '--ignore-existing', `smoke/${BUCKET}`], { env: mcEnv });

      const workerDirectory = join(temporaryRoot, 'worker');
      const queueWorkerDirectory = join(temporaryRoot, 'queue-worker');
      await prepareWorker(workerDirectory, 'dist/worker.js', 'celld-worker/wrangler.jsonc');
      await prepareWorker(
        queueWorkerDirectory,
        'dist/queue-consumer.js',
        'celld-queue-worker/wrangler.jsonc',
      );
      const storageClientEnv = {
        ...process.env,
        AWS_ACCESS_KEY_ID: ACCESS_KEY,
        AWS_SECRET_ACCESS_KEY: SECRET_KEY,
        AWS_REGION: 'us-east-1',
        AWS_EC2_METADATA_DISABLED: 'true',
      };
      const version = await execFileAsync(CELLD_BIN!, ['--version'], { env: storageClientEnv });
      if (!/\b0\.6\.0\b/.test(version.stdout)) {
        throw new Error(`expected celld v0.6.0, got ${version.stdout.trim()}`);
      }
      // The consumer deploy establishes the Queue attachment and its named
      // script pointer. The primary deploy goes last so it remains the public
      // application selected by the fleet-wide pointer.
      await execFileAsync(
        CELLD_BIN!,
        [
          'deploy',
          queueWorkerDirectory,
          '--bucket',
          `s3://${BUCKET}`,
          '--endpoint',
          minioUrl,
          '--region',
          'us-east-1',
        ],
        { env: storageClientEnv, maxBuffer: 4 * 1024 * 1024 },
      );
      await execFileAsync(
        CELLD_BIN!,
        [
          'deploy',
          workerDirectory,
          '--bucket',
          `s3://${BUCKET}`,
          '--endpoint',
          minioUrl,
          '--region',
          'us-east-1',
        ],
        { env: storageClientEnv, maxBuffer: 4 * 1024 * 1024 },
      );

      callbackServer = http.createServer(async (request, response) => {
        const chunks: Buffer[] = [];
        for await (const chunk of request) chunks.push(chunk as Buffer);
        deliveries.push({
          body: Buffer.concat(chunks).toString('utf8'),
          headers: request.headers,
          receivedAt: Date.now(),
        });
        const queueName = String(request.headers['x-vqs-queue-name'] ?? '');
        const matching = deliveries.filter((d) => d.headers['x-vqs-queue-name'] === queueName);
        if (matching.length === 1 && queueName.includes('rpc_suspend')) {
          response.writeHead(503, { 'content-type': 'application/json' });
          response.end('{"timeoutSeconds":1}');
          return;
        }
        if (matching.length === 1 && queueName.includes('rpc_retry')) {
          response.writeHead(500);
          response.end('transient');
          return;
        }
        response.writeHead(200, { 'content-type': 'application/json' });
        response.end('{"ok":true}');
      });
      await new Promise<void>((resolve) => callbackServer!.listen(0, '127.0.0.1', resolve));
      const callbackPort = (callbackServer.address() as AddressInfo).port;
      callbackBaseUrl = `http://127.0.0.1:${callbackPort}`;

      runtime = new NativeCelldRuntime(
        CELLD_BIN!,
        minioUrl,
        celldPort,
        celldInternalPort,
        join(temporaryRoot, 'celld-state'),
      );
      await runtime.start();
    } catch (error) {
      await runtime?.stop();
      await stopManaged(minio);
      await rm(temporaryRoot, { recursive: true, force: true });
      process.off('exit', emergencyStop);
      throw error;
    }
  });

  afterAll(async () => {
    delete process.env.CELLD_QUEUE_MODE;
    await runtime?.stop();
    if (callbackServer) {
      await new Promise<void>((resolve, reject) => {
        callbackServer!.close((error) => (error ? reject(error) : resolve()));
        callbackServer!.closeAllConnections();
      });
    }
    await stopManaged(minio);
    if (temporaryRoot) await rm(temporaryRoot, { recursive: true, force: true });
    process.off('exit', emergencyStop);
  });

  function world(options: {
    deploymentId: string;
    runRetentionMs?: number;
    streamLongPollMs?: number;
  }) {
    return createCelldWorld({
      fleetUrl: runtime!.url,
      secret: SECRET,
      baseUrl: callbackBaseUrl,
      ...options,
    });
  }

  async function waitForDurableHookPause(deploymentId: string, runId: string): Promise<void> {
    await waitFor(
      async () => {
        const { data } = await world({ deploymentId }).events.list({
          runId,
          pagination: { sortOrder: 'asc' },
        });
        const hookIndex = data.findIndex((event) => event.eventType === 'hook_created');
        if (hookIndex < 0) return null;
        const progressStep = data
          .slice(hookIndex + 1)
          .find((event) => event.eventType === 'step_created');
        if (!progressStep) return null;
        return data.some(
          (event) =>
            event.eventType === 'step_completed' &&
            event.correlationId === progressStep.correlationId,
        )
          ? true
          : null;
      },
      20_000,
      `durable hook pause for ${runId}`,
    );
  }

  it
    .skipIf(!process.env.CELLD_SMOKE_BASELINE_APP || !process.env.CELLD_SMOKE_PREVIOUS_STABLE_APP)
    .each([
      ['beta-compiled', process.env.CELLD_SMOKE_BASELINE_APP!],
      ['5.0.1-compiled', process.env.CELLD_SMOKE_PREVIOUS_STABLE_APP!],
    ])(
    // Known upstream limitation (Workflow 5.8): the upgraded SDK replays the
    // older run's hook with a token drawn from a different position of the
    // run's seeded random stream, so replay diverges at hook_created and the
    // run fails with CORRUPTED_EVENT_LOG. Everything world-celld owns (the
    // log, the hook's token index, the delivery after celld restarts) still
    // holds; runs kept on their compiled app finish (see the coexistence
    // test below). If this test starts failing because the run completes,
    // the SDK fixed it: assert completion again.
    'replays an in-flight %s workflow on the upgraded app after celld restart up to the known hook-token divergence',
    async (_name, baselineDirectory) => {
      const currentDirectory = process.env.CELLD_SMOKE_STABLE_APP!;
      const oldIds = dependencyStepIds(await workflowManifest(baselineDirectory));
      const newIds = dependencyStepIds(await workflowManifest(currentDirectory));
      // Workflow 5.5 replaced the `Run#returnValue` step: a parent workflow
      // awaiting a child's `returnValue` suspends on a hook, and the polling
      // step behind it is `Run#readReturnValue`. 5.7 added `Run#delete` and
      // `Run.readFinishedRunIds`. Every other dependency step keeps its name.
      const renamed = { removed: ['Run#returnValue'], added: ['Run#readReturnValue'] };
      const added = ['Run#delete', 'Run.readFinishedRunIds'];
      expect(
        Array.from(oldIds.keys())
          .filter((name) => !renamed.removed.includes(name))
          .concat(renamed.added, added)
          .toSorted(),
      ).toEqual(Array.from(newIds.keys()).toSorted());
      expect(
        Array.from(oldIds.keys())
          .filter((name) => oldIds.get(name) !== newIds.get(name))
          .toSorted(),
      ).toEqual(
        [
          'Run#cancel',
          'Run#completedAt',
          'Run#createdAt',
          'Run#exists',
          'Run#getReadable',
          'Run#getWritable',
          'Run#returnValue',
          'Run#startedAt',
          'Run#status',
          'Run#wakeUp',
          'Run#workflowName',
          'fetch',
          'start',
        ].toSorted(),
      );
      const appPort = await freePort();
      const appUrl = `http://127.0.0.1:${appPort}`;
      const appEnv = {
        ...process.env,
        WORKFLOW_TARGET_WORLD: '@ewhauser/world-celld',
        CELLD_FLEET_URL: runtime!.url,
        CELLD_WORLD_SECRET: SECRET,
        WORKFLOW_BASE_URL: appUrl,
        PORT: String(appPort),
        NODE_ENV: 'production',
      };
      let app: ManagedProcess | undefined;
      let stage = 'prepare';
      const startApp = async (directory: string, name: string) => {
        const managed = startManaged(
          name,
          process.execPath,
          [join(directory, '.output/server/index.mjs')],
          appEnv,
          directory,
        );
        await waitFor(
          async () => {
            if (managed.child.exitCode !== null || managed.child.signalCode !== null) {
              throw new Error(`${name} exited during startup\n${managed.logs()}`);
            }
            const response = await fetch(appUrl, { signal: AbortSignal.timeout(1_000) });
            return response.ok ? true : null;
          },
          20_000,
          `${name} readiness`,
        );
        return managed;
      };

      try {
        stage = 'create observed run';
        const observed = await world({ deploymentId: 'upgrade-observed' }).events.create(null, {
          eventType: 'run_created',
          eventData: {
            deploymentId: 'upgrade-observed',
            workflowName: 'upgrade-observed',
            input: [],
          },
        });
        stage = 'start beta app';
        app = await startApp(baselineDirectory, 'beta demo');
        stage = 'start beta order';
        const startResponse = await fetch(`${appUrl}/orders/${observed.run.runId}`, {
          method: 'POST',
        });
        if (!startResponse.ok) {
          throw new Error(
            `beta start failed ${startResponse.status}: ${await startResponse.text()}\n${app.logs()}`,
          );
        }
        const { runId } = (await startResponse.json()) as { runId: string };
        stage = 'read beta stream';
        let streamResponse: Response;
        try {
          streamResponse = await fetch(`${appUrl}/runs/${runId}/stream`, {
            signal: AbortSignal.timeout(10_000),
          });
        } catch (error) {
          const status = await fetch(`${appUrl}/runs/${runId}`).then((response) => response.text());
          const events = await world({ deploymentId: 'upgrade-observed' }).events.list({
            runId,
            pagination: { sortOrder: 'asc' },
          });
          throw new Error(
            `beta stream failed to open: ${String(error)}\nstatus=${status}\nevents=${events.data.map((event) => event.eventType).join(',')}\n${app.logs()}`,
            { cause: error },
          );
        }
        if (!streamResponse.ok) {
          throw new Error(
            `beta stream failed ${streamResponse.status}: ${await streamResponse.text()}\n${app.logs()}`,
          );
        }
        const reader = streamResponse.body!.getReader();
        const decoder = new TextDecoder();
        let output = '';
        let token: string | undefined;
        try {
          while (!token) {
            const chunk = await Promise.race([
              reader.read(),
              delay(12_000).then(() => {
                throw new Error('timed out waiting for beta hook stream output');
              }),
            ]);
            if (chunk.done) throw new Error(`beta workflow stream ended before hook: ${output}`);
            output += decoder.decode(chunk.value, { stream: true });
            token = output.match(/POST \/approvals\/(\S+)/)?.[1];
          }
        } catch (error) {
          const [status, events] = await Promise.allSettled([
            fetch(`${appUrl}/runs/${runId}`, { signal: AbortSignal.timeout(2_000) }).then(
              (response) => response.text(),
            ),
            world({ deploymentId: 'upgrade-observed' }).events.list({
              runId,
              pagination: { sortOrder: 'asc' },
            }),
          ]);
          throw new Error(
            `beta workflow did not reach hook: ${String(error)}\nstatus=${status.status === 'fulfilled' ? status.value : String(status.reason)}\noutput=${output}\nevents=${events.status === 'fulfilled' ? events.value.data.map((event) => event.eventType).join(',') : String(events.reason)}\n${app.logs()}`,
            { cause: error },
          );
        }
        expect(output).toContain('before-hook: dependency steps replayed');
        await waitForDurableHookPause('upgrade-observed', runId);
        const oldEvents = await world({ deploymentId: 'upgrade-observed' }).events.list({
          runId,
          pagination: { sortOrder: 'asc' },
        });
        expect(
          oldEvents.data.some(
            (event) =>
              event.eventType === 'step_created' &&
              event.eventData.stepName === 'step//./workflows/order//probeDependencySteps',
          ),
        ).toBe(true);
        await reader.cancel();
        stage = 'restart celld';
        await stopManaged(app);
        app = undefined;

        const restarted = await runtime!.restart(250, true);
        expect(restarted.newPid).not.toBe(restarted.oldPid);
        app = await startApp(currentDirectory, 'stable demo');
        stage = 'approve on stable app';
        const approveResponse = await fetch(`${appUrl}/approvals/${token}`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ approved: true, comment: 'resume after upgrade' }),
        });
        if (!approveResponse.ok) {
          throw new Error(
            `stable approval failed ${approveResponse.status}: ${await approveResponse.text()}\n${app.logs()}`,
          );
        }
        stage = 'await stable completion';
        const final = await waitFor(
          async () => {
            const response = await fetch(`${appUrl}/runs/${runId}`);
            if (!response.ok) throw new Error(`${response.status}: ${await response.text()}`);
            const status = (await response.json()) as { status: string };
            return status.status === 'completed' || status.status === 'failed' ? status : null;
          },
          30_000,
          `beta run completion on stable app\n${app.logs()}`,
        );
        if (final.status !== 'failed') {
          throw new Error(
            `beta run ended ${final.status}; the upstream hook-token divergence may be fixed\n${app.logs()}`,
          );
        }
        const resumedEvents = await world({ deploymentId: 'upgrade-observed' }).events.list({
          runId,
          pagination: { sortOrder: 'asc' },
        });
        // The stable app accepted the resume through the token index: the
        // delivery reached the run's log before replay diverged.
        expect(resumedEvents.data.some((event) => event.eventType === 'hook_received')).toBe(true);
        const failed = resumedEvents.data.find((event) => event.eventType === 'run_failed');
        expect(failed?.eventData).toMatchObject({ errorCode: 'CORRUPTED_EVENT_LOG' });
        expect(app.logs()).toMatch(
          /Replay divergence: hook event hook_created for \S+ belongs to token "[^"]+", but the current hook consumer expects "[^"]+"/,
        );
      } catch (error) {
        throw new Error(`upgrade smoke failed at ${stage}\n${app?.logs() ?? ''}`, { cause: error });
      } finally {
        await stopManaged(app);
      }
    },
  );

  it
    .skipIf(
      !process.env.CELLD_SMOKE_FETCH_BASELINE_APP ||
        !process.env.CELLD_SMOKE_NESTED_PREVIOUS_APP ||
        !process.env.CELLD_SMOKE_NESTED_LAST_APP ||
        !process.env.CELLD_SMOKE_NESTED_CURRENT_APP,
    )
    .each([
      {
        name: 'beta fetch',
        oldDirectory: process.env.CELLD_SMOKE_FETCH_BASELINE_APP!,
        stableDirectory: join(process.cwd(), 'examples/demo-app'),
        expectedFetchVersion: 'workflow@5.0.0-beta.58',
      },
      {
        name: '5.1 nested fetch',
        oldDirectory: process.env.CELLD_SMOKE_NESTED_PREVIOUS_APP!,
        stableDirectory: process.env.CELLD_SMOKE_NESTED_CURRENT_APP!,
        expectedFetchVersion: 'workflow@5.1.0',
      },
      {
        name: '5.2.2 nested fetch',
        oldDirectory: process.env.CELLD_SMOKE_NESTED_LAST_APP!,
        stableDirectory: process.env.CELLD_SMOKE_NESTED_CURRENT_APP!,
        expectedFetchVersion: 'workflow@5.2.2',
      },
    ])(
    'keeps an in-flight $name run on its compiled app across celld restart',
    async ({ name, oldDirectory, stableDirectory, expectedFetchVersion }) => {
      const oldManifest = await workflowManifest(oldDirectory);
      const oldFetchId = dependencyStepIds(oldManifest).get('fetch');
      expect(oldFetchId).toContain(expectedFetchVersion);
      const oldNestedStepIds = nestedCheckpointStepIds(oldManifest);
      const currentNestedStepIds = nestedCheckpointStepIds(await workflowManifest(stableDirectory));
      const expectedNestedCount = name.includes('nested fetch') ? 2 : 0;
      expect(oldNestedStepIds).toHaveLength(expectedNestedCount);
      expect(currentNestedStepIds).toHaveLength(expectedNestedCount);
      expect(new Set(oldNestedStepIds).size).toBe(expectedNestedCount);
      expect(new Set(currentNestedStepIds).size).toBe(expectedNestedCount);

      let fetchCount = 0;
      const probe = http.createServer((_request, response) => {
        fetchCount++;
        response.writeHead(200, { 'content-type': 'text/plain' });
        response.end('probe-ok');
      });
      await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve));
      const probePort = (probe.address() as AddressInfo).port;
      const betaPort = await freePort();
      const stablePort = await freePort();
      let betaRestartPort = await freePort();
      while (betaRestartPort === betaPort || betaRestartPort === stablePort) {
        betaRestartPort = await freePort();
      }
      const betaUrl = `http://127.0.0.1:${betaPort}`;
      const stableUrl = `http://127.0.0.1:${stablePort}`;
      const betaRestartUrl = `http://127.0.0.1:${betaRestartPort}`;
      let activeBetaUrl = betaUrl;
      let oldRunId: string | undefined;
      let newRunId: string | undefined;
      let betaApp: ManagedProcess | undefined;
      let stableApp: ManagedProcess | undefined;
      const workerDirectory = join(temporaryRoot, 'worker');
      const workerConfigPath = join(workerDirectory, 'wrangler.jsonc');
      let originalWorkerConfig: string | undefined;
      const startApp = async (directory: string, appName: string, url: string, port: number) => {
        const managed = startManaged(
          appName,
          process.execPath,
          [join(directory, '.output/server/index.mjs')],
          {
            ...process.env,
            WORKFLOW_TARGET_WORLD: '@ewhauser/world-celld',
            CELLD_FLEET_URL: runtime!.url,
            CELLD_WORLD_SECRET: SECRET,
            CELLD_DEPLOYMENT_ID: appName === 'stable app' ? 'stable-test' : 'celld-default',
            WORKFLOW_BASE_URL: url,
            ...(appName === 'stable app'
              ? {
                  WORKFLOW_DEPLOYMENT_URLS: JSON.stringify({
                    'celld-default': betaRestartUrl,
                    'stable-test': stableUrl,
                  }),
                }
              : {}),
            PORT: String(port),
            NODE_ENV: 'production',
          },
          directory,
        );
        await waitFor(
          async () => {
            if (managed.child.exitCode !== null || managed.child.signalCode !== null) {
              throw new Error(`${appName} exited during startup\n${managed.logs()}`);
            }
            const response = await fetch(url, { signal: AbortSignal.timeout(1_000) });
            return response.ok ? true : null;
          },
          20_000,
          `${appName} readiness`,
        );
        return managed;
      };
      const approvalToken = async (url: string, runId: string) => {
        const response = await fetch(`${url}/runs/${runId}/stream`, {
          signal: AbortSignal.timeout(10_000),
        });
        if (!response.ok || !response.body) throw new Error(`stream failed ${response.status}`);
        const reader = response.body.getReader();
        let output = '';
        try {
          while (true) {
            const chunk = await Promise.race([
              reader.read(),
              delay(12_000).then(() => {
                throw new Error(`approval token not streamed: ${output}`);
              }),
            ]);
            if (chunk.done) throw new Error(`stream ended before approval token: ${output}`);
            output += new TextDecoder().decode(chunk.value);
            const token = output.match(/POST \/approvals\/(\S+)/)?.[1];
            if (token) return token;
          }
        } finally {
          await reader.cancel();
        }
      };
      const completed = async (url: string, runId: string) =>
        waitFor(
          async () => {
            const response = await fetch(`${url}/runs/${runId}`);
            if (!response.ok) throw new Error(`run status failed ${response.status}`);
            const data = (await response.json()) as { status: string };
            if (data.status === 'failed') throw new Error(`run ${runId} failed`);
            return data.status === 'completed' ? true : null;
          },
          30_000,
          `run ${runId} completion`,
        );

      try {
        betaApp = await startApp(oldDirectory, 'old app', betaUrl, betaPort);
        const oldRun = await startSmokeOrder(betaUrl, `127.0.0.1:${probePort}`);
        oldRunId = oldRun.runId;
        const oldToken = await approvalToken(betaUrl, oldRun.runId);
        await waitForDurableHookPause('celld-default', oldRun.runId);
        expect(fetchCount).toBe(1);
        await stopManaged(betaApp);
        betaApp = undefined;
        await runtime!.restart(250, true);
        originalWorkerConfig = await readFile(workerConfigPath, 'utf8');
        const emptyMap = '"WORKFLOW_DEPLOYMENT_URLS": ""';
        if (!originalWorkerConfig.includes(emptyMap))
          throw new Error('worker route setting changed');
        const routeMap = JSON.stringify({
          'celld-default': betaRestartUrl,
          'stable-test': stableUrl,
        });
        await writeFile(
          workerConfigPath,
          originalWorkerConfig.replace(
            emptyMap,
            `"WORKFLOW_DEPLOYMENT_URLS": ${JSON.stringify(routeMap)}`,
          ),
        );
        await runtime!.deployPrimary(workerDirectory);
        betaApp = await startApp(oldDirectory, 'old app', betaRestartUrl, betaRestartPort);
        activeBetaUrl = betaRestartUrl;
        stableApp = await startApp(stableDirectory, 'stable app', stableUrl, stablePort);

        const newRun = await startSmokeOrder(
          stableUrl,
          name.includes('nested fetch') ? `127.0.0.1:${probePort}` : 'stable-concurrent',
        );
        newRunId = newRun.runId;
        const newToken = await approvalToken(stableUrl, newRun.runId);
        await approveSmokeHook(stableUrl, oldToken);
        await approveSmokeHook(stableUrl, newToken);
        await Promise.all([
          completed(betaRestartUrl, oldRun.runId),
          completed(stableUrl, newRun.runId),
        ]);
        expect(fetchCount).toBe(name.includes('nested fetch') ? 2 : 1);
        const oldEvents = await world({ deploymentId: 'celld-default' }).events.list({
          runId: oldRun.runId,
          pagination: { sortOrder: 'asc' },
        });
        expect(
          oldEvents.data.filter(
            (event) =>
              event.eventType === 'step_created' && event.eventData.stepName === oldFetchId,
          ),
        ).toHaveLength(1);
        for (const stepId of oldNestedStepIds) {
          expect(
            oldEvents.data.filter(
              (event) => event.eventType === 'step_created' && event.eventData.stepName === stepId,
            ),
          ).toHaveLength(1);
        }
      } catch (error) {
        const oldEvents = oldRunId
          ? await world({ deploymentId: 'celld-default' })
              .events.list({ runId: oldRunId, pagination: { sortOrder: 'asc' } })
              .then(({ data }) => data.map((event) => event.eventType).join(','))
              .catch((cause) => String(cause))
          : 'not started';
        throw new Error(
          `coexistence smoke failed\nurls: beta=${betaUrl} restarted=${betaRestartUrl} stable=${stableUrl}\nold ${oldRunId}: ${await smokeRunStatus(activeBetaUrl, oldRunId)}\nold events: ${oldEvents}\nnew ${newRunId}: ${await smokeRunStatus(stableUrl, newRunId)}\nbeta:\n${betaApp?.logs() ?? ''}\nstable:\n${stableApp?.logs() ?? ''}`,
          { cause: error },
        );
      } finally {
        await stopManaged(betaApp);
        await stopManaged(stableApp);
        if (originalWorkerConfig !== undefined) {
          await writeFile(workerConfigPath, originalWorkerConfig);
          await runtime!.deployPrimary(workerDirectory);
        }
        await new Promise<void>((resolve, reject) =>
          probe.close((error) => (error ? reject(error) : resolve())),
        );
      }
    },
  );

  it.each([
    ['wrong-secret', { version: 1 }, 1, 'Unauthorized'],
    [SECRET, {}, 1, 'version'],
    [
      SECRET,
      {
        version: 1,
        messageId: 'msg_invalid_rpc',
        queueName: '__wkf_workflow_invalid_rpc',
        targetBaseUrl: 'https://app.invalid',
        body: '{}',
      },
      0,
      'attempt',
    ],
  ])(
    'rejects invalid requests across the actual RPC boundary %#',
    async (secret, envelope, attempt, expected) => {
      const before = deliveries.length;
      const response = await fetch(`${runtime!.url}/__test/queue-rpc`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify([secret, envelope, attempt]),
      });
      expect(response.status).toBe(400);
      expect(await response.text()).toContain(expected);
      expect(deliveries.length).toBe(before);
    },
  );

  it('admits exactly one atomic start Hook across real celld transactions', async () => {
    const config = { fleetUrl: runtime!.url, secret: SECRET, baseUrl: callbackBaseUrl };
    const [first, second] = await Promise.all([createWorld(config), createWorld(config)]);
    expect(first.capabilities?.atomicStartHook?.active).toBe(true);
    const token = `atomic-start-${randomUUID()}`;
    const eventData = {
      deploymentId: 'atomic-start-smoke',
      workflowName: 'start-session',
      input: [],
      startHook: { token },
    };
    const runIds = Array.from({ length: 4 }, () => `wrun_${ulid()}`);
    const results = await Promise.allSettled(
      runIds.map((runId, i) => {
        const data = { specVersion: SPEC_VERSION_CURRENT, eventData };
        return i % 2 === 0
          ? first.events.create(runId, { eventType: 'run_created', ...data })
          : second.events.create(runId, { eventType: 'run_started', ...data });
      }),
    );
    const winner = await first.hooks.getByToken(token);
    expect(runIds).toContain(winner.runId);
    expect(winner.hookId).toBe(startHookId(winner.runId));
    const accepted = results.filter((result) => result.status === 'fulfilled');
    const refused = results.flatMap((result, i) =>
      result.status === 'rejected' ? [{ runId: runIds[i], reason: result.reason }] : [],
    );
    expect(accepted).toHaveLength(1);
    expect(accepted[0]?.value.run).toMatchObject({ runId: winner.runId, startHook: { token } });
    expect(refused).toHaveLength(3);
    for (const { runId, reason } of refused) {
      expect(HookConflictError.is(reason)).toBe(true);
      expect(reason).toMatchObject({ conflictingRunId: winner.runId });
      await expect(second.runs.get(runId)).rejects.toMatchObject({
        name: 'WorkflowRunNotFoundError',
      });
      await expect(second.hooks.get(startHookId(runId))).rejects.toMatchObject({
        name: 'HookNotFoundError',
      });
    }
    expect(
      (await first.events.list({ runId: winner.runId })).data.map((e) => e.eventType),
    ).toContain('run_created');
  });

  it('does not expose the removed HTTP delivery route', async () => {
    const response = await fetch(`${runtime!.url}/v1/queue/deliver`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${SECRET}` },
      body: '[]',
    });
    expect(response.status).toBe(404);
    await response.arrayBuffer();
  });

  it.each(['suspend', 'retry'])('preserves RPC %s delivery semantics', async (mode) => {
    const w = world({ deploymentId: `rpc-${randomUUID()}` });
    const queueName = `__wkf_workflow_rpc_${mode}_${randomUUID().slice(0, 8)}`;
    await w.queue(
      queueName,
      { __healthCheck: true, correlationId: queueName },
      { idempotencyKey: queueName },
    );
    const observed = await waitFor(
      async () => {
        const found = deliveries.filter((d) => d.headers['x-vqs-queue-name'] === queueName);
        return found.length >= 2 ? found : null;
      },
      20_000,
      `RPC ${mode} second callback`,
    );
    expect(observed[0].headers['x-vqs-message-attempt']).toBe('1');
    expect(observed[1].headers['x-vqs-message-attempt']).toBe(mode === 'suspend' ? '1' : '2');
    expect(observed[0].headers['x-vqs-message-id']).toBe(observed[1].headers['x-vqs-message-id']);
  });

  it('persists opt-in runtime telemetry in the fleet bucket', async () => {
    const response = await fetch(`${runtime!.url}/v1/health`);
    expect(response.ok).toBe(true);
    await response.arrayBuffer();
    await waitFor(
      async () => {
        const { stdout } = await execFileAsync(
          MC_BIN!,
          ['ls', '--recursive', '--json', `smoke/${BUCKET}/telemetry/`],
          { env: { ...process.env, MC_CONFIG_DIR: join(temporaryRoot, 'mc-config') } },
        );
        return stdout
          .split('\n')
          .filter(Boolean)
          .map((line) => JSON.parse(line) as { key?: string; size?: number })
          .some((object) => object.key?.endsWith('.parquet') && (object.size ?? 0) > 0)
          ? true
          : null;
      },
      15_000,
      'persisted runtime telemetry',
    );
  });

  it.each(['step_failed', 'step_retrying'] as const)(
    'preserves opaque %s errors through RPC and an actual celld process restart',
    async (eventType) => {
      const deploymentId = `step-error-${randomUUID()}`;
      const w = world({ deploymentId });
      const created = await w.events.create(null, {
        eventType: 'run_created',
        eventData: { deploymentId, workflowName: deploymentId, input: [] },
      });
      const runId = created.run.runId;
      const errors = [new Uint8Array([0, 1, 127, 128, 254, 255]), null];
      for (const [index, error] of errors.entries()) {
        const stepId = `error-step-${index}`;
        await w.events.create(runId, {
          eventType: 'step_started',
          correlationId: stepId,
          eventData: { stepName: stepId, input: [] },
        });
        const outcome = await w.events.create(runId, {
          eventType,
          correlationId: stepId,
          eventData: { error },
        });
        expect(outcome.step?.error).toEqual(error);
        expect(outcome.event?.eventData).toEqual({ error });
      }

      const restart = await runtime!.restart(0, true);
      expect(restart.newPid).not.toBe(restart.oldPid);
      const steps = await w.steps.list({ runId, resolveData: 'all' });
      expect(steps.data.map((step) => step.error)).toEqual(errors);
      for (const [index, error] of errors.entries()) {
        const step = await w.steps.get(runId, `error-step-${index}`, { resolveData: 'all' });
        expect(step.error).toEqual(error);
        expect(step.status).toBe(eventType === 'step_failed' ? 'failed' : 'pending');
      }
    },
  );

  it('recovers durable state and one accepted native Queue delivery after a process restart', async () => {
    const deploymentId = `restart-${randomUUID()}`;
    const w = world({ deploymentId });
    const workflowName = `restart-${randomUUID()}`;
    const created = await w.events.create(null, {
      eventType: 'run_created',
      eventData: { deploymentId, workflowName, input: ['durable-before-restart'] },
    });
    firstRunId = created.run.runId;
    const streamName = `restart-stream-${randomUUID()}`;
    await w.writeToStream(streamName, firstRunId, 'durable-stream-chunk');

    const marker = randomUUID();
    const before = deliveries.length;
    const { messageId } = await w.queue(
      `__wkf_workflow_restart_${marker.slice(0, 8)}`,
      { __healthCheck: true, correlationId: marker },
      { delaySeconds: 2, idempotencyKey: `restart:${marker}` },
    );
    expect(deliveries.slice(before).filter((delivery) => delivery.body.includes(marker))).toEqual(
      [],
    );

    // Keep celld down past the queue deadline. Delivery therefore requires the
    // restarted runtime to restore the accepted broker message.
    const restart = await runtime!.restart(2_500, true);
    expect(restart.newPid).not.toBe(restart.oldPid);

    const restored = await waitFor(
      async () => {
        const run = await w.runs.get(firstRunId);
        return run.workflowName === workflowName ? run : null;
      },
      45_000,
      'run state after celld restart',
    );
    expect(restored.status).toBe('pending');
    const stream = await w.getStreamChunks(streamName, firstRunId, {});
    expect(new TextDecoder().decode(stream.data[0].data)).toBe('durable-stream-chunk');

    const delivered = await waitFor(
      async () => deliveries.slice(before).find((delivery) => delivery.body.includes(marker)),
      45_000,
      'overdue native Queue delivery after celld restart',
    );
    expect(delivered.receivedAt).toBeGreaterThanOrEqual(restart.startedAt);
    expect(delivered.headers['x-vqs-message-id']).toBe(messageId);
    expect(delivered.headers['x-vqs-message-attempt']).toBe('1');
    await delay(1_500);
    expect(
      deliveries.slice(before).filter((delivery) => delivery.body.includes(marker)),
    ).toHaveLength(1);
  });

  it('keeps a stream usable after cancelling an in-flight HTTP long poll', async () => {
    const w = world({
      deploymentId: `long-poll-${randomUUID()}`,
      streamLongPollMs: 20_000,
    });
    const streamName = `abort-stream-${randomUUID()}`;
    const readable = await w.readFromStream(streamName, firstRunId);
    const reader = readable.getReader();
    let settled = false;
    const pending = reader.read();
    void pending.then(
      () => {
        settled = true;
        return undefined;
      },
      () => {
        settled = true;
        return undefined;
      },
    );

    await delay(300);
    expect(settled).toBe(false);
    await reader.cancel('integration reader disconnected');
    await expect(pending).resolves.toMatchObject({ done: true });

    await w.writeToStream(streamName, firstRunId, 'usable-after-abort');
    await w.closeStream(streamName, firstRunId);
    const chunks = await w.getStreamChunks(streamName, firstRunId, {});
    expect(chunks.done).toBe(true);
    expect(chunks.data).toHaveLength(1);
    expect(new TextDecoder().decode(chunks.data[0].data)).toBe('usable-after-abort');
  });

  it('resumes multi-page retention cleanup from durable progress after SIGKILL', async () => {
    const deploymentId = `retention-restart-${randomUUID()}`;
    const w = world({ deploymentId, runRetentionMs: 3_600_000 });
    const created = await w.events.create(null, {
      eventType: 'run_created',
      eventData: { deploymentId, workflowName: deploymentId, input: ['retention-payload'] },
    });
    const runId = created.run.runId;
    const streamName = `retention-restart-stream-${randomUUID()}`;
    const chunks = Array.from({ length: 4_097 }, (_, index) => Uint8Array.of(index % 251));
    await w.writeChunksToStream(streamName, runId, chunks);
    await w.closeStream(streamName, runId);
    await w.queue(
      `__wkf_workflow_retention_restart_${randomUUID().slice(0, 8)}`,
      // User data keeps the body in object storage, where retention must delete it.
      {
        runId,
        runInput: {
          input: ['retention-restart'],
          deploymentId: 'smoke',
          workflowName: 'retention-restart',
          specVersion: SPEC_VERSION_CURRENT,
        },
      },
      { delaySeconds: 3_600, idempotencyKey: `retention-restart:${runId}` },
    );
    await w.events.create(runId, {
      eventType: 'run_completed',
      eventData: { output: ['done'] },
    });

    const interrupted = await w.retention.cleanupNow(runId);
    expect(interrupted).not.toBeNull();
    expect(interrupted?.phase).not.toBe('tombstoned');
    expect(interrupted?.generation).toBeGreaterThan(0);

    // The next action is an ungraceful process kill. The 4,097 chunks require
    // 33 bounded stream-cleanup pages, so the returned nonterminal progress
    // cannot be collapsed into the initiating RPC.
    const restart = await runtime!.restart(250, true);
    expect(restart.newPid).not.toBe(restart.oldPid);

    const tombstone = await waitFor(
      async () => {
        const status = await w.retention.getStatus(runId);
        return status?.phase === 'tombstoned' ? status : null;
      },
      60_000,
      `retention cleanup after restart\n${runtime!.logs()}`,
    );
    expect(tombstone.generation).toBeGreaterThan(interrupted!.generation);
    expect(tombstone.deletedStreams).toBe(1);
    expect(tombstone.deletedQueuePayloads).toBe(1);
    expect(tombstone.deletedPayloadKeys).toBeGreaterThan(0);
    await expect(w.runs.get(runId)).rejects.toSatisfy((error) => RunExpiredError.is(error));
    await expect(w.getStreamInfo(streamName, runId)).rejects.toThrow(/expired/);
  });
  it('keeps its node lease with headroom under offloaded single-send queue load', async () => {
    // Four runs each publish 32 single queue messages at once, alternating
    // inline envelopes with 200 KB inputs that celld offloads to object
    // storage. A two-second lease fenced the node under this shape
    // (ewhauser/world-celld#114). Raise CELLD_SMOKE_LOAD_ROUNDS to qualify a
    // lease setting for longer than the required smoke runs it.
    const rounds = Number(process.env.CELLD_SMOKE_LOAD_ROUNDS ?? 6);
    const concurrency = 4;
    // 200 KB of incompressible text, so every offloaded message really
    // reaches object storage at that size.
    const largeInput = Array.from(randomBytes(100_000), (byte) =>
      byte.toString(16).padStart(2, '0'),
    ).join('');
    const firstAttempt = runtime!.leaseAttempts.length;
    const fencesBefore = runtime!.fences;
    for (let round = 0; round < rounds; round++) {
      for (const offloaded of [false, true]) {
        const deploymentId = `lease-load-${randomUUID()}`;
        const w = world({ deploymentId });
        const queueName = `__wkf_workflow_lease_load_${randomUUID().slice(0, 8)}`;
        const runs = await Promise.all(
          Array.from({ length: concurrency }, () =>
            w.events.create(null, {
              eventType: 'run_created',
              eventData: { deploymentId, workflowName: deploymentId, input: [] },
            }),
          ),
        );
        await Promise.all(
          runs.flatMap(({ run }) =>
            Array.from({ length: 32 }, (_, index) =>
              w.queue(
                queueName,
                offloaded
                  ? {
                      runId: run.runId,
                      runInput: {
                        input: largeInput,
                        deploymentId,
                        workflowName: deploymentId,
                        specVersion: SPEC_VERSION_CURRENT,
                      },
                    }
                  : { runId: run.runId, stepId: `step_${index}` },
                { idempotencyKey: `${run.runId}-${index}` },
              ),
            ),
          ),
        );
        await waitFor(
          async () =>
            new Set(
              deliveries
                .filter((d) => d.headers['x-vqs-queue-name'] === queueName)
                .map((d) => d.headers['x-vqs-message-id']),
            ).size ===
            32 * concurrency
              ? true
              : null,
          30_000,
          `round ${round} ${offloaded ? 'offloaded' : 'inline'} callbacks\n${runtime!.logs()}`,
        );
      }
    }

    expect(runtime!.running).toBe(true);
    expect(runtime!.fences).toBe(fencesBefore);
    const renewals = runtime!.leaseAttempts
      .slice(firstAttempt)
      .filter((attempt) => attempt.attempt === 'renew');
    expect(renewals.length).toBeGreaterThan(0);
    expect(renewals.filter((renewal) => renewal.outcome !== 'applied')).toEqual([]);
    // Renewal starts with two thirds of the TTL left. Landing with less than
    // half left means one slow write is already most of the way to a fence.
    const minimumHeadroomMs = Math.min(...renewals.map((renewal) => renewal.priorHeadroomMs));
    expect(minimumHeadroomMs).toBeGreaterThanOrEqual(NODE_LEASE_TTL_MS / 2);
  }, 300_000);
});
