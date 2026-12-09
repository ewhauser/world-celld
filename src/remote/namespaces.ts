/**
 * HTTP-backed implementations of the structural namespace interfaces the
 * vendored storage/streamer/queue layers consume. `get(id)` returns a stub
 * whose method calls become `POST /v1/rpc/{binding}/{name}/{method}` against
 * the fleet — the celld stand-in for Cloudflare's `env` bindings.
 */
import type { CelldWorldEnv } from '../config.js';
import {
  createWorkflowIndex,
  type HookIdShardStub,
  type HookTokenShardStub,
  type RunCatalogShardStub,
} from '../indexes.js';
import type { CelldQueueProducer } from '../queue.js';
import type {
  NativeQueueBatchEntry,
  NativeQueueBatchSendResult,
  NativeQueueSendResult,
} from '../queue-protocol.js';
import type { WorkflowRunDOStub } from '../storage.js';
import type { StreamDOStub } from '../streamer.js';
import type { RunListPage, RunListRequest } from '../run-list.js';
import { callDO, callFleetRoute, type RpcTransport } from './rpc-client.js';
import {
  readStreamChunks,
  resetStreamChunkLimit,
  streamChunkLimit,
  writeStreamChunks,
} from './stream-client.js';

interface MethodSpec {
  methods: readonly string[];
  mutating: ReadonlySet<string>;
}

const RUNS: MethodSpec = {
  methods: [
    'applyEvent',
    'applyEventBatch',
    'applyStartHookEvent',
    'getLifecycleStatus',
    'getRun',
    'getStep',
    'getEvent',
    'listEvents',
    'listSteps',
    'listHooks',
    'getCleanupStatus',
    'scheduleCleanup',
    'cleanupNow',
    'rearmCleanup',
    'resolveHookTokenClaim',
    'resolveExpiredHookClaim',
  ],
  mutating: new Set([
    'applyEvent',
    'applyEventBatch',
    'applyStartHookEvent',
    'scheduleCleanup',
    'cleanupNow',
    'rearmCleanup',
    'resolveHookTokenClaim',
    'resolveExpiredHookClaim',
  ]),
};

const STREAMS: MethodSpec = {
  methods: [
    'closeStream',
    'failStream',
    'registerStream',
    'listStreams',
    'expireRegistry',
    'finalizeRegistry',
    'expireStream',
  ],
  mutating: new Set([
    'closeStream',
    'failStream',
    'registerStream',
    'expireRegistry',
    'finalizeRegistry',
    'expireStream',
  ]),
};

function makeStreamNamespace(transport: RpcTransport) {
  return {
    idFromName(name: string) {
      return { toString: () => name };
    },
    get(id: { toString(): string }): StreamDOStub {
      const name = id.toString();
      const control = makeStub<StreamDOStub>(transport, 'streams', name, STREAMS);
      control.writeChunks = (runId, chunks) => writeStreamChunks(transport, name, runId, chunks);
      control.readChunks = (request, signal) => readStreamChunks(transport, name, request, signal);
      control.streamChunkLimit = () => streamChunkLimit(transport);
      control.resetStreamChunkLimit = () => resetStreamChunkLimit(transport);
      return control;
    },
  };
}

function makeStub<T>(transport: RpcTransport, binding: string, name: string, spec: MethodSpec): T {
  const stub: Record<string, (...args: unknown[]) => Promise<unknown>> = {};
  for (const method of spec.methods) {
    stub[method] = (...args: unknown[]) =>
      callDO(transport, binding, name, method, args, {
        idempotent: !spec.mutating.has(method),
      });
  }
  return stub as T;
}

function makeNamespace<T>(transport: RpcTransport, binding: string, spec: MethodSpec) {
  return {
    idFromName(name: string) {
      return { toString: () => name };
    },
    get(id: { toString(): string }): T {
      return makeStub<T>(transport, binding, id.toString(), spec);
    },
  };
}

const RUN_CATALOG: MethodSpec = {
  methods: ['upsertRun', 'list', 'expireRun'],
  // Every method is idempotent; transport retries cannot duplicate effects.
  mutating: new Set(),
};

const HOOK_TOKENS: MethodSpec = {
  methods: ['get', 'reserve', 'finalize', 'releaseClaim', 'releaseBatch'],
  mutating: new Set(),
};

const HOOK_IDS: MethodSpec = {
  methods: ['get', 'reserve', 'publish', 'releaseClaim', 'releaseBatch'],
  mutating: new Set(),
};

/** Transports whose worker answered the fleet-side run listing with 404. */
const legacyRunListing = new WeakSet<RpcTransport>();

async function listResolvedRuns(
  transport: RpcTransport,
  request: RunListRequest,
): Promise<RunListPage | null> {
  if (legacyRunListing.has(transport)) return null;
  try {
    return await callFleetRoute<RunListPage>(transport, '/v1/index/runs/list-resolved', [request], {
      idempotent: true,
    });
  } catch (error) {
    // A worker that predates the route: list from the client instead.
    if ((error as { status?: unknown }).status === 404) {
      legacyRunListing.add(transport);
      return null;
    }
    throw error;
  }
}

export interface RemoteEnvCapabilities {
  /** The worker's run cells implement the spec 9 in-band writer fence. */
  inBandFence?: boolean;
  /** The worker's run cells serve `waitForEvents`, the live event feed. */
  eventFeed?: boolean;
  /** The worker serves `/v1/queue/send-batch`. */
  queueBatch?: boolean;
  /** The worker's run cells serve `applyEventBatch` (`events.createBatch`). */
  eventBatch?: boolean;
  /** The worker's run cells serve `waitForTerminalRun` (`runs.waitForTerminalStatus`). */
  runStatusWait?: boolean;
}

function makeRunNamespace(transport: RpcTransport) {
  return {
    idFromName(name: string) {
      return { toString: () => name };
    },
    get(id: { toString(): string }): WorkflowRunDOStub {
      const name = id.toString();
      const stub = makeStub<WorkflowRunDOStub>(transport, 'runs', name, RUNS);
      // One attempt: a feed read that fails ends its feed, and the runtime
      // falls back to polling. The signal ends the cell's wait with the feed.
      stub.waitForEvents = (request, signal) =>
        callDO(transport, 'runs', name, 'waitForEvents', [request], { signal });
      // One attempt: a retry would wait again past the caller's budget. The
      // storage layer answers a failed wait with a plain (retried) read.
      stub.waitForTerminalRun = (request, signal) =>
        callDO(transport, 'runs', name, 'waitForTerminalRun', [request], { signal });
      return stub;
    },
  };
}

export function createRemoteEnv(
  transport: RpcTransport,
  atomicStartHooks = false,
  capabilities: RemoteEnvCapabilities = {},
): CelldWorldEnv {
  const runCatalog = makeNamespace<RunCatalogShardStub>(transport, 'run-catalog', RUN_CATALOG);
  const hookTokens = makeNamespace<HookTokenShardStub>(transport, 'hook-tokens', HOOK_TOKENS);
  const hookIds = makeNamespace<HookIdShardStub>(transport, 'hook-ids', HOOK_IDS);
  const workflowIndex = createWorkflowIndex({ runCatalog, hookTokens, hookIds });
  return {
    WORKFLOW_DB: {
      ...makeRunNamespace(transport),
      ...(capabilities.inBandFence === true ? { inBandFence: true } : {}),
      ...(capabilities.eventFeed === true ? { eventFeed: true } : {}),
      ...(capabilities.eventBatch === true ? { eventBatch: true } : {}),
      ...(capabilities.runStatusWait === true ? { runStatusWait: true } : {}),
    },
    WORKFLOW_STREAMS: makeStreamNamespace(transport),
    WORKFLOW_INDEX: {
      ...workflowIndex,
      reserveStartHook: atomicStartHooks
        ? (token, owner) =>
            callFleetRoute(transport, '/v1/index/hooks/reserve-start', [token, owner], {
              idempotent: true,
            })
        : undefined,
      commitRun: (run, serializedMetadata, publicationExpiresAt) =>
        callFleetRoute(
          transport,
          '/v1/index/runs/commit',
          [run, serializedMetadata, publicationExpiresAt],
          {
            idempotent: true,
          },
        ),
      listRuns: (options) =>
        callFleetRoute(transport, '/v1/index/runs/list', [options], { idempotent: true }),
      listResolvedRuns: (request) => listResolvedRuns(transport, request),
      expireRun: (request) =>
        callFleetRoute(transport, '/v1/index/runs/expire', [request], { idempotent: true }),
      reserveHook: (token, owner) =>
        callFleetRoute(transport, '/v1/index/hooks/reserve', [token, owner], {
          idempotent: true,
        }),
      forceReserveHook: (token, owner, options) =>
        callFleetRoute(transport, '/v1/index/hooks/force-reserve', [token, owner, options], {
          idempotent: true,
        }),
      completeHookTakeover: (token, hookId, serializedHook, owner, reservation) =>
        callFleetRoute(
          transport,
          '/v1/index/hooks/complete-takeover',
          [token, hookId, serializedHook, owner, reservation],
          { idempotent: true },
        ),
      settleHookTakeover: (token, claimer) =>
        callFleetRoute(transport, '/v1/index/hooks/settle-takeover', [token, claimer], {
          idempotent: true,
        }),
      finalizeHookIndexes: (token, hookId, serializedHook, owner, reservation) =>
        callFleetRoute(
          transport,
          '/v1/index/hooks/finalize',
          [token, hookId, serializedHook, owner, reservation],
          { idempotent: true },
        ),
      releaseHookReservation: (token, owner, reservation) =>
        callFleetRoute(
          transport,
          '/v1/index/hooks/release-reservation',
          [token, owner, reservation],
          { idempotent: true },
        ),
      releaseHookIndexes: (request) =>
        callFleetRoute(transport, '/v1/index/hooks/release', [request], { idempotent: true }),
    },
    WORKFLOW_QUEUE: {
      send: (envelope, options) =>
        callFleetRoute<NativeQueueSendResult>(transport, '/v1/queue/send', [envelope, options], {
          // A lost response leaves Queue publication ambiguous. The broker and
          // consumer are at-least-once; do not add a blind transport retry.
          idempotent: false,
        }),
      // Only a worker that advertised the route gets batches; an older one
      // answers 404 and the queue sends one message per request instead.
      ...(capabilities.queueBatch === true
        ? {
            sendBatch: (entries: NativeQueueBatchEntry[]) =>
              callFleetRoute<NativeQueueBatchSendResult[]>(
                transport,
                '/v1/queue/send-batch',
                [entries],
                // Same as a single send: no blind transport retry.
                { idempotent: false },
              ),
          }
        : {}),
    } satisfies CelldQueueProducer,
  };
}
