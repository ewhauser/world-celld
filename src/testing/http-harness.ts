/**
 * Boots the real worker router over real cell classes (on FakeFleet state)
 * behind a node:http server — the full wire protocol without a celld binary.
 */
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { createRouter, type WorkerEnv } from '../worker/router.js';
import { HookIdDO } from '../worker/durable-objects/HookIdDO.js';
import { HookTokenDO } from '../worker/durable-objects/HookTokenDO.js';
import { RunCatalogDO } from '../worker/durable-objects/RunCatalogDO.js';
import { StreamDO } from '../worker/durable-objects/StreamDO.js';
import { WorkflowRunDO } from '../worker/durable-objects/WorkflowRunDO.js';
import { createQueuePayloadStore } from '../worker/queue-payload-store.js';
import { deliverQueueMessage, type QueueDeliveryResult } from '../worker/queue-delivery.js';
import type { NativeQueueEnvelope } from '../queue-protocol.js';
import { type CellClass, FakeFleet } from './fake-cell.js';

export interface QueuedMessage {
  body: string;
  delaySeconds: number;
}

export interface Harness {
  url: string;
  fleet: FakeFleet;
  queueMessages: string[];
  queuePublications: QueuedMessage[];
  queuePayloads: ReadonlyMap<string, string>;
  deliverQueueMessage(
    secret: string,
    envelope: NativeQueueEnvelope,
    attempt: number,
    deliveryCount?: number,
  ): Promise<QueueDeliveryResult>;
  close(): Promise<void>;
}

export interface HarnessOptions {
  secret?: string;
  /** Use FakeFleet's manually advanced clock instead of wall-clock time. */
  virtualClock?: boolean;
  /** Additional cell classes by binding key. */
  extraClasses?: Record<string, CellClass>;
  /** env passed to cell constructors (celld `vars`). */
  cellEnv?: Record<string, unknown>;
  /**
   * The worker's WORKFLOW_CALLBACK_SECRET var: sent with every Queue
   * delivery as `x-workflow-callback-secret`.
   */
  callbackSecret?: string;
  /**
   * The worker's WORKFLOW_CALLBACK_TOKEN_URL var: where the Queue consumer
   * reads the OIDC token it sends as `Authorization: Bearer`.
   */
  callbackTokenUrl?: string;
  /**
   * The worker's WORKFLOW_CALLBACK_TOKEN_URLS var: a token URL per delivery
   * origin, as an object (serialized to JSON) or a JSON string.
   */
  callbackTokenUrls?: Record<string, string> | string;
  /** The worker's WORLD_OIDC_* vars: verify app tokens on the RPC routes. */
  worldOidc?: {
    issuer: string;
    audience: string;
    /** Comma-separated, or a JSON array. */
    subjects: string;
    jwksUrl?: string;
    /** JWKS JSON. */
    jwks?: string;
  };
  /** The workers' QUEUE_DELIVERY_SECRET var. Default: `secret`. */
  queueDeliverySecret?: string;
}

export async function startHarness(options: HarnessOptions = {}): Promise<Harness> {
  const cellEnv = { ...options.cellEnv };
  const queueMessages: string[] = [];
  const queuePublications: QueuedMessage[] = [];
  const queuePayloads = new Map<string, string>();
  const queuePayloadBucket = {
    async put(key: string, value: string) {
      queuePayloads.set(key, value);
    },
    async get(key: string) {
      const value = queuePayloads.get(key);
      return value === undefined ? null : { text: async () => value };
    },
    async delete(keys: string | string[]) {
      for (const key of Array.isArray(keys) ? keys : [keys]) queuePayloads.delete(key);
    },
  };
  const nativeQueue = {
    async send(body: string, sendOptions?: { delaySeconds?: number }) {
      queueMessages.push(body);
      queuePublications.push({ body, delaySeconds: sendOptions?.delaySeconds ?? 0 });
    },
  };
  const fleet = new FakeFleet(
    {
      runs: WorkflowRunDO,
      streams: StreamDO,
      'run-catalog': RunCatalogDO,
      'hook-tokens': HookTokenDO,
      'hook-ids': HookIdDO,
      ...options.extraClasses,
    },
    cellEnv,
  );
  cellEnv.clock ??= options.virtualClock ? () => fleet.now : () => Date.now();

  // Durable Object constructors receive both vars and sibling bindings in a
  // real celld deployment. Populate the same environment for cross-cell
  // retention cleanup in the in-process fleet.
  Object.assign(cellEnv, {
    WORKFLOW_DB: fleet.namespace('runs'),
    WORKFLOW_STREAMS: fleet.namespace('streams'),
    WORKFLOW_RUN_CATALOG: fleet.namespace('run-catalog'),
    WORKFLOW_HOOK_TOKENS: fleet.namespace('hook-tokens'),
    WORKFLOW_HOOK_IDS: fleet.namespace('hook-ids'),
    WORKFLOW_QUEUE_PAYLOADS: queuePayloadBucket,
  });

  const env: WorkerEnv = {
    WORKFLOW_DB: fleet.namespace('runs'),
    WORKFLOW_STREAMS: fleet.namespace('streams'),
    WORKFLOW_RUN_CATALOG: fleet.namespace('run-catalog'),
    WORKFLOW_HOOK_TOKENS: fleet.namespace('hook-tokens'),
    WORKFLOW_HOOK_IDS: fleet.namespace('hook-ids'),
    WORKFLOW_QUEUE: nativeQueue,
    WORKFLOW_QUEUE_PAYLOADS: createQueuePayloadStore(queuePayloadBucket),
    WORLD_SECRET: options.secret,
    WORKFLOW_CALLBACK_SECRET: options.callbackSecret,
    WORKFLOW_CALLBACK_TOKEN_URL: options.callbackTokenUrl,
    WORKFLOW_CALLBACK_TOKEN_URLS:
      typeof options.callbackTokenUrls === 'object'
        ? JSON.stringify(options.callbackTokenUrls)
        : options.callbackTokenUrls,
    QUEUE_DELIVERY_SECRET: options.queueDeliverySecret,
    WORLD_OIDC_ISSUER: options.worldOidc?.issuer,
    WORLD_OIDC_AUDIENCE: options.worldOidc?.audience,
    WORLD_OIDC_SUBJECTS: options.worldOidc?.subjects,
    WORLD_OIDC_JWKS_URL: options.worldOidc?.jwksUrl,
    WORLD_OIDC_JWKS: options.worldOidc?.jwks,
  };

  const router = createRouter(env);

  const server = http.createServer(async (req, res) => {
    const requestAbort = new AbortController();
    const abortRequest = () => {
      if (!requestAbort.signal.aborted) {
        requestAbort.abort(new DOMException('HTTP client disconnected', 'AbortError'));
      }
    };
    const abortOnPrematureClose = () => {
      if (!res.writableEnded) abortRequest();
    };
    req.once('aborted', abortRequest);
    res.once('close', abortOnPrematureClose);
    try {
      const chunks: Buffer[] = [];
      for await (const chunk of req) {
        chunks.push(chunk as Buffer);
      }
      const body = Buffer.concat(chunks);
      const request = new Request(`http://127.0.0.1${req.url ?? '/'}`, {
        method: req.method,
        headers: req.headers as Record<string, string>,
        body: req.method === 'GET' || req.method === 'HEAD' || body.length === 0 ? null : body,
        signal: requestAbort.signal,
      });
      const response = await router(request);
      if (requestAbort.signal.aborted || res.destroyed) return;
      res.writeHead(response.status, Object.fromEntries(response.headers.entries()));
      res.end(Buffer.from(await response.arrayBuffer()));
    } catch (error) {
      if (requestAbort.signal.aborted || res.destroyed) return;
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { name: 'HarnessError', message: String(error) } }));
    } finally {
      req.off('aborted', abortRequest);
      res.off('close', abortOnPrematureClose);
    }
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  return {
    url: `http://127.0.0.1:${port}`,
    fleet,
    queueMessages,
    queuePublications,
    queuePayloads,
    deliverQueueMessage: (secret, envelope, attempt, deliveryCount) =>
      deliverQueueMessage(env, secret, envelope, attempt, deliveryCount),
    close: () =>
      new Promise<void>((resolve, reject) => {
        // Test clients may retain an active keep-alive connection after their
        // assertions finish. Stop accepting connections first, then destroy
        // any that remain so teardown cannot wait indefinitely.
        server.close((err) => (err ? reject(err) : resolve()));
        server.closeAllConnections();
      }),
  };
}
