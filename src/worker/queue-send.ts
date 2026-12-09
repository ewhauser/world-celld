/**
 * Producer side of the native Queue bridge: what `/v1/queue/send` and
 * `/v1/queue/send-batch` do with each message before and after it reaches
 * celld's Queue.
 *
 * Every message goes through the same stages whether it arrives alone or in
 * a batch: idempotency reservation (in the run's cell, or in a claim cell for
 * a run that predates run-scoped claims or a message without a run), the
 * run's expiry check, offloading a run-bearing body to object storage, the
 * broker publication, and the reservation's confirmation. A batch runs each
 * stage for all of its messages before the next, so a stage that writes to a
 * run cell makes one call per run instead of one per message; a single send
 * makes exactly the calls it always has. Per-message cells (claim cells,
 * orphan cells), object writes and broker sends stay one per message and run
 * concurrently (celld groups concurrent sends into one commit itself).
 */
import {
  isInlineRunBody,
  NATIVE_QUEUE_MAX_MESSAGE_BYTES,
  QUEUE_PUBLICATION_LEASE_MS,
  QUEUE_RESERVATION_GRACE_MS,
  queueClaimName,
  queueOrphanName,
  queuePayloadObjectKey,
  type NativeQueueEnvelope,
  type NativeQueueSendOptions,
  type QueuePayloadRegistration,
  type RunQueueReservation,
} from '../queue-protocol.js';
import { cellQueueClaim, runQueueClaim, type QueueClaimHandle } from './queue-claims.js';
import type { QueueRunStub, WorkerEnv } from './router.js';

export type QueueSendOutcome =
  | { ok: true; messageId: string }
  | { ok: false; status: number; name: string; message: string };

export interface QueueSendRequest {
  envelope: NativeQueueEnvelope;
  options: NativeQueueSendOptions;
}

type Admission = { ok: true } | { ok: false; message: string };
type PayloadOutcome = { ok: true } | { ok: false; message: string };

/**
 * Per-isolate record of runs whose Queue idempotency claims stay in claim
 * cells (created before run-scoped claims) or live in the run cell. A run's
 * scope never changes, so the cache only saves the run-cell question.
 */
const runClaimScopes = new Map<string, 'cell' | 'run'>();
const MAX_REMEMBERED_RUN_CLAIM_SCOPES = 4096;

function rememberRunClaimScope(runId: string, scope: 'cell' | 'run'): void {
  if (runClaimScopes.has(runId)) return;
  if (runClaimScopes.size >= MAX_REMEMBERED_RUN_CLAIM_SCOPES) {
    runClaimScopes.delete(runClaimScopes.keys().next().value!);
  }
  runClaimScopes.set(runId, scope);
}

interface Pending {
  envelope: NativeQueueEnvelope & { body: string };
  options: NativeQueueSendOptions;
  run?: QueueRunStub;
  runId?: string;
  inlineRunBody: boolean;
  payloadKey?: string;
  brokerEnvelope: NativeQueueEnvelope;
  now: number;
  reservationExpiresAt: number;
  claimName?: string;
  /** Where this message's idempotency reservation lives, once one was attempted. */
  claim?: QueueClaimHandle;
  /** The reservation is an entry in the run's cell. */
  runScoped?: boolean;
  /** The run cell already answered the expiry question for this message. */
  runCellAsked?: boolean;
  admission?: Promise<Admission>;
  orphan?: QueueRunStub;
  outcome?: QueueSendOutcome;
}

function live(entries: Pending[]): Pending[] {
  return entries.filter((entry) => entry.outcome === undefined);
}

function fail(entry: Pending, status: number, name: string, message: string): void {
  entry.outcome = { ok: false, status, name, message };
}

/**
 * A failed stage must not make the next caller's retry look successful solely
 * because it finds this message's reservation. Staged payloads stay: the
 * broker may have accepted the message before its response failed, and orphan
 * cleanup owns those bytes.
 */
async function crash(entry: Pending, error: unknown): Promise<void> {
  if (entry.outcome) return;
  try {
    await entry.claim?.abandonReservation(entry.envelope.messageId);
  } catch (cleanupError) {
    console.error('world-celld could not abandon a failed Queue reservation', cleanupError);
  }
  const err = error as { name?: string; message?: string };
  fail(entry, 500, err?.name ?? 'Error', err?.message ?? String(error));
}

/** Runs `step` for each entry concurrently; a throw ends only that entry. */
async function each(entries: Pending[], step: (entry: Pending) => Promise<void>): Promise<void> {
  await Promise.all(
    entries.map(async (entry) => {
      try {
        await step(entry);
      } catch (error) {
        await crash(entry, error);
      }
    }),
  );
}

/**
 * Runs `call` once per run for the entries of that run, in entry order. A
 * throw, or an answer of the wrong length, ends every entry of the group.
 */
async function perRun<T>(
  entries: Pending[],
  call: (run: QueueRunStub, group: Pending[]) => Promise<T[]>,
  apply: (entry: Pending, result: T) => Promise<void> | void,
): Promise<void> {
  const groups = new Map<string, Pending[]>();
  for (const entry of entries) {
    const group = groups.get(entry.runId!);
    if (group) group.push(entry);
    else groups.set(entry.runId!, [entry]);
  }
  await Promise.all(
    Array.from(groups.values(), async (group) => {
      let results: T[];
      try {
        results = await call(group[0].run!, group);
        if (results.length !== group.length) {
          throw new Error(
            `world-celld run cell answered ${results.length} of ${group.length} queue requests`,
          );
        }
      } catch (error) {
        await Promise.all(group.map((entry) => crash(entry, error)));
        return;
      }
      await each(group, (entry) => Promise.resolve(apply(entry, results[group.indexOf(entry)])));
    }),
  );
}

/** Validated shape → staged message, or a 413 when its broker envelope cannot fit. */
function prepare(env: WorkerEnv, request: QueueSendRequest, now: number): Pending {
  const envelope = request.envelope as NativeQueueEnvelope & { body: string };
  const namespace = env.WORKFLOW_DB;
  // Small bodies without user data stay inline; the rest move to the
  // fleet bucket so run retention can delete them.
  const inlineRunBody = envelope.runId !== undefined && isInlineRunBody(envelope.body);
  const payloadKey =
    envelope.runId && !inlineRunBody
      ? queuePayloadObjectKey(envelope.runId, envelope.messageId)
      : undefined;
  const entry: Pending = {
    envelope,
    options: request.options,
    runId: envelope.runId,
    inlineRunBody,
    payloadKey,
    brokerEnvelope: payloadKey ? { ...envelope, payloadKey, body: undefined } : envelope,
    now,
    reservationExpiresAt: Math.max(now, envelope.notBefore ?? now) + QUEUE_RESERVATION_GRACE_MS,
    claimName: envelope.idempotencyKey
      ? queueClaimName(envelope.queueName, envelope.idempotencyKey)
      : undefined,
  };
  if (envelope.runId) {
    try {
      entry.run = namespace.get(namespace.idFromName(envelope.runId)) as QueueRunStub;
    } catch (error) {
      const err = error as { name?: string; message?: string };
      fail(entry, 500, err?.name ?? 'Error', err?.message ?? String(error));
      return entry;
    }
  }
  // Sized with the claim scope a run-scoped claim may add.
  const sized = JSON.stringify({ ...entry.brokerEnvelope, claimScope: 'run' });
  if (new TextEncoder().encode(sized).byteLength > NATIVE_QUEUE_MAX_MESSAGE_BYTES) {
    fail(
      entry,
      413,
      'PayloadTooLarge',
      `native queue envelope exceeds ${NATIVE_QUEUE_MAX_MESSAGE_BYTES} bytes`,
    );
  }
  return entry;
}

/**
 * Publishes `requests` (envelopes already validated, each with an inline
 * body) and answers one outcome per request, in order. Requests that share
 * an idempotency claim (queue name and key) are published once, and each of
 * them gets that publication's outcome, as consecutive single sends would.
 */
export async function publishQueueMessages(
  env: WorkerEnv,
  requests: QueueSendRequest[],
): Promise<QueueSendOutcome[]> {
  const now = Date.now();
  const firstByClaim = new Map<string, Pending>();
  const entries: Pending[] = [];
  const slots = requests.map((request) => {
    const claimName = request.envelope.idempotencyKey
      ? queueClaimName(request.envelope.queueName, request.envelope.idempotencyKey)
      : undefined;
    const first = claimName === undefined ? undefined : firstByClaim.get(claimName);
    if (first) return first;
    const entry = prepare(env, request, now);
    if (claimName !== undefined && entry.outcome === undefined) firstByClaim.set(claimName, entry);
    entries.push(entry);
    return entry;
  });

  await reserve(env, entries);
  await admit(entries);
  await offload(env, entries);
  await each(live(entries), async (entry) => {
    await env.WORKFLOW_QUEUE.send(JSON.stringify(entry.brokerEnvelope), {
      contentType: 'text',
      ...entry.options,
    });
  });
  await confirm(entries);
  for (const entry of live(entries)) {
    entry.outcome = { ok: true, messageId: entry.envelope.messageId };
  }
  return slots.map((entry) => entry.outcome!);
}

/** One read-only expiry check per run per request, shared by its inline messages. */
function admissionFor(entry: Pending, checks: Map<string, Promise<Admission>>): Promise<Admission> {
  let check = checks.get(entry.runId!);
  if (!check) {
    check = entry.run!.getQueueAdmission();
    // Awaited later only by messages still live; never an unhandled rejection.
    check.catch(() => undefined);
    checks.set(entry.runId!, check);
  }
  return check;
}

async function reserve(env: WorkerEnv, entries: Pending[]): Promise<void> {
  const namespace = env.WORKFLOW_DB;
  const admissions = new Map<string, Promise<Admission>>();
  const keyed = live(entries).filter((entry) => entry.claimName !== undefined);

  // A keyed run-bearing message asks its run cell first unless this isolate
  // already knows the run keeps claims in claim cells. The run cell reserves
  // in the same call when the run is run-scoped.
  const runCell = keyed.filter(
    (entry) => entry.run && entry.runId && runClaimScopes.get(entry.runId) !== 'cell',
  );
  await perRun<RunQueueReservation>(
    runCell,
    async (run, group) => {
      const params = group.map((entry) => {
        entry.claim = runQueueClaim(run, entry.claimName!);
        entry.runCellAsked = true;
        return {
          claimName: entry.claimName!,
          messageId: entry.envelope.messageId,
          expiresAt: entry.now + QUEUE_PUBLICATION_LEASE_MS,
          publicationPending: true,
        };
      });
      return group.length === 1
        ? [await run.reserveRunQueueMessage(params[0])]
        : await run.reserveRunQueueMessages(params);
    },
    async (entry, reserved) => {
      if (!reserved.ok) {
        fail(entry, 410, 'RunExpiredError', reserved.message);
        return;
      }
      rememberRunClaimScope(entry.runId!, reserved.scope);
      if (reserved.scope === 'run') {
        entry.runScoped = true;
        entry.brokerEnvelope = { ...entry.brokerEnvelope, claimScope: 'run' };
        settleReservation(entry, reserved);
      }
    },
  );

  // Claim cells: messages without a run, and runs that predate run-scoped claims.
  await each(
    keyed.filter((entry) => entry.outcome === undefined && !entry.runScoped),
    async (entry) => {
      if (!entry.runCellAsked && entry.inlineRunBody && entry.run) {
        // The read-only expiry check overlaps the claim-cell reservation.
        entry.admission = admissionFor(entry, admissions);
      }
      const cell = namespace.get(namespace.idFromName(entry.claimName!)) as QueueRunStub;
      entry.claim = cellQueueClaim(cell);
      settleReservation(
        entry,
        await cell.reserveQueueMessage({
          messageId: entry.envelope.messageId,
          expiresAt: entry.now + QUEUE_PUBLICATION_LEASE_MS,
          publicationPending: true,
        }),
      );
    },
  );

  for (const entry of live(entries)) {
    if (entry.claimName === undefined && entry.inlineRunBody && entry.run) {
      entry.admission = admissionFor(entry, admissions);
    }
  }
}

/** A reservation someone else holds answers this message without publishing it. */
function settleReservation(
  entry: Pending,
  reservation: { admitted: boolean; messageId: string; publicationPending?: true },
): void {
  if (reservation.admitted) return;
  if (reservation.publicationPending) {
    fail(
      entry,
      503,
      'QueuePublicationPending',
      'the reserved Queue message has not been confirmed by the broker; retry publication',
    );
    return;
  }
  entry.outcome = { ok: true, messageId: reservation.messageId };
}

async function admit(entries: Pending[]): Promise<void> {
  await each(
    live(entries).filter((entry) => entry.admission),
    async (entry) => {
      const admitted = await entry.admission!;
      if (!admitted.ok) {
        await entry.claim?.complete(entry.envelope.messageId);
        fail(entry, 410, 'RunExpiredError', admitted.message);
      }
    },
  );
}

async function offload(env: WorkerEnv, entries: Pending[]): Promise<void> {
  const namespace = env.WORKFLOW_DB;
  const payloadStore = env.WORKFLOW_QUEUE_PAYLOADS;
  const offloaded = live(entries).filter((entry) => entry.run && entry.payloadKey);
  if (offloaded.length === 0) return;
  if (!payloadStore) {
    await each(offloaded, async (entry) => {
      await entry.claim?.abandonReservation(entry.envelope.messageId);
      fail(entry, 500, 'WorldMisconfigured', 'missing binding: WORKFLOW_QUEUE_PAYLOADS');
    });
    return;
  }

  await perRun<PayloadOutcome>(
    offloaded,
    async (run, group) => {
      const registrations: QueuePayloadRegistration[] = group.map((entry) => ({
        messageId: entry.envelope.messageId,
        key: entry.payloadKey!,
        orphanExpiresAt: entry.reservationExpiresAt,
      }));
      return group.length === 1
        ? [await run.registerQueuePayload(registrations[0])]
        : await run.registerQueuePayloads(registrations);
    },
    async (entry, registered) => {
      if (!registered.ok) {
        await entry.claim?.complete(entry.envelope.messageId);
        fail(entry, 410, 'RunExpiredError', registered.message);
      }
    },
  );

  await each(live(offloaded), async (entry) => {
    const { envelope, payloadKey, run } = entry;
    const orphan = namespace.get(
      namespace.idFromName(queueOrphanName(envelope.messageId)),
    ) as QueueRunStub;
    try {
      await orphan.scheduleQueuePayloadOrphan({
        messageId: envelope.messageId,
        runId: envelope.runId!,
        key: payloadKey!,
        expiresAt: entry.reservationExpiresAt,
      });
    } catch (error) {
      await run!.unregisterQueuePayload(envelope.messageId);
      throw error;
    }
    entry.orphan = orphan;
    await payloadStore.write(payloadKey!, envelope.body, {
      runId: envelope.runId!,
      messageId: envelope.messageId,
    });
  });

  await perRun<PayloadOutcome>(
    live(offloaded),
    async (run, group) =>
      group.length === 1
        ? [await run.finalizeQueuePayload(group[0].envelope.messageId)]
        : await run.finalizeQueuePayloads(group.map((entry) => entry.envelope.messageId)),
    async (entry, finalized) => {
      if (finalized.ok) return;
      const { messageId } = entry.envelope;
      await payloadStore.delete(entry.payloadKey!);
      await entry.run!.unregisterQueuePayload(messageId);
      await entry.orphan!.cancelQueuePayloadOrphan(messageId);
      await entry.claim?.complete(messageId);
      fail(entry, 410, 'RunExpiredError', finalized.message);
    },
  );
}

async function confirm(entries: Pending[]): Promise<void> {
  const published = live(entries);
  await Promise.all([
    perRun<void>(
      published.filter((entry) => entry.runScoped),
      async (run, group) => {
        const params = group.map((entry) => ({
          claimName: entry.claimName!,
          messageId: entry.envelope.messageId,
          expiresAt: entry.reservationExpiresAt,
        }));
        if (group.length === 1) await run.confirmRunQueueMessagePublication(params[0]);
        else await run.confirmRunQueueMessagePublications(params);
        return group.map(() => undefined);
      },
      () => undefined,
    ),
    each(
      published.filter((entry) => entry.claim && !entry.runScoped),
      async (entry) => {
        await entry.claim!.confirmPublication(entry.envelope.messageId, entry.reservationExpiresAt);
      },
    ),
  ]);
}
