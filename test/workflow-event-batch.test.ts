/**
 * `events.createBatch`: one fenced allocation per batch, per-item outcomes,
 * per-entity refusal order, and the skipped-slot report. Runs against the
 * real router and run cell over HTTP, and against the in-memory mocks.
 */
import { InBandSupersededError } from '@workflow/errors';
import {
  type BatchEventRequest,
  type CreateEventBatchParams,
  type CreateEventRequest,
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  slotToEventId,
} from '@workflow/world';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { MAX_EVENT_BATCH_EVENTS } from '../src/apply-event-batch.js';
import { createCelldWorld, createWorld, type CelldWorld } from '../src/index.js';
import { createRemoteEnv } from '../src/remote/namespaces.js';
import { createStorage } from '../src/storage.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';
import { createMockEnv } from '../src/test-mocks.js';

const secret = 'event-batch-test';
const SPEC = SPEC_VERSION_SINGLE_ORCHESTRATOR;
let harness: Harness;
let remote: CelldWorld;

beforeAll(async () => {
  harness = await startHarness({ secret });
  remote = await createWorld({ fleetUrl: harness.url, secret });
});
afterAll(async () => {
  await harness.close();
});

type Events = CelldWorld['events'];
type Store = Pick<CelldWorld, 'events' | 'steps'>;

const input = new Uint8Array([1, 2, 3]);

function stepCreated(id: string, specVersion = SPEC): CreateEventRequest {
  return {
    eventType: 'step_created',
    correlationId: id,
    specVersion,
    eventData: { stepName: `step-${id}`, input },
  };
}

function stepStarted(id: string, withInput = false, specVersion = SPEC): CreateEventRequest {
  return {
    eventType: 'step_started',
    correlationId: id,
    specVersion,
    ...(withInput ? { eventData: { stepName: `step-${id}`, input } } : {}),
  };
}

function stepCompleted(id: string): CreateEventRequest {
  return {
    eventType: 'step_completed',
    correlationId: id,
    specVersion: SPEC,
    eventData: { result: new Uint8Array([9]) },
  };
}

function waitCreated(id: string): CreateEventRequest {
  return {
    eventType: 'wait_created',
    correlationId: id,
    specVersion: SPEC,
    eventData: { resumeAt: new Date(Date.now() + 60_000) },
  };
}

const batch = (...events: CreateEventRequest[]): BatchEventRequest[] =>
  events.map((event) => ({ event }));

/** A started spec 9 run: `run_created`, `run_started`; seq 2, seqInBand 2. */
async function startedRun(events: Events, specVersion = SPEC): Promise<string> {
  const created = await events.create(null, {
    eventType: 'run_created',
    specVersion,
    eventData: { deploymentId: 'dpl_batch', workflowName: 'batch', input },
  });
  const runId = created.run?.runId ?? '';
  await events.create(
    runId,
    { eventType: 'run_started', specVersion },
    specVersion >= SPEC ? { inBand: true, expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION } : {},
  );
  return runId;
}

const inBand = (expectedSeqInBand: number, eventCount?: number): CreateEventBatchParams => ({
  inBand: true,
  expectedSeqInBand,
  ...(eventCount === undefined ? {} : { eventCount }),
});

async function log(events: Events, runId: string) {
  const page = await events.list({ runId, pagination: { limit: 1000 } });
  return {
    types: page.data.map((event) => `${event.eventType}:${event.correlationId ?? ''}`),
    ids: page.data.map((event) => event.eventId),
    snapshot: page.snapshot,
    data: page.data,
  };
}

const worlds: Array<[string, () => Store]> = [
  ['celld HTTP storage', () => remote],
  ['in-memory mocks', () => createStorage({ env: createMockEnv(), deploymentId: 'dpl_batch' })],
];

describe.each(worlds)('events.createBatch (%s)', (_name, getStore) => {
  const getEvents = () => getStore().events;
  it('lands the events in request order at consecutive slots, as one fenced block', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const result = await events.createBatch!(
      runId,
      batch(stepStarted('inline', true), stepCreated('a'), stepCreated('b'), waitCreated('w')),
      inBand(IN_BAND_SEQ_AT_RUN_CREATION + 1, 2),
    );
    expect(result.results.map((item) => item.status)).toEqual([200, 200, 200, 200]);
    expect(result.results.map((item) => item.event?.eventId)).toEqual([
      slotToEventId(3),
      slotToEventId(4),
      slotToEventId(5),
      slotToEventId(6),
    ]);
    expect(result.results[1]).toMatchObject({ step: { stepId: 'a', status: 'pending' } });
    expect(result.results[3]).toMatchObject({ wait: { status: 'waiting' } });
    expect(result.allocated).toBe(4);
    expect(result.events).toEqual([]);
    expect(result.hasMore).toBe(false);

    const after = await log(events, runId);
    expect(after.types).toEqual([
      'run_created:',
      'run_started:',
      'step_started:inline',
      'step_created:a',
      'step_created:b',
      'wait_created:w',
    ]);
    expect(after.snapshot).toEqual({ seq: 6, seqInBand: IN_BAND_SEQ_AT_RUN_CREATION + 5 });
  });

  it('stores an in-band item at the time it was sent with', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const occurredAt = new Date('2026-01-02T03:04:05.678Z');
    const result = await events.createBatch!(
      runId,
      [
        { event: stepStarted('x', true), occurredAt },
        { event: stepCompleted('x'), occurredAt },
      ],
      inBand(2, 2),
    );
    expect(result.results.map((item) => item.event?.createdAt)).toEqual([occurredAt, occurredAt]);
  });

  it('refuses a stale block whole, before anything is written', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const before = await log(events, runId);
    const error = await events.createBatch!(
      runId,
      batch(stepCreated('a'), stepCreated('b')),
      inBand(1, 2),
    ).catch((failure: unknown) => failure);
    expect(InBandSupersededError.is(error)).toBe(true);
    expect(error).toMatchObject({ status: 412, seq: 2, seqInBand: 2 });
    expect(await log(events, runId)).toEqual(before);
    await expect(events.get(runId, slotToEventId(3))).rejects.toThrow('Event not found');
  });

  it('answers an in-band batch without an expected count with a 400', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    await expect(
      events.createBatch!(runId, batch(stepCreated('a')), { inBand: true }),
    ).rejects.toMatchObject({ status: 400 });
  });

  it('reports the slots an out-of-band write took below the block', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    await events.createBatch!(runId, batch(stepCreated('bg')), inBand(2, 2));
    // A background step's own start and outcome are out-of-band.
    await events.create(runId, stepStarted('bg'));
    await events.create(runId, stepCompleted('bg'));

    // Decided from slot 3: slots 4 and 5 are the orchestrator's news.
    const result = await events.createBatch!(
      runId,
      batch(stepCreated('next'), waitCreated('later')),
      inBand(3, 3),
    );
    expect(result.events?.map((event) => `${event.eventType}:${event.correlationId}`)).toEqual([
      'step_started:bg',
      'step_completed:bg',
    ]);
    expect(result.hasMore).toBe(false);
    expect(result.results.map((item) => item.event?.eventId)).toEqual([
      slotToEventId(6),
      slotToEventId(7),
    ]);
    expect(result.allocated).toBe(2);
    expect((await log(events, runId)).snapshot).toEqual({ seq: 7, seqInBand: 5 });
  });

  it('answers each item as its own create, and refuses an entity behind its refusal', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    await events.createBatch!(runId, batch(stepCreated('dup')), inBand(2, 2));

    const result = await events.createBatch!(
      runId,
      batch(
        stepCreated('dup'), // already exists: 409
        stepStarted('dup'), // behind its refused creation: 409, never applied
        stepCompleted('missing'), // no such step: 404
        stepCreated('fresh'),
        stepStarted('fresh'),
        stepCompleted('fresh'),
      ),
      inBand(3, 3),
    );
    expect(result.results.map((item) => [item.status, item.error])).toEqual([
      [409, 'entity-conflict'],
      [409, 'batch-earlier-item-failed'],
      [404, 'step-not-found'],
      [200, undefined],
      [200, undefined],
      [200, undefined],
    ]);
    // The admitted items form a dense block right after the log: a refused
    // item takes no position, so none is sealed.
    expect(result.results.slice(3).map((item) => item.event?.eventId)).toEqual([
      slotToEventId(4),
      slotToEventId(5),
      slotToEventId(6),
    ]);
    expect(result.allocated).toBe(3);
    const after = await log(events, runId);
    expect(after.ids).toEqual([1, 2, 3, 4, 5, 6].map(slotToEventId));
    expect(after.types.slice(3)).toEqual([
      'step_created:fresh',
      'step_started:fresh',
      'step_completed:fresh',
    ]);
    expect(after.snapshot).toEqual({ seq: 6, seqInBand: 6 });
    // The refused start never touched the existing step.
    await expect(getStore().steps.get(runId, 'dup')).resolves.toMatchObject({
      status: 'pending',
    });
  });

  it('keeps refusing an entity after a later item for another one succeeds', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const result = await events.createBatch!(
      runId,
      batch(stepCompleted('ghost'), stepCreated('other'), stepCreated('ghost')),
      inBand(2, 2),
    );
    expect(result.results.map((item) => item.status)).toEqual([404, 200, 409]);
    expect(result.results[2]).toMatchObject({ error: 'batch-earlier-item-failed' });
    expect(result.allocated).toBe(1);
  });

  it('refuses an out-of-band wait_completed on a spec 9 run, as the single write does', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    await events.createBatch!(runId, batch(waitCreated('nap')), inBand(2, 2));
    const completed = {
      eventType: 'wait_completed',
      correlationId: 'nap',
      specVersion: SPEC,
    } as const;
    const outOfBand = await events.createBatch!(runId, batch(completed, stepCreated('after')));
    expect(outOfBand.results.map((item) => [item.status, item.error])).toEqual([
      [409, 'wait-completion-in-band-only'],
      [200, undefined],
    ]);
    const inBandResult = await events.createBatch!(runId, batch(completed), inBand(3, 4));
    expect(inBandResult.results.map((item) => item.status)).toEqual([200]);
  });

  it('allocates nothing when every item is refused', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    await events.createBatch!(runId, batch(stepCreated('a')), inBand(2, 2));
    const result = await events.createBatch!(
      runId,
      batch(stepCreated('a'), stepStarted('a')),
      inBand(3, 3),
    );
    expect(result.results.map((item) => item.status)).toEqual([409, 409]);
    expect(result.allocated).toBe(0);
    expect((await log(events, runId)).snapshot).toEqual({ seq: 3, seqInBand: 3 });
  });

  it('rejects the whole batch for an event that is not a step or wait event', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const before = await log(events, runId);
    await expect(
      events.createBatch!(
        runId,
        batch(stepCreated('a'), {
          eventType: 'hook_created',
          correlationId: 'hook_1',
          specVersion: SPEC,
          eventData: { token: 'tok' },
        }),
        inBand(2, 2),
      ),
    ).rejects.toMatchObject({ status: 400 });
    expect(await log(events, runId)).toEqual(before);
  });

  it('rejects a batch over the size cap whole', async () => {
    const events = getEvents();
    const runId = await startedRun(events);
    const oversized = Array.from({ length: MAX_EVENT_BATCH_EVENTS + 1 }, (_, index) =>
      stepCreated(`s${index}`),
    );
    await expect(
      events.createBatch!(runId, batch(...oversized), inBand(2, 2)),
    ).rejects.toMatchObject({ status: 400 });
    expect((await log(events, runId)).snapshot).toEqual({ seq: 2, seqInBand: 2 });
  });

  it('applies a spec 8 out-of-band fan-out with a born-running pair', async () => {
    const events = getEvents();
    const runId = await startedRun(events, SPEC_VERSION_CURRENT);
    const result = await events.createBatch!(
      runId,
      batch(
        stepCreated('inline', SPEC_VERSION_CURRENT),
        stepStarted('inline', false, SPEC_VERSION_CURRENT),
        stepCreated('queued', SPEC_VERSION_CURRENT),
      ),
    );
    expect(result.results.map((item) => item.status)).toEqual([200, 200, 200]);
    expect(result.allocated).toBeUndefined();
    expect(result.events).toBeUndefined();
    await expect(getStore().steps.get(runId, 'inline')).resolves.toMatchObject({
      status: 'running',
      attempt: 1,
    });
    expect((await log(events, runId)).snapshot).toEqual({
      seq: 5,
      seqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
    });

    // A retried pair converges to conflicts and writes nothing.
    const retried = await events.createBatch!(
      runId,
      batch(
        stepCreated('inline', SPEC_VERSION_CURRENT),
        stepStarted('inline', false, SPEC_VERSION_CURRENT),
      ),
    );
    expect(retried.results.map((item) => item.status)).toEqual([409, 409]);
    expect((await log(events, runId)).snapshot?.seq).toBe(5);
  });
});

describe('createBatch negotiation', () => {
  it('is offered by a World whose worker serves it', () => {
    expect(typeof remote.events.createBatch).toBe('function');
    // `rate_*` items in a batch are not taken: this World has no rate limits.
    expect(remote.capabilities?.rateEventsInBatch).toBeUndefined();
  });

  it('is not offered against a worker that did not say it serves it', () => {
    const transport = { fleetUrl: harness.url, secret, timeoutMs: 10_000 };
    const older = createCelldWorld({
      env: createRemoteEnv(transport, false, { inBandFence: true, eventFeed: true }),
    });
    expect('createBatch' in older.events).toBe(false);
    // The synchronous factory cannot probe the worker at all.
    expect('createBatch' in createCelldWorld({ fleetUrl: harness.url, secret }).events).toBe(false);
    const unflagged = createStorage({
      env: createMockEnv({ eventBatch: false }),
      deploymentId: 'dpl_batch',
    });
    expect('createBatch' in unflagged.events).toBe(false);
  });

  it('refuses an unbatchable request at the router, before the run cell', async () => {
    const response = await fetch(`${harness.url}/v1/rpc/runs/wrun_router/applyEventBatch`, {
      method: 'POST',
      headers: { authorization: `Bearer ${secret}`, 'content-type': 'application/json' },
      body: JSON.stringify([
        {
          runId: 'wrun_router',
          items: [{ data: { eventType: 'run_cancelled', specVersion: SPEC } }],
        },
      ]),
    });
    expect(response.status).toBe(400);
  });
});
