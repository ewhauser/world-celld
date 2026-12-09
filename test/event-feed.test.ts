/**
 * The live event feed (`events.subscribe`): the client's subscription loop
 * against a scripted reader, then end to end through the worker router and a
 * real `WorkflowRunDO` long-poll read.
 */
import {
  type Event,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
  slotToEventId,
  type World,
} from '@workflow/world';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createRunEventFeed, type ReadEventFeed } from '../src/event-feed.js';
import {
  EventFeedLimitError,
  type EventFeedPage,
  type EventFeedRequest,
  MAX_EVENT_FEED_WAITERS_PER_RUN,
} from '../src/event-feed-protocol.js';
import { createCelldWorld, createWorld, type CelldWorld } from '../src/index.js';
import { createRemoteEnv } from '../src/remote/namespaces.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';
import type { WorkflowRunDO } from '../src/worker/durable-objects/WorkflowRunDO.js';

type Subscribe = NonNullable<World['events']['subscribe']>;
type OnEvent = (event: Event) => void;
type OnError = (error: unknown) => void;

function eventAt(slot: number): Event {
  return { eventId: slotToEventId(slot), eventType: 'attr_set' } as unknown as Event;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** A reader whose reads the test answers one at a time. */
function scriptedReader() {
  const calls: {
    request: EventFeedRequest;
    signal: AbortSignal;
    reply: ReturnType<typeof deferred<EventFeedPage<Event>>>;
  }[] = [];
  const read: ReadEventFeed = (_runId, request, signal) => {
    const reply = deferred<EventFeedPage<Event>>();
    calls.push({ request, signal, reply });
    return reply.promise;
  };
  const next = async () => {
    await vi.waitFor(() => expect(calls.length).toBeGreaterThan(0));
    return calls.shift()!;
  };
  return { read, calls, next };
}

describe('createRunEventFeed', () => {
  it('delivers each slot once, in order, reading after the last one delivered', async () => {
    const reader = scriptedReader();
    const feed = createRunEventFeed({ maxFeeds: 4, waitMs: 1_000, read: reader.read });
    const delivered: number[] = [];
    const onError = vi.fn<OnError>();
    const unsubscribe = feed.subscribe(
      'wrun_order',
      2,
      (event) => delivered.push(Number(event.eventId.slice(-4))),
      { onError },
    );

    let call = await reader.next();
    expect(call.request).toEqual({ afterSlot: 2, limit: 200, waitMs: 1_000 });
    // A stale slot (at or below the cursor) is skipped, not redelivered.
    call.reply.resolve({ data: [eventAt(2), eventAt(3), eventAt(4)], hasMore: true });

    call = await reader.next();
    expect(call.request.afterSlot).toBe(4);
    call.reply.resolve({ data: [eventAt(4), eventAt(5)], hasMore: false });

    // An empty page is an idle wait running out: the feed asks again.
    call = await reader.next();
    expect(call.request.afterSlot).toBe(5);
    call.reply.resolve({ data: [], hasMore: false });

    call = await reader.next();
    expect(call.request.afterSlot).toBe(5);
    call.reply.resolve({ data: [eventAt(6)], hasMore: false });

    await vi.waitFor(() => expect(delivered).toEqual([3, 4, 5, 6]));
    expect(onError).not.toHaveBeenCalled();
    unsubscribe();
  });

  it('stops promptly and idempotently on unsubscribe, aborting the open read', async () => {
    const reader = scriptedReader();
    const feed = createRunEventFeed({ maxFeeds: 4, waitMs: 1_000, read: reader.read });
    const onEvent = vi.fn<OnEvent>();
    const onError = vi.fn<OnError>();
    const unsubscribe = feed.subscribe('wrun_unsub', 0, onEvent, { onError });
    const call = await reader.next();
    expect(feed.liveCount).toBe(1);

    unsubscribe();
    expect(call.signal.aborted).toBe(true);
    expect(feed.liveCount).toBe(0);
    unsubscribe();
    expect(feed.liveCount).toBe(0);

    // A read that answers after the unsubscribe delivers nothing.
    call.reply.resolve({ data: [eventAt(1)], hasMore: false });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(onEvent).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
    expect(reader.calls).toHaveLength(0);
  });

  it('reports a failed read once through onError and stops reading', async () => {
    const reader = scriptedReader();
    const feed = createRunEventFeed({ maxFeeds: 4, waitMs: 1_000, read: reader.read });
    const onError = vi.fn<OnError>();
    const unsubscribe = feed.subscribe('wrun_lost', 0, vi.fn<OnEvent>(), { onError });
    const call = await reader.next();
    const lost = new Error('fleet unreachable');
    call.reply.reject(lost);

    await vi.waitFor(() => expect(onError).toHaveBeenCalledOnce());
    expect(onError).toHaveBeenCalledWith(lost);
    expect(feed.liveCount).toBe(0);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(reader.calls).toHaveLength(0);
    unsubscribe();
    expect(onError).toHaveBeenCalledOnce();
  });

  it('ends the feed on a slot gap or a callback that throws', async () => {
    const reader = scriptedReader();
    const feed = createRunEventFeed({ maxFeeds: 4, waitMs: 1_000, read: reader.read });

    const gap = vi.fn<OnError>();
    const delivered: string[] = [];
    feed.subscribe('wrun_gap', 0, (event) => delivered.push(event.eventId), { onError: gap });
    (await reader.next()).reply.resolve({ data: [eventAt(1), eventAt(3)], hasMore: false });
    await vi.waitFor(() => expect(gap).toHaveBeenCalledOnce());
    expect(String(gap.mock.calls[0][0])).toMatch(/slot 3 follows 1/);
    expect(delivered).toEqual([slotToEventId(1)]);

    const thrown = vi.fn<OnError>();
    feed.subscribe(
      'wrun_throw',
      0,
      () => {
        throw new Error('consumer broke');
      },
      { onError: thrown },
    );
    (await reader.next()).reply.resolve({ data: [eventAt(1)], hasMore: false });
    await vi.waitFor(() => expect(thrown).toHaveBeenCalledOnce());
    expect(feed.liveCount).toBe(0);
  });

  it('refuses a subscription past the cap asynchronously, leaving live ones alone', async () => {
    const reader = scriptedReader();
    const feed = createRunEventFeed({ maxFeeds: 1, waitMs: 1_000, read: reader.read });
    const first = feed.subscribe('wrun_a', 0, vi.fn<OnEvent>(), { onError: vi.fn<OnError>() });
    await reader.next();

    const refused = vi.fn<OnError>();
    const noop = feed.subscribe('wrun_b', 0, vi.fn<OnEvent>(), { onError: refused });
    expect(refused).not.toHaveBeenCalled();
    await Promise.resolve();
    expect(refused).toHaveBeenCalledOnce();
    expect(String(refused.mock.calls[0][0])).toMatch(/already holds 1 live run event feeds/);
    expect(feed.liveCount).toBe(1);
    noop();

    // An unsubscribe before the refusal lands silences it.
    const silenced = vi.fn<OnError>();
    feed.subscribe('wrun_c', 0, vi.fn<OnEvent>(), { onError: silenced })();
    await Promise.resolve();
    expect(silenced).not.toHaveBeenCalled();

    first();
    const again = vi.fn<OnError>();
    feed.subscribe('wrun_b', 0, vi.fn<OnEvent>(), { onError: again });
    await reader.next();
    expect(again).not.toHaveBeenCalled();
    expect(feed.liveCount).toBe(1);
  });
});

describe('events.subscribe over the fleet', () => {
  const secret = 'event-feed-test';
  let harness: Harness;
  let world: CelldWorld;

  beforeAll(async () => {
    harness = await startHarness({ secret });
    world = await createWorld({ fleetUrl: harness.url, secret });
  });
  afterAll(async () => {
    await harness.close();
  });

  const subscribe = (...args: Parameters<Subscribe>) => world.events.subscribe!(...args);

  async function createRun(): Promise<string> {
    const result = await world.events.create(null, {
      eventType: 'run_created',
      specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
      eventData: { deploymentId: 'dpl_feed', workflowName: 'feed', input: new Uint8Array([1]) },
    });
    return result.run.runId;
  }

  /** Appends one in-band `attr_set` at the run's current fence position. */
  async function append(runId: string, value: string): Promise<void> {
    const { snapshot } = await world.events.list({ runId });
    await world.events.create(
      runId,
      {
        eventType: 'attr_set',
        specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
        eventData: { changes: [{ key: 'feed', value }], writer: { type: 'workflow' } },
      } as never,
      { inBand: true, expectedSeqInBand: snapshot!.seqInBand },
    );
  }

  function runCell(runId: string) {
    return harness.fleet.cell('runs', runId).instance as unknown as Pick<
      WorkflowRunDO,
      'waitForEvents'
    > & {
      eventWaiters: Set<unknown>;
    };
  }

  it('is offered only by a probed World whose worker serves the feed', () => {
    expect(typeof world.events.subscribe).toBe('function');
    expect('subscribe' in createCelldWorld({ fleetUrl: harness.url, secret }).events).toBe(false);
  });

  it('pushes the events committed after a slot, in order, as list returns them', async () => {
    const runId = await createRun();
    await append(runId, 'a');
    const received: Event[] = [];
    const onError = vi.fn<OnError>();
    const unsubscribe = subscribe(runId, 1, (event) => received.push(event), { onError });
    try {
      await vi.waitFor(() => expect(received).toHaveLength(1));
      // Committed while the feed waits on the cell: the commit wakes it.
      await vi.waitFor(() => expect(runCell(runId).eventWaiters.size).toBe(1));
      const started = Date.now();
      await append(runId, 'b');
      await append(runId, 'c');
      await vi.waitFor(() => expect(received).toHaveLength(3), { timeout: 2_000 });
      expect(Date.now() - started).toBeLessThan(2_000);

      const listed = await world.events.list({ runId, resolveData: 'all' });
      expect(received).toEqual(listed.data.slice(1));
      expect(received.map((event) => event.eventId)).toEqual([2, 3, 4].map(slotToEventId));
      expect(onError).not.toHaveBeenCalled();
    } finally {
      unsubscribe();
    }
  });

  it('releases the cell wait when the subscriber unsubscribes', async () => {
    const runId = await createRun();
    const onEvent = vi.fn<OnEvent>();
    const unsubscribe = subscribe(runId, 1, onEvent, { onError: vi.fn<OnError>() });
    await vi.waitFor(() => expect(runCell(runId).eventWaiters.size).toBe(1));
    unsubscribe();
    // The client abort reaches the cell through the router's request signal.
    await vi.waitFor(() => expect(runCell(runId).eventWaiters.size).toBe(0));
    await append(runId, 'late');
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(onEvent).not.toHaveBeenCalled();
  });

  it('reports feed loss when the fleet is unreachable', async () => {
    const unreachable = createCelldWorld({
      env: {
        ...createRemoteEnv({ fleetUrl: 'http://127.0.0.1:9', secret }, false, {
          eventFeed: true,
        }),
      },
    });
    const onError = vi.fn<OnError>();
    const unsubscribe = unreachable.events.subscribe!('wrun_unreachable', 0, vi.fn<OnEvent>(), {
      onError,
    });
    await vi.waitFor(() => expect(onError).toHaveBeenCalledOnce(), { timeout: 5_000 });
    unsubscribe();
  });

  it('returns an empty page when the wait runs out, and refuses reads past the cell cap', async () => {
    const runId = await createRun();
    const cell = runCell(runId);
    const idle = await cell.waitForEvents({ afterSlot: 1, limit: 10, waitMs: 20 });
    expect(idle).toEqual({ ok: true, value: { data: [], hasMore: false } });

    const controller = new AbortController();
    const held = Array.from({ length: MAX_EVENT_FEED_WAITERS_PER_RUN }, () =>
      cell.waitForEvents({ afterSlot: 1, limit: 10, waitMs: 10_000 }, controller.signal),
    );
    await vi.waitFor(() => expect(cell.eventWaiters.size).toBe(MAX_EVENT_FEED_WAITERS_PER_RUN));
    await expect(
      cell.waitForEvents({ afterSlot: 1, limit: 10, waitMs: 10_000 }),
    ).rejects.toBeInstanceOf(EventFeedLimitError);
    controller.abort();
    await Promise.allSettled(held);
    expect(cell.eventWaiters.size).toBe(0);
  });

  it('rejects a malformed feed read at the router', async () => {
    const response = await fetch(`${harness.url}/v1/rpc/runs/wrun_bad/waitForEvents`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${secret}` },
      body: JSON.stringify([{ afterSlot: -1, limit: 10, waitMs: 0 }]),
    });
    expect(response.status).toBe(400);
  });
});
