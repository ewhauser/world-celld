/**
 * `runs.waitForTerminalStatus`: the run cell's bounded long-poll wait for a
 * terminal status, end to end through the worker router and the client.
 */
import { RunExpiredError, WorkflowRunNotFoundError } from '@workflow/errors';
import { SPEC_VERSION_SINGLE_ORCHESTRATOR, type WorkflowRun } from '@workflow/world';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createCelldWorld, createWorld, type CelldWorld } from '../src/index.js';
import { createRemoteEnv } from '../src/remote/namespaces.js';
import {
  MAX_RUN_STATUS_WAITERS_PER_RUN,
  MAX_RUN_STATUS_WAIT_MS,
} from '../src/run-status-wait-protocol.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';
import type { WorkflowRunDO } from '../src/worker/durable-objects/WorkflowRunDO.js';

async function createRunningRun(target: CelldWorld): Promise<string> {
  const result = await target.events.create(null, {
    eventType: 'run_created',
    specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
    eventData: { deploymentId: 'dpl_wait', workflowName: 'wait', input: new Uint8Array([1]) },
  });
  const runId = result.run.runId;
  await target.events.create(runId, {
    eventType: 'run_started',
    specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
  });
  return runId;
}

describe('runs.waitForTerminalStatus over the fleet', () => {
  const secret = 'run-status-wait-test';
  let harness: Harness;
  let world: CelldWorld;

  beforeAll(async () => {
    harness = await startHarness({ secret });
    world = await createWorld({ fleetUrl: harness.url, secret });
  });
  afterAll(async () => {
    await harness.close();
  });

  const wait = (...args: Parameters<NonNullable<CelldWorld['runs']['waitForTerminalStatus']>>) =>
    world.runs.waitForTerminalStatus!(...args);

  const createRun = (target: CelldWorld = world) => createRunningRun(target);

  async function completeRun(runId: string): Promise<void> {
    await world.events.create(runId, {
      eventType: 'run_completed',
      specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
      eventData: { output: new Uint8Array([2]) },
    });
  }

  function runCell(runId: string) {
    return harness.fleet.cell('runs', runId).instance as unknown as Pick<
      WorkflowRunDO,
      'waitForTerminalRun'
    > & {
      runStatusWaiters: Set<unknown>;
      enforceRetention: WorkflowRunDO['enforceRetention'];
    };
  }

  it('is offered only by a probed World whose worker serves the wait', () => {
    expect(typeof world.runs.waitForTerminalStatus).toBe('function');
    expect(
      'waitForTerminalStatus' in createCelldWorld({ fleetUrl: harness.url, secret }).runs,
    ).toBe(false);
  });

  it('answers an already-terminal run at once, in the shape resolveData asks for', async () => {
    const runId = await createRun();
    await completeRun(runId);

    const started = Date.now();
    const bare = await wait(runId, { timeoutMs: 10_000, resolveData: 'none' });
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(bare.status).toBe('completed');
    expect(bare).toEqual(await world.runs.get(runId, { resolveData: 'none' }));
    expect((bare as WorkflowRun).output).toBeUndefined();
    expect((bare as WorkflowRun).input).toBeUndefined();

    const full = await wait(runId, { timeoutMs: 10_000 });
    expect(full).toEqual(await world.runs.get(runId));
    expect(full.output).toBeDefined();
  });

  it('resolves as soon as the run completes during the wait', async () => {
    const runId = await createRun();
    const waiting = wait(runId, { timeoutMs: 10_000, resolveData: 'none' });
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(1));

    const completedAt = Date.now();
    await completeRun(runId);
    const run = await waiting;
    expect(run.status).toBe('completed');
    expect(Date.now() - completedAt).toBeLessThan(1_000);
    expect(runCell(runId).runStatusWaiters.size).toBe(0);
  });

  it('wakes on a commit that leaves the run running, and keeps waiting', async () => {
    const runId = await createRun();
    const waiting = wait(runId, { timeoutMs: 10_000, resolveData: 'none' });
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(1));
    const { snapshot } = await world.events.list({ runId });
    await world.events.create(
      runId,
      {
        eventType: 'attr_set',
        specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR,
        eventData: { changes: [{ key: 'k', value: 'v' }], writer: { type: 'workflow' } },
      } as never,
      { inBand: true, expectedSeqInBand: snapshot!.seqInBand },
    );
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(1));
    await completeRun(runId);
    expect((await waiting).status).toBe('completed');
  });

  it('returns the latest snapshot when the budget runs out', async () => {
    const runId = await createRun();
    const started = Date.now();
    const run = await wait(runId, { timeoutMs: 100, resolveData: 'none' });
    const elapsed = Date.now() - started;
    expect(run.status).toBe('running');
    expect(elapsed).toBeGreaterThanOrEqual(100);
    expect(elapsed).toBeLessThan(2_000);
    expect(runCell(runId).runStatusWaiters.size).toBe(0);

    // A zero budget is a plain read.
    expect((await wait(runId, { timeoutMs: 0, resolveData: 'none' })).status).toBe('running');
  });

  it('serves a budget longer than one wait with consecutive waits', async () => {
    // rpcTimeoutMs 1.1 s holds each wait to 100 ms.
    const short = await createWorld({ fleetUrl: harness.url, secret, rpcTimeoutMs: 1_100 });
    const runId = await createRun(short);
    const cell = runCell(runId);
    const spy = vi.spyOn(cell, 'waitForTerminalRun');
    try {
      const started = Date.now();
      const run = await short.runs.waitForTerminalStatus!(runId, {
        timeoutMs: 350,
        resolveData: 'none',
      });
      expect(run.status).toBe('running');
      expect(Date.now() - started).toBeGreaterThanOrEqual(350);
      // Each wait asks for at most 100 ms, the last for what remains.
      const asked = spy.mock.calls.map(([request]) => request.waitMs);
      expect(asked.slice(0, 3)).toEqual([100, 100, 100]);
      expect(asked).toHaveLength(4);
      expect(asked[3]).toBeLessThanOrEqual(50);
    } finally {
      spy.mockRestore();
    }
  });

  it('abandons the wait, here and on the cell, when the signal aborts', async () => {
    const runId = await createRun();
    const controller = new AbortController();
    const waiting = wait(runId, { timeoutMs: 10_000, signal: controller.signal });
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(1));
    const reason = new Error('caller gave up');
    controller.abort(reason);
    await expect(waiting).rejects.toBe(reason);
    // The client abort reaches the cell through the router's request signal.
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(0));

    await expect(wait(runId, { signal: AbortSignal.abort(reason) })).rejects.toBe(reason);
  });

  it('fails like get for a missing run', async () => {
    await expect(wait('wrun_missing', { timeoutMs: 1_000 })).rejects.toSatisfy((error) =>
      WorkflowRunNotFoundError.is(error),
    );
    // A missing run is not waited on.
    expect(runCell('wrun_missing').runStatusWaiters.size).toBe(0);
  });

  it('fails like get for an expired run, including one that expires during the wait', async () => {
    const expired = await createRun();
    await completeRun(expired);
    await world.retention.cleanupNow(expired);
    await expect(wait(expired, { timeoutMs: 1_000 })).rejects.toSatisfy((error) =>
      RunExpiredError.is(error),
    );

    const runId = await createRun();
    const waiting = wait(runId, { timeoutMs: 10_000 });
    const settled = waiting.catch((error: unknown) => error);
    await vi.waitFor(() => expect(runCell(runId).runStatusWaiters.size).toBe(1));
    // The retention sweep expires a run past its maximum age, running or not.
    const expiredAt = Date.now();
    const enforced = await runCell(runId).enforceRetention({
      retentionMs: 1,
      scheduledTime: Date.now() + 60_000,
    });
    expect(enforced.state).toBe('expired');
    expect(RunExpiredError.is(await settled)).toBe(true);
    expect(Date.now() - expiredAt).toBeLessThan(1_000);
  });

  it('answers with a snapshot at once past the cell cap', async () => {
    const runId = await createRun();
    const cell = runCell(runId);
    const controller = new AbortController();
    const held = Array.from({ length: MAX_RUN_STATUS_WAITERS_PER_RUN }, () =>
      cell.waitForTerminalRun({ waitMs: 10_000 }, controller.signal),
    );
    await vi.waitFor(() => expect(cell.runStatusWaiters.size).toBe(MAX_RUN_STATUS_WAITERS_PER_RUN));
    const started = Date.now();
    const run = await wait(runId, { timeoutMs: 10_000, resolveData: 'none' });
    expect(run.status).toBe('running');
    expect(Date.now() - started).toBeLessThan(1_000);
    controller.abort();
    await Promise.allSettled(held);
    expect(cell.runStatusWaiters.size).toBe(0);
  });

  it('answers a wait that fails in transit with a plain read', async () => {
    const runId = await createRun();
    const waitPaths: string[] = [];
    const flaky = createCelldWorld({
      env: createRemoteEnv(
        {
          fleetUrl: harness.url,
          secret,
          fetchImpl: async (input, init) => {
            const url = input instanceof Request ? input.url : input.toString();
            if (url.endsWith('/waitForTerminalRun')) {
              waitPaths.push(url);
              return Response.json({ error: { message: 'overloaded' } }, { status: 503 });
            }
            return await fetch(input, init);
          },
        },
        false,
        { runStatusWait: true },
      ),
    });
    const run = await flaky.runs.waitForTerminalStatus!(runId, {
      timeoutMs: 10_000,
      resolveData: 'none',
    });
    expect(run.status).toBe('running');
    expect(waitPaths).toHaveLength(1);
  });

  it('rejects a malformed wait at the router', async () => {
    for (const body of [[{ waitMs: -1 }], [{ waitMs: MAX_RUN_STATUS_WAIT_MS + 1 }], []]) {
      const response = await fetch(`${harness.url}/v1/rpc/runs/wrun_bad/waitForTerminalRun`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${secret}` },
        body: JSON.stringify(body),
      });
      expect(response.status).toBe(400);
    }
  });
});
