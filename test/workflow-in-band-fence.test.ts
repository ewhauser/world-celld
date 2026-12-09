import { InBandSupersededError } from '@workflow/errors';
import {
  IN_BAND_SEQ_AT_RUN_CREATION,
  SPEC_VERSION_CURRENT,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import { inBandFenceConformance } from '@workflow/world/test-support/in-band-fence-conformance.js';
import { ulid } from 'ulid';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createCelldWorld, createWorld, type CelldWorld } from '../src/index.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';

const secret = 'in-band-fence-test';
let harness: Harness;
let world: CelldWorld;
let second: CelldWorld;

beforeAll(async () => {
  harness = await startHarness({ secret });
  const config = { fleetUrl: harness.url, secret };
  [world, second] = await Promise.all([createWorld(config), createWorld(config)]);
});
afterAll(async () => {
  await harness.close();
});

inBandFenceConformance({
  name: 'celld HTTP storage',
  events: () => world.events,
  capabilities: () => world.capabilities,
  newRunId: () => null,
  atRunCreation: IN_BAND_SEQ_AT_RUN_CREATION,
  secondEvents: () => second.events,
});

const SPEC = SPEC_VERSION_SINGLE_ORCHESTRATOR;
const created = {
  eventType: 'run_created',
  specVersion: SPEC,
  eventData: { deploymentId: 'dpl_fence', workflowName: 'fence', input: new Uint8Array([1]) },
} as const;

describe('celld spec 9 negotiation and storage', () => {
  it('mints spec 9 runs only against a worker that fences in-band writes', () => {
    expect(world.capabilities?.inBandFence).toBe(true);
    expect(world.specVersion).toBe(SPEC_VERSION_SINGLE_ORCHESTRATOR);

    // The synchronous factory cannot probe the worker, so it stays on spec 8.
    const unprobed = createCelldWorld({ fleetUrl: harness.url, secret });
    expect(unprobed.capabilities?.inBandFence).toBe(false);
    expect(unprobed.specVersion).toBe(SPEC_VERSION_CURRENT);
  });

  it.each(['6', '7', '8'])(
    'creates spec 8 runs when WORKFLOW_SPEC_VERSION=%s opts out',
    async (version) => {
      const previous = process.env.WORKFLOW_SPEC_VERSION;
      process.env.WORKFLOW_SPEC_VERSION = version;
      try {
        const optedOut = await createWorld({ fleetUrl: harness.url, secret });
        expect(optedOut.specVersion).toBe(SPEC_VERSION_CURRENT);
      } finally {
        if (previous === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
        else process.env.WORKFLOW_SPEC_VERSION = previous;
      }
    },
  );

  it('keeps spec 8 runs on spec 8 storage: a synthetic step_created before a lazy start', async () => {
    const result = await world.events.create(null, { ...created, specVersion: 8 });
    const runId = result.run?.runId ?? '';
    await world.events.create(runId, {
      eventType: 'step_started',
      correlationId: 'step_1',
      specVersion: 8,
      eventData: { stepName: 'add', workflowName: 'fence', input: new Uint8Array([7]) },
    });
    const page = await world.events.list({ runId });
    expect(page.data.map((event) => event.eventType)).toEqual([
      'run_created',
      'step_created',
      'step_started',
    ]);
    expect(page.snapshot).toEqual({ seq: 3, seqInBand: IN_BAND_SEQ_AT_RUN_CREATION });
  });

  it('lets a spec 8 run complete a wait out-of-band, as its wakeUp() does', async () => {
    const result = await world.events.create(null, { ...created, specVersion: 8 });
    const runId = result.run?.runId ?? '';
    await world.events.create(runId, { eventType: 'run_started', specVersion: 8 });
    await world.events.create(runId, {
      eventType: 'wait_created',
      correlationId: 'wait_1',
      specVersion: 8,
      eventData: { resumeAt: new Date() },
    });
    const completed = await world.events.create(runId, {
      eventType: 'wait_completed',
      correlationId: 'wait_1',
      specVersion: 8,
    });
    expect(completed.wait).toMatchObject({ status: 'completed' });
  });

  it('counts a resilient start that also creates the run as one in-band position', async () => {
    const runId = `wrun_${ulid()}`;
    const started = await world.events.create(
      runId,
      {
        eventType: 'run_started',
        specVersion: SPEC,
        eventData: {
          deploymentId: 'dpl_fence',
          workflowName: 'fence',
          input: new Uint8Array([1]),
        },
      },
      { inBand: true, expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION },
    );
    expect(started.allocated).toBe(1);
    const page = await world.events.list({ runId });
    expect(page.data.map((event) => event.eventType)).toEqual(['run_created', 'run_started']);
    expect(page.snapshot).toEqual({ seq: 2, seqInBand: IN_BAND_SEQ_AT_RUN_CREATION + 1 });
  });

  it('reports both counters on a refusal', async () => {
    const result = await world.events.create(null, created);
    const runId = result.run?.runId ?? '';
    await world.events.create(
      runId,
      { eventType: 'run_started', specVersion: SPEC },
      {
        inBand: true,
        expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
      },
    );
    const error = await world.events
      .create(
        runId,
        { eventType: 'run_cancelled', specVersion: SPEC },
        {
          inBand: true,
          expectedSeqInBand: IN_BAND_SEQ_AT_RUN_CREATION,
        },
      )
      .catch((failure: unknown) => failure);
    expect(InBandSupersededError.is(error)).toBe(true);
    expect(error).toMatchObject({ status: 412, seq: 2, seqInBand: 2 });
    await expect(world.runs.get(runId)).resolves.toMatchObject({ status: 'running' });
  });
});
