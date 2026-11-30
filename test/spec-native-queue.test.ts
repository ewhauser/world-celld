/**
 * The conformance suite over celld's native Queue path: publications go to
 * the dev fleet's broker, and its consumer delivers them through the worker's
 * delivery entrypoint (payload offload, idempotency claims, and the spec 9
 * run's orchestrator gate with coalesced re-runs) back to the suite's server.
 * spec.test.ts runs the same suite on the in-process test pump.
 */
import { createTestSuite } from '@workflow/world-testing';
import { afterAll, beforeAll, expect, test } from 'vitest';
import { startDevFleet, type DevFleet } from '../src/testing/index.js';

const SECRET = 'spec-native-queue-secret';
let fleet: DevFleet;

beforeAll(async () => {
  fleet = await startDevFleet({ secret: SECRET });
  process.env.CELLD_FLEET_URL = fleet.url;
  process.env.CELLD_WORLD_SECRET = SECRET;
  process.env.CELLD_QUEUE_MODE = 'native';
});

afterAll(async () => {
  await fleet.stop();
});

test('starts the development fleet', () => {
  expect(fleet.url).toMatch(/^http:\/\/127\.0\.0\.1:/);
});

createTestSuite('@ewhauser/world-celld');
