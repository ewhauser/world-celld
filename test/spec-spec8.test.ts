/**
 * The conformance suite again, pinned to spec 8 runs. A World that fences
 * in-band writes mints spec 9 by default but keeps serving the spec 8 runs it
 * already created, so the suite runs at both versions (as the first-party
 * Worlds do). See spec.test.ts for how the suite reaches the harness.
 */
import { createTestSuite } from '@workflow/world-testing';
import { afterAll, beforeAll, expect, test } from 'vitest';
import { startHarness, type Harness } from '../src/testing/http-harness.js';

const SECRET = 'spec8-test-secret';
let harness: Harness;

beforeAll(async () => {
  harness = await startHarness({ secret: SECRET });
  process.env.CELLD_FLEET_URL = harness.url;
  process.env.CELLD_WORLD_SECRET = SECRET;
  process.env.WORKFLOW_SPEC_VERSION = '8';
});

afterAll(async () => {
  await harness.close();
});

test('starts the conformance harness', () => {
  expect(harness.url).toMatch(/^http:\/\/127\.0\.0\.1:/);
});

createTestSuite('@ewhauser/world-celld');
