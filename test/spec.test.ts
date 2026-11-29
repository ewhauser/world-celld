/**
 * @workflow/world spec conformance, over the REAL wire protocol.
 *
 * createTestSuite spawns @workflow/world-testing's server as a subprocess;
 * it resolves '@ewhauser/world-celld' (the built dist, via the node_modules
 * self-link) and calls createWorld() with env-var config only. We boot the
 * in-process harness — real router + real DO classes on fake cells — and
 * point CELLD_FLEET_URL at it, so storage/streamer/index traffic crosses the
 * actual HTTP RPC protocol.
 *
 * Queue dispatch runs on the in-process test pump inside the server child
 * (it inherits VITEST=true). The real-celld smoke exercises the production
 * native Queue consumer separately.
 *
 * CELLD_CALLBACK_SECRET is set, so the World declares queueAuthMode 'skip'
 * and every flow-route delivery in the suite passes the handler's
 * callback-secret check. world-testing's forged-request refusal tests run only
 * for 'loopback' Worlds and skip here; test/queue.test.ts covers the refusals.
 */
import { createTestSuite } from '@workflow/world-testing';
import { afterAll, beforeAll, expect, test } from 'vitest';
import { startHarness, type Harness } from '../src/testing/http-harness.js';

const SECRET = 'spec-test-secret';
const CALLBACK_SECRET = 'spec-test-callback-secret';
let harness: Harness;

beforeAll(async () => {
  harness = await startHarness({ secret: SECRET });
  process.env.CELLD_FLEET_URL = harness.url;
  process.env.CELLD_WORLD_SECRET = SECRET;
  process.env.CELLD_CALLBACK_SECRET = CALLBACK_SECRET;
});

afterAll(async () => {
  await harness.close();
});

test('starts the conformance harness', () => {
  expect(harness.url).toMatch(/^http:\/\/127\.0\.0\.1:/);
});

createTestSuite('@ewhauser/world-celld');
