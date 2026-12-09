import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { resolveConfig, type CelldWorldEnv } from '../src/config.js';
import { createCelldWorld } from '../src/index.js';
import { MAX_FLEET_RPC_TIMEOUT_MS } from '../src/lifecycle.js';
import { MAX_STREAM_LONG_POLL_MS } from '../src/stream-protocol.js';
import { createMockEnv } from '../src/test-mocks.js';

describe('runtime configuration validation', () => {
  const originalGlobalEnv = (globalThis as { CELLD_ENV?: CelldWorldEnv }).CELLD_ENV;

  beforeEach(() => {
    delete process.env.CELLD_RUN_RETENTION_MS;
    delete process.env.CELLD_FLEET_URL;
    delete process.env.CELLD_WORLD_SECRET;
    delete process.env.CELLD_CALLBACK_SECRET;
    delete process.env.CELLD_CALLBACK_OIDC_ISSUER;
    delete process.env.CELLD_CALLBACK_OIDC_AUDIENCE;
    delete process.env.CELLD_CALLBACK_OIDC_SUBJECTS;
    delete process.env.CELLD_CALLBACK_OIDC_JWKS_URL;
    delete process.env.CELLD_WORLD_TOKEN_FILE;
    delete process.env.WORKFLOW_DEPLOYMENT_URLS;
    delete (globalThis as { CELLD_ENV?: CelldWorldEnv }).CELLD_ENV;
  });

  afterEach(() => {
    vi.unstubAllEnvs();
    if (originalGlobalEnv) {
      (globalThis as { CELLD_ENV?: CelldWorldEnv }).CELLD_ENV = originalGlobalEnv;
    } else {
      delete (globalThis as { CELLD_ENV?: CelldWorldEnv }).CELLD_ENV;
    }
  });

  it('resolves intentional defaults explicitly', () => {
    expect(resolveConfig()).toMatchObject({
      deploymentId: 'celld-default',
      runRetentionMs: 0,
      rpcTimeoutMs: 30_000,
      streamLongPollMs: MAX_STREAM_LONG_POLL_MS,
      streamFlushIntervalMs: 0,
    });
  });

  it('accepts a trusted deployment map from the environment or direct config', () => {
    vi.stubEnv('WORKFLOW_DEPLOYMENT_URLS', '{"old":"https://old.internal/path/"}');
    expect(resolveConfig().deploymentUrls).toEqual({ old: 'https://old.internal/path' });
    expect(
      resolveConfig({ deploymentUrls: { current: 'https://current.internal' } }).deploymentUrls,
    ).toEqual({ current: 'https://current.internal' });
  });

  it.each([
    'not json',
    '[]',
    '{"old":"relative/path"}',
    '{"old":"ftp://old.internal"}',
    '{"old":"https://user:pass@old.internal"}',
    '{"old":"https://old.internal/?secret=x"}',
  ])('rejects invalid deployment URL configuration %s', (value) => {
    vi.stubEnv('WORKFLOW_DEPLOYMENT_URLS', value);
    expect(() => resolveConfig()).toThrow(/deployment URL|WORKFLOW_DEPLOYMENT_URLS/);
  });

  it('does not coerce numeric strings in typed configuration options', () => {
    expect(() => resolveConfig({ runRetentionMs: '5' as unknown as number })).toThrow(
      /runRetentionMs/,
    );
  });

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
    'rejects invalid runRetentionMs %s',
    (runRetentionMs) => {
      expect(() => resolveConfig({ runRetentionMs })).toThrow(/runRetentionMs/);
    },
  );

  it.each(['', ' ', '5junk', '1.5', '1e3', 'NaN', 'Infinity', '-1', '9007199254740992'])(
    'rejects malformed CELLD_RUN_RETENTION_MS %j instead of falling back',
    (value) => {
      vi.stubEnv('CELLD_RUN_RETENTION_MS', value);
      expect(() => resolveConfig()).toThrow(/runRetentionMs/);
    },
  );

  it('accepts a complete decimal retention environment value, including zero', () => {
    vi.stubEnv('CELLD_RUN_RETENTION_MS', '0005');
    expect(resolveConfig().runRetentionMs).toBe(5);
    vi.stubEnv('CELLD_RUN_RETENTION_MS', '0');
    expect(resolveConfig().runRetentionMs).toBe(0);
  });

  it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, MAX_FLEET_RPC_TIMEOUT_MS + 1])(
    'rejects out-of-range rpcTimeoutMs %s',
    (rpcTimeoutMs) => {
      expect(() => resolveConfig({ rpcTimeoutMs })).toThrow(/rpcTimeoutMs/);
    },
  );

  it('enforces stream long-poll bounds and the RPC deadline relationship', () => {
    expect(() => resolveConfig({ streamLongPollMs: 0 })).toThrow(/streamLongPollMs/);
    expect(() => resolveConfig({ streamLongPollMs: MAX_STREAM_LONG_POLL_MS + 1 })).toThrow(
      /streamLongPollMs/,
    );
    expect(() => resolveConfig({ rpcTimeoutMs: 100, streamLongPollMs: 100 })).toThrow(
      /less than rpcTimeoutMs/,
    );
    expect(resolveConfig({ rpcTimeoutMs: 100, streamLongPollMs: 99 }).streamLongPollMs).toBe(99);
  });

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
    'rejects invalid streamFlushIntervalMs %s',
    (streamFlushIntervalMs) => {
      expect(() => resolveConfig({ streamFlushIntervalMs })).toThrow(/streamFlushIntervalMs/);
    },
  );

  it('fails early when a required in-process binding is missing', () => {
    const env = createMockEnv();
    const partial = { ...env, WORKFLOW_DB: undefined } as unknown as CelldWorldEnv;
    expect(() => createCelldWorld({ env: partial })).toThrow(
      /missing required binding WORKFLOW_DB/,
    );
  });

  it('reads the callback secret from config or CELLD_CALLBACK_SECRET; empty is unset', () => {
    expect(resolveConfig().callbackSecret).toBeUndefined();
    vi.stubEnv('CELLD_CALLBACK_SECRET', 'from-env');
    expect(resolveConfig().callbackSecret).toBe('from-env');
    expect(resolveConfig({ callbackSecret: 'from-config' }).callbackSecret).toBe('from-config');
    vi.stubEnv('CELLD_CALLBACK_SECRET', '');
    expect(resolveConfig().callbackSecret).toBeUndefined();
  });

  it("declares queueAuthMode 'skip' on the World only with a callback secret", () => {
    const env = createMockEnv();
    expect(createCelldWorld({ env }).queueAuthMode).toBeUndefined();
    expect(createCelldWorld({ env, callbackSecret: 'secret' }).queueAuthMode).toBe('skip');
  });

  it('reads callback OIDC from config or CELLD_CALLBACK_OIDC_*', () => {
    const oidc = {
      issuer: 'https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE',
      audience: 'world-celld-callback',
      subjects: ['system:serviceaccount:celld:world-celld'],
    };
    expect(resolveConfig().callbackOidc).toBeUndefined();
    vi.stubEnv('CELLD_CALLBACK_OIDC_ISSUER', oidc.issuer);
    expect(() => resolveConfig()).toThrow(/must all be set/);
    vi.stubEnv('CELLD_CALLBACK_OIDC_AUDIENCE', oidc.audience);
    vi.stubEnv('CELLD_CALLBACK_OIDC_SUBJECTS', oidc.subjects[0]);
    expect(resolveConfig().callbackOidc).toEqual(oidc);
    expect(resolveConfig({ callbackOidc: { ...oidc, audience: 'other' } }).callbackOidc).toEqual({
      ...oidc,
      audience: 'other',
    });
    expect(() => resolveConfig({ callbackOidc: { ...oidc, subjects: [] } })).toThrow(/subjects/);
  });

  it("declares queueAuthMode 'skip' on the World with callback OIDC", () => {
    const env = createMockEnv();
    expect(
      createCelldWorld({
        env,
        callbackOidc: {
          issuer: 'https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE',
          audience: 'world-celld-callback',
          subjects: ['system:serviceaccount:celld:world-celld'],
        },
      }).queueAuthMode,
    ).toBe('skip');
  });

  it('accepts a token source instead of a secret with fleetUrl', () => {
    expect(resolveConfig().tokenFile).toBeUndefined();
    vi.stubEnv('CELLD_WORLD_TOKEN_FILE', '/var/run/world-celld/token');
    expect(resolveConfig().tokenFile).toBe('/var/run/world-celld/token');
    expect(() => createCelldWorld({ fleetUrl: 'http://fleet.test' })).not.toThrow();
    vi.stubEnv('CELLD_WORLD_TOKEN_FILE', '');
    expect(() =>
      createCelldWorld({ fleetUrl: 'http://fleet.test', getToken: async () => 'x.y.z' }),
    ).not.toThrow();
    expect(() => createCelldWorld({ fleetUrl: 'http://fleet.test' })).toThrow(/token source/);
  });

  it('requires a secret whenever fleetUrl is configured', () => {
    expect(() => createCelldWorld({ fleetUrl: 'http://fleet.test' })).toThrow(
      /secret.*required with fleetUrl/,
    );
  });
});
