/**
 * The workload identity token an app presents to the fleet's RPC and stream
 * routes, instead of WORLD_SECRET. App-side only (reads files).
 */
import { unverifiedAudiences } from './oidc.js';
import { createTokenCache } from './token-cache.js';

export interface WorldTokenSource {
  /**
   * A file holding the token, e.g. a Kubernetes projected ServiceAccount
   * token. Re-read as the kubelet rotates it.
   */
  tokenFile?: string;
  /** Any other platform's workload identity: returns a current OIDC JWT. */
  getToken?: () => Promise<string>;
}

async function readTokenFile(path: string): Promise<string> {
  const { readFile } = await import('node:fs/promises');
  return readFile(path, 'utf8');
}

/**
 * A cached getter for the token, or `undefined` with no source configured.
 * `callbackAudience` is the app's own callback OIDC audience: a token for the
 * fleet that carried it could be replayed by the fleet against this app's
 * flow route, so it is refused.
 */
export function createWorldTokenGetter(
  source: WorldTokenSource,
  callbackAudience?: string,
): (() => Promise<string>) | undefined {
  const { tokenFile, getToken } = source;
  if (!tokenFile && !getToken) return undefined;
  const read = getToken ?? (() => readTokenFile(tokenFile!));
  return createTokenCache('world-celld: fleet token', read, {
    check: (token) => {
      if (callbackAudience && unverifiedAudiences(token).includes(callbackAudience)) {
        throw new Error(
          'world-celld: the fleet token carries the callback OIDC audience; give the RPC direction its own audience',
        );
      }
    },
  });
}
