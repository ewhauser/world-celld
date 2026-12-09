/**
 * Small I/O helpers for the token and key caches. Worker-safe: no Node
 * built-ins.
 */

/**
 * Single-flight for an async read that callers in different requests may
 * share. In a Workers runtime, I/O started by one request is cancelled when
 * that request ends, and a promise waiting on it may then never settle. So
 * each caller waits at most `deadlineMs` from when it asks, and a read older
 * than `deadlineMs` is not joined: the next caller starts a new one. A read
 * that takes longer than `deadlineMs` therefore never succeeds.
 */
export function createSharedRead<T>(
  read: () => Promise<T>,
  deadlineMs: number,
  what: string,
): () => Promise<T> {
  let pending: { promise: Promise<T>; startedAt: number; id: object } | undefined;
  return () => {
    const now = Date.now();
    if (!pending || now - pending.startedAt >= deadlineMs) {
      const id = {};
      const promise = Promise.resolve()
        .then(read)
        .finally(() => {
          if (pending?.id === id) pending = undefined;
        });
      pending = { promise, startedAt: now, id };
    }
    return withinDeadline(pending.promise, deadlineMs, what);
  };
}

function withinDeadline<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} did not finish in ${ms} ms`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

/**
 * A response body as text, refusing (and cancelling the body) once it
 * exceeds `maxBytes`, so an oversized response is never buffered whole.
 */
export async function readBoundedText(
  response: Response,
  maxBytes: number,
  what: string,
): Promise<string> {
  const declared = Number(response.headers.get('content-length'));
  if (Number.isFinite(declared) && declared > maxBytes) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`${what} exceeds ${maxBytes} bytes`);
  }
  if (!response.body) return '';
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => undefined);
      throw new Error(`${what} exceeds ${maxBytes} bytes`);
    }
    chunks.push(value);
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(bytes);
}
