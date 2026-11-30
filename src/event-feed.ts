/**
 * The live event feed of a spec 9 run (`events.subscribe`), on bounded
 * long-poll reads of the run's cell.
 *
 * Every event of a run commits in its `WorkflowRunDO` cell, which wakes the
 * reads waiting on it (`waitForEvents`) after the commit. A subscription
 * keeps one such read open: it asks for the events above the last slot it
 * delivered, delivers them in slot order, each slot once, and asks again. An
 * idle read returns empty after its wait, and the next one starts at once,
 * so a quiet run costs one request per wait (20 s by default).
 *
 * The feed is best effort, as the World contract allows. A failed read, a
 * gap in the slots or a refused subscription ends the subscription through
 * `onError`, and the runtime falls back to its log-tail poll; nothing is
 * retried or replayed. A run cell's log is dense (each event commits with its
 * slot in one transaction), so a gap is never a hole waiting to fill.
 *
 * Hook resumes are delivered like any other event, as world-vercel does. On
 * world-postgres a resume ends the feed instead, so the resume's wake (with
 * its producer's timing) consumes it. Here the wake is coalesced into the live
 * delivery or runs after it, and finds the resume already consumed, so
 * `workflow.resume.total_ms` is not recorded for a resume a feed delivered.
 */
import { type Event, type EventsSubscribeOptions, eventIdToSlot } from '@workflow/world';
import {
  type EventFeedPage,
  type EventFeedRequest,
  MAX_EVENT_FEED_PAGE,
} from './event-feed-protocol.js';

export type ReadEventFeed = (
  runId: string,
  request: EventFeedRequest,
  signal: AbortSignal,
) => Promise<EventFeedPage<Event>>;

export interface RunEventFeedOptions {
  /** Most subscriptions live at once; past it a subscription is refused. */
  maxFeeds: number;
  /** How long one idle read waits on the run cell. */
  waitMs: number;
  read: ReadEventFeed;
}

export interface RunEventFeed {
  subscribe(
    runId: string,
    afterSlot: number,
    onEvent: (event: Event) => void,
    options?: EventsSubscribeOptions,
  ): () => void;
  /** Subscriptions currently live. */
  readonly liveCount: number;
}

function report(onError: EventsSubscribeOptions['onError'], error: unknown): void {
  try {
    onError?.(error);
  } catch {
    // The caller's callback must not break the feed.
  }
}

export function createRunEventFeed(options: RunEventFeedOptions): RunEventFeed {
  let liveCount = 0;

  return {
    get liveCount() {
      return liveCount;
    },

    subscribe(runId, afterSlot, onEvent, subscribeOptions) {
      const onError = subscribeOptions?.onError;
      const refuse = (reason: string) => {
        let unsubscribed = false;
        // Never synchronously: the caller has not received its unsubscribe
        // function yet.
        queueMicrotask(() => {
          if (!unsubscribed) report(onError, new Error(reason));
        });
        return () => {
          unsubscribed = true;
        };
      };
      if (!Number.isSafeInteger(afterSlot) || afterSlot < 0) {
        return refuse(`Live event feed of ${runId}: invalid afterSlot ${afterSlot}`);
      }
      if (liveCount >= options.maxFeeds) {
        return refuse(`This World already holds ${options.maxFeeds} live run event feeds`);
      }

      liveCount++;
      const controller = new AbortController();
      let closed = false;
      let lastSlot = afterSlot;
      const close = () => {
        if (closed) return;
        closed = true;
        liveCount--;
        controller.abort(new DOMException('Live event feed unsubscribed', 'AbortError'));
      };
      const fail = (error: unknown) => {
        if (closed) return;
        close();
        report(onError, error);
      };

      void (async () => {
        for (;;) {
          if (closed) return;
          let page: EventFeedPage<Event>;
          try {
            page = await options.read(
              runId,
              { afterSlot: lastSlot, limit: MAX_EVENT_FEED_PAGE, waitMs: options.waitMs },
              controller.signal,
            );
          } catch (error) {
            fail(error);
            return;
          }
          for (const event of page.data) {
            if (closed) return;
            const slot = eventIdToSlot(event.eventId);
            if (slot === null) {
              fail(new Error(`Live event feed of ${runId}: ${event.eventId} has no slot`));
              return;
            }
            if (slot <= lastSlot) continue;
            if (slot !== lastSlot + 1) {
              fail(
                new Error(
                  `Live event feed of ${runId}: slot ${slot} follows ${lastSlot}, a gap the log never has`,
                ),
              );
              return;
            }
            lastSlot = slot;
            try {
              onEvent(event);
            } catch (error) {
              fail(error);
              return;
            }
          }
        }
      })();

      return close;
    },
  };
}
