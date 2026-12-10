import { Streamable } from "./streamable";
import { AsyncQueue } from "./utils/AsyncQueue";

export type StreamSource<T> = (signal?: AbortSignal) => AsyncGenerator<T, void, void>;

/** Creates a child AbortController linked to `downstream` so either side can abort upstream. */
function createLinkedAbort(downstream?: AbortSignal) {
  const controller = new AbortController();
  const onDownstreamAbort = () => controller.abort();
  downstream?.addEventListener("abort", onDownstreamAbort, { once: true });

  return {
    controller,
    cleanup: () => {
      downstream?.removeEventListener("abort", onDownstreamAbort);
      controller.abort();
    },
  };
}

/**
 * Shared pump scaffold for time-based operators (`debounce`, `throttle`) that must pull
 * upstream continuously while pushing timed emissions into a downstream {@link AsyncQueue}.
 */
function withTimedPump<T>(
  upstream: StreamSource<T>,
  setup: (
    outputQueue: AsyncQueue<T>,
    signal: AbortSignal
  ) => {
    onValue: (value: T) => void;
    onComplete?: () => void;
    onReset: () => void;
  }
): Stream<T> {
  return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
    if (signal?.aborted) {
      return;
    }

    const outputQueue = new AsyncQueue<T>();
    const { controller, cleanup } = createLinkedAbort(signal);
    const { onValue, onComplete, onReset } = setup(outputQueue, controller.signal);

    // Pull upstream continuously so timing windows run independently of consumer pull pace.
    (async () => {
      try {
        for await (const value of upstream(controller.signal)) {
          if (controller.signal.aborted) {
            return;
          }
          onValue(value);
        }

        if (!controller.signal.aborted) {
          onComplete?.();
        }
        outputQueue.close();
      } catch (err) {
        onReset();
        outputQueue.fail(err);
      }
    })();

    try {
      yield* outputQueue.consume(controller.signal);
    } finally {
      onReset();
      cleanup();
      outputQueue.close();
    }
  });
}

/**
 * Push-to-pull reactive stream backed by {@link AsyncQueue} or a lazy async generator source.
 * Supports both pull consumption (`for await...of`) and push (`subscribe`).
 */
export class Stream<T> implements Streamable<T> {
  private readonly _queue: AsyncQueue<T> | null;
  private readonly _consume: StreamSource<T>;

  constructor(queueOrSource: AsyncQueue<T> | StreamSource<T> = new AsyncQueue<T>()) {
    if (typeof queueOrSource === "function") {
      this._queue = null;
      this._consume = queueOrSource;
    } else {
      this._queue = queueOrSource;
      this._consume = (signal) => queueOrSource.consume(signal);
    }
  }

  private _requireQueue(action: string): AsyncQueue<T> {
    if (this._queue === null) {
      throw new Error(`Cannot call ${action}() on a derived or source-backed Stream.`);
    }
    return this._queue;
  }

  /** Number of buffered items waiting to be consumed (0 for derived streams). */
  get size(): number {
    return this._queue ? this._queue.size : 0;
  }

  /** True once {@link complete} or {@link error} has been called on a queue-backed stream. */
  get isClosed(): boolean {
    return this._queue ? this._queue.isClosed : false;
  }

  /** Pushes a value into the stream; returns false if the stream is already closed. */
  push(value: T): boolean {
    return this._requireQueue("push").enqueue(value);
  }

  /** Producer-side completion: marks the stream closed and drains any buffered values before ending consumers. */
  complete(): void {
    this._requireQueue("complete").close();
  }

  /** Discards buffered values and terminates consumers with an error. */
  error(err: unknown): void {
    this._requireQueue("error").fail(err);
  }

  /** Transforms each emitted value using `mapFn`, returning a new derived Stream. */
  map<R>(mapFn: (value: T) => R): Stream<R> {
    const upstream = this._consume;
    return new Stream<R>(async function* (signal?: AbortSignal): AsyncGenerator<R, void, void> {
      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        yield mapFn(value);
      }
    });
  }

  /** Emits only values for which `predicate` returns true, returning a new derived Stream. */
  filter(predicate: (value: T) => boolean): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        if (predicate(value)) {
          yield value;
        }
      }
    });
  }

  /** Emits at most `count` values, then ends upstream consumption via an AbortController. */
  take(count: number): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      if (!(count > 0) || signal?.aborted) {
        return;
      }

      const { controller, cleanup } = createLinkedAbort(signal);
      try {
        let taken = 0;
        for await (const value of upstream(controller.signal)) {
          if (signal?.aborted) {
            return;
          }
          yield value;
          taken++;
          if (taken >= count) {
            controller.abort();
            return;
          }
        }
      } finally {
        cleanup();
      }
    });
  }

  /** Emits values until `predicate` returns false, then ends upstream consumption via an AbortController. */
  takeUntil(predicate: (value: T) => boolean): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      if (signal?.aborted) {
        return;
      }

      const { controller, cleanup } = createLinkedAbort(signal);
      try {
        for await (const value of upstream(controller.signal)) {
          if (signal?.aborted) {
            return;
          }
          if (!predicate(value)) {
            controller.abort();
            return;
          }
          yield value;
        }
      } finally {
        cleanup();
      }
    });
  }

  /** Merges values from this stream and any number of `others` as they arrive, completing when all complete. */
  merge<U extends readonly unknown[]>(
    ...others: { [K in keyof U]: Stream<U[K]> }
  ): Stream<T | U[number]> {
    type MergedStreamValue = T | U[number];
    const upstreams: StreamSource<MergedStreamValue>[] = [
      this._consume as StreamSource<MergedStreamValue>,
      ...(others as readonly Stream<MergedStreamValue>[]).map((s) => s._consume),
    ];

    return new Stream<MergedStreamValue>(async function* (
      signal?: AbortSignal
    ): AsyncGenerator<MergedStreamValue, void, void> {
      if (signal?.aborted) {
        return;
      }

      type RaceEntry =
        | { index: number; failed: false; result: IteratorResult<MergedStreamValue, void> }
        | { index: number; failed: true; error: unknown };

      const { controller, cleanup } = createLinkedAbort(signal);
      const streams: AsyncGenerator<MergedStreamValue, void, void>[] = [];

      try {
        for (const upstream of upstreams) {
          streams.push(upstream(controller.signal));
        }

        const never = new Promise<never>(() => {});
        const pull = (index: number): Promise<RaceEntry> =>
          streams[index].next().then(
            (result) => ({ index, failed: false, result }),
            (error) => ({ index, failed: true, error })
          );

        const pending: Promise<RaceEntry>[] = streams.map((_, index) => pull(index));
        let active = streams.length;

        while (active > 0) {
          if (signal?.aborted) {
            return;
          }

          const entry = await Promise.race(pending);

          if (signal?.aborted) {
            return;
          }

          if (entry.failed) {
            throw entry.error;
          }

          if (entry.result.done) {
            active--;
            pending[entry.index] = never;
          } else {
            yield entry.result.value;
            pending[entry.index] = pull(entry.index);
          }
        }
      } finally {
        cleanup();
        for (const s of streams) {
          void s.return().catch(() => {});
        }
      }
    });
  }

  /**
   * Emits a value only after `delayMs` has elapsed without another upstream emission.
   * On upstream completion, any pending latest value is flushed immediately (RxJS debounceTime style);
   * on cancellation or error, pending timers and remaining queued items are discarded.
   */
  debounce(delayMs: number): Stream<T> {
    return withTimedPump(this._consume, (outputQueue, signal) => {
      let timerId: ReturnType<typeof setTimeout> | null = null;
      let hasPending = false;
      let pendingValue: T | undefined;

      const clearTimer = () => {
        if (timerId !== null) {
          clearTimeout(timerId);
          timerId = null;
        }
      };

      const flushPending = () => {
        if (!hasPending) {
          return;
        }
        const toEmit = pendingValue as T;
        hasPending = false;
        pendingValue = undefined;
        outputQueue.enqueue(toEmit);
      };

      return {
        onValue(value: T) {
          clearTimer();
          hasPending = true;
          pendingValue = value;
          timerId = setTimeout(() => {
            timerId = null;
            if (!signal.aborted) {
              flushPending();
            }
          }, delayMs);
        },
        onComplete() {
          clearTimer();
          flushPending();
        },
        onReset() {
          clearTimer();
          hasPending = false;
          pendingValue = undefined;
        },
      };
    });
  }

  /**
   * Emits the first value immediately and ignores subsequent values for `delayMs` (leading-edge throttle).
   * On upstream completion, closes immediately without flushing dropped values;
   * on cancellation or error, pending timers and remaining queued items are discarded.
   */
  throttle(delayMs: number): Stream<T> {
    return withTimedPump(this._consume, (outputQueue) => {
      let timerId: ReturnType<typeof setTimeout> | null = null;
      let throttled = false;

      const clearTimer = () => {
        if (timerId !== null) {
          clearTimeout(timerId);
          timerId = null;
        }
      };

      return {
        onValue(value: T) {
          if (throttled) {
            return;
          }
          throttled = true;
          outputQueue.enqueue(value);
          timerId = setTimeout(() => {
            timerId = null;
            throttled = false;
          }, delayMs);
        },
        onComplete() {
          clearTimer();
        },
        onReset() {
          clearTimer();
          throttled = false;
        },
      };
    });
  }

  /** Base async-iterable consumable for `for await...of`. */
  [Symbol.asyncIterator](): AsyncGenerator<T, void, void> {
    return this._consume();
  }

  /** Push-style subscription driven by the underlying async iterator; returns an unsubscribe function. */
  subscribe(
    onValue: (value: T) => void,
    onError?: (error: Error) => void,
    onComplete?: () => void
  ): () => void {
    // for consumer side stream ending
    const controller = new AbortController();
    const iterator = this._consume(controller.signal);

    (async () => {
      try {
        for await (const value of iterator) {
          if (controller.signal.aborted) {
            break;
          }
          onValue(value);
        }

        if (!controller.signal.aborted) {
          onComplete?.();
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          const normalized = err instanceof Error ? err : new Error(String(err));
          if (onError) {
            onError(normalized);
          } else {
            throw normalized;
          }
        }
      } finally {
        controller.abort();
      }
    })();

    return () => {
      controller.abort();
    };
  }
}
