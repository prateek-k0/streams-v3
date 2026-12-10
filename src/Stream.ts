import { Streamable } from "./streamable";
import { AsyncQueue } from "./utils/AsyncQueue";
import { BroadcastQueue } from "./utils/BroadcastQueue";

export type StreamSource<T> = (signal?: AbortSignal) => AsyncGenerator<T, void, void>;

export interface EventListenerOptionsLike {
  capture?: boolean;
}

export interface AddEventListenerOptionsLike extends EventListenerOptionsLike {
  once?: boolean;
  passive?: boolean;
  signal?: AbortSignal;
}

/** Browser-compatible EventTarget contract (`window`, `document`, `HTMLElement`, `EventTarget`). */
export interface EventTargetLike {
  addEventListener(
    type: string,
    listener: (event: any) => void,
    options?: boolean | AddEventListenerOptionsLike
  ): void;
  removeEventListener(
    type: string,
    listener: (event: any) => void,
    options?: boolean | EventListenerOptionsLike
  ): void;
}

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
 * Shared scaffold for operators that pull upstream continuously and push emissions into
 * an internal {@link AsyncQueue} buffer independently of downstream pull pace.
 */
function withBufferedPump<T, R = T>(
  upstream: StreamSource<T>,
  setup: (
    outputQueue: AsyncQueue<R>,
    signal: AbortSignal
  ) => {
    onValue: (value: T) => void;
    onComplete?: () => void;
    onReset: () => void;
  }
): Stream<R> {
  return new Stream<R>(async function* (signal?: AbortSignal): AsyncGenerator<R, void, void> {
    if (signal?.aborted) {
      return;
    }

    const outputQueue = new AsyncQueue<R>();
    const { controller, cleanup } = createLinkedAbort(signal);
    const { onValue, onComplete, onReset } = setup(outputQueue, controller.signal);

    // Pull upstream continuously so emission scheduling runs independently of consumer pull pace.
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
 * Creates a lazy, ref-counted multicast Stream backed directly by a single {@link BroadcastQueue}.
 * Calls `start(queue)` when the first subscriber attaches and runs the returned teardown
 * when the last subscriber disconnects.
 */
function createSharedBroadcast<T>(
  start: (queue: BroadcastQueue<T>) => () => void
): Stream<T> {
  interface SharedState {
    queue: BroadcastQueue<T>;
    teardown: () => void;
    activeSubscribers: number;
  }

  let state: SharedState | null = null;

  return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
    if (signal?.aborted) {
      return;
    }

    let shouldStart = false;
    if (state === null || state.queue.isClosed) {
      state = {
        queue: new BroadcastQueue<T>(),
        teardown: () => {},
        activeSubscribers: 0,
      };
      shouldStart = true;
    }

    const current = state;
    // Capture cursor synchronously before calling `start` so synchronous emissions aren't missed.
    const iter = current.queue.consume(signal);
    current.activeSubscribers++;

    if (shouldStart) {
      let tornDown = false;
      try {
        const rawTeardown = start(current.queue);
        current.teardown = () => {
          if (!tornDown) {
            tornDown = true;
            rawTeardown();
          }
        };
      } catch (err) {
        if (state === current) {
          state = null;
        }
        current.activeSubscribers--;
        void iter.return().catch(() => {});
        current.queue.fail(err);
        throw err;
      }
    }

    try {
      yield* iter;
    } finally {
      current.activeSubscribers--;
      if (current.activeSubscribers === 0) {
        if (state === current) {
          state = null;
        }
        current.teardown();
        current.queue.close();
      }
    }
  });
}

/**
 * Push-to-pull reactive stream backed by {@link BroadcastQueue} (default, hot multicast)
 * or a lazy async generator source. Supports both pull consumption (`for await...of`) and push (`subscribe`).
 */
export class Stream<T> implements Streamable<T> {
  private readonly _queue: BroadcastQueue<T> | null;
  private readonly _consume: StreamSource<T>;

  constructor(queueOrSource: BroadcastQueue<T> | StreamSource<T> = new BroadcastQueue<T>()) {
    if (typeof queueOrSource === "function") {
      this._queue = null;
      this._consume = queueOrSource;
    } else {
      this._queue = queueOrSource;
      this._consume = (signal) => queueOrSource.consume(signal);
    }
  }

  /**
   * Creates a lazy, ref-counted multicast Stream from any browser or standard `EventTarget`.
   * Attaches a single listener when the first subscriber connects and removes it when the last disconnects.
   */
  static fromEvent<E = Event>(
    target: EventTargetLike,
    eventName: string,
    options?: boolean | AddEventListenerOptionsLike
  ): Stream<E> {
    return createSharedBroadcast<E>((queue) => {
      const listener = (event: E) => {
        queue.enqueue(event);
        if (typeof options === "object" && options !== null && options.once) {
          queue.close();
        }
      };

      target.addEventListener(eventName, listener, options);
      return () => {
        target.removeEventListener(eventName, listener, options);
      };
    });
  }

  /**
   * Creates a lazy, ref-counted multicast Stream emitting sequential integers (0, 1, 2, ...) every `intervalMs`.
   * Starts a single interval timer when the first subscriber connects and clears it when the last disconnects.
   */
  static interval(intervalMs: number): Stream<number> {
    if (!Number.isFinite(intervalMs) || intervalMs < 0) {
      throw new RangeError("interval intervalMs must be a non-negative finite number.");
    }

    return createSharedBroadcast<number>((queue) => {
      let count = 0;
      const intervalId = setInterval(() => {
        queue.enqueue(count++);
      }, intervalMs);

      return () => {
        clearInterval(intervalId);
      };
    });
  }

  /** Creates a lazy, multicast Stream from any synchronous `Iterable` or `AsyncIterable` (including generators). */
  static from<T>(source: Iterable<T> | AsyncIterable<T>): Stream<T> {
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      if (signal?.aborted) {
        return;
      }

      if (source instanceof Stream) {
        yield* source._consume(signal);
        return;
      }

      for await (const value of source) {
        if (signal?.aborted) {
          return;
        }
        yield value;
      }
    }).share();
  }

  private _requireQueue(action: string): BroadcastQueue<T> {
    if (this._queue === null) {
      throw new Error(`Cannot call ${action}() on a derived or source-backed Stream.`);
    }
    return this._queue;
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

  /**
   * Accumulates upstream values with `reducer`, emitting the running result per inbound item.
   * When `seed` is omitted, the first inbound item seeds the accumulator and is emitted as-is.
   */
  scan(reducer: (acc: T, value: T) => T): Stream<T>;
  scan<A>(reducer: (acc: A, value: T) => A, seed: A): Stream<A>;
  scan<A = T>(reducer: (acc: A, value: T) => A, ...seedArg: [] | [A]): Stream<A> {
    const upstream = this._consume;
    const hasSeed = seedArg.length > 0;
    const initialSeed = seedArg[0] as A;

    return new Stream<A>(async function* (signal?: AbortSignal): AsyncGenerator<A, void, void> {
      let hasAcc = hasSeed;
      let acc = initialSeed;

      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        if (!hasAcc) {
          acc = value as unknown as A;
          hasAcc = true;
        } else {
          acc = reducer(acc, value);
        }
        yield acc;
      }
    });
  }

  /** Runs a side-effect callback for each emitted value and forwards the value unchanged. */
  tap(fn: (value: T) => void): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        fn(value);
        yield value;
      }
    });
  }

  /** Suppresses consecutive duplicate values using `equals` (defaults to strict `===` equality). */
  distinctUntilChanged(equals: (prev: T, curr: T) => boolean = (a, b) => a === b): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      let hasPrev = false;
      let prev: T;

      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        if (!hasPrev || !equals(prev!, value)) {
          hasPrev = true;
          prev = value;
          yield value;
        }
      }
    });
  }

  /** Collects inbound items into arrays of `size` and emits each batch; flushes a partial batch on completion. */
  bufferCount(size: number): Stream<T[]> {
    if (!Number.isInteger(size) || size <= 0) {
      throw new RangeError("bufferCount size must be a positive integer.");
    }

    const upstream = this._consume;
    return new Stream<T[]>(async function* (signal?: AbortSignal): AsyncGenerator<T[], void, void> {
      let buffer: T[] = [];

      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        buffer.push(value);
        if (buffer.length >= size) {
          const chunk = buffer;
          buffer = [];
          yield chunk;
        }
      }

      if (!signal?.aborted && buffer.length > 0) {
        yield buffer;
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

  /** Emits values while `predicate` returns true, then ends upstream consumption via an AbortController. */
  takeWhile(predicate: (value: T) => boolean): Stream<T> {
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

  /** Skips the first `count` values and emits all subsequent values. */
  skip(count: number): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      let skipped = 0;

      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        if (skipped < count) {
          skipped++;
          continue;
        }
        yield value;
      }
    });
  }

  /** Skips values while `predicate` returns true, then emits that first failing item and all subsequent values. */
  skipWhile(predicate: (value: T) => boolean): Stream<T> {
    const upstream = this._consume;
    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      let skipping = true;

      for await (const value of upstream(signal)) {
        if (signal?.aborted) {
          return;
        }
        if (skipping) {
          if (predicate(value)) {
            continue;
          }
          skipping = false;
        }
        yield value;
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
    return withBufferedPump(this._consume, (outputQueue, signal) => {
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
    return withBufferedPump(this._consume, (outputQueue) => {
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

  /**
   * Collects inbound items over fixed `windowMs` intervals and emits each window as an array.
   * Flushes any non-empty trailing buffer on upstream completion; discards timers and items on cancel or error.
   */
  bufferTime(windowMs: number): Stream<T[]> {
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
      throw new RangeError("bufferTime windowMs must be a positive number.");
    }

    return withBufferedPump<T, T[]>(this._consume, (outputQueue, signal) => {
      let buffer: T[] = [];
      let intervalId: ReturnType<typeof setInterval> | null = setInterval(() => {
        if (signal.aborted) {
          return;
        }
        const chunk = buffer;
        buffer = [];
        outputQueue.enqueue(chunk);
      }, windowMs);

      const clearWindow = () => {
        if (intervalId !== null) {
          clearInterval(intervalId);
          intervalId = null;
        }
      };

      return {
        onValue(value: T) {
          buffer.push(value);
        },
        onComplete() {
          clearWindow();
          if (buffer.length > 0) {
            const chunk = buffer;
            buffer = [];
            outputQueue.enqueue(chunk);
          }
        },
        onReset() {
          clearWindow();
          buffer = [];
        },
      };
    });
  }

  /**
   * Collects inbound items and emits the buffered array whenever `notifier` emits,
   * or immediately when `maxSize` (if provided) is reached.
   * Flushes any non-empty trailing buffer on upstream completion; discards buffered items on cancel or error.
   */
  buffer<N>(notifier: Stream<N>, maxSize?: number): Stream<T[]> {
    if (maxSize !== undefined && (!Number.isInteger(maxSize) || maxSize <= 0)) {
      throw new RangeError("buffer maxSize must be a positive integer.");
    }

    const notify = notifier._consume;
    return withBufferedPump<T, T[]>(this._consume, (outputQueue, signal) => {
      let buffer: T[] = [];

      const flush = () => {
        const chunk = buffer;
        buffer = [];
        outputQueue.enqueue(chunk);
      };

      // Listen to notifier concurrently; each emission flushes the current buffer.
      (async () => {
        try {
          for await (const _ of notify(signal)) {
            if (signal.aborted) {
              return;
            }
            flush();
          }
        } catch (err) {
          buffer = [];
          outputQueue.fail(err);
        }
      })();

      return {
        onValue(value: T) {
          buffer.push(value);
          if (maxSize !== undefined && buffer.length >= maxSize) {
            flush();
          }
        },
        onComplete() {
          if (buffer.length > 0) {
            flush();
          }
        },
        onReset() {
          buffer = [];
        },
      };
    });
  }

  /**
   * Catches upstream errors and switches to the fallback stream returned by `handler`.
   * If `handler` is omitted (`undefined`), re-throws the normalized error downstream.
   */
  catchError(): Stream<T>;
  catchError<R = T>(
    handler?: (error: Error, caught: Stream<T>) => Stream<R>
  ): Stream<T | R>;
  catchError<R = T>(
    handler?: (error: Error, caught: Stream<T>) => Stream<R>
  ): Stream<T | R> {
    const upstream = this._consume;
    const self = this;

    return new Stream<T | R>(async function* (
      signal?: AbortSignal
    ): AsyncGenerator<T | R, void, void> {
      if (signal?.aborted) {
        return;
      }

      try {
        for await (const value of upstream(signal)) {
          if (signal?.aborted) {
            return;
          }
          yield value;
        }
      } catch (err) {
        if (signal?.aborted) {
          return;
        }
        const normalized = err instanceof Error ? err : new Error(String(err));
        if (!handler) {
          throw normalized;
        }
        const fallback = handler(normalized, self);
        yield* fallback._consume(signal);
      }
    });
  }

  /**
   * Maps each upstream value to an inner Stream, aborting any previously active inner Stream
   * via AbortController whenever a new upstream value arrives ("latest wins").
   */
  switchMap<R>(project: (value: T) => Stream<R>): Stream<R> {
    const upstream = this._consume;

    return new Stream<R>(async function* (signal?: AbortSignal): AsyncGenerator<R, void, void> {
      if (signal?.aborted) {
        return;
      }

      const outputQueue = new AsyncQueue<R>();
      const { controller, cleanup } = createLinkedAbort(signal);

      let outerDone = false;
      let activeInnerToken: symbol | null = null;
      let innerCleanup: (() => void) | null = null;

      const abortInner = () => {
        activeInnerToken = null;
        if (innerCleanup !== null) {
          const runCleanup = innerCleanup;
          innerCleanup = null;
          runCleanup();
        }
      };

      const maybeClose = () => {
        if (outerDone && activeInnerToken === null) {
          outputQueue.close();
        }
      };

      const failAll = (err: unknown) => {
        abortInner();
        controller.abort();
        outputQueue.fail(err);
      };

      // Pull outer stream continuously so newer arrivals can cancel the active inner stream immediately.
      (async () => {
        try {
          for await (const value of upstream(controller.signal)) {
            if (controller.signal.aborted) {
              return;
            }

            abortInner();

            const innerStream = project(value);
            const token = Symbol("SwitchMapInner");
            const linked = createLinkedAbort(controller.signal);
            activeInnerToken = token;
            innerCleanup = linked.cleanup;

            (async () => {
              try {
                for await (const innerValue of innerStream._consume(linked.controller.signal)) {
                  if (linked.controller.signal.aborted || activeInnerToken !== token) {
                    return;
                  }
                  outputQueue.enqueue(innerValue);
                }
              } catch (err) {
                if (!linked.controller.signal.aborted && activeInnerToken === token) {
                  failAll(err);
                }
              } finally {
                linked.cleanup();
                if (activeInnerToken === token) {
                  activeInnerToken = null;
                  innerCleanup = null;
                  maybeClose();
                }
              }
            })();
          }

          if (!controller.signal.aborted) {
            outerDone = true;
            maybeClose();
          }
        } catch (err) {
          if (!controller.signal.aborted) {
            failAll(err);
          }
        }
      })();

      try {
        yield* outputQueue.consume(signal);
      } finally {
        abortInner();
        cleanup();
        outputQueue.close();
      }
    });
  }

  /**
   * Maps each upstream value to an inner Stream and runs all active inner Streams concurrently,
   * interleaving their emissions until both upstream and all inner Streams complete.
   */
  mergeMap<R>(project: (value: T) => Stream<R>): Stream<R> {
    const upstream = this._consume;

    return new Stream<R>(async function* (signal?: AbortSignal): AsyncGenerator<R, void, void> {
      if (signal?.aborted) {
        return;
      }

      const outputQueue = new AsyncQueue<R>();
      const { controller, cleanup } = createLinkedAbort(signal);

      let outerDone = false;
      let activeInner = 0;
      let failed = false;

      const maybeClose = () => {
        if (!failed && outerDone && activeInner === 0) {
          outputQueue.close();
        }
      };

      const failAll = (err: unknown) => {
        if (failed) {
          return;
        }
        failed = true;
        controller.abort();
        outputQueue.fail(err);
      };

      // Pull outer stream continuously and run each projected inner stream concurrently.
      (async () => {
        try {
          for await (const value of upstream(controller.signal)) {
            if (controller.signal.aborted) {
              return;
            }

            const innerStream = project(value);
            activeInner++;

            (async () => {
              try {
                for await (const innerValue of innerStream._consume(controller.signal)) {
                  if (controller.signal.aborted) {
                    return;
                  }
                  outputQueue.enqueue(innerValue);
                }
              } catch (err) {
                if (!controller.signal.aborted) {
                  failAll(err);
                }
              } finally {
                activeInner--;
                maybeClose();
              }
            })();
          }

          if (!controller.signal.aborted) {
            outerDone = true;
            maybeClose();
          }
        } catch (err) {
          if (!controller.signal.aborted) {
            failAll(err);
          }
        }
      })();

      try {
        yield* outputQueue.consume(signal);
      } finally {
        cleanup();
        outputQueue.close();
      }
    });
  }

  /**
   * Multicasts upstream emissions to all active subscribers via a shared {@link BroadcastQueue}.
   * Connects lazily on the first subscriber and tears down upstream when the last subscriber disconnects.
   */
  share(): Stream<T> {
    const upstream = this._consume;

    interface SharedConnection {
      broadcast: BroadcastQueue<T>;
      controller: AbortController;
      activeSubscribers: number;
    }

    let connection: SharedConnection | null = null;

    return new Stream<T>(async function* (signal?: AbortSignal): AsyncGenerator<T, void, void> {
      if (signal?.aborted) {
        return;
      }

      let startedPump = false;
      if (connection === null) {
        connection = {
          broadcast: new BroadcastQueue<T>(),
          controller: new AbortController(),
          activeSubscribers: 0,
        };
        startedPump = true;
      }

      const conn = connection;
      // Capture cursor synchronously before starting the upstream pump so the first subscriber
      // receives pre-buffered items too.
      const iter = conn.broadcast.consume(signal);
      conn.activeSubscribers++;

      if (startedPump) {
        (async () => {
          try {
            for await (const value of upstream(conn.controller.signal)) {
              if (conn.controller.signal.aborted) {
                return;
              }
              conn.broadcast.enqueue(value);
            }

            if (!conn.controller.signal.aborted) {
              conn.broadcast.close();
            }
          } catch (err) {
            if (!conn.controller.signal.aborted) {
              conn.broadcast.fail(err);
            }
          } finally {
            if (connection === conn) {
              connection = null;
            }
          }
        })();
      }

      try {
        yield* iter;
      } finally {
        conn.activeSubscribers--;
        if (conn.activeSubscribers === 0) {
          if (connection === conn) {
            connection = null;
          }
          conn.controller.abort();
        }
      }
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
