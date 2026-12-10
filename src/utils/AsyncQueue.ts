import { Queue } from "./Queue";

type Waiter<T> = (result: IteratorResult<T, void>) => void;

/** Single-consumer push-to-pull async FIFO queue backed by {@link Queue}. */
export class AsyncQueue<T> {
  private _buffer = new Queue<T>();
  private _waiter: Waiter<T> | null = null;
  private _activeConsumer: symbol | null = null;
  private _closed = false;
  private _hasError = false;
  private _error: Error | undefined = undefined;

  /** Number of buffered items waiting to be consumed. */
  get size(): number {
    return this._buffer.size;
  }

  /** True when a consumer is actively subscribed/iterating this queue. */
  get isLocked(): boolean {
    return this._activeConsumer !== null;
  }

  /** True once {@link close} or {@link fail} has been called. */
  get isClosed(): boolean {
    return this._closed;
  }

  /** Returns true when no items are buffered. */
  isEmpty(): boolean {
    return this._buffer.isEmpty();
  }

  /** Enqueues a value or hands it directly to the waiting consumer. */
  enqueue(value: T): boolean {
    if (this._closed) {
      return false;
    }

    if (this._waiter !== null) {
      const waiter = this._waiter;
      this._waiter = null;
      waiter({ value, done: false });
    } else {
      this._buffer.enqueue(value);
    }

    return true;
  }

  /** Marks the queue closed and wakes any waiting consumer once buffered items drain. */
  close(): void {
    if (this._closed) {
      return;
    }

    this._closed = true;
    if (this._waiter !== null) {
      const waiter = this._waiter;
      this._waiter = null;
      waiter({ value: undefined, done: true });
    }
  }

  /** Discards any buffered items, marks the queue closed, and fails the consumer with an Error. */
  fail(err: unknown): void {
    if (this._closed) {
      return;
    }

    this._hasError = true;
    this._error = err instanceof Error ? err : new Error(String(err));
    this._buffer.clear();
    this.close();
  }

  /**
   * Returns an async generator consuming this queue.
   * Throws synchronously if another consumer is already active.
   */
  consume(signal?: AbortSignal): AsyncGenerator<T, void, void> {
    // Acquire the single-consumer lock synchronously before returning the lazy generator,
    // so two back-to-back consume() calls fail immediately even before .next() is invoked.
    if (this._activeConsumer !== null) {
      throw new Error("AsyncQueue is already subscribed, cannot consume again.");
    }

    // Short-circuit without locking if the caller's signal is already aborted.
    if (signal?.aborted) {
      return (async function* () {})();
    }

    // Use a unique token so an older consumer's finally/abort cleanup can never
    // accidentally release a newer consumer's lock.
    const token = Symbol("AsyncQueueConsumer");
    this._activeConsumer = token;

    const release = () => {
      if (this._activeConsumer === token) {
        this._activeConsumer = null;
      }
    };
    // Release synchronously on abort too, in case the generator was never iterated (.next()).
    signal?.addEventListener("abort", release, { once: true });

    const self = this;
    return (async function* (): AsyncGenerator<T, void, void> {
      try {
        while (true) {
          if (signal?.aborted) {
            return;
          }
          // Errors take precedence because fail() discards any remaining buffered items.
          if (self._hasError) {
            throw self._error;
          }

          // Drain buffered items FIFO even if close() was already called (graceful flush).
          if (!self._buffer.isEmpty()) {
            yield self._buffer.dequeue() as T;
            continue;
          }

          // Buffer is empty and producer closed cleanly -> end iteration.
          if (self._closed) {
            return;
          }

          // Buffer is empty and queue is still open -> park a single waiter until
          // enqueue(), close(), fail(), or signal.abort() wakes it up.
          const result = await new Promise<IteratorResult<T, void>>((resolve) => {
            const onAbort = () => {
              // Detach only if this waiter hasn't already been popped by enqueue/close.
              if (self._waiter === onResult) {
                self._waiter = null;
              }
              resolve({ value: undefined, done: true });
            };

            const onResult: Waiter<T> = (res) => {
              // Remove abort listener to prevent listener accumulation across iterations.
              signal?.removeEventListener("abort", onAbort);
              resolve(res);
            };

            self._waiter = onResult;
            signal?.addEventListener("abort", onAbort, { once: true });
          });

          // If aborted while suspended, stop quietly without yielding or throwing.
          if (signal?.aborted) {
            return;
          }

          // Re-check error state in case fail() happened right as the waiter woke up.
          if (self._hasError) {
            throw self._error;
          }

          // If the producer closes the stream, the waiter resolves with { value: undefined, done: true }, hence exit the loop.
          if (result.done) {
            return;
          }

          yield result.value;
        }
      } finally {
        // Always detach listener and release lock on natural end, error, abort, or early break.
        signal?.removeEventListener("abort", release);
        release();
      }
    })();
  }

  [Symbol.asyncIterator](): AsyncGenerator<T, void, void> {
    return this.consume();
  }
}
