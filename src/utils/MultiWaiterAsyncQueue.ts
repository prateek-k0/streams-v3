import { QueueNode, RemovableQueue } from "./RemovableQueue";

type Waiter<T> = (result: IteratorResult<T, void>) => void;

/**
 * Multi-consumer (competing-consumers) push-to-pull async FIFO queue.
 * Uses {@link RemovableQueue} for both buffered items and parked waiters.
 */
export class MultiWaiterAsyncQueue<T> {
  private _buffer = new RemovableQueue<T>();
  private _waiters = new RemovableQueue<Waiter<T>>();
  private _closed = false;
  private _hasError = false;
  private _error: Error | undefined = undefined;

  /** Number of buffered items waiting to be consumed. */
  get size(): number {
    return this._buffer.size;
  }

  /** Number of consumers currently parked waiting for an item. */
  get waiterCount(): number {
    return this._waiters.size;
  }

  /** True once {@link close} or {@link fail} has been called. */
  get isClosed(): boolean {
    return this._closed;
  }

  /** Returns true when no items are buffered. */
  isEmpty(): boolean {
    return this._buffer.isEmpty();
  }

  /** Enqueues a value or delivers it directly to the oldest waiting consumer. */
  enqueue(value: T): boolean {
    if (this._closed) {
      return false;
    }

    const waiter = this._waiters.dequeue();
    if (waiter !== undefined) {
      waiter({ value, done: false });
    } else {
      this._buffer.enqueue(value);
    }

    return true;
  }

  /** Marks the queue closed and wakes all parked consumers once buffered items drain. */
  close(): void {
    if (this._closed) {
      return;
    }

    this._closed = true;
    for (const waiter of this._waiters.drain()) {
      waiter({ value: undefined, done: true });
    }
  }

  /** Discards buffered items, marks the queue closed, and fails waiting consumers with an Error. */
  fail(err: unknown): void {
    if (this._closed) {
      return;
    }

    this._hasError = true;
    this._error = err instanceof Error ? err : new Error(String(err));
    this._buffer.clear();
    this.close();
  }

  /** Consumes values asynchronously with optional AbortSignal for O(1) waiter cancellation. */
  async *consume(signal?: AbortSignal): AsyncGenerator<T, void, void> {
    while (!signal?.aborted) {
      if (this._hasError) {
        throw this._error;
      }

      if (!this._buffer.isEmpty()) {
        yield this._buffer.dequeue() as T;
        continue;
      }

      if (this._closed) {
        return;
      }

      let waiterNode: QueueNode<Waiter<T>> | null = null;
      const result = await new Promise<IteratorResult<T, void>>((resolve) => {
        const onAbort = () => {
          if (waiterNode !== null) {
            this._waiters.remove(waiterNode);
            waiterNode = null;
          }
          resolve({ value: undefined, done: true });
        };

        const onResult: Waiter<T> = (res) => {
          signal?.removeEventListener("abort", onAbort);
          waiterNode = null;
          resolve(res);
        };

        waiterNode = this._waiters.enqueue(onResult);
        signal?.addEventListener("abort", onAbort, { once: true });
      });

      if (signal?.aborted) {
        return;
      }

      if (this._hasError) {
        throw this._error;
      }

      if (result.done) {
        return;
      }

      yield result.value;
    }
  }

  [Symbol.asyncIterator](): AsyncGenerator<T, void, void> {
    return this.consume();
  }
}
