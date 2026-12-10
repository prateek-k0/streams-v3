interface BroadcastNode<T> {
  value: T | undefined;
  next: BroadcastNode<T> | null;
  /** Resolves once `next` is linked or the queue closes/fails; subscribers at `_tail` await this. */
  ready: Promise<void>;
  resolveReadyPromise: () => void;
}

function createNode<T>(value: T | undefined): BroadcastNode<T> {
  // Hoist the Promise resolver so `enqueue`, `close`, and `fail` can wake
  // all subscribers waiting on this node's `ready` Promise once it is `_tail`.
  let resolveReadyPromise!: () => void;
  const ready = new Promise<void>((res) => {
    // Promise executor runs synchronously, so `resolveReadyPromise` is assigned immediately.
    resolveReadyPromise = res;
  });
  return { value, next: null, ready, resolveReadyPromise };
}

/**
 * Single-producer, multi-consumer (broadcast) push-to-pull async FIFO queue.
 *
 * Producer operations (`enqueue`, `close`, `fail`) run in O(1) without maintaining
 * a subscriber collection; each consumer walks the shared singly-linked node chain
 * via its own local cursor, allowing V8 GC to reclaim nodes once all active cursors advance.
 */
export class BroadcastQueue<T> {
  // Only `_tail` is retained (never `_head`). Once every active consumer's local `cursor`
  // advances past an older node (or disconnects), that node becomes unreachable and is GC'd automatically.
  private _tail: BroadcastNode<T> = createNode<T>(undefined);
  private _closed = false;
  private _hasError = false;
  private _error: Error | undefined = undefined;

  /** True once {@link close} or {@link fail} has been called. */
  get isClosed(): boolean {
    return this._closed;
  }

  /** Appends a value to the broadcast chain in O(1) and wakes all waiting consumers. */
  enqueue(value: T): boolean {
    if (this._closed) {
      return false;
    }

    const nextNode = createNode<T>(value);
    const prevTail = this._tail;
    prevTail.next = nextNode;
    this._tail = nextNode;
    // Wakes every subscriber currently parked awaiting `prevTail.ready`.
    prevTail.resolveReadyPromise();
    return true;
  }

  /** Marks the queue closed in O(1) and wakes parked consumers once unread nodes drain. */
  close(): void {
    if (this._closed) {
      return;
    }

    this._closed = true;
    this._tail.resolveReadyPromise();
  }

  /** Marks the queue failed in O(1) and wakes all consumers to throw the normalized Error. */
  fail(err: unknown): void {
    if (this._closed) {
      return;
    }

    this._hasError = true;
    this._error = err instanceof Error ? err : new Error(String(err));
    this._closed = true;
    this._tail.resolveReadyPromise();
  }

  /**
   * Returns an async generator starting from items enqueued after this call (hot broadcast).
   * Supports any number of concurrent consumers and optional AbortSignal cancellation.
   */
  consume(signal?: AbortSignal): AsyncGenerator<T, void, void> {
    if (signal?.aborted) {
      return (async function* () {})();
    }

    // Capture the tail cursor synchronously so emissions pushed right after consume() aren't missed.
    // Holding a reference to `cursor` only keeps nodes from `cursor` -> `_tail` alive for this subscriber.
    let cursor: BroadcastNode<T> | null = this._tail;
    const releaseCursor = () => {
      // Drop the chain reference immediately on abort so GC doesn't wait for `.next()` / `finally`.
      cursor = null;
    };
    signal?.addEventListener("abort", releaseCursor, { once: true });

    const self = this;
    return (async function* (): AsyncGenerator<T, void, void> {
      try {
        while (true) {
          if (signal?.aborted || cursor === null) {
            return;
          }

          if (self._hasError) {
            throw self._error;
          }

          if (cursor.next !== null) {
            // Advancing `cursor` drops our reference to the old node; once all other subscribers
            // advance past it too, V8 garbage-collects that node automatically.
            cursor = cursor.next;
            yield cursor.value as T;
            continue;
          }

          if (self._closed) {
            return;
          }

          // Caught up to `_tail` (`cursor.next === null`): park here and await `current.ready`
          // (which resolves on the next `enqueue`, `close`, or `fail`), racing with `signal` abort.
          const current = cursor;
          await new Promise<void>((resolve) => {
            const onAbort = () => resolve();
            signal?.addEventListener("abort", onAbort, { once: true });
            current.ready.then(() => {
              // Remove abort listener on normal wakeup to prevent listener buildup across items.
              signal?.removeEventListener("abort", onAbort);
              resolve();
            });
          });
        }
      } finally {
        signal?.removeEventListener("abort", releaseCursor);
        // Release the subscriber's remaining node reference so tail nodes can be GC'd.
        cursor = null;
      }
    })();
  }

  [Symbol.asyncIterator](): AsyncGenerator<T, void, void> {
    return this.consume();
  }
}
