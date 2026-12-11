import { AsyncQueue } from "../../deprecated/AsyncQueue";

describe("AsyncQueue", () => {
  it("reports size, isEmpty, isLocked, and isClosed across enqueue, close, and [Symbol.asyncIterator]", async () => {
    const queue = new AsyncQueue<number>();

    expect(queue.size).toBe(0);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.isLocked).toBe(false);
    expect(queue.isClosed).toBe(false);

    expect(queue.enqueue(1)).toBe(true);
    expect(queue.enqueue(2)).toBe(true);
    expect(queue.size).toBe(2);
    expect(queue.isEmpty()).toBe(false);

    queue.close();
    expect(queue.isClosed).toBe(true);
    expect(queue.enqueue(3)).toBe(false);

    const received: number[] = [];
    for await (const value of queue) {
      expect(queue.isLocked).toBe(true);
      received.push(value);
    }

    expect(received).toEqual([1, 2]);
    expect(queue.isLocked).toBe(false);
  });

  it("enforces single-consumer locking in consume()", async () => {
    const queue = new AsyncQueue<number>();
    const controller = new AbortController();
    const iter = queue.consume(controller.signal);

    expect(queue.isLocked).toBe(true);
    expect(() => queue.consume()).toThrow("AsyncQueue is already subscribed, cannot consume again.");

    // Aborting releases the lock even if iter.next() was never called
    controller.abort();
    expect(queue.isLocked).toBe(false);
    await expect(iter.next()).resolves.toEqual({ value: undefined, done: true });
  });

  it("short-circuits pre-aborted signals without locking and stops immediately on mid-wait abort", async () => {
    const queue = new AsyncQueue<string>();

    const alreadyAborted = new AbortController();
    alreadyAborted.abort();
    const emptyIter = queue.consume(alreadyAborted.signal);
    expect(queue.isLocked).toBe(false);
    await expect(emptyIter.next()).resolves.toEqual({ value: undefined, done: true });

    const controller = new AbortController();
    const iter = queue.consume(controller.signal);
    const pendingNext = iter.next();

    controller.abort();
    await expect(pendingNext).resolves.toEqual({ value: undefined, done: true });
    expect(queue.isLocked).toBe(false);
  });

  it("discards buffered items and throws normalized Error on fail()", async () => {
    const queue = new AsyncQueue<number>();
    queue.enqueue(1);
    queue.enqueue(2);
    queue.fail("bad-state");

    expect(queue.isClosed).toBe(true);
    expect(queue.size).toBe(0);

    const iter = queue.consume();
    await expect(iter.next()).rejects.toThrow("bad-state");
    expect(queue.isLocked).toBe(false);
  });
});
