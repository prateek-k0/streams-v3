import { MultiWaiterAsyncQueue } from "../../deprecated/MultiWaiterAsyncQueue";

describe("MultiWaiterAsyncQueue", () => {
  it("reports size, waiterCount, isEmpty, and isClosed and delivers FIFO to competing consumers", async () => {
    const queue = new MultiWaiterAsyncQueue<number>();

    expect(queue.size).toBe(0);
    expect(queue.waiterCount).toBe(0);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.isClosed).toBe(false);

    const iter1 = queue[Symbol.asyncIterator]();
    const iter2 = queue[Symbol.asyncIterator]();

    const p1 = iter1.next();
    const p2 = iter2.next();
    expect(queue.waiterCount).toBe(2);

    expect(queue.enqueue(10)).toBe(true);
    expect(queue.enqueue(20)).toBe(true);
    expect(queue.waiterCount).toBe(0);

    await expect(p1).resolves.toEqual({ value: 10, done: false });
    await expect(p2).resolves.toEqual({ value: 20, done: false });

    queue.close();
    expect(queue.isClosed).toBe(true);
    expect(queue.enqueue(30)).toBe(false);

    await expect(iter1.next()).resolves.toEqual({ value: undefined, done: true });
    await expect(iter2.next()).resolves.toEqual({ value: undefined, done: true });
  });

  it("cancels a parked waiter in O(1) via AbortSignal without losing queued items for others", async () => {
    const queue = new MultiWaiterAsyncQueue<string>();
    const c1 = new AbortController();

    const iter1 = queue.consume(c1.signal);
    const iter2 = queue.consume();

    const p1 = iter1.next();
    const p2 = iter2.next();
    expect(queue.waiterCount).toBe(2);

    c1.abort();
    expect(queue.waiterCount).toBe(1);
    await expect(p1).resolves.toEqual({ value: undefined, done: true });

    queue.enqueue("for-consumer-2");
    await expect(p2).resolves.toEqual({ value: "for-consumer-2", done: false });

    queue.close();
    await expect(iter2.next()).resolves.toEqual({ value: undefined, done: true });
  });

  it("discards buffered items and fails parked consumers on fail()", async () => {
    const queue = new MultiWaiterAsyncQueue<number>();
    queue.enqueue(1);
    expect(queue.size).toBe(1);

    queue.fail(new Error("multi-fail"));
    expect(queue.isClosed).toBe(true);
    expect(queue.size).toBe(0);

    await expect(queue.consume().next()).rejects.toThrow("multi-fail");

    const openQueue = new MultiWaiterAsyncQueue<number>();
    const waiting = openQueue.consume().next();
    openQueue.fail("waiter-fail");
    await expect(waiting).rejects.toThrow("waiter-fail");
  });
});
