import { BroadcastQueue } from "../../utils/BroadcastQueue";

const collect = async <T>(iterable: AsyncIterable<T>): Promise<T[]> => {
  const out: T[] = [];
  for await (const item of iterable) {
    out.push(item);
  }
  return out;
};

describe("BroadcastQueue", () => {
  it("broadcasts all enqueued values to multiple concurrent consumers until close()", async () => {
    const queue = new BroadcastQueue<number>();

    // Attach three consumers before pushing
    const c1 = collect(queue);
    const c2 = collect(queue);
    const c3 = collect(queue);

    expect(queue.enqueue(1)).toBe(true);
    expect(queue.enqueue(2)).toBe(true);
    expect(queue.enqueue(3)).toBe(true);

    queue.close();
    expect(queue.isClosed).toBe(true);
    expect(queue.enqueue(4)).toBe(false);

    // Idempotent close
    queue.close();

    await expect(c1).resolves.toEqual([1, 2, 3]);
    await expect(c2).resolves.toEqual([1, 2, 3]);
    await expect(c3).resolves.toEqual([1, 2, 3]);
  });

  it("uses hot semantics: late consumers only receive values pushed after they attach", async () => {
    const queue = new BroadcastQueue<string>();

    // Pushed before any consumer attaches -> not retained
    queue.enqueue("before-anyone");

    const early = collect(queue);
    queue.enqueue("first");

    const late = collect(queue);
    queue.enqueue("second");
    queue.close();

    await expect(early).resolves.toEqual(["first", "second"]);
    await expect(late).resolves.toEqual(["second"]);
  });

  it("captures cursor synchronously on consume() even before .next() is called", async () => {
    const queue = new BroadcastQueue<number>();
    const iter = queue.consume();

    queue.enqueue(10);
    queue.enqueue(20);
    queue.close();

    await expect(collect(iter)).resolves.toEqual([10, 20]);
  });

  it("lets fast and slow consumers read at independent paces", async () => {
    const queue = new BroadcastQueue<number>();
    const fast = queue.consume();
    const slow = queue.consume();

    queue.enqueue(1);
    queue.enqueue(2);
    queue.enqueue(3);

    // Fast consumer drains all 3 right away
    await expect(fast.next()).resolves.toEqual({ value: 1, done: false });
    await expect(fast.next()).resolves.toEqual({ value: 2, done: false });
    await expect(fast.next()).resolves.toEqual({ value: 3, done: false });

    // Slow consumer reads item 1, then a 4th item arrives before slow finishes
    await expect(slow.next()).resolves.toEqual({ value: 1, done: false });
    queue.enqueue(4);
    queue.close();

    await expect(fast.next()).resolves.toEqual({ value: 4, done: false });
    await expect(fast.next()).resolves.toEqual({ value: undefined, done: true });

    await expect(slow.next()).resolves.toEqual({ value: 2, done: false });
    await expect(slow.next()).resolves.toEqual({ value: 3, done: false });
    await expect(slow.next()).resolves.toEqual({ value: 4, done: false });
    await expect(slow.next()).resolves.toEqual({ value: undefined, done: true });
  });

  it("cancels an individual consumer via AbortSignal or break without affecting others", async () => {
    const queue = new BroadcastQueue<number>();

    const alreadyAborted = new AbortController();
    alreadyAborted.abort();
    await expect(collect(queue.consume(alreadyAborted.signal))).resolves.toEqual([]);

    const c1Controller = new AbortController();
    const c1 = collect(queue.consume(c1Controller.signal));
    const c2 = collect(queue);

    queue.enqueue(1);
    await Promise.resolve();
    await Promise.resolve();

    // Cancel c1 while c2 stays active
    c1Controller.abort();
    queue.enqueue(2);
    queue.close();

    await expect(c1).resolves.toEqual([1]);
    await expect(c2).resolves.toEqual([1, 2]);
  });

  it("stops parked consumers on abort even if no new item is ever pushed", async () => {
    const queue = new BroadcastQueue<string>();
    const controller = new AbortController();

    const iter = queue.consume(controller.signal);
    const pending = iter.next();

    controller.abort();
    await expect(pending).resolves.toEqual({ value: undefined, done: true });
  });

  it("fails all active and subsequent consumers with normalized Error on fail()", async () => {
    const queue = new BroadcastQueue<number>();
    const iter1 = queue.consume();
    const iter2 = queue.consume();

    const p1 = iter1.next();
    const p2 = iter2.next();

    queue.fail("broadcast-boom");
    expect(queue.isClosed).toBe(true);

    // Subsequent fail/close calls are no-ops
    queue.fail("ignored");
    queue.close();

    await expect(p1).rejects.toThrow("broadcast-boom");
    await expect(p2).rejects.toThrow("broadcast-boom");
    await expect(queue.consume().next()).rejects.toThrow("broadcast-boom");
  });
});
