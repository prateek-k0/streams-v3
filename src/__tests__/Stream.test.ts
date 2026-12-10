import { Stream } from "../Stream";
import { AsyncQueue } from "../utils/AsyncQueue";

const flushMicrotasks = async (turns = 6) => {
  for (let i = 0; i < turns; i++) {
    await Promise.resolve();
  }
};

async function collect<T>(stream: Stream<T>): Promise<T[]> {
  const result: T[] = [];
  for await (const item of stream) {
    result.push(item);
  }
  return result;
}

describe("Stream", () => {
  describe("constructor, size, isClosed, push, complete, error", () => {
    it("supports default and injected AsyncQueue instances", async () => {
      const queue = new AsyncQueue<number>();
      queue.enqueue(10);
      const fromQueue = new Stream(queue);

      expect(fromQueue.size).toBe(1);
      expect(fromQueue.isClosed).toBe(false);
      expect(fromQueue.push(20)).toBe(true);
      expect(fromQueue.size).toBe(2);

      fromQueue.complete();
      expect(fromQueue.isClosed).toBe(true);
      expect(fromQueue.push(30)).toBe(false);

      expect(await collect(fromQueue)).toEqual([10, 20]);
    });

    it("supports custom StreamSource functions and reports 0 size / false isClosed", async () => {
      const source = new Stream<number>(async function* () {
        yield 1;
        yield 2;
      });

      expect(source.size).toBe(0);
      expect(source.isClosed).toBe(false);
      expect(await collect(source)).toEqual([1, 2]);
    });

    it("throws when push, complete, or error is called on a derived stream", () => {
      const derived = new Stream<number>().map((n) => n * 2);

      expect(() => derived.push(1)).toThrow("Cannot call push() on a derived or source-backed Stream.");
      expect(() => derived.complete()).toThrow("Cannot call complete() on a derived or source-backed Stream.");
      expect(() => derived.error(new Error("x"))).toThrow(
        "Cannot call error() on a derived or source-backed Stream."
      );
    });

    it("discards buffered items and normalizes non-Error failures in error()", async () => {
      const stream = new Stream<number>();
      stream.push(1);
      stream.push(2);
      stream.error("string-failure");

      expect(stream.isClosed).toBe(true);
      expect(stream.size).toBe(0);
      await expect(collect(stream)).rejects.toThrow("string-failure");
    });
  });

  describe("[Symbol.asyncIterator]", () => {
    it("yields buffered and asynchronously pushed values until complete()", async () => {
      const stream = new Stream<string>();
      stream.push("a");
      stream.push("b");

      queueMicrotask(() => {
        stream.push("c");
        stream.complete();
      });

      expect(await collect(stream)).toEqual(["a", "b", "c"]);
    });

    it("releases the consumer lock on early break so a later consumer can resume", async () => {
      const stream = new Stream<number>();
      stream.push(1);
      stream.push(2);
      stream.push(3);

      const firstBatch: number[] = [];
      for await (const value of stream) {
        firstBatch.push(value);
        if (value === 2) break;
      }

      expect(firstBatch).toEqual([1, 2]);
      stream.push(4);
      stream.complete();
      expect(await collect(stream)).toEqual([3, 4]);
    });

    it("throws synchronously when a second concurrent consumer attaches", () => {
      const stream = new Stream<number>();
      const iter = stream[Symbol.asyncIterator]();

      expect(() => stream[Symbol.asyncIterator]()).toThrow(
        "AsyncQueue is already subscribed, cannot consume again."
      );

      stream.complete();
      return expect(iter.next()).resolves.toEqual({ value: undefined, done: true });
    });
  });

  describe("subscribe", () => {
    it("delivers values and invokes onComplete when stream completes", async () => {
      const stream = new Stream<number>();
      const values: number[] = [];
      let completed = false;

      const done = new Promise<void>((resolve) => {
        stream.subscribe(
          (v) => values.push(v),
          undefined,
          () => {
            completed = true;
            resolve();
          }
        );
      });

      stream.push(1);
      stream.push(2);
      stream.complete();
      await done;

      expect(values).toEqual([1, 2]);
      expect(completed).toBe(true);
    });

    it("invokes onError without onComplete when stream fails", async () => {
      const stream = new Stream<number>();
      let caught: Error | undefined;
      let completed = false;

      const done = new Promise<void>((resolve) => {
        stream.subscribe(
          () => {},
          (err) => {
            caught = err;
            resolve();
          },
          () => {
            completed = true;
          }
        );
      });

      stream.error(new Error("boom"));
      await done;

      expect(caught?.message).toBe("boom");
      expect(completed).toBe(false);
    });

    it("stops immediately on unsubscribe without firing onComplete and keeps stream reusable", async () => {
      const stream = new Stream<number>();
      const values: number[] = [];
      let completed = false;

      await new Promise<void>((resolve) => {
        const unsubscribe = stream.subscribe(
          (v) => {
            values.push(v);
            if (v === 2) {
              unsubscribe();
              resolve();
            }
          },
          undefined,
          () => {
            completed = true;
          }
        );

        stream.push(1);
        stream.push(2);
        stream.push(3);
      });

      await flushMicrotasks();
      expect(values).toEqual([1, 2]);
      expect(completed).toBe(false);
      expect(stream.isClosed).toBe(false);
      expect(stream.size).toBe(1);

      stream.complete();
      expect(await collect(stream)).toEqual([3]);
    });
  });

  describe("map", () => {
    it("transforms values lazily and supports chaining", async () => {
      const source = new Stream<number>();
      const pipeline = source.map((n) => n * 10).map((n) => `#${n}`);

      source.push(1);
      source.push(2);
      source.push(3);
      source.complete();

      expect(await collect(pipeline)).toEqual(["#10", "#20", "#30"]);
    });

    it("propagates errors thrown inside mapFn and releases upstream lock", async () => {
      const source = new Stream<number>();
      const mapped = source.map((n) => {
        if (n < 0) throw new Error("negative");
        return n * 2;
      });

      source.push(2);
      source.push(-1);
      source.push(5);

      await expect(collect(mapped)).rejects.toThrow("negative");

      source.complete();
      expect(await collect(source)).toEqual([5]);
    });

    it("forwards unsubscribe abort upstream", async () => {
      const source = new Stream<number>();
      const values: number[] = [];

      const unsub = source.map((n) => n + 1).subscribe((v) => values.push(v));
      source.push(1);
      await flushMicrotasks();
      unsub();
      await flushMicrotasks();

      expect(values).toEqual([2]);
      source.push(10);
      source.complete();
      expect(await collect(source)).toEqual([10]);
    });
  });

  describe("filter", () => {
    it("yields only values matching the boolean predicate", async () => {
      const source = new Stream<number>();
      const evens = source.filter((n) => n % 2 === 0);

      for (let i = 1; i <= 6; i++) source.push(i);
      source.complete();

      expect(await collect(evens)).toEqual([2, 4, 6]);
    });

    it("propagates predicate errors and releases upstream lock", async () => {
      const source = new Stream<string>();
      const filtered = source.filter((s) => {
        if (s === "boom") throw new Error("forbidden");
        return s.length > 1;
      });

      source.push("a");
      source.push("ok");
      source.push("boom");
      source.push("after");

      await expect(collect(filtered)).rejects.toThrow("forbidden");

      source.complete();
      expect(await collect(source)).toEqual(["after"]);
    });
  });

  describe("take", () => {
    it("emits up to count values, ends upstream via AbortController, and leaves remaining items", async () => {
      const source = new Stream<number>();
      for (let i = 1; i <= 5; i++) source.push(i);

      expect(await collect(source.take(3))).toEqual([1, 2, 3]);
      expect(source.isClosed).toBe(false);
      expect(source.size).toBe(2);

      source.complete();
      expect(await collect(source)).toEqual([4, 5]);
    });

    it("completes immediately without consuming when count <= 0 or NaN", async () => {
      const source = new Stream<number>();
      source.push(1);

      expect(await collect(source.take(0))).toEqual([]);
      expect(await collect(source.take(-2))).toEqual([]);
      expect(await collect(source.take(Number.NaN))).toEqual([]);
      expect(source.size).toBe(1);
    });

    it("fires onComplete in subscribe when count is reached", async () => {
      const source = new Stream<number>();
      const values: number[] = [];
      let completed = false;

      await new Promise<void>((resolve) => {
        source.take(2).subscribe(
          (v) => values.push(v),
          undefined,
          () => {
            completed = true;
            resolve();
          }
        );
        source.push(10);
        source.push(20);
        source.push(30);
      });

      expect(values).toEqual([10, 20]);
      expect(completed).toBe(true);
    });

    it("completes normally if upstream closes before count is reached", async () => {
      const source = new Stream<number>();
      source.push(1);
      source.complete();

      expect(await collect(source.take(5))).toEqual([1]);
    });
  });

  describe("takeUntil", () => {
    it("yields values while predicate returns true and stops when predicate returns false", async () => {
      const source = new Stream<number>();
      for (let i = 1; i <= 5; i++) source.push(i);

      expect(await collect(source.takeUntil((n) => n < 4))).toEqual([1, 2, 3]);
      expect(source.isClosed).toBe(false);
      expect(source.size).toBe(1);

      source.complete();
      expect(await collect(source)).toEqual([5]);
    });

    it("fires onComplete when predicate turns false and propagates predicate errors", async () => {
      const source = new Stream<string>();
      const values: string[] = [];
      let completed = false;

      await new Promise<void>((resolve) => {
        source
          .takeUntil((v) => v !== "STOP")
          .subscribe(
            (v) => values.push(v),
            undefined,
            () => {
              completed = true;
              resolve();
            }
          );

        source.push("a");
        source.push("b");
        source.push("STOP");
        source.push("after");
      });

      expect(values).toEqual(["a", "b"]);
      expect(completed).toBe(true);

      await expect(
        collect(
          source.takeUntil((v) => {
            if (v === "after") throw new Error("pred-err");
            return true;
          })
        )
      ).rejects.toThrow("pred-err");
    });
  });

  describe("merge", () => {
    it("merges 0 streams as an identity pass-through", async () => {
      const source = new Stream<number>();
      source.push(1);
      source.push(2);
      source.complete();

      expect(await collect(source.merge())).toEqual([1, 2]);
    });

    it("merges multiple heterogeneous streams in arrival order and completes when all complete", async () => {
      const nums = new Stream<number>();
      const strs = new Stream<string>();
      const bools = new Stream<boolean>();

      const collected = collect<number | string | boolean>(nums.merge(strs, bools));

      await flushMicrotasks();
      nums.push(1);
      await flushMicrotasks();
      bools.push(true);
      bools.complete();
      await flushMicrotasks();
      strs.push("A");
      await flushMicrotasks();
      nums.push(2);
      nums.complete();
      await flushMicrotasks();
      strs.push("B");
      strs.complete();

      expect(await collected).toEqual([1, true, "A", 2, "B"]);
    });

    it("unlocks all merged streams when take() or unsubscribe() ends early", async () => {
      const a = new Stream<string>();
      const b = new Stream<string>();

      const takenPromise = collect(a.merge(b).take(2));
      await flushMicrotasks();
      a.push("a1");
      await flushMicrotasks();
      b.push("b1");

      expect(await takenPromise).toEqual(["a1", "b1"]);

      a.push("a2");
      b.push("b2");
      a.complete();
      b.complete();
      expect(await collect(a)).toEqual(["a2"]);
      expect(await collect(b)).toEqual(["b2"]);
    });

    it("propagates an error from any merged stream and unlocks sibling streams", async () => {
      const a = new Stream<string>();
      const b = new Stream<string>();

      const mergePromise = collect(a.merge(b));
      await flushMicrotasks();
      b.error(new Error("branch-b-failed"));

      await expect(mergePromise).rejects.toThrow("branch-b-failed");

      a.push("still-usable");
      a.complete();
      expect(await collect(a)).toEqual(["still-usable"]);
    });
  });

  describe("debounce", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("emits only the latest value after delayMs of silence and flushes pending value on complete", async () => {
      const source = new Stream<string | undefined>();
      const received: Array<string | undefined> = [];
      let completed = false;
      const done = new Promise<void>((resolve) => {
        source.debounce(50).subscribe(
          (v) => received.push(v),
          undefined,
          () => {
            completed = true;
            resolve();
          }
        );
      });

      source.push("a");
      await jest.advanceTimersByTimeAsync(20);
      source.push("b");
      await jest.advanceTimersByTimeAsync(20);
      source.push("c");
      await flushMicrotasks();
      expect(received).toEqual([]);

      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();
      expect(received).toEqual(["c"]);

      // Verify undefined is tracked via hasPending and flushed on completion
      source.push(undefined);
      await flushMicrotasks();
      source.complete();
      await done;

      expect(received).toEqual(["c", undefined]);
      expect(completed).toBe(true);
    });

    it("discards pending timers and remaining items on early cancellation", async () => {
      const source = new Stream<number>();
      const received: number[] = [];

      const unsub = source.debounce(50).subscribe((v) => received.push(v));
      source.push(1);
      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();
      expect(received).toEqual([1]);

      source.push(2);
      await flushMicrotasks();
      unsub();

      await jest.advanceTimersByTimeAsync(100);
      await flushMicrotasks();
      expect(received).toEqual([1]);
    });

    it("cancels pending timer and forwards error when upstream fails", async () => {
      const source = new Stream<number>();
      const received: number[] = [];
      let caught: Error | undefined;

      source.debounce(50).subscribe(
        (v) => received.push(v),
        (err) => {
          caught = err;
        }
      );

      source.push(99);
      await jest.advanceTimersByTimeAsync(20);
      source.error(new Error("debounce-upstream-error"));
      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();

      expect(received).toEqual([]);
      expect(caught?.message).toBe("debounce-upstream-error");
    });
  });

  describe("throttle", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("emits leading value immediately, drops within window, and completes immediately", async () => {
      const source = new Stream<string>();
      const received: string[] = [];
      let completed = false;
      const done = new Promise<void>((resolve) => {
        source.throttle(50).subscribe(
          (v) => received.push(v),
          undefined,
          () => {
            completed = true;
            resolve();
          }
        );
      });

      source.push("a");
      await flushMicrotasks();
      expect(received).toEqual(["a"]);

      await jest.advanceTimersByTimeAsync(10);
      source.push("b");
      await jest.advanceTimersByTimeAsync(10);
      source.push("c");
      await flushMicrotasks();
      expect(received).toEqual(["a"]);

      await jest.advanceTimersByTimeAsync(30);
      source.push("d");
      source.complete();
      await done;

      expect(received).toEqual(["a", "d"]);
      expect(completed).toBe(true);
    });

    it("cancels active throttle window on unsubscribe or upstream error", async () => {
      const source = new Stream<number>();
      const received: number[] = [];
      let caught: Error | undefined;

      const unsub = source.throttle(50).subscribe((v) => received.push(v));
      source.push(1);
      await flushMicrotasks();
      unsub();
      await jest.advanceTimersByTimeAsync(60);

      source.throttle(50).subscribe(
        (v) => received.push(v),
        (err) => {
          caught = err;
        }
      );

      source.push(10);
      await jest.advanceTimersByTimeAsync(10);
      source.error(new Error("throttle-err"));
      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();

      expect(received).toEqual([1, 10]);
      expect(caught?.message).toBe("throttle-err");
    });
  });
});
