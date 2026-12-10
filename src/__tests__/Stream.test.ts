import { Stream } from "../Stream";
import { AsyncQueue } from "../utils/AsyncQueue";

const flushMicrotasks = async (turns = 15) => {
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

  describe("takeWhile", () => {
    it("yields values while predicate returns true and stops when predicate returns false", async () => {
      const source = new Stream<number>();
      for (let i = 1; i <= 5; i++) source.push(i);

      expect(await collect(source.takeWhile((n) => n < 4))).toEqual([1, 2, 3]);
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
          .takeWhile((v) => v !== "STOP")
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
          source.takeWhile((v) => {
            if (v === "after") throw new Error("pred-err");
            return true;
          })
        )
      ).rejects.toThrow("pred-err");
    });
  });

  describe("skip", () => {
    it("skips the first count items and emits all remaining items", async () => {
      const source = new Stream<number>();
      for (let i = 1; i <= 5; i++) source.push(i);
      source.complete();

      expect(await collect(source.skip(2))).toEqual([3, 4, 5]);
    });

    it("emits all items when count <= 0 or NaN and isolates skip counter per consumer", async () => {
      const all = new Stream<number>();
      all.push(1);
      all.push(2);
      all.complete();

      expect(await collect(all.skip(0))).toEqual([1, 2]);

      const neg = new Stream<number>();
      neg.push(1);
      neg.complete();
      expect(await collect(neg.skip(-3))).toEqual([1]);

      const nanStream = new Stream<number>();
      nanStream.push(1);
      nanStream.complete();
      expect(await collect(nanStream.skip(Number.NaN))).toEqual([1]);

      const reusable = new Stream<number>();
      const skipped = reusable.skip(1);
      reusable.push(10);
      reusable.push(20);
      for await (const val of skipped) {
        if (val === 20) break;
      }

      reusable.push(30);
      reusable.push(40);
      reusable.complete();
      expect(await collect(skipped)).toEqual([40]);
    });
  });

  describe("skipWhile", () => {
    it("skips items while predicate is true, then emits all remaining items without re-testing", async () => {
      const source = new Stream<number>();
      const calls: number[] = [];
      const stream = source.skipWhile((n) => {
        calls.push(n);
        return n < 3;
      });

      for (const n of [1, 2, 3, 1, 2]) source.push(n);
      source.complete();

      expect(await collect(stream)).toEqual([3, 1, 2]);
      expect(calls).toEqual([1, 2, 3]);
    });

    it("emits nothing if all items match predicate and propagates predicate errors", async () => {
      const allSkipped = new Stream<number>();
      allSkipped.push(1);
      allSkipped.push(2);
      allSkipped.complete();
      expect(await collect(allSkipped.skipWhile(() => true))).toEqual([]);

      const failing = new Stream<number>();
      const stream = failing.skipWhile((n) => {
        if (n === 2) throw new Error("skip-err");
        return true;
      });

      failing.push(1);
      failing.push(2);
      failing.push(3);

      await expect(collect(stream)).rejects.toThrow("skip-err");

      failing.complete();
      expect(await collect(failing)).toEqual([3]);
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

  describe("catchError", () => {
    it("switches to a fallback stream when upstream fails", async () => {
      const primary = new Stream<number>();
      const fallback = new Stream<string>();

      const recovered: Stream<number | string> = primary.catchError((err) => {
        fallback.push(`recovered:${err.message}`);
        fallback.complete();
        return fallback;
      });

      const collected = collect(recovered);
      await flushMicrotasks();

      primary.push(1);
      primary.push(2);
      await flushMicrotasks();
      primary.error(new Error("primary-down"));

      expect(await collected).toEqual([1, 2, "recovered:primary-down"]);
    });

    it("re-throws the normalized error when handler is omitted or undefined", async () => {
      const source = new Stream<number>();
      const passthrough = source.catchError();

      const collected = collect(passthrough);
      await flushMicrotasks();
      source.error("raw-failure");

      await expect(collected).rejects.toThrow("raw-failure");

      const explicitUndefined = new Stream<number>();
      const withUndefined = explicitUndefined.catchError(undefined);
      const undefinedRun = collect(withUndefined);
      await flushMicrotasks();
      explicitUndefined.error(new Error("explicit-undefined"));

      await expect(undefinedRun).rejects.toThrow("explicit-undefined");
    });

    it("supports retrying an open source via caught on operator errors", async () => {
      const source = new Stream<number>();
      const safe = source
        .map((n) => {
          if (n === 2) throw new Error("skip-two");
          return n * 10;
        })
        .catchError((_err, caught) => caught);

      source.push(1);
      source.push(2);
      source.push(3);
      source.complete();

      expect(await collect(safe)).toEqual([10, 30]);
    });

    it("propagates errors thrown by handler or fallback and forwards unsubscribe to fallback", async () => {
      const source = new Stream<number>();
      const rethrown = source.catchError((err) => {
        throw new Error(`wrapped:${err.message}`);
      });

      const rethrowRun = collect(rethrown);
      await flushMicrotasks();
      source.error(new Error("inner"));
      await expect(rethrowRun).rejects.toThrow("wrapped:inner");

      const primary = new Stream<string>();
      const backup = new Stream<string>();
      const values: string[] = [];

      const unsub = primary.catchError(() => backup).subscribe((v) => values.push(v));
      await flushMicrotasks();
      primary.error(new Error("fail"));
      await flushMicrotasks();

      backup.push("b1");
      await flushMicrotasks();
      unsub();
      await flushMicrotasks();

      backup.push("b2");
      backup.complete();
      expect(values).toEqual(["b1"]);
      expect(await collect(backup)).toEqual(["b2"]);
    });
  });

  describe("scan", () => {
    it("emits running accumulated values per inbound item with a seed", async () => {
      const source = new Stream<number>();
      const runningLabels = source.scan((acc, n) => `${acc}->${n}`, "start");

      source.push(1);
      source.push(2);
      source.push(3);
      source.complete();

      expect(await collect(runningLabels)).toEqual(["start->1", "start->1->2", "start->1->2->3"]);
    });

    it("uses the first item as seed when seed is omitted, and respects explicit undefined seed", async () => {
      const unseeded = new Stream<number>();
      unseeded.push(10);
      unseeded.push(5);
      unseeded.push(2);
      unseeded.complete();

      expect(await collect(unseeded.scan((acc, n) => acc + n))).toEqual([10, 15, 17]);

      const explicitUndefined = new Stream<string>();
      explicitUndefined.push("a");
      explicitUndefined.push("b");
      explicitUndefined.complete();

      const seenAcc: Array<string | undefined> = [];
      const scanned = explicitUndefined.scan<string | undefined>((acc, v) => {
        seenAcc.push(acc);
        return v;
      }, undefined);

      expect(await collect(scanned)).toEqual(["a", "b"]);
      expect(seenAcc).toEqual([undefined, "a"]);
    });

    it("emits nothing on an empty stream and works cleanly with take() on unbounded streams", async () => {
      const empty = new Stream<number>();
      empty.complete();
      expect(await collect(empty.scan((acc, n) => acc + n, 0))).toEqual([]);

      const infinite = new Stream<number>();
      infinite.push(1);
      infinite.push(2);
      infinite.push(3);
      infinite.push(4);

      expect(await collect(infinite.scan((acc, n) => acc + n, 0).take(3))).toEqual([1, 3, 6]);
      expect(infinite.size).toBe(1);
    });

    it("isolates accumulator state per consumption and propagates reducer errors", async () => {
      const source = new Stream<number>();
      const totals = source.scan((acc, n) => {
        if (n < 0) throw new Error("negative-scan");
        return acc + n;
      }, 0);

      source.push(2);
      source.push(3);
      for await (const val of totals) {
        if (val === 5) break;
      }

      // Second sequential consumer starts fresh from seed 0
      source.push(4);
      source.push(-1);
      await expect(collect(totals)).rejects.toThrow("negative-scan");

      source.push(7);
      source.complete();
      expect(await collect(source)).toEqual([7]);
    });
  });

  describe("tap", () => {
    it("runs side-effect callback without modifying emitted values", async () => {
      const source = new Stream<number>();
      const seen: number[] = [];

      const pipeline = source.tap((v) => seen.push(v)).map((v) => v * 2);
      source.push(1);
      source.push(2);
      source.push(3);
      source.complete();

      expect(await collect(pipeline)).toEqual([2, 4, 6]);
      expect(seen).toEqual([1, 2, 3]);
    });

    it("propagates callback errors and releases upstream lock", async () => {
      const source = new Stream<number>();
      const tapped = source.tap((v) => {
        if (v === 2) throw new Error("tap-failed");
      });

      source.push(1);
      source.push(2);
      source.push(3);

      await expect(collect(tapped)).rejects.toThrow("tap-failed");

      source.complete();
      expect(await collect(source)).toEqual([3]);
    });
  });

  describe("distinctUntilChanged", () => {
    it("drops consecutive duplicates using default === equality and preserves undefined as first value", async () => {
      const source = new Stream<number | undefined>();
      source.push(undefined);
      source.push(undefined);
      source.push(1);
      source.push(1);
      source.push(2);
      source.push(1);
      source.complete();

      expect(await collect(source.distinctUntilChanged())).toEqual([undefined, 1, 2, 1]);
    });

    it("supports custom comparator and isolates state per consumption", async () => {
      const source = new Stream<{ id: number; name: string }>();
      const distinct = source.distinctUntilChanged((a, b) => a.id === b.id);

      source.push({ id: 1, name: "a" });
      source.push({ id: 1, name: "b" });
      source.push({ id: 2, name: "c" });

      for await (const item of distinct) {
        if (item.id === 2) break;
      }

      // Second consumer starts fresh, so { id: 2 } is emitted again
      source.push({ id: 2, name: "d" });
      source.complete();
      expect(await collect(distinct)).toEqual([{ id: 2, name: "d" }]);
    });
  });

  describe("bufferCount", () => {
    it("validates size and emits fixed-size chunks plus trailing partial batch on completion", async () => {
      const source = new Stream<number>();
      expect(() => source.bufferCount(0)).toThrow(RangeError);
      expect(() => source.bufferCount(-1)).toThrow(RangeError);
      expect(() => source.bufferCount(1.5)).toThrow(RangeError);

      for (let i = 1; i <= 5; i++) source.push(i);
      source.complete();

      expect(await collect(source.bufferCount(2))).toEqual([[1, 2], [3, 4], [5]]);
    });

    it("works on unbounded streams with take() and discards partial buffer on early cancel", async () => {
      const source = new Stream<number>();
      for (let i = 1; i <= 5; i++) source.push(i);

      expect(await collect(source.bufferCount(2).take(2))).toEqual([
        [1, 2],
        [3, 4],
      ]);

      // Only item 5 remained in source (not flushed as partial batch on abort)
      source.complete();
      expect(await collect(source)).toEqual([5]);
    });
  });

  describe("bufferTime", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("validates windowMs, emits periodic windows, and flushes non-empty trailing buffer on complete", async () => {
      const source = new Stream<string>();
      expect(() => source.bufferTime(0)).toThrow(RangeError);
      expect(() => source.bufferTime(-10)).toThrow(RangeError);
      expect(() => source.bufferTime(Number.NaN)).toThrow(RangeError);

      const batches: string[][] = [];
      let completed = false;
      const done = new Promise<void>((resolve) => {
        source.bufferTime(50).subscribe(
          (batch) => batches.push(batch),
          undefined,
          () => {
            completed = true;
            resolve();
          }
        );
      });

      source.push("a");
      source.push("b");
      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();

      // Idle window emits []
      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();

      source.push("c");
      await flushMicrotasks();
      source.complete();
      await done;

      expect(batches).toEqual([["a", "b"], [], ["c"]]);
      expect(completed).toBe(true);
    });

    it("clears interval and discards pending buffer on unsubscribe or upstream error", async () => {
      const source = new Stream<number>();
      const batches: number[][] = [];
      let caught: Error | undefined;

      const unsub = source.bufferTime(50).subscribe((b) => batches.push(b));
      source.push(1);
      await jest.advanceTimersByTimeAsync(20);
      unsub();
      await jest.advanceTimersByTimeAsync(100);
      await flushMicrotasks();
      expect(batches).toEqual([]);

      source.bufferTime(50).subscribe(
        (b) => batches.push(b),
        (err) => {
          caught = err;
        }
      );

      source.push(10);
      await jest.advanceTimersByTimeAsync(20);
      source.error(new Error("buffer-time-err"));
      await jest.advanceTimersByTimeAsync(100);
      await flushMicrotasks();

      expect(batches).toEqual([]);
      expect(caught?.message).toBe("buffer-time-err");
    });
  });

  describe("buffer", () => {
    it("buffers items until notifier emits, emits [] on empty flush, and unlocks notifier on source complete", async () => {
      const source = new Stream<number>();
      const notifier = new Stream<string>();

      const collected = collect(source.buffer(notifier));
      await flushMicrotasks();

      source.push(1);
      source.push(2);
      await flushMicrotasks();
      notifier.push("flush-1");
      await flushMicrotasks();

      // Empty flush emits []
      notifier.push("flush-empty");
      await flushMicrotasks();

      source.push(3);
      await flushMicrotasks();
      source.complete();

      expect(await collected).toEqual([[1, 2], [], [3]]);

      // Notifier lock was released when source completed
      notifier.push("after-source-complete");
      notifier.complete();
      expect(await collect(notifier)).toEqual(["after-source-complete"]);
    });

    it("continues buffering and flushes trailing items if notifier completes before source", async () => {
      const source = new Stream<number>();
      const notifier = new Stream<void>();

      const collected = collect(source.buffer(notifier));
      await flushMicrotasks();

      source.push(10);
      await flushMicrotasks();
      notifier.push(undefined);
      notifier.complete();
      await flushMicrotasks();

      source.push(20);
      source.push(30);
      source.complete();

      expect(await collected).toEqual([[10], [20, 30]]);
    });

    it("propagates notifier errors and unlocks both source and notifier on unsubscribe", async () => {
      const source = new Stream<number>();
      const notifier = new Stream<string>();
      const batches: number[][] = [];

      const unsub = source.buffer(notifier).subscribe((b) => batches.push(b));
      await flushMicrotasks();

      source.push(1);
      await flushMicrotasks();
      notifier.push("go");
      await flushMicrotasks();

      source.push(2);
      await flushMicrotasks();
      unsub();
      await flushMicrotasks();

      expect(batches).toEqual([[1]]);

      // Both source and notifier are unlocked; now verify notifier error propagation
      const errRun = collect(source.buffer(notifier));
      await flushMicrotasks();
      notifier.error(new Error("notifier-failed"));
      await expect(errRun).rejects.toThrow("notifier-failed");

      source.push(3);
      source.complete();
      expect(await collect(source)).toEqual([3]);
    });

    it("flushes immediately when optional maxSize is reached and validates maxSize", async () => {
      const source = new Stream<number>();
      const notifier = new Stream<string>();

      expect(() => source.buffer(notifier, 0)).toThrow(RangeError);
      expect(() => source.buffer(notifier, -2)).toThrow(RangeError);
      expect(() => source.buffer(notifier, 1.5)).toThrow(RangeError);

      const batches: number[][] = [];
      const done = new Promise<void>((resolve) => {
        source.buffer(notifier, 2).subscribe(
          (b) => batches.push(b),
          undefined,
          () => resolve()
        );
      });

      await flushMicrotasks();

      // Reaches maxSize (2) without notifier emitting -> auto-flushes [1, 2]
      source.push(1);
      source.push(2);
      await flushMicrotasks();
      expect(batches).toEqual([[1, 2]]);

      // Partial item [3] flushed by notifier
      source.push(3);
      await flushMicrotasks();
      notifier.push("flush");
      await flushMicrotasks();
      expect(batches).toEqual([[1, 2], [3]]);

      // Trailing [4] flushed on completion
      source.push(4);
      source.complete();
      await done;
      expect(batches).toEqual([[1, 2], [3], [4]]);
    });
  });

  describe("Stream.fromEvent", () => {
    it("attaches lazily on subscribe, emits dispatched events, and removes listener on unsubscribe", async () => {
      const target = new EventTarget();
      const addSpy = jest.spyOn(target, "addEventListener");
      const removeSpy = jest.spyOn(target, "removeEventListener");

      const clicks = Stream.fromEvent<CustomEvent<number>>(target, "ping");
      expect(addSpy).not.toHaveBeenCalled();

      const seen: number[] = [];
      const unsub = clicks.subscribe((e) => seen.push(e.detail));
      await flushMicrotasks();
      expect(addSpy).toHaveBeenCalledTimes(1);

      target.dispatchEvent(new CustomEvent("ping", { detail: 1 }));
      target.dispatchEvent(new CustomEvent("ping", { detail: 2 }));
      await flushMicrotasks();
      expect(seen).toEqual([1, 2]);

      unsub();
      await flushMicrotasks();
      expect(removeSpy).toHaveBeenCalledTimes(1);

      target.dispatchEvent(new CustomEvent("ping", { detail: 3 }));
      await flushMicrotasks();
      expect(seen).toEqual([1, 2]);
    });

    it("supports pull consumption, take(), and { once: true } listener options", async () => {
      const target = new EventTarget();
      const events = Stream.fromEvent<CustomEvent<string>>(target, "msg");

      const pulled = collect(events.take(2).map((e) => e.detail));
      await flushMicrotasks();

      target.dispatchEvent(new CustomEvent("msg", { detail: "a" }));
      target.dispatchEvent(new CustomEvent("msg", { detail: "b" }));
      target.dispatchEvent(new CustomEvent("msg", { detail: "c" }));

      expect(await pulled).toEqual(["a", "b"]);

      // { once: true } completes automatically after the first event
      const onceStream = Stream.fromEvent<CustomEvent<string>>(target, "single", { once: true });
      const onceDone = collect(onceStream.map((e) => e.detail));
      await flushMicrotasks();
      target.dispatchEvent(new CustomEvent("single", { detail: "only" }));

      expect(await onceDone).toEqual(["only"]);
    });

    it("works as a notifier stream for buffer() and cleans up on completion", async () => {
      const target = new EventTarget();
      const removeSpy = jest.spyOn(target, "removeEventListener");
      const source = new Stream<number>();

      const batches: number[][] = [];
      const done = new Promise<void>((resolve) => {
        source.buffer(Stream.fromEvent(target, "flush")).subscribe(
          (b) => batches.push(b),
          undefined,
          () => resolve()
        );
      });

      await flushMicrotasks();

      source.push(1);
      source.push(2);
      await flushMicrotasks();
      target.dispatchEvent(new Event("flush"));
      await flushMicrotasks();

      source.push(3);
      await flushMicrotasks();
      source.complete();
      await done;

      expect(batches).toEqual([[1, 2], [3]]);
      expect(removeSpy).toHaveBeenCalledTimes(1);
    });
  });

  describe("Stream.interval", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("validates intervalMs and emits 0, 1, 2... every intervalMs until stopped", async () => {
      expect(() => Stream.interval(-1)).toThrow(RangeError);
      expect(() => Stream.interval(Number.NaN)).toThrow(RangeError);
      expect(() => Stream.interval(Number.POSITIVE_INFINITY)).toThrow(RangeError);

      const values: number[] = [];
      const done = new Promise<void>((resolve) => {
        Stream.interval(50)
          .take(3)
          .subscribe(
            (v) => values.push(v),
            undefined,
            () => resolve()
          );
      });

      await flushMicrotasks();
      expect(values).toEqual([]);

      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();
      expect(values).toEqual([0]);

      await jest.advanceTimersByTimeAsync(50);
      await flushMicrotasks();
      expect(values).toEqual([0, 1]);

      await jest.advanceTimersByTimeAsync(50);
      await done;
      expect(values).toEqual([0, 1, 2]);
      expect(jest.getTimerCount()).toBe(0);
    });

    it("clears the interval timer on unsubscribe", async () => {
      const values: number[] = [];
      const unsub = Stream.interval(25).subscribe((v) => values.push(v));

      await jest.advanceTimersByTimeAsync(60);
      await flushMicrotasks();
      expect(values).toEqual([0, 1]);
      expect(jest.getTimerCount()).toBe(1);

      unsub();
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(0);

      await jest.advanceTimersByTimeAsync(100);
      expect(values).toEqual([0, 1]);
    });
  });

  describe("Stream.from", () => {
    it("creates streams from synchronous iterables and infinite generators with cleanup", async () => {
      expect(await collect(Stream.from([10, 20, 30]))).toEqual([10, 20, 30]);
      expect(await collect(Stream.from(new Set(["x", "y"])))).toEqual(["x", "y"]);

      let cleanedUp = false;
      function* naturals() {
        try {
          let i = 0;
          while (true) {
            yield i++;
          }
        } finally {
          cleanedUp = true;
        }
      }

      expect(await collect(Stream.from(naturals()).take(4))).toEqual([0, 1, 2, 3]);
      expect(cleanedUp).toBe(true);
    });

    it("creates streams from async generators and forwards abort when wrapping another Stream", async () => {
      async function* asyncSeq() {
        yield "a";
        yield "b";
        yield "c";
      }

      expect(await collect(Stream.from(asyncSeq()))).toEqual(["a", "b", "c"]);

      const inner = new Stream<number>();
      const wrapped = Stream.from(inner);
      const seen: number[] = [];

      const unsub = wrapped.subscribe((v) => seen.push(v));
      inner.push(1);
      await flushMicrotasks();
      unsub();
      await flushMicrotasks();

      expect(seen).toEqual([1]);
      inner.push(2);
      inner.complete();
      expect(await collect(inner)).toEqual([2]);
    });
  });

  describe("switchMap", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("cancels the previous inner stream on a new outer emission and waits for the latest inner stream on outer complete", async () => {
      const outer = new Stream<string>();
      const results: string[] = [];
      let completed = false;

      const done = new Promise<void>((resolve) => {
        outer
          .switchMap((id) => Stream.interval(20).take(3).map((i) => `${id}${i}`))
          .subscribe(
            (v) => results.push(v),
            undefined,
            () => {
              completed = true;
              resolve();
            }
          );
      });

      outer.push("A");
      await jest.advanceTimersByTimeAsync(45);
      await flushMicrotasks();
      expect(results).toEqual(["A0", "A1"]);

      // Switching to "B" aborts "A" before "A2" fires, then outer completes while "B" is still running
      outer.push("B");
      await flushMicrotasks();
      outer.complete();
      await flushMicrotasks();
      expect(completed).toBe(false);

      await jest.advanceTimersByTimeAsync(60);
      await done;

      expect(results).toEqual(["A0", "A1", "B0", "B1", "B2"]);
      expect(completed).toBe(true);
      expect(jest.getTimerCount()).toBe(0);
    });

    it("completes immediately when outer completes with no active inner stream", async () => {
      const empty = new Stream<number>();
      empty.complete();
      expect(await collect(empty.switchMap((n) => Stream.from([n])))).toEqual([]);
    });

    it("aborts active inner stream and outer stream on unsubscribe or take()", async () => {
      const outer = new Stream<string>();
      const results: string[] = [];

      const unsub = outer
        .switchMap((id) => Stream.interval(20).map((i) => `${id}${i}`))
        .subscribe((v) => results.push(v));

      outer.push("X");
      await jest.advanceTimersByTimeAsync(20);
      await flushMicrotasks();
      expect(results).toEqual(["X0"]);
      expect(jest.getTimerCount()).toBe(1);

      unsub();
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(0);

      // Outer is unlocked and reusable after unsubscribe
      outer.push("Y");
      outer.complete();
      expect(await collect(outer)).toEqual(["Y"]);
    });

    it("propagates errors from project(), inner stream, and outer stream while cleaning up", async () => {
      const outer1 = new Stream<number>();
      const projErr = collect(
        outer1.switchMap((n) => {
          if (n === 2) throw new Error("project-boom");
          return Stream.from([n]);
        })
      );
      await flushMicrotasks();
      outer1.push(1);
      await flushMicrotasks();
      outer1.push(2);
      await expect(projErr).rejects.toThrow("project-boom");

      const outer2 = new Stream<string>();
      const innerFail = new Stream<string>();
      const innerErr = collect(outer2.switchMap(() => innerFail));
      await flushMicrotasks();
      outer2.push("start");
      await flushMicrotasks();
      innerFail.error(new Error("inner-boom"));
      await expect(innerErr).rejects.toThrow("inner-boom");

      // Outer stream was unlocked when inner failed
      outer2.push("after-inner-err");
      outer2.complete();
      expect(await collect(outer2)).toEqual(["after-inner-err"]);

      const outer3 = new Stream<string>();
      const outerErr = collect(outer3.switchMap(() => Stream.interval(20)));
      await flushMicrotasks();
      outer3.push("running");
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(1);

      outer3.error(new Error("outer-boom"));
      await expect(outerErr).rejects.toThrow("outer-boom");
      expect(jest.getTimerCount()).toBe(0);
    });
  });

  describe("mergeMap", () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    it("runs all projected inner streams concurrently and completes only after outer and all inner streams complete", async () => {
      const outer = new Stream<string>();
      const results: string[] = [];
      let completed = false;

      const done = new Promise<void>((resolve) => {
        outer
          .mergeMap((id) => Stream.interval(20).take(3).map((i) => `${id}${i}`))
          .subscribe(
            (v) => results.push(v),
            undefined,
            () => {
              completed = true;
              resolve();
            }
          );
      });

      outer.push("A");
      await jest.advanceTimersByTimeAsync(10);
      outer.push("B");
      await flushMicrotasks();
      outer.complete();

      await jest.advanceTimersByTimeAsync(20); // t=30: A0 (20), B0 (30)
      await flushMicrotasks();
      expect(results).toEqual(["A0", "B0"]);
      expect(completed).toBe(false);

      await jest.advanceTimersByTimeAsync(50); // finishes A1, B1, A2, B2
      await done;

      expect(results).toEqual(["A0", "B0", "A1", "B1", "A2", "B2"]);
      expect(completed).toBe(true);
      expect(jest.getTimerCount()).toBe(0);
    });

    it("completes immediately when outer completes empty", async () => {
      const empty = new Stream<number>();
      empty.complete();
      expect(await collect(empty.mergeMap((n) => Stream.from([n])))).toEqual([]);
    });

    it("aborts outer and all active inner streams on unsubscribe", async () => {
      const outer = new Stream<string>();
      const results: string[] = [];

      const unsub = outer
        .mergeMap((id) => Stream.interval(20).map((i) => `${id}${i}`))
        .subscribe((v) => results.push(v));

      outer.push("A");
      outer.push("B");
      await jest.advanceTimersByTimeAsync(20);
      await flushMicrotasks();
      expect(results).toEqual(["A0", "B0"]);
      expect(jest.getTimerCount()).toBe(2);

      unsub();
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(0);

      outer.push("C");
      outer.complete();
      expect(await collect(outer)).toEqual(["C"]);
    });

    it("propagates errors from project(), inner stream, or outer stream and aborts sibling timers", async () => {
      const outer1 = new Stream<number>();
      const projErr = collect(
        outer1.mergeMap((n) => {
          if (n === 2) throw new Error("mergeMap-proj-err");
          return Stream.interval(20);
        })
      );
      await flushMicrotasks();
      outer1.push(1);
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(1);

      outer1.push(2);
      await expect(projErr).rejects.toThrow("mergeMap-proj-err");
      expect(jest.getTimerCount()).toBe(0);

      const outer2 = new Stream<string>();
      const failingInner = new Stream<string>();
      const innerErr = collect(
        outer2.mergeMap((k) => (k === "bad" ? failingInner : Stream.interval(20).map(String)))
      );
      await flushMicrotasks();
      outer2.push("good");
      outer2.push("bad");
      await flushMicrotasks();
      expect(jest.getTimerCount()).toBe(1);

      failingInner.error(new Error("inner-merge-boom"));
      await expect(innerErr).rejects.toThrow("inner-merge-boom");
      expect(jest.getTimerCount()).toBe(0);

      outer2.push("after-err");
      outer2.complete();
      expect(await collect(outer2)).toEqual(["after-err"]);
    });
  });
});
