# streams-v3

RxJS-like reactive streams built with TypeScript async generators, async iterators, and push-to-pull async queues.

## Features

- **Dual consumption (`Streamable<T>`):** Pull values with `for await...of` or push them with `subscribe(onValue, onError?, onComplete?)`.
- **Hot multicast by default (`BroadcastQueue`):** `new Stream()`, ref-counted creators, and internal async operator pipes run on `BroadcastQueue` in O(1) without subscriber collections or duplicate buffers.
- **Immediate cancellation:** Unsubscribing, calling `take()`, `takeWhile()`, or breaking out of `for await...of` aborts upstream waiting immediately without firing `onComplete`.
- **Composable operators:** `map`, `filter`, `scan`, `tap`, `distinctUntilChanged`, `take`, `takeWhile`, `skip`, `skipWhile`, `bufferCount`, `bufferTime`, `buffer`, `merge`, `switchMap`, `mergeMap`, `share`, `debounce`, `throttle`, and `catchError`.

## Usage

```ts
import { Stream } from "./src/Stream";

const source = new Stream<number>();

const pipeline = source
  .filter((n) => n % 2 === 0)
  .map((n) => n * 10)
  .take(2);

const unsubscribe = pipeline.subscribe(
  (value) => console.log("value:", value),
  (err) => console.error("error:", err),
  () => console.log("completed")
);

source.push(1);
source.push(2); // logs "value: 20"
source.push(3);
source.push(4); // logs "value: 40", then "completed"
```

You can also consume any `Stream<T>` directly with `for await...of`:

```ts
const stream = Stream.from(["hello", "world"]);

for await (const item of stream) {
  console.log(item);
}
```

### Creators

```ts
// From any Iterable or AsyncIterable
const fromArray = Stream.from([1, 2, 3]);
const fromGenerator = Stream.from(async function* () {
  yield "a";
  yield "b";
}());

// Periodic infinite counter (0, 1, 2, ...)
const ticks = Stream.interval(1000).take(5);

// Browser or Node EventTarget (listener attaches lazily and cleans up on unsubscribe)
const clicks = Stream.fromEvent<MouseEvent>(document.body, "click");
```

### Transforms, Side Effects & Deduplication (`scan`, `tap`, `distinctUntilChanged`)

```ts
const numbers = new Stream<number>();

const runningTotals = numbers
  .distinctUntilChanged()      // skips consecutive equal values
  .tap((n) => console.log("seen:", n))
  .scan((acc, n) => acc + n, 0); // emits running sum per inbound item

runningTotals.subscribe((total) => console.log("total:", total));

numbers.push(5); // seen: 5 -> total: 5
numbers.push(5); // suppressed by distinctUntilChanged
numbers.push(3); // seen: 3 -> total: 8
```

### Limiting & Slicing (`takeWhile`, `skip`, `skipWhile`)

```ts
const seq = Stream.from([1, 2, 5, 3, 4]);

// Skip first 2 items -> emits 5, 3, 4
const afterTwo = seq.skip(2);

// Skip while < 4 -> emits 5, 3, 4 (gate stays open after first false)
const fromFive = Stream.from([1, 2, 5, 3, 4]).skipWhile((n) => n < 4);

// Take while < 5 -> emits 1, 2 and stops cleanly when 5 arrives
const belowFive = Stream.from([1, 2, 5, 3, 4]).takeWhile((n) => n < 5);
```

### Buffering (`bufferCount`, `bufferTime`, `buffer`)

```ts
// Fixed-size batches: emits [1, 2], [3, 4], [5]
const byCount = Stream.from([1, 2, 3, 4, 5]).bufferCount(2);

// Time-window batches every 250ms
const byTime = Stream.interval(80).bufferTime(250);

// Flush whenever a notifier stream emits, or auto-flush at maxSize (3)
const events = new Stream<string>();
const flushClicks = Stream.fromEvent(document.getElementById("flush")!, "click");
const batched = events.buffer(flushClicks, 3);
```

### Combining & Higher-Order Flattening (`merge`, `switchMap`, `mergeMap`)

```ts
const a$ = Stream.interval(100).map((i) => `A${i}`);
const b$ = Stream.interval(150).map((i) => `B${i}`);

// Interleave multiple streams in arrival order
const merged$ = a$.merge(b$).take(5);

// switchMap: cancels the previous inner stream when a new outer value arrives
const searchInput$ = Stream.fromEvent(inputEl, "input");
const latestSearch$ = searchInput$.switchMap(() => Stream.interval(300).take(1));

// mergeMap: runs all projected inner streams concurrently
const jobs$ = new Stream<string>();
const allResults$ = jobs$.mergeMap((id) => Stream.interval(50).take(2).map((i) => `${id}:${i}`));
```

### Timing & Error Recovery (`debounce`, `throttle`, `catchError`)

```ts
const input$ = new Stream<string>();

// Wait 300ms of silence before emitting the latest value (flushes pending value on complete)
const debounced$ = input$.debounce(300);

// Leading-edge throttle: emit immediately, then ignore for 300ms
const throttled$ = input$.throttle(300);

// Recover from upstream errors with a fallback stream (omit handler to re-throw)
const primary$ = new Stream<string>();
const fallback$ = Stream.from(["cached-response"]);

const resilient$ = primary$.catchError((err) => {
  console.warn("recovering from:", err.message);
  return fallback$;
});

primary$.error(new Error("network timeout")); // emits "cached-response" and completes
```

### Multicasting & Branching (`BroadcastQueue`, `share`)

```ts
// Option 1: Direct hot multicast push stream (default new Stream())
const bus$ = new Stream<string>();
bus$.subscribe((msg) => console.log("sub-A:", msg));
bus$.subscribe((msg) => console.log("sub-B:", msg));
bus$.push("hello everyone");

// Option 2: Creators (`fromEvent`, `interval`, `from`) are already multicast (ref-counted)
const ticks$ = Stream.interval(100);
const evens$ = ticks$.filter((n) => n % 2 === 0);
const doubled$ = ticks$.map((n) => n * 2);

const unsub1 = evens$.subscribe((n) => console.log("even:", n));
const unsub2 = doubled$.subscribe((n) => console.log("doubled:", n));

// Option 3: Explicitly share a custom cold StreamSource across subscribers
const custom$ = new Stream<number>(async function* () {
  yield 1;
  yield 2;
}).share();
```

## API Overview (`Stream<T>`)

- **Constructor:** `new Stream<T>(queueOrSource?)` — defaults to a new `BroadcastQueue<T>` (hot multicast), or accepts an injected `BroadcastQueue<T>` or a `StreamSource<T>` generator function `(signal?: AbortSignal) => AsyncGenerator<T, void, void>`.
- **Producer controls** *(queue-backed streams)*:
  - `push(value: T): boolean` — enqueues a value (`false` if already closed).
  - `complete(): void` — producer-side completion; drains buffered values before ending consumers.
  - `error(err: unknown): void` — terminates consumers with an `Error`.
  - `isClosed` — terminal state flag.
- **Consumption:**
  - `[Symbol.asyncIterator](): AsyncGenerator<T, void, void>`
  - `subscribe(onValue, onError?, onComplete?): () => void`
- **Creators** *(ref-counted multicast via `share()`)*:
  - `Stream.fromEvent<E = Event>(target, eventName, options?)` — lazy, browser-compatible `EventTarget` stream sharing one listener across active subscribers with automatic cleanup.
  - `Stream.interval(intervalMs: number): Stream<number>` — infinite periodic counter stream (`0, 1, 2, ...`) sharing one timer across active subscribers with automatic cleanup.
  - `Stream.from<T>(source: Iterable<T> | AsyncIterable<T>): Stream<T>` — creates a lazy multicast `Stream` from arrays, sets, generators, or async iterables.
- **Operators:**
  - `map<R>(mapFn: (value: T) => R): Stream<R>`
  - `filter(predicate: (value: T) => boolean): Stream<T>`
  - `scan(reducer, seed?): Stream<A>` — emits running accumulation per inbound item.
  - `tap(fn: (value: T) => void): Stream<T>`
  - `distinctUntilChanged(equals?): Stream<T>`
  - `take(count: number): Stream<T>` — ends upstream consumption via `AbortController` after `count` items.
  - `takeWhile(predicate: (value: T) => boolean): Stream<T>` — yields while `predicate` returns `true` and ends via `AbortController` once `false`.
  - `skip(count: number): Stream<T>` — skips the first `count` items.
  - `skipWhile(predicate: (value: T) => boolean): Stream<T>` — skips items while `predicate` returns `true`, then emits all remaining items.
  - `bufferCount(size: number): Stream<T[]>`
  - `bufferTime(windowMs: number): Stream<T[]>`
  - `buffer<N>(notifier: Stream<N>, maxSize?: number): Stream<T[]>`
  - `merge(...others): Stream<T | U[number]>` — merges emissions from multiple `Stream`s in arrival order until all complete.
  - `switchMap<R>(project: (value: T) => Stream<R>): Stream<R>` — maps each item to an inner `Stream`, aborting the previous inner `Stream` via `AbortController` when a new item arrives.
  - `mergeMap<R>(project: (value: T) => Stream<R>): Stream<R>` — maps each item to an inner `Stream` and merges all active inner `Stream`s concurrently.
  - `share(): Stream<T>` — multicasts upstream to all active subscribers via a ref-counted `BroadcastQueue`, tearing down upstream when the last subscriber disconnects.
  - `debounce(delayMs: number): Stream<T>` — emits the latest value after `delayMs` of silence; flushes a pending value on completion and discards pending timers/items on cancel or error.
  - `throttle(delayMs: number): Stream<T>` — leading-edge throttle emitting immediately and ignoring values for `delayMs`.
  - `catchError(handler?): Stream<T | R>` — switches to a fallback stream on error (or re-throws if `handler` is omitted).

## Project Structure

```text
src/
├── Stream.ts                      # Core Stream<T> class and operators
├── stream.types.ts                # Stream types, interfaces, and helper contracts
├── streamable.d.ts                # Streamable<T> push/pull contract
├── utils/
│   └── BroadcastQueue.ts          # O(1) cursor-based multicast push-to-pull FIFO queue
├── deprecated/
│   ├── AsyncQueue.ts              # Single-consumer push-to-pull async FIFO queue
│   ├── MultiWaiterAsyncQueue.ts   # Competing-consumers async queue prototype
│   ├── Queue.ts                   # O(1) FIFO doubly-linked list
│   └── RemovableQueue.ts          # O(1) FIFO queue with O(1) arbitrary node removal
└── __tests__/                     # Jest unit tests for Stream and utils
```

## Scripts

```bash
npm test            # Run Jest test suite
npm run typecheck   # Type-check with tsc --noEmit
npm run build       # Compile TypeScript to dist/
```
