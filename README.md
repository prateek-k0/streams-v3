# streams-v3

RxJS-like reactive streams built with TypeScript async generators, async iterators, and push-to-pull async queues.

## Features

- **Dual consumption (`Streamable<T>`):** Pull values with `for await...of` or push them with `subscribe(onValue, onError?, onComplete?)`.
- **Single-consumer `AsyncQueue`:** O(1) FIFO buffering backed by a doubly-linked list (`Queue<T>`), with synchronous single-consumer lock enforcement and `AbortSignal` support.
- **Immediate cancellation:** Unsubscribing, calling `take()`, `takeUntil()`, or breaking out of `for await...of` aborts upstream waiting immediately without firing `onComplete` and leaves the source stream open for sequential consumers.
- **Composable operators:** `map`, `filter`, `take`, `takeUntil`, `merge`, `debounce`, and `throttle`.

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
const stream = new Stream<string>();
stream.push("hello");
stream.push("world");
stream.complete();

for await (const item of stream) {
  console.log(item);
}
```

## API Overview (`Stream<T>`)

- **Constructor:** `new Stream<T>(queueOrSource?)` — defaults to a new `AsyncQueue<T>`, or accepts a `StreamSource<T>` generator function `(signal?: AbortSignal) => AsyncGenerator<T, void, void>`.
- **Producer controls** *(queue-backed streams)*:
  - `push(value: T): boolean` — enqueues a value (`false` if already closed).
  - `complete(): void` — producer-side completion; drains buffered values before ending consumers.
  - `error(err: unknown): void` — discards buffered values and terminates consumers with an `Error`.
  - `size` / `isClosed` — inspect buffered count and terminal state.
- **Consumption:**
  - `[Symbol.asyncIterator](): AsyncGenerator<T, void, void>`
  - `subscribe(onValue, onError?, onComplete?): () => void`
- **Operators:**
  - `map<R>(mapFn: (value: T) => R): Stream<R>`
  - `filter(predicate: (value: T) => boolean): Stream<T>`
  - `take(count: number): Stream<T>` — ends upstream consumption via `AbortController` after `count` items.
  - `takeUntil(predicate: (value: T) => boolean): Stream<T>` — yields while `predicate` returns `true` and ends via `AbortController` once `false`.
  - `merge(...others): Stream<T | U[number]>` — merges emissions from multiple `Stream`s in arrival order until all complete.
  - `debounce(delayMs: number): Stream<T>` — emits the latest value after `delayMs` of silence; flushes a pending value on completion and discards pending timers/items on cancel or error.
  - `throttle(delayMs: number): Stream<T>` — leading-edge throttle emitting immediately and ignoring values for `delayMs`.

## Project Structure

```text
src/
├── Stream.ts                      # Core Stream<T> class and operators
├── streamable.d.ts                # Streamable<T> push/pull contract
├── utils/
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
