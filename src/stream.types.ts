import { BroadcastQueue } from "./utils/BroadcastQueue";

export type StreamSource<T> = (signal?: AbortSignal) => AsyncGenerator<T, void, void>;

export interface EventListenerOptionsLike {
  capture?: boolean;
}

export interface AddEventListenerOptionsLike extends EventListenerOptionsLike {
  once?: boolean;
  passive?: boolean;
  signal?: AbortSignal;
}

/** Browser-compatible EventTarget contract (`window`, `document`, `HTMLElement`, `EventTarget`). */
export interface EventTargetLike {
  addEventListener(
    type: string,
    listener: (event: any) => void,
    options?: boolean | AddEventListenerOptionsLike
  ): void;
  removeEventListener(
    type: string,
    listener: (event: any) => void,
    options?: boolean | EventListenerOptionsLike
  ): void;
}

/** Hooks returned by a `withBufferedPump` operator setup callback. */
export interface BufferedPumpHooks<T> {
  onValue: (value: T) => void;
  onComplete?: () => void;
  onReset: () => void;
}

export type BufferedPumpSetup<T, R = T> = (
  outputQueue: BroadcastQueue<R>,
  signal: AbortSignal
) => BufferedPumpHooks<T>;

/** Ref-counted state backing `createSharedBroadcast`. */
export interface SharedBroadcastState<T> {
  queue: BroadcastQueue<T>;
  teardown: () => void;
  activeSubscribers: number;
}

/** Union value type produced by `Stream.merge`. */
export type MergedStreamValue<T, U extends readonly unknown[]> = T | U[number];

/** Settled next-item wrapper used by `Stream.merge`'s `Promise.race` loop. */
export type MergeRaceEntry<T> =
  | { index: number; failed: false; result: IteratorResult<T, void> }
  | { index: number; failed: true; error: unknown };

/** Ref-counted connection state backing `Stream.share`. */
export interface SharedConnection<T> {
  broadcast: BroadcastQueue<T>;
  controller: AbortController;
  activeSubscribers: number;
}
