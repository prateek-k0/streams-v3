export interface Streamable<T> {
  subscribe: (
    onValue: (value: T) => void,
    onError?: (error: Error) => void,
    onComplete?: () => void
  ) => () => void; // returns an "unsubscribe" caller

  // yieldtype = T, nothing returned from the generator, no arg passed to next()
  [Symbol.asyncIterator]: () => AsyncGenerator<T, void, void>;
}