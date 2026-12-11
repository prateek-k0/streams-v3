/** Internal doubly-linked list node stored inside {@link Queue}. */
class QueueNode<T> {
  data: T;
  prev: QueueNode<T> | null = null;
  next: QueueNode<T> | null = null;

  constructor(data: T) {
    this.data = data;
  }
}

/** O(1) FIFO queue backed by a doubly-linked list. */
export class Queue<T> {
  private _front: QueueNode<T> | null = null;
  private _rear: QueueNode<T> | null = null;
  private _length = 0;

  /** Number of items currently in the queue. */
  get size(): number {
    return this._length;
  }

  /** Returns true when the queue contains no items. */
  isEmpty(): boolean {
    return this._length === 0;
  }

  /** Appends an item to the rear of the queue in O(1). */
  enqueue(data: T): void {
    const node = new QueueNode(data);

    if (this._rear === null) {
      this._front = this._rear = node;
    } else {
      this._rear.next = node;
      node.prev = this._rear;
      this._rear = node;
    }

    this._length++;
  }

  /** Removes and returns the front item in O(1), or undefined if empty. */
  dequeue(): T | undefined {
    if (this._front === null) {
      return undefined;
    }

    const removed = this._front;
    this._front = removed.next;

    if (this._front === null) {
      this._rear = null;
    } else {
      this._front.prev = null;
    }

    removed.next = null;
    removed.prev = null;
    this._length--;

    return removed.data;
  }

  /** Returns the front item without removing it, or undefined if empty. */
  peek(): T | undefined {
    return this._front ? this._front.data : undefined;
  }

  /** Discards all queued items in O(1). */
  clear(): void {
    this._front = null;
    this._rear = null;
    this._length = 0;
  }

  /** Destructively yields and removes all items in FIFO order. */
  *drain(): Generator<T, void, void> {
    while (this._length > 0) {
      yield this.dequeue() as T;
    }
  }

  /** Non-destructive FIFO iteration. */
  *[Symbol.iterator](): Generator<T, void, void> {
    let current = this._front;
    while (current !== null) {
      yield current.data;
      current = current.next;
    }
  }
}
