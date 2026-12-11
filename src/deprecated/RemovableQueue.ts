/** Doubly-linked list node stored inside {@link RemovableQueue}. */
export class QueueNode<T> {
  data: T;
  prev: QueueNode<T> | null = null;
  next: QueueNode<T> | null = null;

  /** @internal Guards against double-removal or post-clear stale handles. */
  _owner: RemovableQueue<T> | null = null;
  /** @internal */
  _version = 0;

  constructor(data: T) {
    this.data = data;
  }
}

/** O(1) FIFO doubly-linked list queue supporting O(1) arbitrary node removal. */
export class RemovableQueue<T> {
  private _front: QueueNode<T> | null = null;
  private _rear: QueueNode<T> | null = null;
  private _length = 0;
  private _version = 0;

  /** Number of items currently in the queue. */
  get size(): number {
    return this._length;
  }

  /** Returns true when the queue contains no items. */
  isEmpty(): boolean {
    return this._length === 0;
  }

  /** Appends an item to the rear in O(1) and returns its node handle for O(1) removal. */
  enqueue(data: T): QueueNode<T> {
    const node = new QueueNode(data);
    node._owner = this;
    node._version = this._version;

    if (this._rear === null) {
      this._front = this._rear = node;
    } else {
      this._rear.next = node;
      node.prev = this._rear;
      this._rear = node;
    }

    this._length++;
    return node;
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
    removed._owner = null;
    this._length--;

    return removed.data;
  }

  /** Returns the front item without removing it, or undefined if empty. */
  peek(): T | undefined {
    return this._front ? this._front.data : undefined;
  }

  /** Unlinks an arbitrary node in O(1). Safe/idempotent if already removed or cleared. */
  remove(node: QueueNode<T>): boolean {
    if (node._owner !== this || node._version !== this._version) {
      return false;
    }

    if (node.prev !== null) {
      node.prev.next = node.next;
    } else {
      this._front = node.next;
    }

    if (node.next !== null) {
      node.next.prev = node.prev;
    } else {
      this._rear = node.prev;
    }

    node.prev = null;
    node.next = null;
    node._owner = null;
    this._length--;
    return true;
  }

  /** Discards all queued items in O(1) and invalidates existing node handles. */
  clear(): void {
    this._front = null;
    this._rear = null;
    this._length = 0;
    this._version++;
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
