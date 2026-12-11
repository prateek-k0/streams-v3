import { Queue } from "../../deprecated/Queue";

describe("Queue", () => {
  it("tracks size and isEmpty across enqueue, peek, dequeue, and clear", () => {
    const queue = new Queue<number>();

    expect(queue.size).toBe(0);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.peek()).toBeUndefined();
    expect(queue.dequeue()).toBeUndefined();

    queue.enqueue(10);
    queue.enqueue(20);
    queue.enqueue(30);

    expect(queue.size).toBe(3);
    expect(queue.isEmpty()).toBe(false);
    expect(queue.peek()).toBe(10);

    expect(queue.dequeue()).toBe(10);
    expect(queue.peek()).toBe(20);
    expect(queue.size).toBe(2);

    queue.clear();
    expect(queue.size).toBe(0);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.peek()).toBeUndefined();
    expect(queue.dequeue()).toBeUndefined();
  });

  it("supports non-destructive [Symbol.iterator] and destructive drain()", () => {
    const queue = new Queue<string>();
    queue.enqueue("a");
    queue.enqueue("b");
    queue.enqueue("c");

    expect([...queue]).toEqual(["a", "b", "c"]);
    expect(queue.size).toBe(3);

    expect([...queue.drain()]).toEqual(["a", "b", "c"]);
    expect(queue.size).toBe(0);
    expect(queue.isEmpty()).toBe(true);
  });
});
