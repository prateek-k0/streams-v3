import { RemovableQueue } from "../../deprecated/RemovableQueue";

describe("RemovableQueue", () => {
  it("tracks size, isEmpty, enqueue, peek, dequeue, and [Symbol.iterator]", () => {
    const queue = new RemovableQueue<number>();

    expect(queue.size).toBe(0);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.peek()).toBeUndefined();
    expect(queue.dequeue()).toBeUndefined();

    queue.enqueue(1);
    queue.enqueue(2);
    queue.enqueue(3);

    expect(queue.size).toBe(3);
    expect(queue.peek()).toBe(1);
    expect([...queue]).toEqual([1, 2, 3]);
    expect(queue.dequeue()).toBe(1);
    expect([...queue]).toEqual([2, 3]);
  });

  it("removes front, middle, and rear nodes in O(1) and rejects stale or foreign handles", () => {
    const queue = new RemovableQueue<string>();
    const other = new RemovableQueue<string>();

    const n1 = queue.enqueue("a");
    const n2 = queue.enqueue("b");
    const n3 = queue.enqueue("c");
    const foreign = other.enqueue("x");

    expect(queue.remove(foreign)).toBe(false);
    expect(queue.remove(n2)).toBe(true);
    expect(queue.remove(n2)).toBe(false);
    expect([...queue]).toEqual(["a", "c"]);

    expect(queue.remove(n1)).toBe(true);
    expect([...queue]).toEqual(["c"]);

    expect(queue.remove(n3)).toBe(true);
    expect(queue.isEmpty()).toBe(true);
    expect(queue.size).toBe(0);
  });

  it("invalidates node handles on clear() and supports drain()", () => {
    const queue = new RemovableQueue<number>();
    const stale = queue.enqueue(10);
    queue.enqueue(20);

    queue.clear();
    expect(queue.isEmpty()).toBe(true);
    expect(queue.remove(stale)).toBe(false);

    queue.enqueue(30);
    queue.enqueue(40);
    expect([...queue.drain()]).toEqual([30, 40]);
    expect(queue.isEmpty()).toBe(true);
  });
});
