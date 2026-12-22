"""Bounded buffer built from a lock and two condition variables."""
import threading
from collections import deque


class BoundedBuffer:
    def __init__(self, size):
        self.items, self.size = deque(), size
        lock = threading.Lock()
        self.not_full = threading.Condition(lock)
        self.not_empty = threading.Condition(lock)

    def put(self, item):
        with self.not_full:
            while len(self.items) == self.size:
                self.not_full.wait()
            self.items.append(item)
            self.not_empty.notify()

    def get(self):
        with self.not_empty:
            while not self.items:
                self.not_empty.wait()
            item = self.items.popleft()
            self.not_full.notify()
            return item


def run(producers=3, consumers=2, per_producer=100, size=5):
    buf, seen, slots = BoundedBuffer(size), [], threading.Semaphore(1)

    def produce(p):
        for i in range(per_producer):
            buf.put((p, i))

    def consume():
        while (item := buf.get()) is not None:
            with slots:
                seen.append(item)

    ps = [threading.Thread(target=produce, args=(p,)) for p in range(producers)]
    cs = [threading.Thread(target=consume) for _ in range(consumers)]
    for t in ps + cs:
        t.start()
    for t in ps:
        t.join()
    for _ in cs:
        buf.put(None)
    for t in cs:
        t.join()
    return seen


if __name__ == "__main__":
    out = run()
    print("consumed", len(out), "items,", len(set(out)), "unique")
