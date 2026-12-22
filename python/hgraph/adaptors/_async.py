import threading

from hgraph import REMOVE_IF_EXISTS

__all__ = ("KeyedAsyncState",)


class KeyedAsyncState:
    """Generation-safe bridge from worker completions to a keyed push source.

    Everything is sent while the lock is held, so that a removal cannot
    overtake the reply it removes. The push queue must be unbounded: a sender
    that waited for the graph would block a graph thread calling ``cancel``.
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.sender = None
        self.pending = []
        self.last_generation = 0
        self.generations = {}
        self.published = set()
        self.active = True

    def attach(self, sender):
        with self.lock:
            if not self.active:
                return
            self.sender = sender
            pending, self.pending = self.pending, []
            for value in pending:
                sender(value)

    def _send(self, delta):
        if self.sender is None:
            self.pending.append(delta)
        else:
            self.sender(delta)

    def begin(self, key):
        with self.lock:
            # Never reused, so ``cancel`` can forget the key.
            self.last_generation += 1
            self.generations[key] = self.last_generation
            return self.last_generation

    def publish(self, key, generation, value):
        with self.lock:
            if not self.active or self.generations.get(key) != generation:
                return False
            self.published.add(key)
            self._send({key: value})
            return True

    def cancel(self, key):
        with self.lock:
            self.generations.pop(key, None)
            if key not in self.published:
                return False
            self.published.remove(key)
            self._send({key: REMOVE_IF_EXISTS})
            return True

    def close(self):
        with self.lock:
            self.active = False
            self.sender = None
            self.pending.clear()
            self.generations.clear()
            self.published.clear()
