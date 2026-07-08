"""LRU recency tracking via a hand-rolled doubly linked list + dict.

Deliberately NOT collections.OrderedDict or functools.lru_cache: the point
of this module is to own the mechanism. (OrderedDict uses the same idea
internally — this is that idea, spelled out.)

The two structures split the work:
- dict: key -> node, gives O(1) *lookup* of any key's node.
- doubly linked list: keeps nodes in recency order, gives O(1) *reordering*
  (unlink + relink at head) because each node carries its own prev/next
  pointers — no shifting, no scanning.
Neither structure alone can do both in O(1); together they can.
"""


class _Node:
    # __slots__ kills the per-instance __dict__; with potentially thousands
    # of nodes, that's a real memory win and slightly faster attribute access.
    __slots__ = ("key", "prev", "next")

    def __init__(self, key=None):
        self.key = key
        self.prev = None
        self.next = None


class LRUTracker:
    """Tracks key recency. Head side = most recent, tail side = least."""

    def __init__(self, capacity):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.capacity = capacity
        self._nodes = {}  # key -> _Node
        # Sentinel head/tail nodes that never hold real keys. They exist so
        # every real node ALWAYS has a non-None prev and next — insert and
        # unlink never need to special-case "am I the first/last/only
        # element?", which is exactly where hand-written linked lists
        # usually grow bugs.
        self._head = _Node()
        self._tail = _Node()
        self._head.next = self._tail
        self._tail.prev = self._head

    def _unlink(self, node):
        # Splice the node out. Safe unconditionally thanks to sentinels:
        # prev and next are never None.
        node.prev.next = node.next
        node.next.prev = node.prev

    def _link_front(self, node):
        # Insert right after the head sentinel = most-recently-used slot.
        node.prev = self._head
        node.next = self._head.next
        self._head.next.prev = node
        self._head.next = node

    def touch(self, key):
        """Mark `key` most-recently-used. O(1): dict lookup, then pointer
        surgery — no traversal ever happens."""
        node = self._nodes.get(key)
        if node is None:
            node = _Node(key)
            self._nodes[key] = node
        else:
            self._unlink(node)
        self._link_front(node)

    def evict_if_needed(self):
        """If over capacity, remove and return the LRU key, else None.

        Returns the key (rather than evicting silently) because the store
        owns the actual data — the tracker only decides *who* goes; the
        store must delete the value and WAL-log the eviction.
        """
        if len(self._nodes) <= self.capacity:
            return None
        lru = self._tail.prev  # real LRU node; sentinels guarantee it exists
        self._unlink(lru)
        del self._nodes[lru.key]
        return lru.key

    def remove(self, key):
        """Forget a key that was deleted directly (not evicted)."""
        node = self._nodes.pop(key, None)
        if node is not None:
            self._unlink(node)

    def __len__(self):
        return len(self._nodes)
