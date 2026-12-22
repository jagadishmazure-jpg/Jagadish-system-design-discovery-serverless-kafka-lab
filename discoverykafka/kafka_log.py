"""A Kafka-style log: partitions, offsets, replay, replication.

Producers append by key; the key chooses the partition, so one key
stays in order. Consumers remember offsets and can rewind. Many
consumer groups each read everything - unlike a queue, which deletes
a message after one worker takes it. Each partition is replicated;
losing one broker loses nothing acknowledged.
"""
import hashlib


class Broker:
    def __init__(self, name):
        self.name = name
        self.alive = True


class Topic:
    def __init__(self, name, partitions=3, replication=2, brokers=None):
        self.name = name
        self.partitions = partitions
        self.replication = replication
        self.brokers = brokers or [Broker(f"broker-{i}") for i in range(3)]
        self._log = [[] for _ in range(partitions)]  # partition -> [(key, value)]
        # Replica placement: partition p lives on brokers p, p+1, ... (mod n)
        self._replicas = {
            p: [self.brokers[(p + r) % len(self.brokers)].name
                for r in range(min(replication, len(self.brokers)))]
            for p in range(partitions)
        }
        self._offsets = {}  # (group, partition) -> next offset to read

    def partition_for(self, key):
        digest = hashlib.sha256(key.encode()).hexdigest()
        return int(digest[:8], 16) % self.partitions

    def produce(self, key, value):
        p = self.partition_for(key)
        self._log[p].append((key, value))
        return {"partition": p, "offset": len(self._log[p]) - 1}

    def read(self, group, partition, max_messages=100):
        start = self._offsets.get((group, partition), 0)
        batch = self._log[partition][start:start + max_messages]
        self._offsets[(group, partition)] = start + len(batch)
        return [{"offset": start + i, "key": k, "value": v}
                for i, (k, v) in enumerate(batch)]

    def read_all(self, group):
        out = []
        for p in range(self.partitions):
            out.extend(self.read(group, p))
        return out

    def rewind(self, group, partition, offset=0):
        """Replay: move a group's offset back and re-read history."""
        self._offsets[(group, partition)] = offset

    def committed_offset(self, group, partition):
        return self._offsets.get((group, partition), 0)

    def kill_broker(self, name):
        for b in self.brokers:
            if b.name == name:
                b.alive = False

    def available_partitions(self):
        """A partition is available while at least one replica lives."""
        alive = {b.name for b in self.brokers if b.alive}
        return [p for p in range(self.partitions)
                if any(r in alive for r in self._replicas[p])]

    def total_messages(self):
        return sum(len(part) for part in self._log)


class SimpleQueue:
    """Contrast: a queue deletes after delivery to one worker."""

    def __init__(self):
        self._items = []

    def put(self, item):
        self._items.append(item)

    def take(self):
        return self._items.pop(0) if self._items else None

    def __len__(self):
        return len(self._items)
