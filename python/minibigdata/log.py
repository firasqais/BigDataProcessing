"""A Kafka-like log in memory: topics, partitions, keys, consumer groups, offsets and replay.

    topic = Topic("taps", partitions=6)
    topic.produce(key="C00441", value={...})          # same key -> same partition -> kept in order
    group = ConsumerGroup(topic, "silver-job", members=["w1", "w2", "w3"])
    batch = group.poll("w1", max_records=500)          # each partition is read by one member only
    group.commit("w1")                                 # remember how far we got
    group.seek_to_beginning()                          # replay history: the basis of Kappa

What carries over to the real Kafka:
  * order is guaranteed only within a partition, so the key decides what stays in order;
  * a consumer group can have at most as many busy members as there are partitions;
  * records are retained after they're read, so any group can re-read them from any offset;
  * lag = latest offset - committed offset, per partition: how far behind a consumer is.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Record:
    partition: int
    offset: int
    key: Any
    value: Any


class Topic:
    def __init__(self, name: str, partitions: int = 3):
        self.name = name
        self.partitions: list[list[Record]] = [[] for _ in range(partitions)]

    def partition_for(self, key: Any) -> int:
        """Kafka's rule in spirit: hash the key, modulo the partition count. No key: round-robin."""
        if key is None:
            return sum(len(p) for p in self.partitions) % len(self.partitions)
        return int(hashlib.md5(str(key).encode()).hexdigest()[:8], 16) % len(self.partitions)

    def produce(self, key: Any, value: Any) -> Record:
        p = self.partition_for(key)
        record = Record(p, len(self.partitions[p]), key, value)
        self.partitions[p].append(record)
        return record

    def end_offsets(self) -> list[int]:
        return [len(p) for p in self.partitions]

    def __len__(self) -> int:
        return sum(len(p) for p in self.partitions)


class ConsumerGroup:
    def __init__(self, topic: Topic, group_id: str, members: list[str]):
        self.topic, self.group_id = topic, group_id
        self.committed = [0] * len(topic.partitions)       # next offset to read, per partition
        self.position = list(self.committed)
        self.rebalance(members)

    def rebalance(self, members: list[str]) -> None:
        """Range assignment: spread partitions over members. Extra members get nothing."""
        self.members = list(members)
        self.assignment: dict[str, list[int]] = {m: [] for m in members}
        for p in range(len(self.topic.partitions)):
            self.assignment[members[p % len(members)]].append(p)
        self.position = list(self.committed)                # uncommitted progress is lost on rebalance

    def poll(self, member: str, max_records: int = 500) -> list[Record]:
        out: list[Record] = []
        for p in self.assignment[member]:
            log = self.topic.partitions[p]
            take = log[self.position[p]: self.position[p] + max_records - len(out)]
            out.extend(take)
            self.position[p] += len(take)
            if len(out) >= max_records:
                break
        return out

    def commit(self, member: str) -> None:
        for p in self.assignment[member]:
            self.committed[p] = self.position[p]

    def seek_to_beginning(self) -> None:
        self.committed = [0] * len(self.topic.partitions)
        self.position = [0] * len(self.topic.partitions)

    def lag(self) -> list[int]:
        return [end - c for end, c in zip(self.topic.end_offsets(), self.committed)]
