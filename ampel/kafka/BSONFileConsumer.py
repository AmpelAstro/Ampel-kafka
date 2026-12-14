from collections.abc import Iterable

import bson

from ampel.queue.AbsConsumer import AbsConsumer
from ampel.t2.T2QueueWorker import QueueItem


class BSONFileConsumer(AbsConsumer[QueueItem]):
    """
    Mock consumer that reads a single BSON-encoded message from a file and
    returns it once, then returns None on subsequent calls to consume().
    """

    path: str

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._consumed = 0

    def consume(self) -> QueueItem | None:
        if self._consumed:
            return None
        with open(self.path, "rb") as f:
            item: QueueItem = bson.decode(f.read())  # type: ignore[assignment]
            self.stop.set()  # signal that we are done
        self._consumed += 1
        return item

    def acknowledge(self, messages: Iterable[QueueItem]) -> None:  # noqa: ARG002
        return None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return None
