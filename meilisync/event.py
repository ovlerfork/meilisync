from meilisync.enums import EventType
from meilisync.schemas import Event
from meilisync.settings import Sync


def has_synced_change(sync: Sync, event: Event) -> bool:
    """Whether the event can change the index: an update that touches no synced field cannot."""
    if event.type != EventType.update or not sync.fields:
        return True
    # MongoDB reports a change inside a nested field under its dotted path.
    return any(
        key != sync.pk and (key in sync.fields or key.split(".")[0] in sync.fields)
        for key in event.data
    )


class EventCollection:
    def __init__(self):
        self._events = {}
        self._ordered_events = []
        # Source position after the last event read, whether that event was queued or skipped.
        self.progress = None

    def add_event(self, sync: Sync, event: Event):
        pk = event.data[sync.pk]
        self._events.setdefault(sync, {})
        self._events[sync].setdefault(pk, [])
        self._events[sync][pk].append(event)
        self._ordered_events.append((sync, event))

    @property
    def size(self):
        return len(self._ordered_events)

    @property
    def pop_ordered_events(self):
        events = self._ordered_events
        self._events = {}
        self._ordered_events = []
        return events

    def requeue(self, events: list[tuple[Sync, Event]]):
        """Put popped events back in front of the ones that arrived since."""
        self._ordered_events[:0] = events
