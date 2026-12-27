import asyncio
import json
from types import SimpleNamespace

import pytest

from meilisync import main
from meilisync.enums import EventType
from meilisync.event import EventCollection, has_synced_change
from meilisync.meili import Meili
from meilisync.plugin import Plugin
from meilisync.progress.file import File
from meilisync.schemas import Event, ProgressEvent
from meilisync.settings import Sync

SYNC = Sync(table="items", pk="id", fields={"id": None, "name": "title"})


def create(pk, position=None):
    return event(EventType.create, position, id=pk, name=f"new {pk}", hidden=1)


def update(pk, position=None):
    return event(EventType.update, position, id=pk, name=f"changed {pk}")


def noop(pk, position=None):
    return event(EventType.update, position, id=pk, hidden=2)


def event(event_type, position=None, **data):
    return Event(type=event_type, table="items", data=data, progress={"position": position})


class FakeClient:
    """Records each request as (method, payload) and ends its task with the next outcome."""

    def __init__(self, outcomes=()):
        self.requests = []
        self.outcomes = list(outcomes)
        self.during_request = None

    def index(self, _):
        return SimpleNamespace(
            add_documents=lambda docs, primary_key: self.send("POST", docs),
            update_documents=lambda docs, primary_key: self.send("PUT", docs),
            delete_documents=lambda ids: self.send("DELETE", ids),
        )

    async def send(self, method, payload):
        self.requests.append((method, payload))
        if self.during_request:
            self.during_request()
        outcome = self.outcomes.pop(0) if self.outcomes else "succeeded"
        if isinstance(outcome, Exception):
            raise outcome
        return SimpleNamespace(task_uid=outcome)

    async def wait_for_task(self, task_id, **_):
        return SimpleNamespace(status=task_id, error=None)


def make_meili(client, plugins=None):
    meili = Meili("http://localhost:7700", "", plugins=plugins)
    meili.client = client
    return meili


def documents(*pks):
    return [{"id": pk, "title": f"new {pk}"} for pk in pks]


@pytest.mark.parametrize(
    ("fields", "candidate", "expected"),
    [
        (SYNC.fields, noop(1), False),
        (SYNC.fields, update(1), True),
        (SYNC.fields, event(EventType.update, id=1, name=None), True),
        (SYNC.fields, event(EventType.update, id=1, **{"name.first": "a"}), True),
        (SYNC.fields, event(EventType.delete, id=1), True),
        (None, noop(1), True),
    ],
)
def test_only_updates_without_a_synced_field_are_skipped(fields, candidate, expected):
    sync = Sync(table="items", pk="id", fields=fields)

    assert has_synced_change(sync, candidate) is expected


async def test_inserts_and_updates_share_one_request_in_event_order():
    client = FakeClient()

    await make_meili(client).send_events([(SYNC, e) for e in (create(1), update(1), create(2))])

    assert client.requests == [
        (
            "PUT",
            [
                {"id": 1, "title": "new 1"},
                {"id": 1, "title": "changed 1"},
                {"id": 2, "title": "new 2"},
            ],
        )
    ]


async def test_replace_and_delete_keep_their_place_between_other_events():
    client = FakeClient()
    replace = event(EventType.overwrite, id=1, name="replaced")
    delete = event(EventType.delete, id=1)

    await make_meili(client).send_events(
        [(SYNC, e) for e in (create(1), replace, delete, create(1), update(2))]
    )

    assert client.requests == [
        ("PUT", documents(1)),
        ("POST", [{"id": 1, "title": "replaced"}]),
        ("DELETE", ["1"]),
        ("PUT", [*documents(1), {"id": 2, "title": "changed 2"}]),
    ]


async def test_other_indexes_do_not_split_a_request():
    client = FakeClient()
    other = Sync(table="users", pk="id")

    await make_meili(client).send_events(
        [(SYNC, create(1)), (other, event(EventType.delete, id=9)), (SYNC, create(2))]
    )

    assert client.requests == [("PUT", documents(1, 2)), ("DELETE", ["9"])]


async def test_position_does_not_cover_events_that_arrive_during_a_flush(tmp_path):
    progress = File(path=str(tmp_path / "progress.json"))
    collection = EventCollection()
    collection.add_event(SYNC, create(1))
    collection.progress = {"position": 1}
    client = FakeClient()

    def arrive():
        client.during_request = None
        collection.add_event(SYNC, create(2))
        collection.progress = {"position": 2}

    client.during_request = arrive

    await main.flush(collection, make_meili(client), progress)
    assert await progress.get() == {"position": 1}

    await main.flush(collection, make_meili(client), progress)
    assert await progress.get() == {"position": 2}
    assert client.requests == [("PUT", documents(1)), ("PUT", documents(2))]


@pytest.mark.parametrize("outcome", [ConnectionError("refused"), "failed", "canceled"])
async def test_failed_flush_is_sent_again_before_newer_events(tmp_path, outcome):
    progress = File(path=str(tmp_path / "progress.json"))
    collection = EventCollection()
    collection.add_event(SYNC, create(1))
    collection.progress = {"position": 1}
    client = FakeClient(outcomes=[outcome])
    meili = make_meili(client)

    def arrive():
        client.during_request = None
        collection.add_event(SYNC, create(2))
        collection.progress = {"position": 2}

    client.during_request = arrive

    with pytest.raises(Exception):  # noqa: B017
        await main.flush(collection, meili, progress)
    assert await progress.get() is None

    await main.flush(collection, meili, progress)

    assert client.requests[1:] == [("PUT", documents(1, 2))]
    assert await progress.get() == {"position": 2}


class SourceClosed(Exception):
    pass


def run_start(path, script, client, plugins=None, **meili_settings):
    """Run `start` on scripted events; a callable in the script runs when it is reached.

    Returns the position on disk each time the source was asked for the next event.
    """
    saved = []

    async def source():
        for step in script:
            if callable(step):
                await step()
            else:
                yield step
                saved.append(json.loads(path.read_text())["position"] if path.exists() else None)
        raise SourceClosed

    settings = SimpleNamespace(
        meilisearch=SimpleNamespace(
            **{"insert_size": None, "insert_interval": None, **meili_settings}
        ),
        sync=[SYNC],
        source=SimpleNamespace(type="mongo"),
        debug=False,
        get_sync=lambda table: SYNC if table == SYNC.table else None,
    )
    context = SimpleNamespace(
        obj={
            "current_progress": None,
            "source": source(),
            "meili": make_meili(client, plugins),
            "settings": settings,
            "progress": File(path=str(path)),
        }
    )
    with pytest.raises(SourceClosed):
        main.start(context)
    return saved


def test_skipped_updates_move_the_position_only_when_nothing_is_queued(tmp_path):
    client = FakeClient()

    saved = run_start(
        tmp_path / "progress.json",
        [noop(1, 1), create(2, 2), noop(2, 3), create(3, 4), noop(3, 5)],
        client,
        insert_size=2,
    )

    assert saved == [1, 1, 1, 4, 5]
    assert client.requests == [("PUT", documents(2, 3))]


def test_timer_saves_the_position_of_skipped_updates_without_sending(tmp_path):
    path = tmp_path / "progress.json"
    client = FakeClient()

    async def wait_for_timer():
        async with asyncio.timeout(5):
            while not path.exists():
                await asyncio.sleep(0.01)

    run_start(path, [noop(1, 1), noop(2, 2), wait_for_timer], client, insert_interval=0.01)

    assert json.loads(path.read_text()) == {"position": 2}
    assert client.requests == []


def test_start_position_of_a_source_is_saved_before_the_first_flush(tmp_path):
    saved = run_start(
        tmp_path / "progress.json",
        [ProgressEvent(progress={"position": 1}), create(1, 2)],
        FakeClient(),
        insert_interval=60,
    )

    assert saved == [1, 1]


def test_reader_retries_a_failed_flush_before_reading_on(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "FLUSH_RETRY_DELAY", 0)
    client = FakeClient(outcomes=["succeeded", "failed", ConnectionError("refused")])

    saved = run_start(
        tmp_path / "progress.json", [create(1, 1), create(2, 2), create(3, 3)], client
    )

    assert saved == [1, 2, 3]
    assert [request[1] for request in client.requests] == [
        documents(1),
        documents(2),
        documents(2),
        documents(2),
        documents(3),
    ]


def test_update_is_kept_when_a_plugin_derives_a_synced_field(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "FLUSH_RETRY_DELAY", 0)

    class NamePlugin(Plugin):
        async def pre_event(self, event):
            event.data["name"] = f"derived {event.data.pop('hidden')}"
            return event

    client = FakeClient(outcomes=["failed"])

    run_start(tmp_path / "progress.json", [noop(1, 1)], client, plugins=[NamePlugin()])

    assert client.requests == [("PUT", [{"id": 1, "title": "derived 2"}])] * 2
