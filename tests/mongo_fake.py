"""An in-memory stand-in for the async MongoDB driver, built on mongomock, for offline tests."""

import inspect

import mongomock

_databases: dict = {}


class FakeCursor:
    def __init__(self, cursor):
        self._cursor = cursor

    def sort(self, *args, **kwargs):
        self._cursor = self._cursor.sort(*args, **kwargs)
        return self

    def skip(self, n):
        self._cursor = self._cursor.skip(n)
        return self

    def limit(self, n):
        self._cursor = self._cursor.limit(n)
        return self

    async def to_list(self, length=None):
        docs = list(self._cursor)
        return docs if length is None else docs[:length]


class FakeCollection:
    def __init__(self, collection):
        self._collection = collection

    def find(self, *args, **kwargs):
        return FakeCursor(self._collection.find(*args, **kwargs))

    async def aggregate(self, pipeline, **kwargs):
        return FakeCursor(self._collection.aggregate(pipeline, **kwargs))

    def __getattr__(self, name):
        method = getattr(self._collection, name)

        async def call(*args, **kwargs):
            return method(*args, **kwargs)
        return call


class FakeDatabase:
    def __init__(self, database):
        self._database = database

    def __getitem__(self, name):
        return FakeCollection(self._database[name])

    async def command(self, *args, **kwargs):
        return {"ok": 1}


def fake_database(key: str) -> FakeDatabase:
    """The same key gives the same database, like reconnecting to a real server."""
    if key not in _databases:
        _databases[key] = FakeDatabase(mongomock.MongoClient()["AutoDesk"])
    return _databases[key]


def done(coro):
    """Runs a coroutine that never waits (all fake database calls finish at once) and returns its value."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    coro.close()
    raise RuntimeError("coroutine waited for something; use asyncio.run instead")


class SyncStore:
    """Lets tests call the async store like a normal object: store.item(1)."""

    def __init__(self, inner):
        self.inner = inner

    def __getattr__(self, name):
        attr = getattr(self.inner, name)
        if not callable(attr):
            return attr

        def call(*args, **kwargs):
            result = attr(*args, **kwargs)
            return done(result) if inspect.iscoroutine(result) else result
        return call
