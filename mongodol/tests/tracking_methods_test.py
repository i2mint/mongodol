"""Tracked calls keep the method's ``__name__`` whether a class or an instance is wrapped,
and are executed at the end of a ``with`` block, unless it raises. No server needed."""

import pytest
from pymongo import DeleteOne, InsertOne, MongoClient, ReplaceOne
from pymongo.errors import InvalidOperation
from pymongo.results import BulkWriteResult

from mongodol.base import MongoCollectionPersister
from mongodol.tracking_methods import (
    track_calls_without_executing,
    track_method_calls,
    with_bulk_writes,
)


def test_class_wrapping_records_a_named_function():
    @track_method_calls(tracked_methods="__getitem__")
    class D(dict):
        pass

    d = D(a=1)
    assert d["a"] == 1
    func, args, kwargs = d._tracks[0]
    assert func.__name__ == "__getitem__" and args == ("a",)


def test_instance_wrapping_records_a_named_function_that_still_runs():
    d = track_method_calls(dict(a=1), tracked_methods="__getitem__")
    assert d["a"] == 1
    func, args, kwargs = d._tracks[0]
    assert func.__name__ == "__getitem__"
    assert func(d, *args, **kwargs) == 1


def _write_tracker(**kwargs):
    return track_method_calls(
        dict(**kwargs),
        tracked_methods="__setitem__",
        calls_tracker=track_calls_without_executing,
    )


def test_a_block_executes_its_calls_at_the_end():
    d = _write_tracker(a=1)
    with d:
        d["a"] = 2
        assert d["a"] == 1
    assert d["a"] == 2 and d._tracks == []


def test_a_block_that_raises_drops_its_calls_and_lets_the_error_through():
    d = _write_tracker(a=1)
    with pytest.raises(ZeroDivisionError):
        with d:
            d["a"] = 2
            1 / 0
    assert d["a"] == 1 and d._tracks == []


class _BulkCollection:
    """Records the bulk writes sent to it, and refuses an empty one, as pymongo does."""

    def __init__(self):
        self.sent = []

    def bulk_write(self, requests):
        if not requests:
            raise InvalidOperation("No operations to execute")
        self.sent.append(requests)
        return BulkWriteResult({"nInserted": len(requests)}, acknowledged=True)


@pytest.fixture
def bulk_store():
    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    BulkStore = with_bulk_writes(
        MongoCollectionPersister,
        tracked_methods={"__setitem__", "append", "extend"},
    )
    s = BulkStore(unconnected)
    s.mgc = _BulkCollection()
    return s


def test_bulk_writes_are_sent_once_at_the_end_of_the_block(bulk_store):
    with bulk_store as s:
        s[{"_id": 1}] = {"x": 1}
        s.append({"_id": 2, "x": 2})
        assert s.mgc.sent == []
    (requests,) = bulk_store.mgc.sent
    assert [type(r) for r in requests] == [ReplaceOne, InsertOne]


def test_a_bulk_writes_block_that_raises_sends_nothing(bulk_store):
    with pytest.raises(ZeroDivisionError):
        with bulk_store as s:
            s[{"_id": 1}] = {"x": 1}
            1 / 0
    with bulk_store:
        pass
    assert bulk_store.mgc.sent == []


def test_a_bulk_writes_block_without_writes_sends_nothing(bulk_store):
    with bulk_store:
        pass
    with bulk_store as s:
        s.extend([])
    assert bulk_store.flush() is None and bulk_store.commit() is None
    assert bulk_store.mgc.sent == []


def test_an_error_of_the_bulk_write_itself_is_raised(bulk_store):
    def refuse(requests):
        raise InvalidOperation("refused")

    bulk_store.mgc.bulk_write = refuse
    with pytest.raises(InvalidOperation, match="refused"):
        with bulk_store as s:
            s[{"_id": 1}] = {"x": 1}


# --------------------------------------------------------------------------------
# Which documents the requests name

_WRITES = {"__setitem__", "__delitem__"}


def _persister(cls=MongoCollectionPersister, **kwargs):
    s = cls(MongoClient("mongodb://localhost:1", connect=False)["db"]["c"], **kwargs)
    s.mgc = _BulkCollection()
    return s


def test_a_wrapped_instance_and_a_wrapped_class_send_the_same_requests():
    instance = with_bulk_writes(_persister(filter={"t": "a"}), tracked_methods=_WRITES)
    cls = with_bulk_writes(MongoCollectionPersister, tracked_methods=_WRITES)
    for s in (instance, _persister(cls, filter={"t": "a"})):
        with s:
            s[{"_id": 1}] = {"x": 1}
            del s[{"_id": 2}]
        assert s.mgc.sent == [
            [
                ReplaceOne(
                    {"$and": [{"t": "a"}, {"_id": 1}]},
                    {"t": "a", "_id": 1, "x": 1},
                    upsert=True,
                ),
                DeleteOne({"$and": [{"t": "a"}, {"_id": 2}]}),
            ]
        ]


def test_a_store_may_name_the_arguments_of_its_writes_as_it_likes():
    class Store(MongoCollectionPersister):
        def __setitem__(self, key, doc):
            """Not run: the calls are recorded."""

        def __delitem__(self, key):
            """Not run either."""

        def append(self, doc):
            """Nor this."""

        def extend(self, docs):
            """Nor this."""

    s = _persister(with_bulk_writes(Store, tracked_methods={*_WRITES, "append", "extend"}))
    with s:
        s[{"_id": 1}] = {"x": 1}
        del s[{"_id": 2}]
        s.append({"_id": 3})
        s.extend([{"_id": 4}])
    assert s.mgc.sent == [
        [
            ReplaceOne({"$and": [{}, {"_id": 1}]}, {"_id": 1, "x": 1}, upsert=True),
            DeleteOne({"$and": [{}, {"_id": 2}]}),
            InsertOne({"_id": 3}),
            InsertOne({"_id": 4}),
        ]
    ]


@pytest.mark.parametrize(
    "write, error",
    [
        (lambda s: s.__delitem__(), TypeError),
        (lambda s: s.__setitem__({"_id": 1}), TypeError),
        (lambda s: s.append(), TypeError),
        (lambda s: s.append(doc={"x": 1}), TypeError),
        (lambda s: s.__delitem__({}), KeyError),  # as without bulk writes
        (lambda s: s.persist_data({"_id": 1}), TypeError),  # not a bulk write
    ],
)
def test_a_call_that_does_not_say_what_to_write_is_refused(write, error):
    tracked = {*_WRITES, "append", "persist_data"}
    s = _persister(with_bulk_writes(MongoCollectionPersister, tracked_methods=tracked))
    with pytest.raises(error):
        with s:
            s[{"_id": 0}] = {"x": 0}
            write(s)
    assert s.mgc.sent == [] and s._tracks == []


# --------------------------------------------------------------------------------
# After a flush that failed


@pytest.fixture
def failing_once(bulk_store):
    """A bulk store whose first bulk write fails after it was sent."""
    send = bulk_store.mgc.bulk_write

    def fail(requests):
        bulk_store.mgc.bulk_write = send
        send(requests)
        raise InvalidOperation("refused")

    bulk_store.mgc.bulk_write = fail
    return bulk_store


def test_the_block_after_a_failed_one_sends_only_its_own_calls(failing_once):
    s = failing_once
    with pytest.raises(InvalidOperation, match="refused"):
        with s:
            s.append({"x": 1})
    with s:
        pass
    assert s.mgc.sent == [[InsertOne({"x": 1})]]
    with s:
        s.append({"x": 2})
    assert s.mgc.sent[1:] == [[InsertOne({"x": 2})]]


def test_a_failed_manual_flush_keeps_its_calls_for_a_retry(failing_once):
    s = failing_once
    s.append({"x": 1})
    with pytest.raises(InvalidOperation, match="refused"):
        s.flush()
    s.flush()
    assert s.mgc.sent == [[InsertOne({"x": 1})]] * 2
    assert s._tracks == []


def test_a_block_whose_calls_fail_does_not_repeat_them():
    done = []

    @track_method_calls(
        tracked_methods="do", calls_tracker=track_calls_without_executing
    )
    class Doer:
        def do(self, x):
            done.append(1 / x)

    d = Doer()
    with pytest.raises(ZeroDivisionError):
        with d:
            d.do(1)
            d.do(0)
    with d:
        pass
    assert done == [1.0] and d._tracks == []
