"""Tracked calls keep the method's ``__name__`` whether a class or an instance is wrapped,
and are executed at the end of a ``with`` block, unless it raises. No server needed."""

import pytest
from pymongo import InsertOne, MongoClient, ReplaceOne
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
