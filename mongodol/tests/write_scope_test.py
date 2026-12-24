"""Writes stay within a store's scope filter; write/delete keys can't carry operators.

These tests use a recording stand-in for the pymongo collection, so they need no
server (conftest lists this module as MongoDB-free, so it runs everywhere).
"""

import re

import pytest
from bson.regex import Regex
from pymongo import MongoClient
from pymongo.results import (
    BulkWriteResult,
    DeleteResult,
    InsertManyResult,
    InsertOneResult,
    UpdateResult,
)

from mongodol.base import MongoCollectionPersister, operator_field_names
from mongodol.stores import (
    MongoCollectionFirstDocPersister,
    MongoCollectionMultipleDocsPersister,
    MongoCollectionUniqueDocPersister,
)
from mongodol.trans import normalize_result


class _RecordingCollection:
    """Records every call made to it; no server involved."""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        def method(*args, **kwargs):
            self.calls.append((name, args, kwargs))

        return method


def _store(cls=MongoCollectionPersister, **kwargs):
    # A real (never connected) collection to construct with, then swap in the recorder.
    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    s = cls(unconnected, **kwargs)
    mgc = _RecordingCollection()
    # dol-wrapped classes (e.g. via wrap_kvs) hold the persister in ``.store``
    getattr(s, "store", s).mgc = mgc
    return s, mgc


def test_operator_field_names():
    assert operator_field_names({"a": {"$ne": 1}}) == ["$ne"]
    assert operator_field_names({"$or": [{"a": 1}, {"b": {"$gt": 2}}]}) == [
        "$or",
        "$gt",
    ]
    assert operator_field_names({"a": [1, {"b": 2}]}) == []


@pytest.mark.parametrize(
    "bad_key",
    [
        {"_id": {"$ne": None}},
        {"$or": [{"_id": 1}, {"_id": 2}]},
        {"_id": re.compile(".*")},
        {"name": Regex("")},
    ],
)
def test_write_and_delete_refuse_operator_keys(bad_key):
    s, mgc = _store(filter={"tenant": "a"})
    with pytest.raises(ValueError, match="query operators"):
        s[bad_key] = {"x": 1}
    with pytest.raises(ValueError, match="query operators"):
        del s[bad_key]
    assert mgc.calls == []


@pytest.mark.parametrize("bad_key", [{"_id": {"$exists": True}}, {"g": re.compile("")}])
def test_multiple_docs_setitem_refuses_operator_keys_before_delete_many(bad_key):
    s, mgc = _store(MongoCollectionMultipleDocsPersister, filter={"tenant": "a"})
    with pytest.raises(ValueError, match="query operators"):
        s[bad_key] = [{"x": 1}]
    assert mgc.calls == []


def test_multiple_docs_setitem_validates_values_before_delete_many():
    s, mgc = _store(MongoCollectionMultipleDocsPersister, filter={"tenant": "a"})
    with pytest.raises(ValueError, match="contradicts"):
        s[{"g": 1}] = [{"x": 1}, {"x": 2, "tenant": "b"}]
    assert mgc.calls == []
    s[{"g": 1}] = [{"x": 1}]
    assert [name for name, *_ in mgc.calls] == ["delete_many", "insert_many"]


def test_class_attribute_opt_in():
    class Permissive(MongoCollectionPersister):
        allow_operators_in_write_keys = True

    s, mgc = _store(Permissive)
    del s[{"_id": {"$ne": None}}]
    assert [name for name, *_ in mgc.calls] == ["delete_one"]


def test_operator_keys_allowed_with_explicit_opt_in():
    s, mgc = _store(filter={"tenant": "a"}, allow_operators_in_write_keys=True)
    del s[{"_id": {"$ne": None}}]
    assert [name for name, *_ in mgc.calls] == ["delete_one"]


@pytest.mark.parametrize(
    "k, v",
    [({"_id": 1, "tenant": "b"}, {"x": 1}), ({"_id": 1}, {"x": 1, "tenant": "b"})],
)
def test_contradicting_scope_field_is_refused(k, v):
    s, mgc = _store(filter={"tenant": "a"})
    with pytest.raises(ValueError, match="contradicts"):
        s[k] = v
    with pytest.raises(ValueError, match="contradicts"):
        s.append(dict(k, **v))
    assert mgc.calls == []


def test_consistent_writes_unchanged():
    s, mgc = _store(filter={"tenant": "a"})
    s[{"_id": 1, "tenant": "a"}] = {"x": 1}
    s[{"_id": 2}] = {"x": 2}
    (name, _, kwargs), (_, _, kwargs2) = mgc.calls
    assert name == "replace_one"
    assert kwargs["replacement"] == {"tenant": "a", "_id": 1, "x": 1}
    assert kwargs["filter"] == {"$and": [{"tenant": "a"}, {"_id": 1, "tenant": "a"}]}
    assert kwargs2["replacement"] == {"tenant": "a", "_id": 2, "x": 2}


def test_on_write_filter_is_the_write_scope():
    s, mgc = _store(filter={"tenant": {"$in": ["a", "b"]}}, on_write_filter={"tenant": "a"})
    s.append({"x": 1})
    assert mgc.calls[0][1][0] == {"tenant": "a", "x": 1}
    with pytest.raises(ValueError, match="contradicts"):
        s.append({"x": 1, "tenant": "b"})


@pytest.mark.parametrize(
    "scope, v",
    [
        ({"active": True}, {"active": 1}),  # equal in Python, not in MongoDB
        ({"m": {"a": 1, "b": 2}}, {"m": {"b": 2, "a": 1}}),  # field order matters
    ],
)
def test_contradiction_uses_mongodb_equality(scope, v):
    s, mgc = _store(filter=scope)
    with pytest.raises(ValueError, match="contradicts"):
        s.append(v)
    assert mgc.calls == []


def test_operator_scope_writes():
    s, mgc = _store(filter={"tenant": {"$in": ["a", "b"]}})
    s[{"_id": 1, "tenant": "a"}] = {"x": 1}  # inside the scope: allowed, as before
    assert mgc.calls[0][2]["replacement"]["tenant"] == "a"
    with pytest.raises(ValueError, match="contradicts"):
        s[{"_id": 2, "tenant": "c"}] = {"x": 1}


def test_dotted_scope_fields_refuse_writes():
    s, mgc = _store(filter={"org.id": "a"})
    with pytest.raises(ValueError, match="dotted"):
        s.append({"x": 1})
    assert mgc.calls == []


def test_on_write_filter_confines_replace_and_delete():
    s, mgc = _store(on_write_filter={"tenant": "a"})
    del s[{"_id": 1}]
    s[{"_id": 2}] = {"x": 1}
    (_, delete_args, _), (_, _, replace_kwargs) = mgc.calls
    assert delete_args[0] == {"$and": [{}, {"tenant": "a"}, {"_id": 1}]}
    assert replace_kwargs["filter"] == {"$and": [{}, {"tenant": "a"}, {"_id": 2}]}


# --------------------------------------------------------------------------------
# What a write returns


class _InsertingCollection(_RecordingCollection):
    """Answers inserts as pymongo does, for documents that have an ``_id``."""

    def insert_one(self, document):
        self.calls.append(("insert_one", (document,), {}))
        return InsertOneResult(document["_id"], acknowledged=True)

    def insert_many(self, documents):
        self.calls.append(("insert_many", (documents,), {}))
        return InsertManyResult([d["_id"] for d in documents], acknowledged=True)


@pytest.mark.parametrize(
    "cls",
    [
        MongoCollectionUniqueDocPersister,
        MongoCollectionFirstDocPersister,
        MongoCollectionMultipleDocsPersister,
    ],
)
@pytest.mark.parametrize("_id", [0, "", False, None, 1, "a"])
def test_append_and_extend_report_what_they_wrote_whatever_the_id(cls, _id):
    s, _ = _store(cls)
    mgc = getattr(s, "store", s).mgc = _InsertingCollection()
    assert s.append({"_id": _id, "x": 1}) == {"n": 1, "ids": [str(_id)], "ok": True}
    assert s.extend([{"_id": _id}]) == {"n": 1, "ids": [_id], "ok": True}
    assert [name for name, _, _ in mgc.calls] == ["insert_one", "insert_many"]


def test_a_result_without_ids_is_a_result():
    insert_nothing = normalize_result(lambda: InsertManyResult([], acknowledged=True))
    assert insert_nothing() == {"n": 0, "ids": [], "ok": False}


_NOTHING_CONFIRMED = {"n": 0, "ok": False}


@pytest.mark.parametrize(
    "raw_result, expected",
    [
        (InsertOneResult(1, acknowledged=False), {**_NOTHING_CONFIRMED, "ids": ["1"]}),
        (InsertManyResult([1, 2], acknowledged=False), {**_NOTHING_CONFIRMED, "ids": [1, 2]}),
        (DeleteResult(None, acknowledged=False), _NOTHING_CONFIRMED),
        (UpdateResult(None, acknowledged=False), _NOTHING_CONFIRMED),
        (BulkWriteResult({}, acknowledged=False), _NOTHING_CONFIRMED),
    ],
    ids=lambda x: type(x).__name__,
)
def test_an_unacknowledged_write_confirms_nothing(raw_result, expected):
    assert normalize_result(lambda: raw_result)() == expected


@pytest.mark.parametrize(
    "raw_result, expected",
    [
        (DeleteResult({"n": 1}, acknowledged=True), {"n": 1, "ok": True}),
        (DeleteResult({"n": 0}, acknowledged=True), _NOTHING_CONFIRMED),
        (UpdateResult({"n": 1}, acknowledged=True), {"n": 1, "ok": True}),
        (
            BulkWriteResult(
                {"nInserted": 1, "nUpserted": 2, "nModified": 3, "nRemoved": 4},
                acknowledged=True,
            ),
            {"n": 10, "ok": True},
        ),
    ],
)
def test_an_acknowledged_write_reports_its_count(raw_result, expected):
    assert normalize_result(lambda: raw_result)() == expected


@pytest.mark.parametrize(
    "cls",
    [
        MongoCollectionUniqueDocPersister,
        MongoCollectionFirstDocPersister,
        MongoCollectionMultipleDocsPersister,
    ],
)
def test_a_store_on_an_unacknowledged_collection_writes_without_raising(cls):
    s, _ = _store(cls)
    unacknowledged = {
        "replace_one": UpdateResult(None, acknowledged=False),
        "delete_one": DeleteResult(None, acknowledged=False),
        "delete_many": DeleteResult(None, acknowledged=False),
        "insert_one": InsertOneResult(1, acknowledged=False),
        "insert_many": InsertManyResult([1], acknowledged=False),
    }

    class Unacknowledged:
        def __getattr__(self, name):
            return lambda *args, **kwargs: unacknowledged[name]

    getattr(s, "store", s).mgc = Unacknowledged()
    s[{"_id": 1}] = {"x": 1}
    del s[{"_id": 1}]
    assert s.append({"_id": 1}) == {**_NOTHING_CONFIRMED, "ids": ["1"]}
    assert s.extend([{"_id": 1}]) == {**_NOTHING_CONFIRMED, "ids": [1]}
