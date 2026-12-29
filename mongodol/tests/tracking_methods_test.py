"""Tracked calls keep the method's ``__name__`` whether a class or an instance is wrapped,
and are executed at the end of a ``with`` block, unless it raises. No server needed."""

from collections import OrderedDict, UserDict
from copy import deepcopy
from unittest import mock

import pytest
import dol
from bson import SON
from pymongo import DeleteMany, DeleteOne, InsertOne, MongoClient, ReplaceOne
from pymongo.errors import InvalidOperation
from pymongo.results import BulkWriteResult

from mongodol.base import MongoCollectionPersister
from mongodol.stores import (
    MongoCollectionMultipleDocsPersister,
    MongoCollectionUniqueDocPersister,
)
from mongodol.tracking_methods import (
    MongoBulkWritesMixin,
    add_tracked_methods,
    track_calls_without_executing,
    track_method_calls,
    with_bulk_writes,
)
from mongodol.trans import wrap_kvs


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

    s = _persister(
        with_bulk_writes(Store, tracked_methods={*_WRITES, "append", "extend"})
    )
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


# --------------------------------------------------------------------------------
# The same documents are written with and without bulk writes


class _Collection(_BulkCollection):
    """Keeps every write it is asked for, as the requests of a bulk write."""

    codec_options = None
    found = ()

    def find(self, *args, **kwargs):
        return iter(self.found)

    def replace_one(self, filter, replacement, upsert):
        self.sent.append([ReplaceOne(filter, replacement, upsert=upsert)])

    def delete_one(self, filter):
        self.sent.append([DeleteOne(filter)])

    def delete_many(self, filter):
        self.sent.append([DeleteMany(filter)])

    def insert_one(self, document):
        self.sent.append([InsertOne(document)])

    def insert_many(self, documents):
        self.sent.append([InsertOne(d) for d in documents])


_CODEC = dict(
    key_encoder=lambda k: {"_id": f"key {k}"},
    key_decoder=lambda k: k["_id"][4:],
    value_encoder=lambda v: {"data": v},
    value_decoder=lambda v: v["data"],
)
_OUTER_CODEC = dict(key_encoder=str.lower, value_encoder=lambda v: v + 1)


class _Subclass(wrap_kvs(MongoCollectionPersister, **_CODEC)):
    """Adds nothing."""


#: name: (class, key, value, what append takes)
_STORES = {
    "plain": (MongoCollectionPersister, {"_id": 1}, {"x": 1}, {"x": 2}),
    "values only": (MongoCollectionUniqueDocPersister, {"_id": 1}, {"x": 1}, {"x": 2}),
    "dol": (dol.wrap_kvs(MongoCollectionPersister, **_CODEC), "a", 1, {"x": 2}),
    "mongodol": (wrap_kvs(MongoCollectionPersister, **_CODEC), "a", 1, 2),
    "subclass": (_Subclass, "a", 1, 2),
    "two layers": (
        wrap_kvs(wrap_kvs(MongoCollectionPersister, **_CODEC), **_OUTER_CODEC),
        "A",
        1,
        2,
    ),
    "dol over mongodol": (
        dol.wrap_kvs(wrap_kvs(MongoCollectionPersister, **_CODEC), **_OUTER_CODEC),
        "A",
        1,
        2,
    ),
    "many docs": (
        MongoCollectionMultipleDocsPersister,
        {"g": 1},
        [{"x": 1}, {"x": 2}],
        {"x": 3},
    ),
    "one of many docs": (
        MongoCollectionMultipleDocsPersister,
        {"g": 1},
        {"x": 1},
        {"x": 3},
    ),
}


def _with_collection(store):
    leaf = store
    while "store" in vars(leaf):
        leaf = leaf.store
    leaf.mgc = _Collection()
    return store, leaf.mgc


def _made(cls):
    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    return _with_collection(cls(unconnected, filter={"t": "a"}))


def _bulk(cls, wrapped, *names):
    if wrapped == "class":
        return _made(with_bulk_writes(cls, tracked_methods={*_WRITES, *names}))
    store, collection = _made(cls)
    return with_bulk_writes(store, tracked_methods={*_WRITES, *names}), collection


def _writes(k, v, doc):
    yield "set", lambda s: s.__setitem__(k, v)
    yield "delete", lambda s: s.__delitem__(k)
    yield "append", lambda s: s.append(doc)
    yield "extend", lambda s: s.extend([doc, doc])


@pytest.mark.parametrize("wrapped", ["class", "instance"])
@pytest.mark.parametrize("name", _STORES)
def test_a_block_writes_what_the_store_writes_without_it(name, wrapped):
    cls, *kv_and_doc = _STORES[name]
    for write_name, write in _writes(*kv_and_doc):
        extra = {write_name} - {"set", "delete"}
        if wrapped == "instance" and extra:
            continue  # an instance can't have these tracked
        direct, expected = _made(cls)
        write(direct)
        bulk, collection = _bulk(cls, wrapped, *extra)
        with bulk:
            write(bulk)
            assert collection.sent == []
        assert collection.sent == [[r for sent in expected.sent for r in sent]]


class _OwnWrite(wrap_kvs(MongoCollectionPersister, **_CODEC)):
    def __setitem__(self, k, v):
        super().__setitem__(k + "!", v)


@pytest.mark.parametrize("wrapped", ["class", "instance"])
@pytest.mark.parametrize(
    "cls",
    [
        _OwnWrite,
        wrap_kvs(_OwnWrite, **_OUTER_CODEC),
        wrap_kvs(MongoCollectionPersister, preset=lambda k, v: {"data": v}, **_CODEC),
    ],
)
def test_a_wrapper_with_a_write_of_its_own_is_refused(cls, wrapped):
    s, collection = _bulk(cls, wrapped)
    with pytest.raises(TypeError, match="has its own __setitem__"):
        with s:
            del s["b"]
            s["a"] = 1
    assert collection.sent == [] and s._tracks == []
    with s:
        del s["b"]  # not its own
    assert len(collection.sent) == 1


@pytest.mark.parametrize("cls", [c for c, *_ in _STORES.values()][:2])
@pytest.mark.parametrize(
    "write",
    [
        lambda s: s.__setitem__({"_id": 1}, None),
        lambda s: s.append(None),
        lambda s: s.extend([{"x": 1}, None]),
    ],
)
def test_a_value_that_is_no_document_is_refused_as_without_bulk_writes(cls, write):
    direct, expected = _made(cls)
    with pytest.raises(AssertionError):
        write(direct)
    s, collection = _bulk(cls, "class", "append", "extend")
    with pytest.raises(AssertionError):
        with s:
            write(s)
    assert collection.sent == expected.sent == []


def test_a_mapping_put_around_the_bulk_writes_works_too():
    cls = wrap_kvs(
        with_bulk_writes(MongoCollectionPersister, tracked_methods=_WRITES), **_CODEC
    )
    s, collection = _made(cls)
    s["a"] = 1
    s.flush()
    ((request,),) = collection.sent
    assert request == ReplaceOne(
        {"$and": [{"t": "a"}, {"_id": "key a"}]},
        {"t": "a", "_id": "key a", "data": 1},
        upsert=True,
    )


def test_a_key_to_delete_that_is_no_mapping_is_refused_as_without_bulk_writes():
    s, collection = _bulk(MongoCollectionPersister, "class")
    with pytest.raises(AssertionError, match="must be a mapping"):
        with s:
            del s["abc"]
    assert collection.sent == []


def test_what_is_around_no_mongo_persister_is_refused():
    s = with_bulk_writes(dol.wrap_kvs({}, key_encoder=str), tracked_methods=_WRITES)
    with pytest.raises(TypeError, match="only to a MongoCollectionPersister"):
        with s:
            s["a"] = 1


@pytest.mark.parametrize("name", ["append", "extend"])
def test_a_wrapper_with_an_append_or_extend_of_its_own_is_refused(name):
    own = {name: lambda self, x: getattr(self.store, name)(x)}
    own[name].__name__ = name
    cls = type("Own", (wrap_kvs(MongoCollectionPersister, **_CODEC),), own)
    s, collection = _bulk(cls, "class", name)
    with pytest.raises(TypeError, match=f"has its own {name}"):
        with s:
            getattr(s, name)([1])
    assert collection.sent == []


@pytest.mark.parametrize("name", ["update", "setdefault", "pop"])
def test_what_update_and_the_like_write_is_recorded_on_a_class_only(name):
    cls = MongoCollectionUniqueDocPersister

    def write(s, collection):
        collection.found = [{"_id": 1}] if name == "pop" else []
        arguments = {
            "update": ([({"_id": 1}, {"x": 1})],),
            "setdefault": ({"_id": 1}, {"x": 1}),
            "pop": ({"_id": 1},),
        }
        getattr(s, name)(*arguments[name])
        return collection.sent

    expected = write(*_made(cls))
    s, collection = _bulk(cls, "class")
    with s:
        assert write(s, collection) == [] and len(s._tracks) == 1
    assert collection.sent == expected
    s, collection = _bulk(cls, "instance")
    with s:
        assert write(s, collection) == expected and s._tracks == []


_PRESET = dict(preset=lambda k, v: {**v, "p": 1})


def _tracked(cls):
    return track_method_calls(cls, tracked_methods=_WRITES)


class _OwnOverTracked(_tracked(wrap_kvs(MongoCollectionPersister))):
    def __setitem__(self, k, v):
        super().__setitem__(k, {**v, "p": 1})


@pytest.mark.parametrize("wrapped", ["class", "instance"])
@pytest.mark.parametrize(
    "cls, writes_its_own_way",
    [
        (wrap_kvs(_tracked(MongoCollectionPersister), **_PRESET), True),
        (dol.wrap_kvs(_tracked(MongoCollectionPersister), **_PRESET), True),
        (_tracked(wrap_kvs(MongoCollectionPersister, **_PRESET)), True),
        (dol.filt_iter(_tracked(MongoCollectionPersister), filt=bool), True),
        (wrap_kvs(_OwnOverTracked), True),
        (_OwnOverTracked, True),
        (wrap_kvs(_tracked(MongoCollectionPersister)), False),
        (dol.wrap_kvs(_tracked(MongoCollectionPersister)), False),
        (_tracked(wrap_kvs(_tracked(MongoCollectionPersister))), False),
    ],
)
def test_a_tracked_class_inside_hides_no_write(cls, writes_its_own_way, wrapped):
    direct, expected = _made(cls)
    direct[{"_id": 1}] = {"x": 1}
    s, collection = _bulk(cls, wrapped)
    if writes_its_own_way:
        with pytest.raises(TypeError, match="has its own __setitem__"):
            with s:
                s[{"_id": 1}] = {"x": 1}
        assert collection.sent == []
    else:
        with s:
            s[{"_id": 1}] = {"x": 1}
        assert collection.sent == expected.sent


@pytest.mark.parametrize("track", [with_bulk_writes, track_method_calls])
@pytest.mark.parametrize("around", [lambda s: s, wrap_kvs])
@pytest.mark.parametrize("name", _STORES)
def test_a_block_on_a_tracked_instance_writes_what_the_store_writes(
    name, around, track
):
    cls, *kv_and_doc = _STORES[name]
    for write_name, write in _writes(*kv_and_doc):
        if write_name not in {"set", "delete"}:
            continue
        direct, expected = _made(cls)
        write(direct)
        store, collection = _made(cls)
        inside = around(track(store, tracked_methods=_WRITES))
        s = with_bulk_writes(inside, tracked_methods=_WRITES)
        with s:
            write(s)
            assert collection.sent == []
        assert collection.sent == [[r for sent in expected.sent for r in sent]]


def test_a_subclass_of_a_class_with_bulk_writes_keeps_what_it_does():
    class Own(
        with_bulk_writes(wrap_kvs(MongoCollectionPersister), tracked_methods=_WRITES)
    ):
        def __setitem__(self, k, v):
            super().__setitem__(k, {**v, "own": 1})

    s, collection = _made(Own)
    with s:
        s[{"_id": 1}] = {"x": 1}
    ((request,),) = collection.sent
    assert request._doc["own"] == 1


@pytest.mark.parametrize(
    "cls", [MongoCollectionPersister, MongoCollectionUniqueDocPersister]
)
@pytest.mark.parametrize("around", [lambda s: s, wrap_kvs])
def test_a_write_that_an_instance_has_disabled_is_not_sent(cls, around):
    store, collection = _made(cls)
    s = with_bulk_writes(around(dol.trans.mk_read_only(store)), tracked_methods=_WRITES)
    for write in (
        lambda: s.__setitem__({"_id": 1}, {"x": 1}),
        lambda: s.__delitem__({"_id": 1}),
    ):
        with pytest.raises(TypeError, match="has its own"):
            with s:
                write()
    assert collection.sent == []


def _many(**codec):
    cls = MongoCollectionMultipleDocsPersister
    return _bulk(wrap_kvs(cls, **codec) if codec else cls, "class")


@pytest.mark.parametrize("docs", [[], ()])
def test_a_block_that_has_no_documents_for_a_key_sends_nothing(docs):
    s, collection = _many()
    with pytest.raises(TypeError, match="No documents"):
        with s:
            s[{"g": 1}] = docs
    assert collection.sent == []


class _Doc(dict):
    """A kind of document"""


@pytest.mark.parametrize("kind", [dict, OrderedDict, SON, _Doc])
@pytest.mark.parametrize("wrapped", ["class", "instance"])
@pytest.mark.parametrize("by_name", [False, True])
@pytest.mark.parametrize(
    "cls", [MongoCollectionMultipleDocsPersister, MongoCollectionUniqueDocPersister]
)
def test_what_is_used_again_is_sent_as_it_was(cls, by_name, wrapped, kind):
    def write(s, given=lambda x: x):
        k, doc, batch = kind(), kind(), []
        for n in (1, 2):
            k["_id"] = doc["x"] = n
            batch[:] = [kind(x=n), kind(x=n + 1)]
            many = cls is MongoCollectionMultipleDocsPersister
            for v in (doc, batch) if many else (doc,):
                arguments = dict(k=given(k), v=given(v))
                if by_name:
                    s.__setitem__(**arguments)
                else:
                    s.__setitem__(*arguments.values())
            del s[given(k)]
        for used in (k, doc, batch):
            used.clear()

    direct, expected = _made(cls)
    write(direct, given=deepcopy)  # the stand-in collection keeps what it is given
    s, collection = _bulk(cls, wrapped)
    with s:
        write(s)
        assert collection.sent == []
    assert collection.sent == [[r for sent in expected.sent for r in sent]]


def test_what_is_recorded_keeps_its_type():
    s, _ = _many()
    k, v = _Doc(g=1), _Doc(x=1)
    v.attribute = "kept"
    s[k] = v
    ((_, (recorded_k, recorded_v), _),) = s._tracks
    assert (recorded_k, recorded_v) == (k, v) and recorded_k is not k
    assert type(recorded_v) is _Doc and recorded_v.attribute == "kept"


def test_a_flush_again_without_its_documents_sends_nothing():
    s, collection = _many(value_encoder=list)
    s[{"g": 1}] = iter([{"x": 1}])
    with mock.patch.object(collection, "bulk_write", side_effect=ConnectionError):
        with pytest.raises(ConnectionError):
            s.flush()
    with pytest.raises(TypeError, match="No documents"):
        s.flush()
    assert collection.sent == []


@pytest.mark.parametrize("wrapped", ["class", "instance"])
def test_a_write_that_replaces_a_tracked_one_is_not_skipped(wrapped):
    cls = dol.trans.mk_read_only(_tracked(wrap_kvs(MongoCollectionPersister, **_CODEC)))
    s, collection = _bulk(cls, wrapped)
    with pytest.raises(TypeError, match="^Can't send "):
        with s:
            s["a"] = "b"
    assert collection.sent == []


@pytest.mark.parametrize("times", [1, 2])
def test_a_class_with_tracked_methods_added_writes_in_bulk(times):
    first, second = (_WRITES, []) if times == 1 else (["__setitem__"], ["__delitem__"])

    @add_tracked_methods(second, track_calls_without_executing)
    @add_tracked_methods(first, track_calls_without_executing)
    class Bulk(MongoBulkWritesMixin, wrap_kvs(MongoCollectionPersister, **_CODEC)):
        pass

    direct, expected = _made(wrap_kvs(MongoCollectionPersister, **_CODEC))
    direct["a"] = 1
    s, collection = _made(Bulk)
    with s:
        s["a"] = 1
        assert collection.sent == []
    assert collection.sent == expected.sent


def test_tracked_methods_can_be_added_to_a_wrapper_of_a_tracked_class():
    inside = _tracked(wrap_kvs(MongoCollectionPersister, **_CODEC))
    cls = add_tracked_methods(_WRITES, track_calls_without_executing)(
        type("Bulk", (MongoBulkWritesMixin, wrap_kvs(inside)), {})
    )
    add_tracked_methods(["append"], track_calls_without_executing)(wrap_kvs(inside))
    direct, expected = _made(wrap_kvs(inside))
    direct["a"] = 1
    s, collection = _made(cls)
    with s:
        s["a"] = 1
        assert collection.sent == []
    assert collection.sent == expected.sent
