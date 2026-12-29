"""Tracked calls keep the method's ``__name__`` whether a class or an instance is wrapped,
and are executed at the end of a ``with`` block, unless it raises. No server needed."""

from collections import UserDict

import pytest
import dol
from pymongo import DeleteMany, DeleteOne, InsertOne, MongoClient, ReplaceOne
from pymongo.errors import InvalidOperation
from pymongo.results import BulkWriteResult

from mongodol.base import MongoCollectionPersister
from mongodol.stores import (
    MongoCollectionMultipleDocsPersister,
    MongoCollectionUniqueDocPersister,
)
from mongodol.tracking_methods import (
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


@pytest.mark.parametrize("wrapped", ["class", "instance"])
def test_update_is_recorded_as_the_writes_it_makes(wrapped):
    cls = wrap_kvs(MongoCollectionPersister, **_CODEC)
    direct, expected = _made(cls)
    direct.update(a=1, b=2)
    s, collection = _bulk(cls, wrapped)
    with s:
        s.update(a=1, b=2)
        assert collection.sent == [] and len(s._tracks) == 2
    assert collection.sent == [[r for sent in expected.sent for r in sent]]


def test_persist_data_of_a_wrapped_instance_is_recorded():
    s, collection = _bulk(MongoCollectionPersister, "instance")
    with s:
        s.persist_data({"_id": 1, "x": 1})
        assert collection.sent == []
    assert len(collection.sent) == 1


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


class _NoOverwrite(MongoCollectionPersister):
    """Has a write of its own"""

    def __setitem__(self, k, v):
        raise ValueError("no")


class _NoDelete(MongoCollectionPersister):
    """Has a delete of its own"""

    def __delitem__(self, k):
        raise ValueError("no")


@pytest.mark.parametrize("name", ["update", "setdefault", "pop", "persist_data"])
@pytest.mark.parametrize("around", ["nothing", "codec"])
@pytest.mark.parametrize(
    "leaf",
    [
        _NoOverwrite,
        _NoDelete,
        dol.mk_read_only(type("R", (MongoCollectionPersister,), {})),
    ],
)
def test_writes_of_its_own_still_run_in_a_block_on_an_instance(leaf, around, name):
    """What a method writes is recorded only where the same requests can be sent"""
    if around == "codec":
        leaf = wrap_kvs(leaf, key_encoder=lambda k: k, value_encoder=lambda v: v)
    arguments = {
        "update": ([({"_id": 1}, {"x": 1})],),
        "setdefault": ({"_id": 1}, {"x": 1}),
        "pop": ({"_id": 1},),
        "persist_data": ({"_id": 1, "x": 1},),
    }[name]

    def outcome(store, collection):
        try:
            getattr(store, name)(*arguments)
        except Exception as e:
            return type(e), str(e), collection.sent
        return collection.sent

    s, collection = _bulk(leaf, "instance")
    with s:
        assert outcome(s, collection) == outcome(*_made(leaf))
        assert s._tracks == []


@pytest.mark.parametrize("wrap", [dol.wrap_kvs, wrap_kvs])
def test_update_of_an_instance_with_a_preset_is_written_at_once(wrap):
    cls = wrap(MongoCollectionPersister, preset=lambda k, v: {**v, "p": 1})
    direct, expected = _made(cls)
    direct.update([({"_id": 1}, {"x": 1})])
    s, collection = _bulk(cls, "instance")
    with s:
        s.update([({"_id": 1}, {"x": 1})])
        assert collection.sent == expected.sent != []


def test_a_persister_that_defines_its_requests_is_followed():
    class Dated(MongoCollectionPersister):
        def __setitem__(self, k, v):
            self.mgc.bulk_write(self._setitem_requests(k, v))

        def _setitem_requests(self, k, v):
            return super()._setitem_requests(k, {**v, "date": 1})

    direct, expected = _made(Dated)
    direct[{"_id": 1}] = {"x": 1}
    s, collection = _bulk(Dated, "instance")
    with s:
        s.persist_data({"_id": 1, "x": 1})
        assert collection.sent == [] and len(s._tracks) == 1
    assert collection.sent == expected.sent


def test_persist_data_of_the_store_inside_is_left_to_it():
    cls = dol.wrap_kvs(MongoCollectionPersister, key_encoder=lambda k: {"_id": k})
    s, collection = _bulk(cls, "instance")  # a dol wrapper has no persist_data
    with s:
        s.persist_data({"_id": 1, "x": 1})
        assert s._tracks == [] and len(collection.sent) == 1


def test_only_bulk_writes_record_what_update_writes():
    store, collection = _made(MongoCollectionPersister)
    s = track_method_calls(store, tracked_methods=_WRITES)
    s.persist_data({"_id": 1, "x": 1})
    assert s._tracks == [] and len(collection.sent) == 1


def test_a_write_that_an_instance_has_disabled_is_not_sent():
    store, collection = _made(MongoCollectionPersister)
    dol.trans.disable_setitem(store)
    for s in (store, with_bulk_writes(store, tracked_methods=_WRITES)):
        with pytest.raises(ValueError, match="writing is disabled"):
            s.persist_data({"_id": 1, "x": 1})
    outer = with_bulk_writes(
        wrap_kvs(store, key_encoder=lambda k: {"_id": k}), tracked_methods=_WRITES
    )
    with pytest.raises(ValueError, match="writing is disabled"):
        outer.update(a={"x": 1})
    assert collection.sent == []


@pytest.mark.parametrize("name", ["update", "setdefault", "pop"])
def test_the_methods_of_what_is_no_mongo_store_stay_its_own(name):
    class Logged(dict):
        def update(self, *args):
            super().update(*args)

        def setdefault(self, *args):
            return super().setdefault(*args)

        def pop(self, *args):
            return super().pop(*args)

    for tracker in (track_calls_without_executing, None):
        for made in (Logged, UserDict):
            kwargs = {"calls_tracker": tracker} if tracker else {}
            s = track_method_calls(made(a=1), tracked_methods=_WRITES, **kwargs)
            direct = made(a=1)
            arguments = {"update": ({"b": 2},), "setdefault": ("b", 2), "pop": ("a",)}
            assert getattr(s, name)(*arguments[name]) == getattr(direct, name)(
                *arguments[name]
            )
            assert dict(s.items()) == dict(direct) and s._tracks == []


@pytest.mark.parametrize("wrapped", ["class", "instance"])
@pytest.mark.parametrize("name", ["setdefault", "pop"])
def test_what_setdefault_and_pop_write_is_recorded(name, wrapped):
    s, collection = _bulk(MongoCollectionUniqueDocPersister, wrapped)
    collection.found = [{"_id": 1}] if name == "pop" else []
    with s:
        s.setdefault({"_id": 1}, {"x": 1}) if name == "setdefault" else s.pop(
            {"_id": 1}
        )
        assert collection.sent == [] and len(s._tracks) == 1
    assert len(collection.sent) == 1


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
