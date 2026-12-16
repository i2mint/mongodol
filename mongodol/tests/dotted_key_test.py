"""Dotted key fields: nested keys, dot-path queries (#26).

Server-free: uses a recording stand-in for the pymongo collection like
``write_scope_test.py``.
"""

from pymongo import MongoClient

from mongodol.base import (
    MongoCollectionFieldsReader,
    MongoCollectionReader,
    MongoCollectionPersister,
)
from mongodol.stores import (
    MongoCollectionFirstDocPersister,
    MongoCollectionMultipleDocsPersister,
)


class _RecordingCollection:
    def __init__(self, docs=()):
        self.docs = list(docs)
        self.find_filters = []
        self.find_projections = []
        self.calls = []

    def find(self, *args, **kwargs):
        self.find_filters.append(args[0] if args else kwargs.get("filter"))
        self.find_projections.append(kwargs.get("projection"))
        return iter(self.docs)

    def __getattr__(self, name):
        def method(*args, **kwargs):
            self.calls.append((name, args, kwargs))

        return method


def _store(docs=(), cls=MongoCollectionFirstDocPersister, **kwargs):
    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    store = cls(unconnected, **kwargs)
    mgc = _RecordingCollection(docs)
    getattr(store, "store", store).mgc = mgc
    return store, mgc


def _has_query(node, wanted):
    if node == wanted:
        return True
    if isinstance(node, dict):
        return any(_has_query(value, wanted) for value in node.values())
    if isinstance(node, list):
        return any(_has_query(value, wanted) for value in node)
    return False


def test_items_yields_a_nested_key_for_a_dotted_key_field():
    doc = {"_id": 1, "a": {"b": 7, "c": 2}}
    s, _ = _store([doc], iter_projection=("a.b",))
    assert list(s.items()) == [({"_id": 1, "a": {"b": 7}}, doc)]


def test_items_uses_the_value_projection_for_a_dotted_key_field():
    doc = {"_id": 1, "a": {"b": 7}, "x": 9}
    s, _ = _store([doc], iter_projection=("a.b",), getitem_projection={"x": True})
    # _id stays because pymongo returns it for an inclusion projection.
    assert list(s.items()) == [({"_id": 1, "a": {"b": 7}}, {"_id": 1, "x": 9})]


def test_fields_reader_items_cover_a_dotted_key_field():
    doc = {"_id": 1, "a": {"b": 7, "c": 2}}
    s, _ = _store(
        [doc],
        cls=MongoCollectionFieldsReader,
        key_fields=("a.b",),
        val_fields=("a.c",),
    )
    assert list(s.items()) == [({"a": {"b": 7}}, {"a": {"c": 2}})]


def test_reads_query_a_dotted_key_field_as_a_dot_path():
    key = {"_id": 1, "a": {"b": 7}}
    s, mgc = _store(
        [{"_id": 1, "a": {"b": 7, "c": 2}}],
        cls=MongoCollectionReader,
        iter_projection=("a.b",),
    )
    assert key in s
    list(s[key])
    s.contains_item((key, {"x": 1}))
    assert len(mgc.find_filters) == 3
    for filt in mgc.find_filters:
        assert _has_query(filt, {"_id": 1, "a.b": 7}), filt
        assert not _has_query(filt, {"_id": 1, "a": {"b": 7}}), filt


def test_a_flat_dotted_key_stays_a_dot_path_query():
    key = {"a.b": 7}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
    assert key not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"a.b": 7}]}


def test_writes_and_deletes_query_a_dotted_key_field_as_a_dot_path():
    key = {"_id": 1, "a": {"b": 7}}
    s, mgc = _store([], cls=MongoCollectionPersister, iter_projection=("a.b",))
    s[key] = {"x": 9}
    name, args, kwargs = mgc.calls[0]
    assert name == "replace_one"
    assert _has_query(kwargs["filter"], {"_id": 1, "a.b": 7})
    assert kwargs["replacement"] == {"_id": 1, "a": {"b": 7}, "x": 9}
    del s[key]
    name, args, kwargs = mgc.calls[1]
    assert name == "delete_one"
    assert _has_query(args[0], {"_id": 1, "a.b": 7})


def test_non_dotted_key_fields_keep_exact_subdocument_queries():
    key = {"_id": 1, "a": {"b": 7}}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a",))
    assert key not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"_id": 1, "a": {"b": 7}}]}


def test_dotted_key_leaf_value_that_is_a_document_stays_the_value():
    key = {"a": {"b": {"x": 1}}}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
    assert key not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"a.b": {"x": 1}}]}


def test_dotted_key_fields_sharing_a_parent_are_flattened_together():
    key = {"a": {"b": 7, "c": 8}}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b", "a.c"))
    assert key not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"a.b": 7, "a.c": 8}]}

def test_an_empty_mapping_at_a_dotted_parent_is_not_dropped():
    key = {"a": {}}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
    assert key not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"a": {}}]}

    s2, mgc2 = _store(
        [], cls=MongoCollectionPersister, iter_projection=("a.b",)
    )
    del s2[key]
    name, args, kwargs = mgc2.calls[0]
    assert name == "delete_one"
    assert args[0] == {"$and": [{}, {"a": {}}]}

    s3, mgc3 = _store(
        [], cls=MongoCollectionMultipleDocsPersister, iter_projection=("a.b",)
    )
    s3[key] = [{"x": 1}]
    name, args, kwargs = mgc3.calls[0]
    assert name == "delete_many"
    assert args[0] == {"$and": [{}, {"a": {}}]}


def test_query_operators_at_a_dotted_parent_stay_intact():
    queries = [
        {"a": {"$exists": True}},
        {"a": {"$eq": {"b": 7}}},
        {"a": {"$in": [{"b": 7}]}},
        {"a": {"$elemMatch": {"b": 7}}},
    ]
    for query in queries:
        s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
        assert query not in s
        assert mgc.find_filters[-1] == {"$and": [{}, query]}, mgc.find_filters[-1]



def test_colliding_nested_and_flat_dotted_predicates_are_both_preserved():
    key = {"a": {"b": 7}, "a.b": 8}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
    assert key not in s
    assert _has_query(mgc.find_filters[-1], {"a.b": 7})
    assert _has_query(mgc.find_filters[-1], {"a.b": 8})

    p, pmgc = _store([], cls=MongoCollectionPersister, iter_projection=("a.b",))
    del p[key]
    name, args, kwargs = pmgc.calls[0]
    assert name == "delete_one"
    assert _has_query(args[0], {"a.b": 7})
    assert _has_query(args[0], {"a.b": 8})

    m, mmgc = _store(
        [], cls=MongoCollectionMultipleDocsPersister, iter_projection=("a.b",)
    )
    m[key] = [{"x": 1}]
    name, args, kwargs = mmgc.calls[0]
    assert name == "delete_many"
    assert _has_query(args[0], {"a.b": 7})
    assert _has_query(args[0], {"a.b": 8})


def test_items_preserves_array_envelopes_for_dotted_key_fields():
    doc = {"_id": 1, "a": [{"b": 7, "c": 2}, {"b": 8, "c": 3}]}
    s, _ = _store([doc], iter_projection=("a.b",))
    assert list(s.items()) == [
        ({"_id": 1, "a": [{"b": 7}, {"b": 8}]}, doc)
    ]


def test_items_retains_empty_parent_when_value_excludes_dotted_key_field():
    doc = {"_id": 1, "a": {"b": 7}}
    s, _ = _store(
        [doc],
        iter_projection=("a.b",),
        getitem_projection={"a.b": False, "_id": False},
    )
    assert list(s.items()) == [({"_id": 1, "a": {"b": 7}}, {"a": {}})]


def test_items_strips_excluded_dotted_key_field_through_arrays():
    doc = {"_id": 1, "a": [{"b": 7, "c": 2}]}
    s, _ = _store(
        [doc],
        iter_projection={"a.b": True, "_id": False},
        getitem_projection={"a.b": False, "_id": False},
    )
    assert list(s.items()) == [({"a": [{"b": 7}]}, {"a": [{"c": 2}]})]


def test_items_keeps_existing_empty_dotted_parent_document_in_key():
    doc = {"_id": 1, "a": {}}
    s, _ = _store(
        [doc],
        iter_projection={"a.b": True, "_id": False},
        getitem_projection={"a.b": True, "_id": False},
    )
    assert list(s.items()) == [({"a": {}}, {"a": {}})]


def test_items_keeps_empty_array_envelope_in_key():
    doc = {"_id": 1, "a": []}
    s, _ = _store(
        [doc],
        iter_projection={"a.b": True, "_id": False},
        getitem_projection={"a.b": True, "_id": False},
    )
    assert list(s.items()) == [({"a": []}, {"a": []})]


def test_items_preserves_array_positions_when_value_includes_other_array_field():
    doc = {"_id": 1, "a": [{"b": 7}, {"b": 8, "c": 9}]}
    s, _ = _store(
        [doc],
        iter_projection={"a.b": True, "_id": False},
        getitem_projection={"a.c": True, "_id": False},
    )
    assert list(s.items()) == [({"a": [{"b": 7}, {"b": 8}]}, {"a": [{}, {"c": 9}]})]


def test_dotted_key_query_preserves_unrelated_parent_subdocument_predicates():
    query = {"a": {"c": 2}}
    s, mgc = _store([], cls=MongoCollectionReader, iter_projection=("a.b",))
    assert query not in s
    assert mgc.find_filters[-1] == {"$and": [{}, {"a": {"c": 2}}]}

    p, pmgc = _store([], cls=MongoCollectionPersister, iter_projection=("a.b",))
    del p[query]
    name, args, kwargs = pmgc.calls[0]
    assert name == "delete_one"
    assert args[0] == {"$and": [{}, {"a": {"c": 2}}]}
