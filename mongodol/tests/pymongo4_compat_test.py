"""pymongo 3 -> 4 differences that mongodol's own code has to absorb (i2mint/mongodol#16).

None of these needs a MongoDB server: they use a never-connected client and a
recording stand-in for the collection, so they run in CI and without Mongo alike.
"""

import uuid

import dol
import pytest

from bson.binary import Binary, UuidRepresentation
from pymongo import MongoClient

from mongodol.base import (
    MongoCollectionPersister,
    MongoCollectionReader,
    _same_bson_value,
)
from mongodol.constants import ID
from mongodol.stores import MongoCollectionUniqueDocPersister
from mongodol.util import (
    get_mongo_collection_pymongo_obj,
    mk_client,
    normalize_projection,
)


class _RecordingCollection:
    """Answers ``find`` with an empty cursor and remembers the projection it got."""

    def __init__(self):
        self.projections = []

    def find(self, *args, **kwargs):
        self.projections.append(kwargs.get("projection"))
        return iter(())


def _reader(**kwargs):
    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    reader = MongoCollectionReader(unconnected, **kwargs)
    reader.mgc = _RecordingCollection()
    return reader


def test_an_existence_check_asks_for_the_id_only_not_for_whole_documents():
    # pymongo 3 sent the empty projection as "_id only"; pymongo 4 sends none at all.
    reader = _reader()
    assert ({ID: "x"} in reader) is False
    assert reader.mgc.projections == [{ID: True}]


def test_an_empty_projection_means_the_id_only_as_it_did_on_pymongo_3():
    assert normalize_projection(()) == {ID: True}
    assert normalize_projection([]) == {ID: True}
    reader = _reader(iter_projection=())
    assert reader._iter_projection == {ID: True}


def test_a_string_given_as_projection_is_one_field():
    for cls in (MongoCollectionReader, MongoCollectionPersister):
        store = cls(_unconnected(), iter_projection="name", getitem_projection="name")
        assert store._iter_projection == store._getitem_projection == {"name": True}
        assert (
            store._iter_projection
            == cls(_unconnected(), iter_projection=("name",))._iter_projection
        )


def _unconnected():
    return MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]


def test_a_store_may_be_given_in_place_of_a_collection():
    mgc = _unconnected()
    store = MongoCollectionPersister(mgc)
    for given in (
        mgc,
        store,
        MongoCollectionReader(mgc),
        MongoCollectionUniqueDocPersister(mgc),
        type("Store", (), {"_mgc": mgc})(),
    ):
        assert get_mongo_collection_pymongo_obj(given) is mgc
        assert MongoCollectionPersister(given).mgc is mgc


_WHOLE = MongoCollectionPersister(_unconnected())


def _with_instance_attribute(name):
    store = dol.Store(MongoCollectionPersister(_unconnected()))
    setattr(store, name, lambda k: {"_id": f"a/{k}"})
    return store


@pytest.mark.parametrize(
    "store",
    [
        MongoCollectionPersister(_unconnected(), filter={"t": "a"}),
        MongoCollectionUniqueDocPersister(_unconnected(), on_write_filter={"t": "a"}),
        MongoCollectionReader(_unconnected(), limit=1),
        MongoCollectionReader(_unconnected(), skip=1),
        type("Some", (MongoCollectionReader,), {"__iter__": lambda self: iter(())})(
            _unconnected()
        ),
        MongoCollectionReader(_unconnected(), min=[("_id", 3)], hint=[("_id", 1)]),
        _with_instance_attribute("_id_of_key"),
        _with_instance_attribute("_key_of_id"),
        dol.filt_iter(MongoCollectionReader, filt=bool)(_unconnected()),
        dol.filt_iter(_WHOLE, filt=bool),
        dol.wrap_kvs(_WHOLE, key_encoder=lambda k: {"_id": f"a/{k}"}),
        type("Store", (), {"mgc": _WHOLE.mgc})(),
    ],
)
def test_a_store_that_may_be_a_part_is_not_taken_for_its_whole_collection(store):
    with pytest.raises(TypeError, match="only a part of its collection"):
        MongoCollectionPersister(store)


def test_what_is_no_collection_and_no_store_is_refused():
    client = MongoClient("mongodb://localhost:1", connect=False)
    for given in (client, client["db"], object(), {"mgc": 1}, 3):
        with pytest.raises(TypeError, match="Unknown pymongo collection"):
            get_mongo_collection_pymongo_obj(given)


def test_a_uuid_in_a_scope_can_be_compared():
    # Under pymongo 4's default codec, bson.encode refuses a native uuid.UUID.
    u = uuid.uuid4()
    assert _same_bson_value(u, u)
    assert not _same_bson_value(u, uuid.uuid4())


def test_clients_mongodol_makes_keep_pymongo_3s_uuid_layout():
    legacy = UuidRepresentation.PYTHON_LEGACY
    assert mk_client(connect=False).codec_options.uuid_representation == legacy
    standard = mk_client(connect=False, uuidRepresentation="standard")
    assert standard.codec_options.uuid_representation == UuidRepresentation.STANDARD
    uri = mk_client("mongodb://localhost:1/?uuidRepresentation=standard", connect=False)
    assert uri.codec_options.uuid_representation == UuidRepresentation.STANDARD


def test_a_connection_string_or_option_that_chooses_a_layout_is_respected():
    standard = UuidRepresentation.STANDARD
    uri = "mongodb://localhost:1/?uuidRepresentation=standard"
    for args, kwargs in [
        ((uri,), {}),
        ((), {"host": uri}),
        (([uri],), {}),
        ((), {"host": [uri]}),
        ((), {"uuidrepresentation": "standard"}),
    ]:
        client = mk_client(*args, connect=False, **kwargs)
        assert client.codec_options.uuid_representation == standard, (args, kwargs)


def test_a_uuid_in_a_write_scope_is_compared_as_the_server_will_see_it():
    u = uuid.uuid4()
    unconnected = mk_client("mongodb://localhost:1", connect=False)["db"]["c"]
    store = MongoCollectionPersister(unconnected, filter={"owner": u})
    legacy = Binary(u.bytes, 3)  # what the legacy layout writes for u
    assert store._build_doc({"owner": legacy})["owner"] == legacy
    with pytest.raises(ValueError, match="contradicts"):
        store._build_doc({"owner": Binary(u.bytes, 4)})  # a doc the filter never finds


def test_an_empty_getitem_projection_means_the_id_only_too():
    for empty in ((), [], {}):
        reader = _reader(getitem_projection=empty)
        reader.iter_values()
        assert reader.mgc.projections == [{ID: True}], empty


def test_only_the_options_of_a_connection_string_count_as_choosing_a_layout():
    client = mk_client("mongodb://localhost:1/uuidRepresentationDB", connect=False)
    assert client.codec_options.uuid_representation == UuidRepresentation.PYTHON_LEGACY


@pytest.mark.parametrize("spec", [["n"], "n"])
def test_a_list_or_str_getitem_projection_is_normalized_and_unioned_for_items(spec):
    # i2mint/mongodol#18: a list crashed _items_projection; a str was split into chars.
    from mongodol.base import MongoCollectionPersister

    unconnected = MongoClient("mongodb://localhost:1", connect=False)["db"]["c"]
    store = MongoCollectionPersister(
        unconnected, iter_projection={"s": True, "_id": False}, getitem_projection=spec
    )
    assert store._getitem_projection == {"n": True}
    assert store._items_projection == {"s": True, "n": True, "_id": True}
