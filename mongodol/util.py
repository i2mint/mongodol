"""Util functions"""

from functools import partial
from operator import or_
from typing import Union
from collections.abc import Iterable, Mapping

from dol import Store
from pymongo.collection import Collection as PyMongoCollection
from pymongo.database import Database
from pymongo import MongoClient

from linkup import key_aligned_val_op_with_forced_defaults

from mongodol.constants import (
    ID,
    DFLT_MONGO_CLIENT_ARGS,
    DFLT_UUID_REPRESENTATION,
    DFLT_TEST_DB,
    DFLT_TEST_COLLECTION,
)


def _names_uuid_representation(args, kwargs) -> bool:
    """Whether the caller already chose a UUID layout: as an option (pymongo matches
    option names case-insensitively) or inside a connection string (``host=``, a list
    of hosts, or the first positional argument)."""
    if any(str(k).lower() == "uuidrepresentation" for k in kwargs):
        return True
    hosts = list(args[:1]) + [kwargs.get("host")]
    flat = [
        h
        for host in hosts
        for h in (host if isinstance(host, (list, tuple)) else [host])
        if isinstance(h, str)
    ]
    return any("uuidrepresentation" in h.lower().partition("?")[2] for h in flat)


def mk_client(*args, **kwargs):
    """Make a ``pymongo.MongoClient``, keeping pymongo 3's UUID codec unless told otherwise.

    >>> mk_client(connect=False).codec_options.uuid_representation
    3
    >>> mk_client(connect=False, uuidRepresentation="standard").codec_options.uuid_representation
    4

    A connection string (or a lower-cased option) that names a ``uuidRepresentation``
    is left to say it.
    """
    if not _names_uuid_representation(args, kwargs):
        kwargs["uuidRepresentation"] = DFLT_UUID_REPRESENTATION
    return MongoClient(*args, **kwargs)


def mk_dflt_client():
    """Make a ``pymongo.MongoClient`` with the default client args."""
    return mk_client(*DFLT_MONGO_CLIENT_ARGS)


def mk_dflt_mgc():
    """Make a default ``pymongo.collection.Collection``, connecting with default
    client args to the default test database and collection.

    >>> from mongodol.util import mk_dflt_mgc
    >>> c = mk_dflt_mgc()
    >>> c.name, c.database.name
    ('mongodol_test', 'mongodol')

    """
    return mk_dflt_client()[DFLT_TEST_DB][DFLT_TEST_COLLECTION]


class KeyNotUniqueError(RuntimeError):
    """Raised when a key was expected to be unique, but wasn't (i.e. cursor has more than one match)"""

    @staticmethod
    def raise_error(k):
        """Raise ``KeyNotUniqueError`` for the non-unique key ``k``."""
        raise KeyNotUniqueError(
            f"Key was not unique (i.e. cursor has more than one match): {k}"
        )


def has_unique_index(collection, key_fields) -> bool:
    """Whether ``collection`` has a unique index on exactly ``key_fields``
    (a field name or a sequence of them), i.e. whether mongo itself guarantees key unicity.

    Only uses ``collection.index_information()``, so any object with that method works.

    >>> class FakeCollection:
    ...     def index_information(self):
    ...         return {'_id_': {'key': [('_id', 1)], 'unique': True},
    ...                 's_1': {'key': [('s', 1)]}}
    >>> has_unique_index(FakeCollection(), '_id')
    True
    >>> has_unique_index(FakeCollection(), 's')  # an index, but not a unique one
    False
    """
    if isinstance(key_fields, str):
        key_fields = (key_fields,)
    wanted = tuple(key_fields)
    return any(
        info.get("unique", False) and tuple(name for name, _ in info["key"]) == wanted
        for info in collection.index_information().values()
    )


class MissingUniqueIndexError(RuntimeError):
    """Raised when a unique index was required on some fields, but there is none."""


def ensure_unique_index(collection, key_fields, *, create: bool = True):
    """Make sure mongo guarantees the unicity of ``key_fields`` in ``collection``.

    This is the alternative to checking, on every ``s[key]``, that the cursor has a
    single match (``KeyNotUniqueError``): let the database enforce it, and then use a
    reader that doesn't check (e.g. ``MongoCollectionFirstDocReader``).

    :param create: If True (default), create the unique index if it's missing (this
        raises a pymongo ``DuplicateKeyError`` if the existing docs already violate
        it). If False, raise ``MissingUniqueIndexError`` instead of creating it.

    >>> class FakeCollection:
    ...     indexes = {}
    ...     def index_information(self):
    ...         return self.indexes
    ...     def create_index(self, keys, unique=False):
    ...         self.indexes['_'.join(map(str, keys))] = {'key': keys, 'unique': unique}
    >>> c = FakeCollection()
    >>> ensure_unique_index(c, 's', create=False)
    Traceback (most recent call last):
      ...
    mongodol.util.MissingUniqueIndexError: No unique index on ('s',)
    >>> ensure_unique_index(c, 's')
    >>> has_unique_index(c, 's')
    True
    """
    if isinstance(key_fields, str):
        key_fields = (key_fields,)
    key_fields = tuple(key_fields)
    if has_unique_index(collection, key_fields):
        return
    if not create:
        raise MissingUniqueIndexError(f"No unique index on {key_fields}")
    collection.create_index([(name, 1) for name in key_fields], unique=True)


ProjectionDict = dict  # TODO: Specify that keys are strings and values are boolean
ProjectionSpec = Union[ProjectionDict, Iterable[str], None]


def get_key_value_specs(key_fields, data_fields):
    """Derive ``key_projection`` (and, when ``data_fields`` is None or a non-dict iterable,
    ``items_projection``) from ``key_fields``/``data_fields``.

    Note: when ``data_fields`` is already a dict, ``items_projection`` is never assigned,
    so this branch raises ``UnboundLocalError`` on the ``return`` below.
    """
    if isinstance(key_fields, str):
        key_fields = (key_fields,)
    if data_fields is None:
        pass
    key_projection = {k: True for k in key_fields}
    if "_id" not in key_fields:
        key_projection.update(
            _id=False
        )  # need to explicitly specify this since mongo includes _id by dflt
    if data_fields is None:
        data_fields = {k: False for k in key_fields}
        items_projection = None
    elif not isinstance(data_fields, dict):
        data_fields = {k: True for k in data_fields}
        if "_id" not in data_fields:
            data_fields["_id"] = False
        items_projection = {k for k, v in data_fields.items() if v} | {
            k for k, v in key_projection.items() if v
        }
    return key_fields, data_fields, key_projection, items_projection


def flatten_dict_items(d: Mapping, prefix=""):
    """Computes a "flat" dict from a nested one. A flat dict's keys are the dot-paths of the input dict.

    :param d: a nested dict
    :param prefix: A string to prepend on all the paths
    :return: A flat dict

    >>> d = {'a': {
    ...         'a': '2a',
    ...         'c': {'a': 'aca', 'u': 4}
    ...         },
    ...      'c': 3
    ...     }
    >>> dict(flatten_dict_items(d))
    {'a.a': '2a', 'a.c.a': 'aca', 'a.c.u': 4, 'c': 3}
    """
    for k, v in d.items():
        if not isinstance(v, dict):
            yield prefix + k, v
        else:
            yield from flatten_dict_items(v, prefix + k + ".")


merge_projection_dicts = partial(
    key_aligned_val_op_with_forced_defaults,
    op=or_,
    dflt_val_for_x=True,
    dflt_val_for_y=True,
)


def normalize_projection(projection: Iterable | None):
    """Normalize projection specification to be an explicit list of flattened dict of {path.to.key: True/False,...
    (or None if projection is None to start with).

    This is used to be able to have a consistent specification of mongo projections.

    If projection is None, the output will None as well:

    >>> assert normalize_projection(None) is None

    If projection is a dict, the dict will be "flattened" to use "dot-paths" instead of nested dicts:

    >>> normalize_projection({'name': {'first': True, 'last': False}, 'age': True})
    {'name.first': True, 'name.last': False, 'age': True}


    If projection is not a dict, it will make the "equivalent" dict version of the projection.
    One difference with mongodb's projection language: Here, if you don't specify that you want "_id",
    it will explicitly specify that you DO NOT want that field (because mongodb will otherwise assume that you do!)

    >>> normalize_projection(['name.first', 'age'])
    {'name.first': True, 'age': True, '_id': False}

    But if you actually want that "_id", just say so:

    >>> normalize_projection(['name.first', 'age', '_id'])
    {'name.first': True, 'age': True, '_id': True}

    Also, if you specify a string, it will think of this as a tuple containing just that string:

    >>> normalize_projection('name.last')
    {'name.last': True, '_id': False}

    The empty projection is the one exception to "``_id`` is set to False unless named":
    it means "only ``_id``" (what pymongo 3 sent it as; pymongo 4 would send nothing,
    i.e. whole documents):

    >>> normalize_projection(())
    {'_id': True}

    """
    if projection is None:
        return None
    elif not isinstance(projection, dict):
        if isinstance(projection, str):
            projection = (projection,)
        elif isinstance(projection, Iterable) and len(projection) == 0:
            # The empty projection. pymongo 3 sent it as "only _id"; pymongo 4 sends
            # no projection at all (whole documents), so say what is meant.
            return {ID: True}
        elif projection is None:
            projection = None
        projection = dict({field: True for field in projection})
        if (
            ID not in projection
        ):  # if the projection doesn't contain the ID, we need to explicitly say this...
            projection.update(
                **{ID: False}
            )  # ... or mongo will resolve this to {ID: True}

    return dict(flatten_dict_items(projection))


def projection_union(
    projection_1: ProjectionDict,
    projection_2: ProjectionDict,
    already_flattened=False,
):
    """Flatten and merge two mongo projection dicts, OR-ing every field against a forced
    default of ``True`` -- so a field appearing in only one of the two dicts (or with a
    ``False`` value) still comes out ``True`` unless both dicts agree it's ``False``.

    >>> d = {'a': {
    ...         'a': True,
    ...         'c': {'a': True, 'u': True}
    ...         },
    ...      'b': True,
    ...      'c': False
    ...     }
    >>> dd = {'b': True, 'c': True, 'x': True, 'y': False}
    >>> assert projection_union(d, dd) == (
    ...     {'a.a': True, 'a.c.a': True, 'a.c.u': True, 'b': True, 'c': True, 'x': True, 'y': True}
    ... )

    """
    if not already_flattened:
        projection_1 = dict(flatten_dict_items(projection_1))
        projection_2 = dict(flatten_dict_items(projection_2))
    return merge_projection_dicts(projection_1, projection_2)


def projection_leaves(projection: Mapping, prefix=""):
    """``(dot.path, value)`` for every field of a projection, where a dict of ``$``
    operators (``{'$slice': 1}``, ``{'$elemMatch': ...}``) is a leaf, not a sub-path."""
    for k, v in projection.items():
        if (
            isinstance(v, Mapping)
            and v
            and not any(str(kk).startswith("$") for kk in v)
        ):
            yield from projection_leaves(v, prefix + k + ".")
        else:
            yield prefix + k, v


def _is_inclusion_flag(value) -> bool:
    """Whether a projection value is a plain include/exclude flag (not an operator or
    an expression, which do not decide the projection's mode)."""
    return isinstance(value, (bool, int))


def is_exclusion_projection(projection: ProjectionDict) -> bool:
    """Whether mongo reads ``projection`` as an *exclusion* projection ("everything but").

    Mongo decides the mode from the include/exclude flags of the fields other than
    ``_id``: any truthy one makes it an inclusion projection, otherwise it excludes.
    With ``_id`` alone, its own value decides. Operators (``$slice``...) do not count.

    >>> is_exclusion_projection({'_id': False})
    True
    >>> is_exclusion_projection({'b': False})
    True
    >>> is_exclusion_projection({'a': True, '_id': False})
    False
    >>> is_exclusion_projection({'_id': True})
    False
    >>> is_exclusion_projection({'arr': {'$slice': 1}, 'b': 0})
    True
    """
    flat = dict(projection_leaves(projection))
    flags = [v for k, v in flat.items() if k != ID and _is_inclusion_flag(v)]
    if flags:
        return not any(flags)
    if any(k != ID for k in flat):  # only operators/expressions: they include
        return False
    return not flat.get(ID, True)


def projection_returns_field(projection: ProjectionDict | None, field: str) -> bool:
    """Whether a ``find`` with ``projection`` returns the top-level ``field`` of a
    document (in full or in part).

    >>> projection_returns_field(None, '_id')  # no projection: the whole document
    True
    >>> projection_returns_field({'a': True}, '_id')  # mongo keeps _id unless told not to
    True
    >>> projection_returns_field({'a': True, '_id': False}, '_id')
    False
    >>> projection_returns_field({'a': True}, 'b')
    False
    >>> projection_returns_field({'_id': False}, 'b')  # exclusion: everything else stays
    True
    >>> projection_returns_field({'a.x': True}, 'a')  # part of it
    True
    """
    if projection is None:
        return True
    flat = dict(projection_leaves(projection))
    if field in flat:
        value = flat[field]
        return bool(value) if _is_inclusion_flag(value) else True
    if is_exclusion_projection(flat):
        return True
    return field == ID or any(
        path.startswith(field + ".") for path, v in flat.items() if v
    )


def _is_store_of_whole_collection(obj) -> bool:
    """Whether ``obj`` is a mongodol store that has the keys of its collection, all of them:
    no filter or argument for ``find``, and no wrapper that may hide or rename some."""
    from mongodol.base import MongoCollectionCollection

    def is_same(cls, *names):
        return all(
            x not in vars(obj) and getattr(type(obj), x) is getattr(cls, x)
            for x in names
        )

    while isinstance(obj, Store) and is_same(
        Store, "__iter__", "_id_of_key", "_key_of_id"
    ):  # a wrapper that maps the values at most
        obj = obj.store
    return (
        isinstance(obj, MongoCollectionCollection)
        and is_same(MongoCollectionCollection, "__iter__")
        and not any(getattr(obj, x, None) for x in ("filter", "_on_write_filter"))
        and not obj._mgc_find_kwargs
    )


def get_mongo_collection_pymongo_obj(obj=None, client_factory=mk_dflt_client):
    """Get a pymongo.collection.Collection object for a mongo collection, flexibly.

    .. code-block:: text

        get_mongo_collection_pymongo_obj()  # gives you a default mongo collection (mongodol/mongodol_test)
        get_mongo_collection_pymongo_obj('database_name/collection_name')  # does the obvious (with default host)
        get_mongo_collection_pymongo_obj(... an object that has an _mgc attribute...)  # return the _mgc attribute
        get_mongo_collection_pymongo_obj(... a reader or persister without filter...)  # the collection it uses
        get_mongo_collection_pymongo_obj(obj)  # else, asserts pymongo.collection.Collection and returns it

    >>> from mongodol.util import get_mongo_collection_pymongo_obj
    >>> c = get_mongo_collection_pymongo_obj()
    >>> c.name, c.database.name
    ('mongodol_test', 'mongodol')

    An object with an ``_mgc`` attribute has that attribute returned directly, and a
    reader or persister that has all of its collection has its collection returned:

    >>> from mongodol.base import MongoCollectionReader
    >>> get_mongo_collection_pymongo_obj(MongoCollectionReader(c)) is c
    True

    Any other store (with a filter, a limit, a wrapper...) is refused: its collection holds
    more than the store does, or other keys.

    """
    if obj is None:
        obj = mk_dflt_mgc()
    elif isinstance(obj, str):
        if obj.startswith("mongodb://"):
            raise ValueError(
                "No support (yet) for URI access. "
                "If you want to implement, see: https://pymongo.readthedocs.io/en/stable/api/pymongo/mongo_client.html"
            )
        database_name, collection_name = obj.split("/")
        # Note: Was (not working now) PyMongoCollection()[database_name][collection_name]
        db = Database(client_factory(), name=database_name)
        return PyMongoCollection(database=db, name=collection_name)
    elif hasattr(obj, "_mgc") and isinstance(obj._mgc, PyMongoCollection):
        obj = obj._mgc
    elif _is_store_of_whole_collection(obj):
        obj = obj.mgc
    elif not isinstance(obj, (PyMongoCollection, Database)) and isinstance(
        getattr(obj, "mgc", None), PyMongoCollection
    ):
        raise TypeError(
            "This store may show only a part of its collection (it has a filter, a limit, a "
            "skip or a wrapper). Give its collection instead (store.mgc), and the filter."
        )
    if not isinstance(obj, PyMongoCollection):
        raise TypeError(f"Unknown pymongo collection specification: {obj}")
    return obj
