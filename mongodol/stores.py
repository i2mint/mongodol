"""Some useful stores for mongoDB"""

from functools import lru_cache, wraps, partial
from collections.abc import Collection, Mapping

from i2 import Sig
from pymongo import DeleteMany, InsertOne

from dol import Store, wrap_kvs
from dol.util import lazyprop

from mongodol.base import (
    MongoClientReader,
    MongoCollectionReader,
    MongoCollectionPersister,
)
from mongodol.trans import PostGet, ObjOfData, normalize_result
from mongodol.views import disable_bulk_read

single_value_fetch_with_unicity_validation = partial(
    wrap_kvs, postget=PostGet.single_value_fetch_with_unicity_validation
)
single_value_fetch_without_unicity_validation = partial(
    wrap_kvs, postget=PostGet.single_value_fetch_without_unicity_validation
)


@normalize_result
class MongoCollectionPersisterWithResultMapping(MongoCollectionPersister):
    """MongoCollectionPersister with result mapping"""


@single_value_fetch_with_unicity_validation
class MongoCollectionUniqueDocReader(MongoCollectionReader):
    """A mongo collection (kv-)reader where s[key] is the dict (a mongo doc matching the key).

    :raises KeyNotUniqueError: if the k matches more than a single unique doc.

    >>> from mongodol.stores import MongoCollectionUniqueDocReader
    >>> from mongodol.tests import data, util
    >>> test_mgc = util.populated_pymongo_collection(data.three_simple_docs)
    >>> s = MongoCollectionUniqueDocReader(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection=['n'])
    >>> assert list(s) == [{'s': 'a'}, {'s': 'b'}, {'s': 'b'}]

    And you see where the problem will be: There's two {'s': 'b'} in that listing,
    so though getting the value for {'s': 'a'} won't be a problem:

    >>> assert s[{'s': 'a'}] == {'_id': 0, 'n': 1}  # there's only one doc matching {'s': 'a'}

    ... but there's more than one doc matching {'s': 'b'}

    >>> s[{'s': 'b'}]
    Traceback (most recent call last):
      ...
    mongodol.util.KeyNotUniqueError: Key was not unique (i.e. cursor has more than one match): {'s': 'b'}

    """


@single_value_fetch_without_unicity_validation
class MongoCollectionFirstDocReader(MongoCollectionReader):
    """A mongo collection (kv-)reader where s[key] is the first key-matching value found.
    Unlike MongoCollectionUniqueDocReader, MongoCollectionFirstDocReader doesn't check for uniqueness.

    Typically, this should be used when you don't want the overhead of checking for uniqueness,
    because it doesn't matter, you like risk, or you told the mongo collection indexing system itself to
    ensure uniqueness for you.

    >>> from mongodol.stores import MongoCollectionFirstDocReader
    >>> from mongodol.tests import data, util
    >>> test_mgc = util.populated_pymongo_collection(data.three_simple_docs)
    >>> s = MongoCollectionFirstDocReader(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection=['n'])
    >>> assert list(s) == [{'s': 'a'}, {'s': 'b'}, {'s': 'b'}]

    Unlike ``MongoCollectionUniqueDocReader``, a key matching more than one doc
    doesn't raise; it just returns the first match found:

    >>> s[{'s': 'a'}]
    {'_id': 0, 'n': 1}
    >>> s[{'s': 'b'}]
    {'_id': 1, 'n': 2}

    """


# ``disable_bulk_read``: ``s[key]`` collects *all* docs matching the key into a list,
# whereas the inherited one-query bulk stream yields single docs -- so ``values()`` and
# ``items()`` must take the per-key path here to stay equal to ``s[key]``.
@disable_bulk_read
@wrap_kvs(
    postget=partial(PostGet.all_docs_fetch, doc_collector=list)
)  # list is default but explicit here to show that other choices possible
class MongoCollectionMultipleDocsReader(MongoCollectionReader):
    """A mongo collection (kv-)reader where s[key] will return the list of all key-matching docs.
    If no docs match, will return an empty list.

    >>> from mongodol.stores import MongoCollectionMultipleDocsReader
    >>> from mongodol.tests import data, util
    >>> test_mgc = util.populated_pymongo_collection(data.three_simple_docs)
    >>> s = MongoCollectionMultipleDocsReader(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection=['n'])
    >>> s[{'s': 'a'}]
    [{'_id': 0, 'n': 1}]
    >>> s[{'s': 'b'}]
    [{'_id': 1, 'n': 2}, {'_id': 2, 'n': 3}]
    >>> s[{'s': 'nonexistent'}]
    []

    """


# TODO: Use adapter pattern to generate below and above


@single_value_fetch_with_unicity_validation
class MongoCollectionUniqueDocPersister(MongoCollectionPersisterWithResultMapping):
    """A mongo collection (kv-)reader where s[key] is the dict (a mongo doc matching the key).

    :raises KeyNotUniqueError: if the k matches more than a single unique doc.

    >>> from mongodol.stores import MongoCollectionUniqueDocPersister
    >>> from mongodol.tests import util
    >>> test_mgc = util.populated_pymongo_collection([])
    >>> s = MongoCollectionUniqueDocPersister(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection={'n': True, '_id': False})
    >>> s[{'s': 'a'}] = {'n': 1}
    >>> list(s)
    [{'s': 'a'}]
    >>> s[{'s': 'a'}]
    {'n': 1}

    >>> s[{'s': 'b'}] = {'n': 2}
    >>> _ = s.mgc.insert_one({'s': 'b', 'n': 99})
    >>> s[{'s': 'b'}]
    Traceback (most recent call last):
      ...
    mongodol.util.KeyNotUniqueError: Key was not unique (i.e. cursor has more than one match): {'s': 'b'}

    """


@single_value_fetch_without_unicity_validation
class MongoCollectionFirstDocPersister(MongoCollectionPersisterWithResultMapping):
    """A mongo collection (kv-)reader where s[key] is the first key-matching value found.
    Unlike MongoCollectionUniqueDocReader, MongoCollectionFirstDocReader doesn't check for uniqueness.

    Typically, this should be used when you don't want the overhead of checking for uniqueness,
    because it doesn't matter, you like risk, or you told the mongo collection indexing system itself to
    ensure uniqueness for you.

    >>> from mongodol.stores import MongoCollectionFirstDocPersister
    >>> from mongodol.tests import util
    >>> test_mgc = util.populated_pymongo_collection([])
    >>> s = MongoCollectionFirstDocPersister(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection={'n': True, '_id': False})
    >>> s[{'s': 'a'}] = {'n': 1}
    >>> s[{'s': 'a'}]
    {'n': 1}

    A second doc matching the same key does not raise; ``s[key]`` keeps returning
    the first match found:

    >>> _ = s.mgc.insert_one({'s': 'a', 'n': 999})
    >>> s[{'s': 'a'}]
    {'n': 1}

    """


# See the ``disable_bulk_read`` note on MongoCollectionMultipleDocsReader.
@disable_bulk_read
@wrap_kvs(
    postget=partial(PostGet.all_docs_fetch, doc_collector=list)
)  # list is default but explicit here to show that other choices possible
class MongoCollectionMultipleDocsPersister(MongoCollectionPersisterWithResultMapping):
    """A mongo collection (kv-)reader where s[key] will return the list of all key-matching docs.
    If no docs match, will return an empty list.

    ``s[key] = v`` first deletes every doc matching ``key``, then inserts ``v``
    (a doc, or a collection of docs) merged with ``key``:

    >>> from mongodol.stores import MongoCollectionMultipleDocsPersister
    >>> from mongodol.tests import util
    >>> test_mgc = util.populated_pymongo_collection([])
    >>> s = MongoCollectionMultipleDocsPersister(test_mgc,
    ...     iter_projection={'s': True, '_id': False}, getitem_projection={'n': True, '_id': False})
    >>> s[{'s': 'a'}] = [{'n': 1}, {'n': 2}]
    >>> s[{'s': 'a'}]
    [{'n': 1}, {'n': 2}]

    >>> s[{'s': 'a'}] = {'n': 3}  # replaces the two docs above with just this one
    >>> s[{'s': 'a'}]
    [{'n': 3}]

    """

    def _filter_and_new_docs(self, k, v):
        assert isinstance(k, Mapping), (
            f"k (key) must be a mapping (typically a dictionary). Was:\n\tk={k}"
        )
        assert isinstance(v, Mapping) or (
            isinstance(v, Collection) and all([isinstance(i, Mapping) for i in v])
        ), (
            f"v (value) must be mappings (often dictionaries) or a collection of mappings. Were:\n\tk={k}\n\tv={v}"
        )
        # A Mapping is itself a Collection, so it must be tested for first, or a single
        # doc would be "iterated" into its field names.
        docs = [v] if isinstance(v, Mapping) else list(v)
        # Validate everything before deleting anything, so a refused write loses no data.
        return self._write_filter_for_key(k), [self._build_doc(k, doc) for doc in docs]

    def __setitem__(self, k, v):
        delete_filter, new_docs = self._filter_and_new_docs(k, v)
        self.mgc.delete_many(delete_filter)
        return self.mgc.insert_many(new_docs)

    def _setitem_requests(self, k, v):
        delete_filter, new_docs = self._filter_and_new_docs(k, v)
        if not (inserts := [*map(InsertOne, new_docs)]):  # as insert_many does
            raise TypeError(f"No documents to write under this key: {k}")
        return [DeleteMany(delete_filter), *inserts]


class MongoStore(Store):
    """A ``Store`` wrapping a ``MongoCollectionUniqueDocPersister``, built from host/db/collection names."""

    @wraps(MongoCollectionUniqueDocPersister.__init__)
    def __init__(
        self, *args, host, db_name, collection_name, mongo_client_kwargs=None, **kwargs
    ):
        mongo_client_kwargs = mongo_client_kwargs or {}
        mgc = _get_mgc(collection_name, db_name, host, **mongo_client_kwargs)
        persister = MongoCollectionUniqueDocPersister(*args, mgc=mgc, **kwargs)
        super().__init__(persister)


# class MongoStore(Store):
#     @wraps(MongoCollectionPersister.__init__)
#     def __init__(self, *args, **kwargs):
#         persister = MongoCollectionPersister(*args, **kwargs)
#         super().__init__(persister)
#
#     from_params = MongoCollectionPersister.from_params


# class MongoTupleKeyStore(MongoStore):
#     """
#     MongoStore using tuple keys.

#     >>> from mongodol.constants import DFLT_TEST_COLLECTION, DFLT_TEST_DB, DFLT_TEST_HOST
#     >>> from mongodol.util import normalize_projection
#     >>> s = MongoTupleKeyStore(
#     ...     host=DFLT_TEST_HOST,
#     ...     db_name=DFLT_TEST_DB,
#     ...     collection_name=DFLT_TEST_COLLECTION,
#     ...     iter_projection=normalize_projection(['_id', 'user'])
#     ... )
#     >>> for k in s: del s[k]
#     >>> k = (1234, 'user')
#     >>> v = {'name': 'bob', 'age': 42}
#     >>> if k in s:  # deleting all docs in tmp
#     ...     del s[k]
#     >>> assert (k in s) == False  # see that key is not in store (and testing __contains__)
#     >>> orig_length = len(s)
#     >>> s[k] = v
#     >>> assert len(s) == orig_length + 1
#     >>> assert k in list(s)
#     >>> assert s[k] == v
#     >>> assert s.get(k) == v
#     >>> assert v in list(s.values())
#     >>> assert (k in s) == True # testing __contains__ again
#     >>> del s[k]
#     >>> assert len(s) == orig_length
#     """

#     @lazyprop
#     def _key_fields(self):
#         return iter(k for k, v in self.store._iter_projection.items() if v)

#     def _id_of_key(self, k):
#         return {field: field_val for field, field_val in zip(self._key_fields, k)}

#     def _key_of_id(self, _id):
#         return tuple(_id[x] for x in self._key_fields)


# # TODO: Finish
# class MongoAnyKeyStore(MongoStore):
#     """
#     MongoStore using tuple keys.

#     >>> s = MongoAnyKeyStore(db_name=DFLT_TEST_DB, collection_name='tmp', )
#     >>> for k in s: del s[k]
#     >>> s['foo'] = {'must': 'be', 'a': 'dict'}
#     >>> s['foo']
#     {'must': 'be', 'a': 'dict'}
#     """

#     @wraps(MongoStore.__init__)
#     def __init__(self, *args, **kwargs):
#         super().__init__(*args, **kwargs)
#         assert isinstance(
#             self._key_fields, tuple
#         ), 'key_fields should be a tuple or a string'
#         assert (
#             len(self._key_fields) == 1
#         ), 'key_fields must have one and only one element (a string)'
#         self._key_field = self._key_fields[0]

#     @lazyprop
#     def _key_fields(self):
#         return self.store._key_fields

#     def _id_of_key(self, k):
#         return {self._key_field: k}

#     def _key_of_id(self, _id):
#         return _id[self._key_field]

#     def __setitem__(self, k, v):
#         if k in self:
#             del self[k]
#         super().__setitem__(k, v)


@lru_cache
def _get_db(db_name, host, **mongo_client_kwargs):
    """Get a mongo database object from a db_name and host.

    The ``host`` parameter can be a full `mongodb URI
    <http://dochub.mongodb.org/core/connections>`_, in addition to
    a simple hostname. It can also be a list of hostnames or
    URIs.
    """
    client = MongoClientReader(host=host, **mongo_client_kwargs)
    return client[db_name].db


@lru_cache
def _get_mgc(collection_name, db_name, host, **mongo_client_kwargs):
    """Get a mongo collection object from a collection_name, db_name, and host."""
    db = _get_db(db_name, host, **mongo_client_kwargs)
    return db[collection_name]
