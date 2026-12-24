"""Transformative functionality"""

from copy import deepcopy
from abc import ABC
from collections.abc import Mapping
from functools import partial, wraps
from typing import Optional, TypedDict
from collections.abc import Iterable
from dol import wrap_kvs as dol_wrap_kvs

from pymongo.results import (
    BulkWriteResult,
    DeleteResult,
    InsertManyResult,
    InsertOneResult,
    UpdateResult,
)

from dol.trans import (
    condition_function_call,
    double_up_as_factory,
    store_decorator,
)
from mongodol.base import MongoBaseStore
from mongodol.util import KeyNotUniqueError


#
# def _key_does_not_exist(store, k, v):
#     """Condition function for use in condition_function_call. Returns true iff the k is not in store"""
#     return k in not store
#
# @store_decorator
# def only_allow_keys


class PersistentObjectBase(ABC):
    """Base class to propagate a modification event through a parent-child chain structure."""

    def __init__(self, container):
        self._container = container

    def persist_data(self, *args):
        """Notify the container that this object's data has changed, by forwarding to its ``persist_data``."""
        return self._container.persist_data(self)


class PersistentDict(dict, PersistentObjectBase):
    '''Extension of a dict wich triggers an event to notify the object that contains the dict that a modification
    has been made.

    Requirement: The container object needs to implement the method "persist_data(self, data: Mapping)".

    >>> d = {
    ...     'a': 1,
    ...     'b': {'ba': 2, 'bb': 3},
    ...     'c': [
    ...         {'c1a': 4, 'c1b': 5},
    ...         {'c2a': 6, 'c2b': '7'}
    ...     ]
    ... }
    >>> class Container:
    ...     def persist_data(self, data):
    ...         """Here, you'd normally put code to ACTUALLY persist the data"""
    ...         print(f"persisting {data}")
    >>> pd = PersistentDict(Container(), d)
    >>> pd['a'] = 8
    persisting {'a': 8, 'b': {'ba': 2, 'bb': 3}, 'c': [{'c1a': 4, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['a'] == 8  # and indeed pd['a'] is 8 now!
    >>> pd['b']['ba'] = 8
    persisting {'a': 8, 'b': {'ba': 8, 'bb': 3}, 'c': [{'c1a': 4, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['b']['ba'] == 8  # and indeed pd['b']['ba'] is 8 now!
    >>> pd['c'][0]['c1a'] = 8
    persisting {'a': 8, 'b': {'ba': 8, 'bb': 3}, 'c': [{'c1a': 8, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['c'][0]['c1a'] == 8  # and indeed pd['c'][0]['c1a'] is 8 now!
    >>> pd.update({'a': 9})
    persisting {'a': 9, 'b': {'ba': 8, 'bb': 3}, 'c': [{'c1a': 8, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['a'] == 9
    >>> pd['b'].update({'ba': 9})
    persisting {'a': 9, 'b': {'ba': 9, 'bb': 3}, 'c': [{'c1a': 8, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['b']['ba'] == 9
    >>> pd['c'][0].update({'c1a': 9})
    persisting {'a': 9, 'b': {'ba': 9, 'bb': 3}, 'c': [{'c1a': 9, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['c'][0]['c1a'] == 9
    >>> pd.update([('a', 10)])
    persisting {'a': 10, 'b': {'ba': 9, 'bb': 3}, 'c': [{'c1a': 9, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['a'] == 10
    >>> pd['b'].update([('ba', 10)])
    persisting {'a': 10, 'b': {'ba': 10, 'bb': 3}, 'c': [{'c1a': 9, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['b']['ba'] == 10
    >>> pd['c'][0].update([('c1a', 10)])
    persisting {'a': 10, 'b': {'ba': 10, 'bb': 3}, 'c': [{'c1a': 10, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert pd['c'][0]['c1a'] == 10
    >>> del pd['a']
    persisting {'b': {'ba': 10, 'bb': 3}, 'c': [{'c1a': 10, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert 'a' not in pd  # indeed, 'a' no longer in pd
    >>> del pd['b']['ba']
    persisting {'b': {'bb': 3}, 'c': [{'c1a': 10, 'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert 'ba' not in pd['b']
    >>> del pd['c'][0]['c1a']
    persisting {'b': {'bb': 3}, 'c': [{'c1b': 5}, {'c2a': 6, 'c2b': '7'}]}
    >>> assert 'c1a' not in pd['c'][0]
    '''

    def __init__(self, container, wrapped_dict: Mapping):
        PersistentObjectBase.__init__(self, container)
        persistent_kwargs = {
            k: get_persistent_obj(self, v) for k, v in wrapped_dict.items()
        }
        dict.__init__(self, persistent_kwargs)

    def __setitem__(self, k, v):
        super().__setitem__(k, v)
        return self.persist_data()

    def update(self, *args, **kwargs):
        """Update like a normal dict, then persist the updated dict."""
        super().update(*args, **kwargs)
        return self.persist_data()

    def __delitem__(self, v):
        super().__delitem__(v)
        return self.persist_data()


class PersistentList(list, PersistentObjectBase):
    '''Extension of a list wich triggers an event to notify the object that contains the list that a modification
    has been made.

    Requirement: The container object needs to implement the method "persist_data(self, data: Mapping)".

    >>> l = [1, 2, 3]
    >>> class Container:
    ...     def persist_data(self, data):
    ...         """Here, you'd normally put code to ACTUALLY persist the data"""
    ...         print(f"persisting {data}")
    >>> pl = PersistentList(Container(), l)
    >>> assert pl == [1, 2, 3]  # pl is equal to [1, 2, 3]
    >>> pl.append(4)
    persisting [1, 2, 3, 4]
    >>> assert pl == [1, 2, 3, 4]  # indeed pl is now [1, 2, 3, 4]
    >>> pl.extend([5, 6])
    persisting [1, 2, 3, 4, 5, 6]
    >>> assert pl == [1, 2, 3, 4, 5, 6]
    >>> pl += [7, 8]
    persisting [1, 2, 3, 4, 5, 6, 7, 8]
    >>> assert pl == [1, 2, 3, 4, 5, 6, 7, 8]
    >>> pl[0] = 9
    persisting [9, 2, 3, 4, 5, 6, 7, 8]
    >>> assert pl == [9, 2, 3, 4, 5, 6, 7, 8]
    >>> n = pl.pop(0)
    persisting [2, 3, 4, 5, 6, 7, 8]
    >>> assert pl == [2, 3, 4, 5, 6, 7, 8]
    >>> pl.remove(2)
    persisting [3, 4, 5, 6, 7, 8]
    >>> assert pl == [3, 4, 5, 6, 7, 8]
    >>> del pl[0]
    persisting [4, 5, 6, 7, 8]
    >>> assert pl == [4, 5, 6, 7, 8]
    '''

    def __init__(self, container, iterable: Iterable):
        self._initial_iterable = iterable
        PersistentObjectBase.__init__(self, container)
        persistent_iterable = [get_persistent_obj(self, x) for x in iterable]
        list.__init__(self, persistent_iterable)

    def append(self, __object):
        """Append ``__object``, then persist the updated list."""
        super().append(__object)
        return self.persist_data()

    def extend(self, __iterable):
        """Extend with ``__iterable``, then persist the updated list."""
        super().extend(__iterable)
        return self.persist_data()

    def __iadd__(self, x):
        r = super().__iadd__(x)
        self.persist_data()
        return r

    def __setitem__(self, i, o):
        super().__setitem__(i, o)
        return self.persist_data()

    def pop(self, __index):
        """Pop the item at ``__index``, then persist the updated list."""
        r = super().pop(__index)
        self.persist_data()
        return r

    def remove(self, __value):
        """Remove the first occurrence of ``__value``, then persist the updated list."""
        super().remove(__value)
        return self.persist_data()

    def __delitem__(self, i):
        super().__delitem__(i)
        return self.persist_data()

    def deepcopy(self):
        """A deep copy of the original iterable this list was built from (not the persistent list itself)."""
        return deepcopy(self._initial_iterable)


def get_persistent_obj(container, v):
    """Wrap ``v`` in a ``PersistentDict``/``PersistentList`` if it's a mapping/iterable, else return it as is."""
    if isinstance(v, Mapping):
        return PersistentDict(container, v)
    elif isinstance(v, Iterable) and not isinstance(v, str):
        return PersistentList(container, v)
    else:
        return v


# TODO: Make trans funcs/method carry their role and find their place in wrap_kvs automatically
class PostGet:
    """``postget`` (key-aware) transform functions for ``wrap_kvs``, turning a cursor into a value."""

    @staticmethod
    def single_value_fetch_with_unicity_validation(store, k, cursor):
        """Return the single doc in ``cursor``; raise if there's none or more than one."""
        doc = next(cursor, None)
        if doc is not None:
            if (
                next(cursor, None) is not None
            ):  # TODO: Fetches! Faster way to check if there's more than one hit?
                raise KeyNotUniqueError.raise_error(k)
            # return PersistentDict(store, doc)
            return doc
        else:
            raise KeyError(f"No document found for query: {k}")

    @staticmethod
    def single_value_fetch_without_unicity_validation(store, k, cursor):
        """Return the first doc in ``cursor``; raise only if there's none (no uniqueness check)."""
        doc = next(cursor, None)
        if doc is not None:
            # return PersistentDict(store, doc)
            return doc
        else:
            raise KeyError(f"No document found for query: {k}")

    @staticmethod
    def all_docs_fetch(k, cursor, doc_collector=list):
        """Collect every doc matching ``k``, so ``s[k]`` is a collection of docs.

        The key-aware (``postget``) counterpart of :meth:`ObjOfData.all_docs_fetch`.
        ``wrap_kvs`` calls ``value_decoder`` with the value alone and ``postget`` with
        ``(key, value)``, so a store wired through ``postget`` needs this signature.
        """
        return doc_collector(cursor)


class ObjOfData:
    """``value_decoder`` (value-only) transform functions for ``wrap_kvs``."""

    @staticmethod
    def all_docs_fetch(cursor, doc_collector=list):
        """Collect every doc in ``cursor`` into ``doc_collector`` (default: a list).

        The value-only (``value_decoder``) counterpart of :meth:`PostGet.all_docs_fetch`.
        """
        # return doc_collector(map(lambda x: PersistentDict(x), cursor))
        return doc_collector(cursor)


class WriteOpResult(TypedDict):
    """The shape of a normalized mongo write-operation result (see ``normalize_result``).

    ``ids`` is there for inserts only. An unacknowledged write (write concern ``w=0``)
    confirms nothing, so it is ``ok: False`` and ``n: 0``, whatever was written.
    """

    ok: bool
    n: int
    ids: Iterable[str] | None


DFLT_METHOD_NAMES_TO_NORMALIZE = (
    "__setitem__",
    "__delitem__",
    "append",
    "extend",
    "flush",
    "commit",
)


def normalize_result(obj, *, method_names_to_normalize=DFLT_METHOD_NAMES_TO_NORMALIZE):
    """Decorator to transform a pymongo result object to a WriteOpResult object.

    :param func: [description]
    :type func: [type]
    """
    if not isinstance(obj, type):
        assert callable(obj), f"Should be callable: {obj}"
        func = obj

        @wraps(func)
        def result_mapper(*args, **kwargs):
            raw_result = func(*args, **kwargs)
            result: WriteOpResult = {"n": 0}
            if raw_result is None:
                return None
            if isinstance(raw_result, InsertOneResult):
                result["n"] = int(raw_result.acknowledged)
                result["ids"] = [str(raw_result.inserted_id)]
            elif isinstance(raw_result, InsertManyResult):
                if raw_result.acknowledged:
                    result["n"] = len(raw_result.inserted_ids)
                result["ids"] = raw_result.inserted_ids
            elif isinstance(raw_result, (DeleteResult, UpdateResult)):
                if raw_result.acknowledged:
                    result["n"] = raw_result.raw_result["n"]
            elif isinstance(raw_result, BulkWriteResult):
                if raw_result.acknowledged:
                    result["n"] = (
                        raw_result.inserted_count
                        + raw_result.upserted_count
                        + raw_result.modified_count
                        + raw_result.deleted_count
                    )
            else:
                raise NotImplementedError(
                    f"Interpretation of result type {type(raw_result)} is not implemented."
                )
            result["ok"] = result["n"] > 0
            return result

        return result_mapper
    else:  # obj is a type
        cls = obj
        for method_name in method_names_to_normalize:
            if hasattr(cls, method_name):
                setattr(
                    cls,
                    method_name,
                    normalize_result(
                        getattr(cls, method_name),
                        method_names_to_normalize=method_names_to_normalize,
                    ),
                )
        return cls


wrap_kvs = partial(dol_wrap_kvs, wrapper=MongoBaseStore)


from typing import Union
from operator import itemgetter


def _vector_to_dict(vector: Iterable, fields: Iterable[str]):
    """Zip ``fields`` and ``vector`` into a dict; meant to be used with
    ``functools.partial(_vector_to_dict, fields=fields)``.
    """
    return {k: v for k, v in zip(fields, vector)}


def _string_to_dict(value, field: str):
    """Wrap ``value`` as ``{field: value}``; meant to be used with
    ``functools.partial(_string_to_dict, field=field)``.
    """
    return {field: value}


Fields = Union[str, Iterable[str]]


def _field_base_codec(fields: Fields):
    if isinstance(fields, str):
        encoder = partial(_string_to_dict, field=fields)
        decoder = itemgetter(fields)
    else:
        encoder = partial(_vector_to_dict, fields=fields)
        decoder = itemgetter(*fields)
    return encoder, decoder


@store_decorator
def set_key_and_data_fields(
    store: Mapping = None, *, key_fields: Fields = None, data_fields: Fields = None
):
    """Decorator to set key_fields and data_fields on a store.

    This is to make it easier to get from an interface like this

    ``store[{'folder': 'path', 'file': 'name'}] = {'field1': 'value1', 'field2': 'value2'}``

    to an interface like this:

    ``store['path', 'name'] = ('value1', 'value2')``

    """
    id_of_key, key_of_id, obj_of_data, data_of_obj = None, None, None, None

    if key_fields is not None:
        id_of_key, key_of_id = _field_base_codec(key_fields)

    if data_fields is not None:
        data_of_obj, obj_of_data = _field_base_codec(data_fields)

    return wrap_kvs(
        store,
        key_encoder=id_of_key,
        key_decoder=key_of_id,
        value_decoder=obj_of_data,
        value_encoder=data_of_obj,
    )
