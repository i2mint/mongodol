"""Base mongoDB data object layers"""

import re
from functools import wraps, cached_property
from typing import Optional, Union
from collections.abc import Mapping
from collections import ChainMap
from itertools import islice
from dol.base import Store

import bson
from bson.codec_options import CodecOptions
from bson.binary import UuidRepresentation
from bson.regex import Regex as BsonRegex
from pymongo import MongoClient, ReplaceOne

from dol import KvReader, Collection as DolCollection

from mongodol.constants import ID, PyMongoCollectionSpec, end_of_cursor, DFLT_TEST_DB
from mongodol.util import (
    mk_client,
    ProjectionSpec,
    normalize_projection,
    projection_union,
    is_exclusion_projection,
    projection_returns_field,
    projection_leaves,
    get_mongo_collection_pymongo_obj,
)
from mongodol.views import (
    MongoItemsView,
    MongoValuesView,
    NoBulkReadPath,
    bulk_items,
    bulk_values,
)


_QUERY_VALUE_TYPES = (re.Pattern, BsonRegex)


def operator_field_names(obj) -> list:
    """The parts of ``obj`` that make it act as a query rather than an exact match.

    That is: ``$``-prefixed field names and regular-expression values, found at any
    depth (in mappings and lists). Regexes are reported by their ``repr``.

    >>> operator_field_names({'a': 1, 'b': {'c': [{'$gt': 2}]}})
    ['$gt']
    >>> operator_field_names({'a': re.compile('x')})
    ["re.compile('x')"]
    >>> operator_field_names({'a': 1})
    []
    """
    found = []
    if isinstance(obj, _QUERY_VALUE_TYPES):
        found.append(repr(obj))
    elif isinstance(obj, Mapping):
        for field, value in obj.items():
            if isinstance(field, str) and field.startswith("$"):
                found.append(field)
            found.extend(operator_field_names(value))
    elif isinstance(obj, (list, tuple)):
        for value in obj:
            found.extend(operator_field_names(value))
    return found


#: The projection that returns only ``_id``: what an existence check wants. Spelled out
#: because pymongo 3 read ``()`` as this and pymongo 4 reads it as "no projection".
_ID_ONLY = {ID: True}


def _is_operator_expression(value) -> bool:
    return isinstance(value, Mapping) and any(
        isinstance(f, str) and f.startswith("$") for f in value
    )


#: For a collection whose codec names no UUID layout: pymongo 4's default for that
#: refuses a ``uuid.UUID`` outright, and two values encoded alike compare under any.
_COMPARISON_CODEC = CodecOptions(uuid_representation=UuidRepresentation.STANDARD)


def _codec_for_comparison(mgc) -> CodecOptions:
    """The collection's own codec (so a UUID compares as the server will see it), unless
    it has no UUID layout, which pymongo 4 cannot encode a ``uuid.UUID`` with."""
    codec = getattr(mgc, "codec_options", None)
    if (
        not isinstance(codec, CodecOptions)
        or codec.uuid_representation == UuidRepresentation.UNSPECIFIED
    ):
        return _COMPARISON_CODEC
    return codec


def _same_bson_value(a, b, codec_options: CodecOptions = _COMPARISON_CODEC) -> bool:
    """Equality as MongoDB sees it (type- and field-order-sensitive), not Python's."""
    return bson.encode({"v": a}, codec_options=codec_options) == bson.encode(
        {"v": b}, codec_options=codec_options
    )


def _satisfies_scope_value(
    value, scope_value, codec_options: CodecOptions = _COMPARISON_CODEC
) -> Optional[bool]:
    """Whether ``value`` satisfies ``scope_value``; ``None`` if that can't be decided here."""
    if not _is_operator_expression(scope_value):
        return _same_bson_value(value, scope_value, codec_options)
    if set(scope_value) == {"$eq"}:
        return _same_bson_value(value, scope_value["$eq"], codec_options)
    if set(scope_value) == {"$in"}:
        return any(
            _same_bson_value(value, x, codec_options) for x in scope_value["$in"]
        )
    return None  # other operators: not checked (use on_write_filter for such scopes)


# TODO: mgc type annotation
#  See https://stackoverflow.com/questions/66464191/referencing-a-python-class-within-its-definition-but-outside-a-method
class MongoCollectionCollection(DolCollection):
    """Base class wrapping a mongo collection with a fixed ``filter`` and ``iter_projection``."""

    def __init__(
        self,
        mgc: PyMongoCollectionSpec | DolCollection = None,
        filter: dict | None = None,
        iter_projection: dict | None = None,
        **mgc_find_kwargs,
    ):
        self.mgc = get_mongo_collection_pymongo_obj(mgc)
        self.filter = filter or {}
        self._iter_projection = iter_projection
        self._mgc_find_kwargs = mgc_find_kwargs

    def _key_query(self, k: Mapping) -> dict:
        """The mongo query for key ``k``, with dotted key fields as dot paths."""
        return _keys_query_for_mongo(k, getattr(self, "_iter_key_fields", ()))

    def _merge_with_filt(self, m: Mapping) -> dict:
        """:param args: dictionaries that are valid mongo queries
        :return:

        >>> class Mock(MongoCollectionCollection):
        ...     def __init__(self, filter):
        ...         self.filter = filter
        >>> s = Mock(filter={'a': 3, 'b': {'$in': [1, 2, 3]}})
        >>> s._merge_with_filt({'c': 'me'})
        {'$and': [{'a': 3, 'b': {'$in': [1, 2, 3]}}, {'c': 'me'}]}
        >>> s._merge_with_filt({'b': 4})
        {'$and': [{'a': 3, 'b': {'$in': [1, 2, 3]}}, {'b': 4}]}
        """
        # return {"$and": [self.filter, *args]}  # in case we want to move to handling several elements to merge
        return {"$and": [self.filter, m]}

    def __iter__(self):
        return self.mgc.find(
            filter=self.filter,
            projection=self._iter_projection,
            **self._mgc_find_kwargs,
        )

    def __len__(self):
        return self.mgc.count_documents(**self._count_kwargs)

    def __contains__(self, k: dict):
        cursor = self.mgc.find(
            self._merge_with_filt(self._key_query(k)), projection=_ID_ONLY
        )
        return next(cursor, end_of_cursor) is not end_of_cursor

    @cached_property
    def _count_kwargs(self):
        search_map = ChainMap(self._mgc_find_kwargs, dict(filter=self.filter))
        return {
            x: search_map[x]
            for x in ["filter", "skip", "limit", "hint"]
            if x in search_map
        }

    @cached_property
    def mgc_repr(self):
        """A short ``<database/collection>`` string identifying the wrapped mongo collection."""
        return f"<{self.mgc.database.name}/{self.mgc.name}>"

    def __repr__(self):
        return (
            f"{type(self).__name__}(mgc={self.mgc_repr}, filter={self.filter}, iter_projection={self._iter_projection}"
            f"{', '.join(f'{k}={v}' for k, v in self._mgc_find_kwargs.items())})"
        )


_MISSING = object()


def _project_path(value, parts):
    """The projection of ``value`` at ``parts``, or ``_MISSING`` if absent.

    Follows mongo's array projection shape: a dotted field through an array
    stays an array of projected elements (``{'a': [{'b': 7}]}``), rather than
    collapsing to no key.
    """
    if not parts:
        return value
    part = parts[0]
    if isinstance(value, Mapping):
        if part not in value:
            return _MISSING
        child = _project_path(value[part], parts[1:])
        if child is _MISSING:
            if isinstance(value[part], Mapping):
                return {part: {}}
            return _MISSING
        return {part: child}
    if isinstance(value, list):
        if not value:
            return []
        projected = []
        found = False
        for item in value:
            child = _project_path(item, parts)
            if child is _MISSING:
                projected.append({})
            else:
                projected.append(child)
                found = True
        return projected if found else _MISSING
    return _MISSING


def _merge_projected(target, source):
    """Merge two projected field trees, merging arrays element by element."""
    if isinstance(target, dict) and isinstance(source, dict):
        for name, value in source.items():
            if name in target:
                target[name] = _merge_projected(target[name], value)
            else:
                target[name] = value
        return target
    if isinstance(target, list) and isinstance(source, list):
        merged = []
        for index in range(max(len(target), len(source))):
            if index < len(target) and index < len(source):
                merged.append(_merge_projected(target[index], source[index]))
            elif index < len(target):
                merged.append(target[index])
            else:
                merged.append(source[index])
        return merged
    if isinstance(target, dict) and not target:
        return source
    if isinstance(source, dict) and not source:
        return target
    return source


def _project_fields(doc, fields) -> dict:
    """The part of ``doc`` named by ``fields``, with dotted fields nested as mongo
    returns them from a projection (``{'a': {'b': 1}}`` for ``'a.b'``), preserving
    arrays along dotted paths."""
    projected = {}
    for field in fields:
        contribution = _project_path(doc, field.split("."))
        if contribution is not _MISSING:
            projected = _merge_projected(projected, contribution)
    return projected


def _without_paths(
    doc: dict, paths, *, prune_empty: bool = False, value_projection=None
) -> dict:
    """A copy of ``doc`` without the given dot-paths (copying only the dicts on them).

    With ``prune_empty``, dicts left empty by the removal go too, as a mongo
    projection that does not return the only field of a sub-document does.
    Arrays keep their envelopes and element positions when ``value_projection``
    returns a field under the same parent (mongo's inclusion projection keeps
    ``{}`` placeholders for array elements without the projected field).

    >>> _without_paths({'a': {'x': 1, 'c': 2}, 'b': 3}, ['a.c'])
    {'a': {'x': 1}, 'b': 3}
    >>> _without_paths({'a': {'c': 2}}, ['a.c'], prune_empty=True)
    {}
    """
    doc = dict(doc)

    def keep_empty(prefix):
        return value_projection is not None and projection_returns_field(
            value_projection, ".".join(prefix)
        )

    def remove_from_list(items, parts, prefix):
        updated = []
        for item in items:
            if isinstance(item, Mapping):
                child = dict(item)
                remove(child, parts, prefix)
                if prune_empty and not child and not keep_empty(prefix):
                    continue
                updated.append(child)
            elif isinstance(item, list):
                nested = remove_from_list(item, parts, prefix)
                if prune_empty and not nested and not keep_empty(prefix):
                    continue
                updated.append(nested)
            else:
                updated.append(item)
        return updated

    def remove(node, parts, prefix=()):
        if len(parts) == 1:
            node.pop(parts[0], None)
            return
        field_prefix = prefix + (parts[0],)
        child = node.get(parts[0])
        if isinstance(child, Mapping):
            child = dict(child)
            remove(child, parts[1:], field_prefix)
            if prune_empty and not child and not keep_empty(field_prefix):
                node.pop(parts[0], None)
            else:
                node[parts[0]] = child
        elif isinstance(child, list):
            updated = remove_from_list(child, parts[1:], field_prefix)
            if prune_empty and not updated and not keep_empty(field_prefix):
                node.pop(parts[0], None)
            else:
                node[parts[0]] = updated

    for path in paths:
        remove(doc, path.split("."))
    return doc


def _keys_query_for_mongo(k: Mapping, key_fields) -> dict:
    """``k`` ready to use as a mongo query.

    A key field with a dot (``a.b``) comes back from a projection nested
    (``{'a': {'b': 1}}``), so it must be turned back into a dot path for mongo
    to match on the field and not on the whole ``a`` sub-document. Key fields
    without a dot keep their value as is (a sub-document value stays an exact
    match), and a leaf value is not descended into.
    """
    dotted = {field for field in key_fields if isinstance(field, str) and "." in field}
    if not dotted:
        return dict(k)
    prefixes = set()
    for path in dotted:
        parts = path.split(".")
        for i in range(1, len(parts)):
            prefixes.add(".".join(parts[:i]))

    pairs = []

    def add(prefix, value):
        pairs.append((prefix, value))

    def relevant(path):
        return path in dotted or path in prefixes

    def walk(prefix, value):
        if prefix in dotted:
            add(prefix, value)
        elif prefix in prefixes and isinstance(value, Mapping):
            # An empty sub-document is an equality constraint, not a container
            # with no dotted fields to visit; keep it as the predicate instead
            # of dropping it. Operator expressions on a parent field (for
            # example ``{"$exists": True}``) also target that field, so leave
            # them intact instead of turning ``$exists`` into a dotted name.
            if not value or _is_operator_expression(value):
                add(prefix, value)
            elif all(relevant(f"{prefix}.{name}") for name in value):
                for name, sub in value.items():
                    walk(f"{prefix}.{name}", sub)
            else:
                # The mapping carries predicates unrelated to the configured
                # dotted fields; keep its exact-subdocument semantics instead
                # of flattening sibling names into fields.
                add(prefix, value)
        else:
            add(prefix, value)

    for name, value in k.items():
        if isinstance(name, str):
            walk(name, value)
        else:
            add(name, value)

    names = [name for name, _ in pairs]
    if len(names) != len(set(names)):
        # Distinct input predicates normalise to the same dot path. Keep both
        # as conjuncts; a single mapping entry would silently drop one.
        return {"$and": [{name: value} for name, value in pairs]}
    return dict(pairs)


class MongoCollectionReader(MongoCollectionCollection, KvReader):
    """A base class to read from a mongo collection, or subset thereof, with the Mapping
    (i.e. dict-like) interface.

    Some examples below. For examples using actual data (with setup and tear down)
    see the tests/ folder.

    >>> from pymongo import MongoClient
    >>> s = MongoCollectionReader(MongoClient()['mongodol']['mongodol_test'])
    >>> list_of_keys = list(s)
    >>> fake_key = {'_id': 'this key does not exist'}
    >>> fake_key in s
    False

    It's important to note that ``s[k]`` (for any base MongoCollectionReader instance ``s``) returns a Cursor,
    and will always return a Cursor, no matter what key ``k`` you ask for
    -- as long as the key is a valid mapping (dict usually).
    This cursor is a (pymongo) object that is used to iterate over the results of the ``k`` lookup.
    It may yield no results what-so-ever, or one, or many.

    >>> v = s[fake_key]
    >>> type(v).__name__
    'Cursor'
    >>> len(list(v))  # but the cursor yields no results
    0

    Indeed, ``MongoCollectionReader`` is really meant to provide a low level key-value interface to a mongo collection
    that is really meant to be wrapped in order to produce the actual key-value interfaces one needs.
    You shouldn't think of it's instances as a normal dict where any request for the value under a key,
    for a key that doesn't exist, will result in a ``KeyError``.
    Note that this means that ``s.get(k, default)`` will never result in the default being returned,
    since there are no missing keys here; only empty results (cursors that don't yield anything).

    >>> v = s.get(fake_key, {'the': 'default'})
    >>> assert v != {'the': 'default'}

    ``s.keys()``, ``s.values()``, and ``s.items()`` are ``collections.abc.MappingViews`` instances
    (specialized for mongo -- see :mod:`mongodol.views`: they fetch the whole collection in
    a single query, and keep doing so, correctly, when the store is wrapped by ``dol``).

    >>> assert type(s.keys()) == s.KeysView
    >>> assert type(s.values()) == s.ValuesView
    >>> assert type(s.items()) == s.ItemsView

    Recall that ``collections.abc.MappingViews`` have many set-like functionalities:

    >>> fake_key in s.keys()
    False
    >>> a_list_of_fake_keys = [{'_id': 'fake_key'}, {'_id': 'yet_another'}]
    >>> s.keys().isdisjoint(a_list_of_fake_keys)
    True
    >>> s.keys() & a_list_of_fake_keys
    set()
    >>> fake_value = {'data': "this does not exist"}
    >>> fake_value in s.values()
    False
    >>> fake_item = (fake_key, fake_value)
    >>> fake_item in s.items()
    False

    Note though that since keys and values are both dictionaries in mongo, some of these set-like functionalities
    might not work (complaints such as ``TypeError: unhashable type: 'dict'``),
    such as:

    >>> s.keys() | a_list_of_fake_keys
    Traceback (most recent call last):
        ...
    TypeError: unhashable type: 'dict'

    But you can take care of that in higher level wrappers that have hashable keys and/or values.

    """

    _projections_are_flattened = False

    #: Views that resolve the bulk-read fast path through any ``dol`` wrapper chain,
    #: rather than through blind attribute delegation. See :mod:`mongodol.views`.
    ValuesView = MongoValuesView
    ItemsView = MongoItemsView

    def __init__(
        self,
        mgc: PyMongoCollectionSpec | KvReader = None,
        filter: dict | None = None,
        iter_projection: ProjectionSpec = (ID,),
        getitem_projection: ProjectionSpec = None,
        **mgc_find_kwargs,
    ):
        if isinstance(iter_projection, str):
            iter_projection = (iter_projection,)  # a str is one field, not chars
        if iter_projection is not None and not isinstance(iter_projection, dict):
            iter_projection = {k: True for k in iter_projection}
        if iter_projection == {}:  # pymongo 4 reads {} as "whole documents"
            iter_projection = dict(_ID_ONLY)
        super().__init__(
            mgc=mgc,
            filter=filter,
            iter_projection=iter_projection,
            **mgc_find_kwargs,
        )
        if isinstance(getitem_projection, str):
            getitem_projection = (getitem_projection,)  # a str is one field, not chars
        if getitem_projection is not None and not isinstance(getitem_projection, dict):
            getitem_projection = {
                k: True for k in getitem_projection
            }  # mongo semantics: _id stays
        if getitem_projection is not None and len(getitem_projection) == 0:
            getitem_projection = dict(_ID_ONLY)  # pymongo 4 reads empty as "everything"
        self._getitem_projection = getitem_projection

    def __getitem__(self, k):
        assert isinstance(k, Mapping), (
            f"k (key) must be a mapping (typically a dictionary). Was:\n\tk={k}"
        )
        return self.mgc.find(
            filter=self._merge_with_filt(self._key_query(k)),
            projection=self._getitem_projection,
        )

    def contains_value(self, v):
        """Bulk-read counterpart of ``__contains__`` for values: is there a doc matching ``v``?"""
        cursor = self.mgc.find(
            filter=self._merge_with_filt(v),
            projection=_ID_ONLY,
            **self._mgc_find_kwargs,
        )
        return next(cursor, end_of_cursor) is not end_of_cursor

    def iter_values(self):
        """Bulk-read all values in a single ``find`` query (see the module's bulk-read protocol)."""
        return self.mgc.find(
            filter=self.filter,
            projection=self._getitem_projection,
            **self._mgc_find_kwargs,
        )

    def contains_item(self, item):
        """Bulk-read counterpart of ``__contains__`` for ``(key, value)`` pairs."""
        k, v = item
        # TODO: How do we have cursor return no data (here still has _id)
        cursor = self.mgc.find(
            filter=dict(v, **self._merge_with_filt(self._key_query(k))),
            projection=_ID_ONLY,
            **self._mgc_find_kwargs,
        )
        return next(cursor, end_of_cursor) is not end_of_cursor

    def iter_items(self):
        """Bulk-read all ``(key, value)`` pairs, usually in a single ``find`` query: the key
        is the doc's key fields, the value is the doc as ``getitem_projection`` returns it
        (so key fields that projection returns stay in the value, the others are stripped).

        :raises NoBulkReadPath: when no bulk read can match the per-key reads, so that
            ``items()`` falls back to those. Raised here, before any iteration.
        """
        if not self._items_need_two_reads:
            return self._iter_items_in_one_read()
        if not self._items_can_join_on_id:
            raise NoBulkReadPath("These keys do not identify their document by _id")
        return self._iter_items_joined_on_id()

    def _iter_items_in_one_read(self):
        cursor = self.mgc.find(
            filter=self.filter,
            projection=self._items_projection,
            **self._mgc_find_kwargs,
        )
        key_fields = self._iter_key_fields
        not_in_values = self._read_fields_not_in_values
        excluded_inside_keys = self._exclusions_inside_key_fields
        value_uses_exclusions = (
            isinstance(self._getitem_projection, Mapping)
            and is_exclusion_projection(self._getitem_projection)
        )
        for doc in cursor:
            key = _project_fields(doc, key_fields)
            dotted = [field for field in not_in_values if "." in field]
            for field in not_in_values:
                if "." not in field:
                    doc.pop(field, None)
            if dotted:
                # An exclusion value projection keeps the empty parent of an
                # excluded dotted field (mongo returns ``{'a': {}}``), while an
                # inclusion projection omits a parent it did not return.
                doc = _without_paths(
                    doc,
                    dotted,
                    prune_empty=not value_uses_exclusions,
                    value_projection=self._getitem_projection,
                )
            if excluded_inside_keys:
                doc = _without_paths(doc, excluded_inside_keys)
            yield (key, doc)

    @cached_property
    def _items_need_two_reads(self) -> bool:
        """Whether one read cannot give both keys and values: the keys are not a list of
        named fields (``None`` or an exclusion ``iter_projection``), or the values use a
        projection operator (``$slice``...), which does not merge with another projection.
        """
        iter_projection = self._iter_projection
        if iter_projection is None:
            return True
        if is_exclusion_projection(normalize_projection(iter_projection)):
            return True
        return any(
            not isinstance(value, (bool, int))
            for _, value in projection_leaves(self._getitem_projection or {})
        )

    @cached_property
    def _items_can_join_on_id(self) -> bool:
        """Whether every key holds its document's whole ``_id``. Without it, ``self[k]``
        picks (or refuses) among all documents matching ``k``, which a join cannot copy.
        """
        projections = (self._iter_projection or {}, self._getitem_projection or {})
        return (
            bool(projections[0].get(ID, True))
            and not any(
                path.startswith(ID + ".")
                for projection in projections
                for path, _ in projection_leaves(projection)
            )
            and not {"return_key", "show_record_id"} & set(self._mgc_find_kwargs)
        )

    def _iter_items_joined_on_id(self, *, batch_size: int = 1000):
        """``iter_items`` as two reads, keys then values, joined on ``_id``: the server
        applies each projection itself."""

        def with_id(projection):
            """``projection``, but returning ``_id`` (``None``: the whole document)."""
            if projection is None:
                return None
            return {k: v for k, v in projection.items() if k != ID or v} or None

        def returns_id(projection):
            return projection is None or bool(dict(projection).get(ID, True))

        codec = self.mgc.codec_options  # keeps any custom types of the collection
        if codec.uuid_representation == UuidRepresentation.UNSPECIFIED:
            codec = codec.with_options(uuid_representation=UuidRepresentation.STANDARD)

        def id_of(doc):  # as bytes: an _id may be an unhashable document
            return bson.encode({ID: doc[ID]}, codec_options=codec)

        keys = self.mgc.find(
            filter=self.filter,
            projection=with_id(self._iter_projection),
            **self._mgc_find_kwargs,
        )
        read_kwargs = {
            k: v
            for k, v in self._mgc_find_kwargs.items()
            if k not in ("skip", "limit", "sort")  # the keys read already applied them
        }
        while batch := list(islice(keys, batch_size)):
            among = {ID: {"$in": [doc[ID] for doc in batch]}}
            values = {
                id_of(doc): doc
                for doc in self.mgc.find(
                    filter={"$and": [self.filter or {}, among]},
                    projection=with_id(self._getitem_projection),
                    **read_kwargs,
                )
            }
            for key in batch:
                value = values.get(id_of(key))
                if value is None:  # deleted between the two reads
                    continue
                if not returns_id(self._getitem_projection):
                    value = {k: v for k, v in value.items() if k != ID}
                yield (key, value)

    @cached_property
    def _exclusions_inside_key_fields(self):
        """Sub-paths of key fields an exclusion ``getitem_projection`` drops: the read
        keeps them (the key needs them), so ``iter_items`` drops them from the value."""
        gp = self._getitem_projection
        if not isinstance(gp, Mapping) or not is_exclusion_projection(gp):
            return ()
        return tuple(
            path
            for path, value in projection_leaves(gp)
            if not value
            and any(path.startswith(key + ".") for key in self._iter_key_fields)
        )

    @cached_property
    def _read_fields_not_in_values(self):
        """The fields ``iter_items`` reads but ``__getitem__`` does not return, so
        ``items()`` strips them from its values -- and only those, so that
        ``dict(items())[k] == self[k]`` (see #9). These are key fields, and ``_id``,
        which merging the two projections turns back on (see #23).
        """
        return tuple(
            field
            for field in dict.fromkeys((*self._iter_key_fields, ID))
            if not projection_returns_field(self._getitem_projection, field)
        )

    @cached_property
    def _items_projection(self):
        """The one projection ``iter_items`` reads with: the key fields plus whatever
        ``__getitem__`` would return.
        """
        iter_projection = self._iter_projection
        getitem_projection = self._getitem_projection
        if iter_projection is None or getitem_projection is None:
            return None
        if isinstance(getitem_projection, Mapping) and is_exclusion_projection(
            getitem_projection
        ):
            # "Everything but": stop excluding the key fields, so they come back too.
            # (A union would OR the exclusions into inclusions and invert the projection.)
            kept_exclusions = {
                path: value
                for path, value in dict(projection_leaves(getitem_projection)).items()
                if not any(
                    path == key or path.startswith(key + ".")
                    for key in self._iter_key_fields
                )
            }
            return kept_exclusions or None
        if not isinstance(iter_projection, Mapping):
            iter_projection = {k: True for k in iter_projection}
        if not isinstance(getitem_projection, Mapping):
            getitem_projection = {k: True for k in getitem_projection}
        return projection_union(
            iter_projection,
            getitem_projection,
            already_flattened=self._projections_are_flattened,
        )

    @cached_property
    def key_fields(self):
        """The field names (from ``iter_projection``) that make up a key."""
        _iter_projection = normalize_projection(self._iter_projection)
        return tuple(field for field, flag in _iter_projection.items() if flag)

    @cached_property
    def _iter_key_fields(self):
        """The fields of the keys ``__iter__`` yields: those ``iter_projection`` asks
        for, plus ``_id``, which mongo returns unless told not to. (Read from the
        projection, not from ``key_fields``, which a subclass may set to any spec.)
        """
        projection = normalize_projection(self._iter_projection)
        fields = tuple(field for field, flag in projection.items() if flag)
        if fields and ID not in projection:
            fields = (ID, *fields)
        return fields

    @cached_property
    def val_fields(self):
        """The field names (from ``getitem_projection``) that make up a value, or None if unset."""
        if self._getitem_projection is None:
            return None
        else:
            _getitem_projection = normalize_projection(self._getitem_projection)
            return tuple(
                field
                for field in _getitem_projection
                if _getitem_projection[field] is True
            )

    @classmethod
    def from_params(
        cls,
        db_name: str = DFLT_TEST_DB,
        collection_name: str = "test",
        mongo_client: dict | None = None,
        filter: dict | None = None,
        iter_projection: ProjectionSpec = (ID,),
        getitem_projection: ProjectionSpec = None,
        **mgc_find_kwargs,
    ):
        """Make an instance from db/collection names and connection params, instead of a live mongo collection object."""
        if mongo_client is None:
            mongo_client = mk_client()
        elif isinstance(mongo_client, dict):
            mongo_client = mk_client(**mongo_client)

        return cls(
            mgc=mongo_client[db_name][collection_name],
            filter=filter,
            iter_projection=iter_projection,
            getitem_projection=getitem_projection,
            **mgc_find_kwargs,
        )

    def distinct(self, key, filter=None, **kwargs):
        """The distinct values of ``key`` across docs matching ``filter`` (merged with this store's own filter)."""
        # TODO: Check if this is correct (what about $ cases?): filter=m._merge_with_filt(filter)
        return self.mgc.distinct(
            key, filter=self._merge_with_filt(filter or {}), **kwargs
        )

    unique = distinct

    def aggregate(self, pipeline, **kwargs):
        """Run a mongo aggregation ``pipeline``, prefixed with a ``$match`` on this store's filter."""
        _pipeline = pipeline.copy()
        _pipeline.insert(0, {"$match": self.filter})
        return self.mgc.aggregate(_pipeline, **kwargs)


class MongoCollectionFieldsReader(MongoCollectionReader):
    """A base class to read from a mongo collection, or subset thereof, with the Mapping (i.e. dict-like) interface.

    An "easier" interface for the common case where we just want to specify fixed fields for keys and vals.

    """

    _projections_are_flattened = True

    def __init__(
        self,
        mgc: PyMongoCollectionSpec | KvReader = None,
        filter: dict | None = None,
        key_fields: ProjectionSpec = (ID,),
        val_fields: ProjectionSpec = None,
    ):
        super().__init__(
            mgc=mgc,
            filter=filter,
            iter_projection=normalize_projection(key_fields),
            getitem_projection=normalize_projection(val_fields),
        )
        self.key_fields = key_fields
        self.val_fields = val_fields


class MongoCollectionPersister(MongoCollectionReader):
    """base class to read from and write to a mongo collection, or subset thereof, with the MutableMapping interface.

    >>> from mongodol.util import mk_dflt_mgc
    >>> mongo_collection_obj = mk_dflt_mgc()
    >>> s = MongoCollectionPersister(mongo_collection_obj, getitem_projection={'_id': False})
    >>> for k in s:  # deleting all docs in default collection
    ...     del s[k]
    >>> k = {'_id': 'foo'}
    >>> v = {'val': 'bar'}
    >>> k in s  # see that key is not in store (and testing __contains__)
    False
    >>> len(s)
    0
    >>> s[k] = v
    >>> len(s)
    1
    >>> list(s)
    [{'_id': 'foo'}]

    Since this is a base mongo store, the values are cursors, so to get an actual value, you need to fetch the first doc

    >>> next(s[k])
    {'val': 'bar'}
    >>> next(s.get(k))
    {'val': 'bar'}

    Remember (see ``MongoCollectionReader`` docs) that ``s.get`` will never reach its default since
    the reader will always return a cursor (possibly empty).
    So in the following case, we should get an empty cursor (not a default value)

    >>> list(s.get({'not': 'a key'}, {'default': 'val'}))  # testing s.get with default
    []


    >>> list(s.values())
    [{'val': 'bar'}]
    >>> k in s  # testing __contains__ again
    True
    >>> k in s.keys()  # test the contains capability of s.keys() (a MongoKeysView instance)
    True
    >>> del s[k]
    >>> len(s)
    0

    >>> # Making a persister whose keys are 2-dimensional and values are 3-dimensional
    >>> from mongodol.util import normalize_projection
    >>> s = MongoCollectionPersister(mongo_collection_obj,
    ...                     iter_projection={'first': True, 'last': True, '_id': False},
    ...                     getitem_projection=normalize_projection(('yob', 'proj', 'bdfl')))
    >>> for _id in s:  # deleting all docs in tmp
    ...     del s[_id]
    >>> # writing two items
    >>> s[{'first': 'Guido', 'last': 'van Rossum'}] = {'yob': 1956, 'proj': 'python', 'bdfl': False}
    >>> s[{'first': 'Vitalik', 'last': 'Buterin'}] = {'yob': 1994, 'proj': 'ethereum', 'bdfl': True}
    >>> # Seeing that those two items are there
    >>> for key, val in s.items():
    ...     print(f"{key} --> {val}")
    {'first': 'Guido', 'last': 'van Rossum'} --> {'yob': 1956, 'proj': 'python', 'bdfl': False}
    {'first': 'Vitalik', 'last': 'Buterin'} --> {'yob': 1994, 'proj': 'ethereum', 'bdfl': True}

    Writes stay inside the store's scope: a key or value that contradicts a field
    of the write filter (``on_write_filter``, else ``filter``) raises
    ``ValueError``. Fields scoped with operators other than ``$eq``/``$in`` (such
    as ``$ne``, ``$gt``) are NOT checked and such writes are let through: give
    those stores an ``on_write_filter`` with plain values. Keys used to replace or
    delete docs may not contain ``$``-operators or regexes (pass
    ``allow_operators_in_write_keys=True``, or set it as a class attribute, to allow
    them), and those queries are confined by ``filter`` and ``on_write_filter``.
    Reads (``s[k]``, ``k in s``) still accept query keys, always within ``filter``.

    """

    #: Whether keys given to write/delete operations may contain ``$``-operators.
    allow_operators_in_write_keys = False

    def __init__(
        self,
        mgc: PyMongoCollectionSpec | KvReader = None,
        filter: dict | None = None,
        on_write_filter: dict | None = None,
        iter_projection: ProjectionSpec = (ID,),
        getitem_projection: ProjectionSpec = None,
        *,
        allow_operators_in_write_keys: Optional[bool] = None,
        **mgc_find_kwargs,
    ):
        super().__init__(
            mgc=mgc,
            filter=filter,
            iter_projection=iter_projection,
            getitem_projection=getitem_projection,
            **mgc_find_kwargs,
        )
        self._on_write_filter = on_write_filter
        if allow_operators_in_write_keys is not None:
            self.allow_operators_in_write_keys = allow_operators_in_write_keys

    def __setitem__(self, k, v):
        assert isinstance(k, Mapping) and isinstance(v, Mapping), (
            f"k (key) and v (value) must both be mappings (often dictionaries). Were:\n\tk={k}\n\tv={v}"
        )
        return self.mgc.replace_one(
            filter=self._write_filter_for_key(k),
            replacement=self._build_doc(k, v),
            upsert=True,
        )

    def __delitem__(self, k):
        assert isinstance(k, Mapping), (
            f"k (key) must be a mapping (most often a dictionary). Were:\n\tk={k}"
        )
        if len(k) > 0:
            return self.mgc.delete_one(self._write_filter_for_key(k))
        else:
            raise KeyError(f"You can't remove that key: {k}")

    def _write_filter_for_key(self, k: Mapping) -> dict:
        """The query selecting the doc(s) that a write/delete of key ``k`` targets.

        Refuses query-shaped keys (``$``-operators, regexes) unless
        ``allow_operators_in_write_keys``, since such a key would select arbitrary
        docs of the scope. The query is confined by ``filter`` and, when set,
        ``on_write_filter``.
        """
        if not self.allow_operators_in_write_keys:
            operators = operator_field_names(k)
            if operators:
                raise ValueError(
                    f"Keys used to write or delete may not contain query operators "
                    f"or patterns ({', '.join(sorted(set(operators)))}). Key was: {k}"
                )
        on_write_filter = getattr(self, "_on_write_filter", None)
        query_key = self._key_query(k)
        if on_write_filter:
            return {"$and": [self.filter, on_write_filter, query_key]}
        return self._merge_with_filt(query_key)

    def append(self, v):
        """Insert a single doc ``v``, merged with ``on_write_filter`` if set, else this store's filter."""
        assert isinstance(v, Mapping), (
            f" v (value) must be a mapping (often a dictionary). Were:\n\tv={v}"
        )
        return self.mgc.insert_one(self._build_doc(v))

    def extend(self, values):
        """Insert several docs ``values``, each merged with ``on_write_filter`` if set, else this store's filter."""
        assert all([isinstance(v, Mapping) for v in values]), (
            f" values must be mappings (often dictionaries)"
        )
        if values:
            return self.mgc.insert_many([self._build_doc(v) for v in values])

    def _build_doc(self, *args):
        def merge_doc_elements_with_filter():
            scope = self._on_write_filter or self.filter
            dotted = [f for f in scope if isinstance(f, str) and "." in f]
            if dotted:
                raise ValueError(
                    f"Can't write through a scope with dotted fields {dotted}: "
                    "give an on_write_filter with nested documents instead."
                )
            d = dict(scope)
            codec = _codec_for_comparison(self.mgc)
            for v in args:
                if v is None:
                    v = {}
                assert isinstance(v, Mapping), (
                    f" v (value) must be a mapping (often a dictionary). Were:\n\tv={v}"
                )
                for field, value in v.items():
                    if (
                        field in scope
                        and _satisfies_scope_value(value, scope[field], codec) is False
                    ):
                        raise ValueError(
                            f"Field {field!r} is {value!r}, which contradicts this "
                            f"store's write scope ({field!r}: {scope[field]!r})."
                        )
                d = dict(d, **v)
            return d

        doc = merge_doc_elements_with_filter()
        is_invalid = (
            len(
                [
                    x
                    for x in doc.values()
                    if isinstance(x, Mapping)
                    and len([k for k in x.keys() if "$" in k]) > 0
                ]
            )
            > 0
        )
        if is_invalid:
            raise ValueError("The doc contains some query-specific values.")
        return doc

    def persist_data(self, data):
        """Write ``data`` (a doc with an ``_id``) under the key ``{ID: data[ID]}``."""
        return self.__setitem__({ID: data[ID]}, data)

    def _setitem_requests(self, k, v) -> list:
        """What ``self[k] = v`` asks of the collection, as requests for a bulk write.

        To be overridden along with ``__setitem__``, by a store that writes otherwise.
        """
        assert isinstance(k, Mapping) and isinstance(v, Mapping), (
            f"k (key) and v (value) must both be mappings (often dictionaries). Were:\n\tk={k}\n\tv={v}"
        )
        return [
            ReplaceOne(
                filter=self._write_filter_for_key(k),
                replacement=self._build_doc(k, v),
                upsert=True,
            )
        ]


# class MongoAppendablePersister(MongoCollectionPersister):
#     """MongoCollectionPersister endowed with an append and an extend that will write any dict (doc) to the collection
#     (as is, with no key-value validation)"""
#
#     def append(self, v):
#         return self._mgc.insert_one(v)
#
#     def extend(self, items):
#         return self._mgc.insert_many(items)


class MongoClientReader(KvReader):
    """A ``Mapping`` view of a mongo client. Keys are database names, values are
    ``MongoDbReader`` instances for the corresponding database.

    Takes the same arguments as ``pymongo.MongoClient``.

    >>> from mongodol.base import MongoClientReader, MongoDbReader
    >>> from mongodol.util import mk_dflt_mgc
    >>> _ = mk_dflt_mgc().insert_one({'x': 1})  # ensure the default db/collection exist
    >>> client_reader = MongoClientReader()
    >>> 'mongodol' in client_reader
    True
    >>> db_reader = client_reader['mongodol']
    >>> isinstance(db_reader, MongoDbReader)
    True

    """

    @wraps(MongoClient.__init__)
    def __init__(self, *mongo_client_args, **mongo_client_kwargs):
        self._mongo_client = mk_client(*mongo_client_args, **mongo_client_kwargs)

    def __iter__(self):
        yield from self._mongo_client.list_database_names()

    def __getitem__(self, k):
        return MongoDbReader(
            db_name=k, mongo_client=self._mongo_client
        )  # or just wrap self._mongo_client[k]?


class MongoDbReader(KvReader):
    """Base Mongo Db Reader. Keys are collection names and values are collection store instances.

    :param db_name: Name of db
    :param mk_collection_store: Function that is called on a key (collection name) to make the
        collection store instance.
        Use mk_collection_store to define what kind of collection stores you want to make.
        Will be called with only one unnamed argument; the collection name.
        Use custom classes here, and/or partials (curried functions) thereof, to fix any parameters you want to fix.
    :param mongo_client: MongoClient instance, kwargs to make it (``MongoClient(**kwargs)``), or callable to make it
    :param mongo_client_kwargs: ``**kwargs`` to make a MongoClient, that is used if mongo_client is callable

    >>> from mongodol.base import MongoDbReader
    >>> from mongodol.util import mk_dflt_mgc
    >>> _ = mk_dflt_mgc().insert_one({'x': 1})  # ensure the default db/collection exist
    >>> db_reader = MongoDbReader()
    >>> 'mongodol_test' in db_reader
    True

    """

    def __init__(
        self,
        db_name=DFLT_TEST_DB,
        mk_collection_store=MongoCollectionReader,
        mongo_client=None,
        **mongo_client_kwargs,
    ):
        if mongo_client is None:
            self._mongo_client = mk_client(**mongo_client_kwargs)
        elif isinstance(mongo_client, dict):
            self._mongo_client = mk_client(**mongo_client)
        else:
            self._mongo_client = mongo_client
        self._db_name = db_name
        self.db = self._mongo_client[db_name]
        self.collection_store_cls = mk_collection_store

    def __iter__(self):
        yield from self.db.list_collection_names()

    def __getitem__(self, k):
        return self.collection_store_cls(self.db[k])


class MongoBaseStore(Store):
    """A ``Store`` that forwards the mongo bulk-read protocol through its transforms.

    Historically this was the *only* way to get ``values()``/``items()`` to honour a
    wrapper's transforms -- hence ``mongodol.trans.wrap_kvs``, which uses it as the
    wrapper class. It is no longer needed for that: :mod:`mongodol.views` resolves the
    bulk path through any wrapper chain, so plain ``dol.wrap_kvs`` now works too. It is
    kept because it also forwards the write-side bulk methods (``append``/``extend``),
    and because code may call ``iter_values()``/``contains_value()`` directly.
    """

    def contains_value(self, v):
        """Forward ``contains_value`` to the wrapped store, transforming ``v`` first."""
        return self.store.contains_value(self._data_of_obj(v))

    def iter_values(self):
        """Bulk-read all values, transforming each with ``_obj_of_data``."""
        return map(self._obj_of_data, bulk_values(self.store))

    def contains_item(self, item):
        """Forward ``contains_item`` to the wrapped store, transforming key and value first."""
        k, v = item
        return self.store.contains_item((self._id_of_key(k), self._data_of_obj(v)))

    def iter_items(self):
        """Bulk-read all ``(key, value)`` pairs, transforming each with ``_key_of_id``/``_obj_of_data``."""
        return (
            (self._key_of_id(key), self._obj_of_data(doc))
            for key, doc in bulk_items(self.store)
        )

    def append(self, v):
        """Forward ``append`` to the wrapped store, transforming ``v`` first."""
        return self.store.append(self._data_of_obj(v))

    def extend(self, values):
        """Forward ``extend`` to the wrapped store, transforming each value first."""
        return self.store.extend(list(map(self._data_of_obj, values)))

    def persist_data(self, data, key=None):
        """Write ``data`` under ``key``, through this wrapper's own ``__setitem__``.

        Unlike the leaf's ``persist_data`` (a thin ``{ID: data[ID]} -> data`` shortcut),
        this routes through ``self[key] = data``, so it applies ``_id_of_key``/
        ``_data_of_obj`` instead of bypassing them (see i2mint/mongodol#11).

        ``key`` defaults to being inferred from ``data[ID]``, for backward compatibility
        with the previous leaf-bound behaviour -- but that inference itself bypasses the
        key codec, so pass ``key`` explicitly wherever the caller already knows it.
        """
        if key is None:
            key = self._key_of_id({ID: self._data_of_obj(data)[ID]})
        return self.__setitem__(key, data)
