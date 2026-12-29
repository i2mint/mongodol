# mongodol.util

Util functions

### Functions

| [`ensure_unique_index`](#mongodol.util.ensure_unique_index)(collection, key_fields, \*)   | Make sure mongo guarantees the unicity of `key_fields` in `collection`.                                                                                                                                                                         |
|----------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`flatten_dict_items`](#mongodol.util.flatten_dict_items)(d[, prefix])                   | Computes a "flat" dict from a nested one.                                                                                                                                                                                                       |
| [`get_key_value_specs`](#mongodol.util.get_key_value_specs)(key_fields, data_fields)      | Derive `key_projection` (and, when `data_fields` is None or a non-dict iterable, `items_projection`) from `key_fields`/`data_fields`.                                                                                                           |
| [`get_mongo_collection_pymongo_obj`](#mongodol.util.get_mongo_collection_pymongo_obj)([obj, ...])      | Get a pymongo.collection.Collection object for a mongo collection, flexibly.                                                                                                                                                                    |
| [`has_unique_index`](#mongodol.util.has_unique_index)(collection, key_fields)          | Whether `collection` has a unique index on exactly `key_fields` (a field name or a sequence of them), i.e. whether mongo itself guarantees key unicity.                                                                                         |
| [`is_exclusion_projection`](#mongodol.util.is_exclusion_projection)(projection)               | Whether mongo reads `projection` as an *exclusion* projection ("everything but").                                                                                                                                                               |
| [`mk_client`](#mongodol.util.mk_client)(\*args, \*\*kwargs)                     | Make a `pymongo.MongoClient`, keeping pymongo 3's UUID codec unless told otherwise.                                                                                                                                                             |
| [`mk_dflt_client`](#mongodol.util.mk_dflt_client)()                                  | Make a `pymongo.MongoClient` with the default client args.                                                                                                                                                                                      |
| [`mk_dflt_mgc`](#mongodol.util.mk_dflt_mgc)()                                     | Make a default `pymongo.collection.Collection`, connecting with default client args to the default test database and collection.                                                                                                                |
| [`normalize_projection`](#mongodol.util.normalize_projection)(projection)                  | Normalize projection specification to be an explicit list of flattened dict of {path.to.key: True/False,.                                                                                                                                       |
| [`projection_leaves`](#mongodol.util.projection_leaves)(projection[, prefix])           | `(dot.path, value)` for every field of a projection, where a dict of `$` operators (`{'$slice': 1}`, `{'$elemMatch': ...}`) is a leaf, not a sub-path.                                                                                          |
| [`projection_returns_field`](#mongodol.util.projection_returns_field)(projection, field)       | Whether a `find` with `projection` returns the top-level `field` of a document (in full or in part).                                                                                                                                            |
| [`projection_union`](#mongodol.util.projection_union)(projection_1, projection_2)      | Flatten and merge two mongo projection dicts, OR-ing every field against a forced default of `True` -- so a field appearing in only one of the two dicts (or with a `False` value) still comes out `True` unless both dicts agree it's `False`. |

### Exceptions

| [`KeyNotUniqueError`](#mongodol.util.KeyNotUniqueError)       | Raised when a key was expected to be unique, but wasn't (i.e. cursor has more than one match).   |
|--------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------|
| [`MissingUniqueIndexError`](#mongodol.util.MissingUniqueIndexError) | Raised when a unique index was required on some fields, but there is none.                       |

### *exception* mongodol.util.KeyNotUniqueError

Bases: [`RuntimeError`](https://docs.python.org/3/builtins/exceptions.html#RuntimeError)

Raised when a key was expected to be unique, but wasn’t (i.e. cursor has more than one match)

#### *static* raise_error(k)

Raise `KeyNotUniqueError` for the non-unique key `k`.

### *exception* mongodol.util.MissingUniqueIndexError

Bases: [`RuntimeError`](https://docs.python.org/3/builtins/exceptions.html#RuntimeError)

Raised when a unique index was required on some fields, but there is none.

### mongodol.util.ensure_unique_index(collection, key_fields, `*`, create=True)

Make sure mongo guarantees the unicity of `key_fields` in `collection`.

This is the alternative to checking, on every `s[key]`, that the cursor has a
single match (`KeyNotUniqueError`): let the database enforce it, and then use a
reader that doesn’t check (e.g. `MongoCollectionFirstDocReader`).

* **Parameters:**
  **create** ([`bool`](https://docs.python.org/3/builtins/functions.html#bool)) – If True (default), create the unique index if it’s missing (this
  raises a pymongo `DuplicateKeyError` if the existing docs already violate
  it). If False, raise `MissingUniqueIndexError` instead of creating it.

```pycon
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
```

### mongodol.util.flatten_dict_items(d, prefix='')

Computes a “flat” dict from a nested one. A flat dict’s keys are the dot-paths of the input dict.

* **Parameters:**
  * **d** ([`Mapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Mapping)) – a nested dict
  * **prefix** – A string to prepend on all the paths
* **Returns:**
  A flat dict

```pycon
>>> d = {'a': {
...         'a': '2a',
...         'c': {'a': 'aca', 'u': 4}
...         },
...      'c': 3
...     }
>>> dict(flatten_dict_items(d))
{'a.a': '2a', 'a.c.a': 'aca', 'a.c.u': 4, 'c': 3}
```

### mongodol.util.get_key_value_specs(key_fields, data_fields)

Derive `key_projection` (and, when `data_fields` is None or a non-dict iterable,
`items_projection`) from `key_fields`/`data_fields`.

#### NOTE
when `data_fields` is already a dict, `items_projection` is never assigned,
so this branch raises `UnboundLocalError` on the `return` below.

### mongodol.util.get_mongo_collection_pymongo_obj(obj=None, client_factory=<function mk_dflt_client>)

Get a pymongo.collection.Collection object for a mongo collection, flexibly.

```text
get_mongo_collection_pymongo_obj()  # gives you a default mongo collection (mongodol/mongodol_test)
get_mongo_collection_pymongo_obj('database_name/collection_name')  # does the obvious (with default host)
get_mongo_collection_pymongo_obj(... an object that has an _mgc attribute...)  # return the _mgc attribute
get_mongo_collection_pymongo_obj(... a reader or persister without filter...)  # the collection it uses
get_mongo_collection_pymongo_obj(obj)  # else, asserts pymongo.collection.Collection and returns it
```

```pycon
>>> from mongodol.util import get_mongo_collection_pymongo_obj
>>> c = get_mongo_collection_pymongo_obj()
>>> c.name, c.database.name
('mongodol_test', 'mongodol')
```

An object with an `_mgc` attribute has that attribute returned directly, and a
reader or persister that has all of its collection has its collection returned:

```pycon
>>> from mongodol.base import MongoCollectionReader
>>> get_mongo_collection_pymongo_obj(MongoCollectionReader(c)) is c
True
```

Any other store (with a filter, a limit, a wrapper…) is refused: its collection holds
more than the store does, or other keys.

### mongodol.util.has_unique_index(collection, key_fields)

Whether `collection` has a unique index on exactly `key_fields`
(a field name or a sequence of them), i.e. whether mongo itself guarantees key unicity.

Only uses `collection.index_information()`, so any object with that method works.

```pycon
>>> class FakeCollection:
...     def index_information(self):
...         return {'_id_': {'key': [('_id', 1)], 'unique': True},
...                 's_1': {'key': [('s', 1)]}}
>>> has_unique_index(FakeCollection(), '_id')
True
>>> has_unique_index(FakeCollection(), 's')  # an index, but not a unique one
False
```

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

### mongodol.util.is_exclusion_projection(projection)

Whether mongo reads `projection` as an *exclusion* projection (“everything but”).

Mongo decides the mode from the include/exclude flags of the fields other than
`_id`: any truthy one makes it an inclusion projection, otherwise it excludes.
With `_id` alone, its own value decides. Operators (`$slice`…) do not count.

```pycon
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
```

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

### mongodol.util.mk_client(\*args, \*\*kwargs)

Make a `pymongo.MongoClient`, keeping pymongo 3’s UUID codec unless told otherwise.

```pycon
>>> mk_client(connect=False).codec_options.uuid_representation
3
>>> mk_client(connect=False, uuidRepresentation="standard").codec_options.uuid_representation
4
```

A connection string (or a lower-cased option) that names a `uuidRepresentation`
is left to say it.

### mongodol.util.mk_dflt_client()

Make a `pymongo.MongoClient` with the default client args.

### mongodol.util.mk_dflt_mgc()

Make a default `pymongo.collection.Collection`, connecting with default
client args to the default test database and collection.

```pycon
>>> from mongodol.util import mk_dflt_mgc
>>> c = mk_dflt_mgc()
>>> c.name, c.database.name
('mongodol_test', 'mongodol')
```

### mongodol.util.normalize_projection(projection)

Normalize projection specification to be an explicit list of flattened dict of {path.to.key: True/False,…
(or None if projection is None to start with).

This is used to be able to have a consistent specification of mongo projections.

If projection is None, the output will None as well:

```pycon
>>> assert normalize_projection(None) is None
```

If projection is a dict, the dict will be “flattened” to use “dot-paths” instead of nested dicts:

```pycon
>>> normalize_projection({'name': {'first': True, 'last': False}, 'age': True})
{'name.first': True, 'name.last': False, 'age': True}
```

If projection is not a dict, it will make the “equivalent” dict version of the projection.
One difference with mongodb’s projection language: Here, if you don’t specify that you want “_id”,
it will explicitly specify that you DO NOT want that field (because mongodb will otherwise assume that you do!)

```pycon
>>> normalize_projection(['name.first', 'age'])
{'name.first': True, 'age': True, '_id': False}
```

But if you actually want that “_id”, just say so:

```pycon
>>> normalize_projection(['name.first', 'age', '_id'])
{'name.first': True, 'age': True, '_id': True}
```

Also, if you specify a string, it will think of this as a tuple containing just that string:

```pycon
>>> normalize_projection('name.last')
{'name.last': True, '_id': False}
```

The empty projection is the one exception to “`_id` is set to False unless named”:
it means “only `_id`” (what pymongo 3 sent it as; pymongo 4 would send nothing,
i.e. whole documents):

```pycon
>>> normalize_projection(())
{'_id': True}
```

### mongodol.util.projection_leaves(projection, prefix='')

`(dot.path, value)` for every field of a projection, where a dict of `$`
operators (`{'$slice': 1}`, `{'$elemMatch': ...}`) is a leaf, not a sub-path.

### mongodol.util.projection_returns_field(projection, field)

Whether a `find` with `projection` returns the top-level `field` of a
document (in full or in part).

```pycon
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
```

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

### mongodol.util.projection_union(projection_1, projection_2, already_flattened=False)

Flatten and merge two mongo projection dicts, OR-ing every field against a forced
default of `True` – so a field appearing in only one of the two dicts (or with a
`False` value) still comes out `True` unless both dicts agree it’s `False`.

```pycon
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
```
