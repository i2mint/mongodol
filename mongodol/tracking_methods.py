"""Tracking functionality"""

from functools import wraps, partial, cached_property
from inspect import signature
from types import MethodType
from collections.abc import Iterable, Callable, Mapping
from i2.signatures import Sig

import pymongo

# from dol.base import cls_wrap
from dol import Store
from dol.base import DelegatedAttribute
from dol.trans import double_up_as_factory
from mongodol.base import MongoBaseStore, MongoCollectionPersister
from mongodol.stores import MongoCollectionPersisterWithResultMapping
from mongodol.utils.werk_local import LocalProxy


def track_calls_of_method(method: Callable, execute_call=True, tracks_factory=list):
    """Wrap ``method`` so every call is appended to ``self._tracks``, and (if ``execute_call``) also run."""

    @wraps(method)
    def tracked_method(self, *args, **kwargs):
        try:
            tracks = self._tracks
        except AttributeError:
            tracks = self._tracks = tracks_factory()

        tracks.append((method, args, kwargs))

        if execute_call:
            return method(self, *args, **kwargs)

    return tracked_method


def track_calls_without_executing(method: Callable):
    """Wrap ``method`` so every call is appended to ``self._tracks``, but never actually run."""

    @wraps(method)
    def tracked_method(self, *args, **kwargs):
        self._tracks.append((method, args, kwargs))

    return tracked_method


def forward_method_calls(method):
    """Wrap ``method`` so calls on ``self`` are forwarded to ``self._instance`` instead."""

    @wraps(method)
    def forwarded_method(self, *args, **kwargs):
        return method(self._instance, *args, **kwargs)

    return forwarded_method


class TrackableMixin:
    """Mixin that provides a container for method call tracking, execution,
    and a context manager that will execute tracks and empty them.

    TrackableMixin is used as the default tracking_mixin in track_method_calls.

    It uses list as the collection for tracks, and implements a basic execute_tracks
    (which loops through tracks, executes them, and accumulates results in a list which it returns).

    TrackableMixin is meant to be subclassed and execute_tracks overwritten by a custom handler.
    """

    tracks_factory = list

    @cached_property
    def _tracks(self):
        return self.tracks_factory()

    def _execute_tracks(self):
        def gen():
            for func, args, kwargs in self._tracks:
                yield func(self, *args, **kwargs)

        return list(gen())

    def __enter__(self):  # TODO: Should we clear tracks on entry?
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Flush the tracks, or, if the block raised, drop them and let the error out.

        That drops every call not yet flushed, those recorded before the block (or in a
        block around it) included. So does a flush that fails here: the next block starts
        without calls, and never repeats those that were executed before the failure.
        """
        try:
            if exc_type is None:
                self.flush()
        finally:
            self.clear_tracks()

    # commit_execution
    def flush(self):
        """Execute all pending tracked calls, clear the tracks, and return the call results.

        If that fails, the calls stay pending: ``flush`` again to retry, or drop them with
        ``clear_tracks``. A retry repeats the calls executed before the failure, if any,
        and finds an iterator given as an argument already consumed.
        """
        call_results = self._execute_tracks()
        self.clear_tracks()
        return call_results

    def clear_tracks(self):
        """Discard all pending tracked calls without executing them."""
        self._tracks.clear()


#: Methods that write by calling the store's own ``__setitem__`` or ``__delitem__``.
_METHODS_THAT_CALL_WRITES = frozenset({"update", "setdefault", "pop", "persist_data"})


@double_up_as_factory
def track_method_calls(
    obj=None,
    *,
    tracked_methods: Iterable[str] = frozenset(),
    tracking_mixin: type = TrackableMixin,
    calls_tracker: Callable = track_calls_of_method,
):
    """Wrapping objects (classes or instances) so that specific method calls are tracked
    (i.e. a list of (method_func, args, kwargs) is maintained)

    :param obj:
    :param tracked_methods: Method name or iterable of method names to track
    :param tracking_mixin: The mixin class to use to inject the _tracks attribute, and other tracking utils (flush...)
    :param calls_tracker: The method decorator that implements the actual tracking
    :return: A decorated class (of obj is a type) or instance (if obj is an instance) that implements method tracking

    >>> @track_method_calls(tracked_methods='__setitem__')
    ... class D(dict):
    ...     pass
    >>> d = D(a=1, b=[1, 2], c={'hello': 'world'})
    >>> assert repr(d) == "{'a': 1, 'b': [1, 2], 'c': {'hello': 'world'}}"
    >>> assert d._tracks == []
    >>> d['a']
    1
    >>> d._tracks  # accessing 'a' didn't make any tracks
    []
    >>> d['a'] = 42
    >>> d['a']  # verifying that dd['a'] is now 42
    42
    >>> len(d._tracks)  # see that dd._tracks is now non-empty
    1
    >>> d._tracks
    [(<slot wrapper '__setitem__' of 'dict' objects>, ('a', 42), {})]

    A common use of ``track_method_calls`` is to accumulate method calls without executing them,
    so as to be able to change the way they're called. For example, making the calls differently
    (e.g. in a parallel process) or aggregating several operations and running them in bulk
    (e.g. data base writes).

    If you want to reuse your tracker decorator, it's a good idea of use partial to make a
    decorator with the settings you want, like this:

    >>> from functools import partial
    >>> my_write_tracker = partial(
    ...     track_method_calls,
    ...     tracked_methods='__setitem__',
    ...     calls_tracker=track_calls_without_executing
    ...     )

    Now let's decorate a dict type with it.

    >>> @my_write_tracker
    ... class D(dict):
    ...     pass
    >>> d = D(a=1, b=[1, 2], c={'hello': 'world'})

    The suggested use is to do write operations in a with block. This will have the effect of
    automatically executing the calls accumulated in tracks and clearing the tracks when you exit the with
    block.

    >>> with d:
    ...     d['a'] = 21
    ...     assert d['a'] == 1  # still in the with block, so the operation hasn't executed yet
    >>> d['a']  # but now that we exited the block, we have d['a'] == 21
    21

    If the block raises, the calls not yet flushed are dropped, not executed.

    >>> with d:
    ...     d['a'] = 0
    ...     raise RuntimeError('stop')
    Traceback (most recent call last):
    ...
    RuntimeError: stop
    >>> d['a'], d._tracks
    (21, [])

    But if you really need/want to, you can perform these operations manually.

    >>> assert d._tracks == []  # see that we have no _tracks (these are deleted when we exit the with block
    >>> d['a'] = 42
    >>> assert d['a'] == 21  # verifying that dd['a'] is STILL 21
    >>> assert len(d._tracks) > 0  # but dd._tracks is now non-empty
    >>> assert str(d._tracks) == "[(<slot wrapper '__setitem__' of 'dict' objects>, ('a', 42), {})]"

    To execute the command in _tracks, you can use the ``.flush()`` method

    >>> _ = d.flush()
    >>> # See that the setitem call was indeed made
    >>> assert d['a'] == 42
    >>> assert len(d._tracks) == 0

    Here's what's happening behind the scenes:

    >>> d['b'] = [3, 4]  # write to 'b'
    >>> assert d['b'] != [3, 4]  # but it's not actually written
    >>> func, args, kwargs = d._tracks[0]  # the tracks now has a (func, args, kwargs) triple
    >>> func(d, *args, **kwargs)  # if we cann that function on the instance (and *args, **kwargs)
    >>> assert d['b'] == [3, 4]  # Not the write is actually performed and d['b'] becomes [3, 4]

    Above, we were wrapping a class, but you can also wrap an instance!

    >>> d = dict(a=1, b=[1,2], c={'hello': 'world'})
    >>> dd = track_method_calls(d, tracked_methods='__getitem__')
    >>> v = dd['a']  # TypeError: __getitem__() takes exactly one argument (2 given)
    >>> assert v == 1  # you got the value alright!
    >>> dd._tracks
    [(proxy __getitem__, ('a',), {})]
    >>> # It's a weird name for the function, but the function still works:
    >>> func, args, kwargs = dd._tracks[0]
    >>> func(dd, *args, **kwargs)
    1

    """
    if isinstance(tracked_methods, str):
        tracked_methods = {tracked_methods}

    # TODO: Include this logic in a wrap_first_arg_if_not_a_type decorator instead.
    if isinstance(obj, type):

        @add_tracked_methods(tracked_methods, calls_tracker)
        class TrackedObj(tracking_mixin, obj):
            _is_tracker = True

        return TrackedObj

    else:  # obj is NOT a type, so wrap it in one

        @add_tracked_methods(tracked_methods, calls_tracker)
        class TrackedObj(tracking_mixin, LocalProxy):
            _is_tracker = True

            def __init__(
                self,
                local,
            ) -> None:
                object.__setattr__(self, "_TrackedObj__local", local)
                object.__setattr__(self, "__wrapped__", local)

            def _get_current_object(self):
                return self.__local

            def __getattr__(self, name):
                local = object.__getattribute__(self, "_TrackedObj__local")
                attr = getattr(local, name)
                if (
                    name in _METHODS_THAT_CALL_WRITES
                    and issubclass(tracking_mixin, MongoBulkWritesMixin)
                    and getattr(attr, "__self__", None) is local
                    and _has_only_known_writes(local)
                ):  # for the writes that it calls to be tracked, as with a class
                    return MethodType(attr.__func__, self)
                return attr

            def __dir__(self):
                return list(set(dir(self.__local)).union(dir(tracking_mixin)))

        return TrackedObj(obj)


def add_tracked_methods(
    tracked_methods: Iterable[str] = frozenset(),
    calls_tracker: Callable = track_calls_of_method,
):
    """Factory of decorators to add method call tracking to a class

    :param tracked_methods: Method name or iterable of method names to track
    :param tracking_mixin: The mixin class to use to inject the _tracks attribute, and other tracking utils (flush...)
    :param calls_tracker: The method decorator that implements the actual tracking
    """

    def _add_tracked_methods(cls):
        assert hasattr(cls, "_tracks")
        for method_name in tracked_methods:
            method_to_track = getattr(cls, method_name)
            setattr(cls, method_name, calls_tracker(method_to_track))
        return cls

    return _add_tracked_methods


def consume(gen):
    """Exhaust an iterable/generator ``gen`` for its side effects, discarding all values."""
    for _ in gen:
        pass


#: The arguments of the writes that ``MongoBulkWritesMixin`` can send in bulk.
_BULK_WRITE_SIGNATURES = {
    "__setitem__": Sig(lambda k, v: None),
    "__delitem__": Sig(lambda k: None),
    "append": Sig(lambda v: None),
    "extend": Sig(lambda values: None),
}


def _bulk_write_arguments(func_name: str, args: tuple, kwargs: dict) -> dict:
    """The arguments of a recorded write, by name; given by position, they may have another
    name in the store. Any other argument is refused, since a bulk write can't carry it.

    >>> _bulk_write_arguments('__setitem__', ({'_id': 1}, {'x': 2}), {})
    {'k': {'_id': 1}, 'v': {'x': 2}}
    >>> _bulk_write_arguments('__delitem__', (), {})
    Traceback (most recent call last):
      ...
    TypeError: Can't send this __delitem__ call in bulk: missing a required argument: 'k'
    """
    sig = _BULK_WRITE_SIGNATURES.get(func_name)
    if sig is None:
        raise TypeError(
            f"Can't send {func_name} calls in bulk, only these: "
            f"{', '.join(_BULK_WRITE_SIGNATURES)}"
        )
    try:
        return sig.bind(*args, **kwargs).arguments
    except TypeError as error:
        raise TypeError(f"Can't send this {func_name} call in bulk: {error}") from error


def _method_of_layer(layer, name: str):
    """What ``layer`` or its class has under ``name``, below the tracking if there is some."""
    if name in vars(layer):  # as dol.disable_delitem(store) sets one
        return vars(layer)[name]
    classes = type(layer).__mro__
    for i, cls in enumerate(classes):
        if vars(cls).get("_is_tracker"):
            classes = classes[i + 1 :]
    return next((vars(cls)[name] for cls in classes if name in vars(cls)), None)


_WRITE_NAMES = ("__setitem__", "__delitem__")

#: The writes that ``MongoBulkWritesMixin`` sends the same requests for.
_KNOWN_WRITES = frozenset(
    vars(cls)[name]
    for cls in (
        Store,
        MongoCollectionPersister,
        MongoCollectionPersisterWithResultMapping,
    )
    for name in _WRITE_NAMES
)


def _comes_with_its_requests(setitem, persister) -> bool:
    """Whether the class that defines ``setitem`` defines its ``_setitem_requests`` too."""
    return not isinstance(persister, Store) and any(  # a Store passes on what is inside
        vars(cls).get("__setitem__") is setitem and "_setitem_requests" in vars(cls)
        for cls in type(persister).__mro__
    )


def _has_only_known_writes(store) -> bool:
    """Whether no layer of ``store``, down to the persister, writes in a way of its own."""
    while True:
        for name in _WRITE_NAMES:
            method = _method_of_layer(store, name)
            if not (
                method in _KNOWN_WRITES
                or isinstance(method, DelegatedAttribute)
                or _comes_with_its_requests(method, store)
            ):
                return False
        if not isinstance(store, Store):
            return True
        store = store.store


def _write_on_persister(layer, name: str, arguments: dict) -> tuple:
    """The mongo persister inside ``layer``, and the arguments that a call of its write
    ``name`` with ``arguments`` reaches it with, once each wrapper has mapped them."""
    while isinstance(layer, Store):
        method = _method_of_layer(layer, name)
        if method is None or isinstance(method, DelegatedAttribute):
            pass  # goes to the store inside as it is
        elif name in vars(Store) and method is vars(Store)[name]:
            arguments = dict(arguments, k=layer._id_of_key(arguments["k"]))
            if "v" in arguments:
                arguments["v"] = layer._data_of_obj(arguments["v"])
        elif method is vars(MongoBaseStore).get(name) and name == "append":
            arguments = {"v": layer._data_of_obj(arguments["v"])}
        elif method is vars(MongoBaseStore).get(name) and name == "extend":
            arguments = {"values": [*map(layer._data_of_obj, arguments["values"])]}
        else:
            raise TypeError(
                f"Can't send this {name} call in bulk: {type(layer).__name__} has its own "
                f"{name}. Wrap the bulk writes instead: wrap(with_bulk_writes(store))."
            )
        layer = layer.store
    if not isinstance(layer, MongoCollectionPersister):
        raise TypeError(
            f"Can't send {name} calls in bulk to a {type(layer).__name__}, "
            "only to a MongoCollectionPersister."
        )
    return layer, arguments


def _assert_is_doc(v):
    assert isinstance(v, Mapping), (
        f" v (value) must be a mapping (often a dictionary). Were:\n\tv={v}"
    )
    return v


class MongoBulkWritesMixin(TrackableMixin):
    """Used to accumulate write operations and execute them in bulk, efficiently.

    ``flush`` returns pymongo's ``BulkWriteResult``, or ``None`` if nothing was recorded.
    It raises, and sends nothing, if a recorded call is not a write it can send in bulk.

    The keys and values are mapped as the store does it without bulk writes. A wrapper with
    a write of its own (a ``preset``, a subclass with its ``__setitem__``) can't be followed,
    and its calls are refused: put the bulk writes inside of it.
    """

    def _execute_tracks(self):
        store = self._get_current_object() if isinstance(self, LocalProxy) else self

        def get_op_requests(func, *args, **kwargs):
            func_name = func.__name__
            arguments = _bulk_write_arguments(func_name, args, kwargs)
            persister, arguments = _write_on_persister(store, func_name, arguments)
            if func_name == "__setitem__":
                return persister._setitem_requests(**arguments)
            elif func_name == "__delitem__":
                k = arguments["k"]  # checked as by MongoCollectionPersister.__delitem__
                assert isinstance(k, Mapping), (
                    f"k (key) must be a mapping (most often a dictionary). Were:\n\tk={k}"
                )
                if not k:
                    raise KeyError(f"You can't remove that key: {k}")
                return [pymongo.DeleteOne(filter=persister._write_filter_for_key(k))]
            docs = [arguments["v"]] if func_name == "append" else arguments["values"]
            return [
                pymongo.InsertOne(document=persister._build_doc(_assert_is_doc(doc)))
                for doc in docs
            ]

        op_requests = []
        for func, args, kwargs in self._tracks:
            op_requests.extend(get_op_requests(func, *args, **kwargs))
        if not op_requests:
            return None  # pymongo refuses an empty list of requests
        return self.mgc.bulk_write(requests=op_requests)

    differ_writes = (
        TrackableMixin.__enter__
    )  # alias for those who think "with obj:" is not explicit enough
    commit = TrackableMixin.flush


with_bulk_writes = partial(
    track_method_calls,
    tracking_mixin=MongoBulkWritesMixin,
    calls_tracker=track_calls_without_executing,
)

# MyBulkWriteStore = with_bulk_writes(OriginalStore)
#
# @with_bulk_writes
# class MyBulkWriteStore(OriginalStore):
#     """Specific docs"""
