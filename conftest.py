"""Pytest configuration for mongodol.

Three responsibilities:

1. Keep the ``mongodol/scrap`` directory out of collection (via the modern
   pytest ``pytest_ignore_collect(collection_path, config)`` hook — the
   ``path`` argument of the pre-pytest-9 signature was removed in pytest 9,
   which turned the old hook into a hard ``PluginValidationError``).

2. Let the suite stay green **without a live MongoDB**. mongodol is a MongoDB
   data-object layer, so nearly every unit test and most module doctests need a
   reachable server. When none is reachable (e.g. CI without a Mongo service)
   the MongoDB-dependent items are *skipped* rather than left to fail; when a
   server is available (local dev, or CI wired to one) they run normally.

3. Let them run only in a database of their own. They empty and fill
   ``DFLT_TEST_DB``, so the run claims it before the first test, stops if anything
   is in it already, and drops it at the end. (``mongodol/tests/conftest.py`` does it
   for a run that does not load this file.)
"""

import os
import pathlib

import pytest

from mongodol.constants import DFLT_TEST_HOST

#: Directory whose contents must never be collected.
_SCRAP_DIR = pathlib.Path(__file__).parent.resolve() / "mongodol" / "scrap"

#: Package-module stems whose doctests do NOT touch MongoDB and are therefore
#: safe to run without a server. Kept deliberately conservative: any module not
#: listed here has its doctests skipped when no MongoDB is reachable, so a new
#: MongoDB-using doctest can never silently fail CI. Widen only after verifying
#: a module's doctests are genuinely server-free.
_MONGO_FREE_DOCTEST_STEMS = frozenset({"util"})

#: Doctest items inside an otherwise server-free module that do need a server.
_MONGO_DOCTEST_NAMES = frozenset({"mongodol.util.get_mongo_collection_pymongo_obj"})

#: Test modules under ``tests/`` that never touch a server (a never-connected client,
#: a recording stand-in): they run everywhere, so a pymongo-version regression cannot
#: hide behind "no MongoDB here".
_MONGO_FREE_TEST_STEMS = frozenset(
    {
        "pymongo4_compat_test",
        "tracking_methods_test",
        "write_scope_test",
        "dotted_key_test",
    }
)


#: Drops the test database this run claimed, if it did.
_DROP_TEST_DATABASE = pytest.StashKey()


def pytest_ignore_collect(collection_path, config):
    """Skip the scrap directory during collection.

    Modern (pytest >= 7) signature: ``collection_path`` is a
    :class:`pathlib.Path`. Returning ``True`` ignores the path.
    """
    return str(_SCRAP_DIR) in str(collection_path)


def _mongo_available(*, timeout_ms=500):
    """Return ``True`` iff a MongoDB server answers a ping quickly.

    Probes ``DFLT_TEST_HOST`` by default; set ``MONGODOL_MONGO_PROBE_HOST`` to
    point the probe elsewhere (e.g. to validate the skip behaviour, or to an
    external server) without touching the tests' own connection defaults.
    """
    host = os.environ.get("MONGODOL_MONGO_PROBE_HOST", DFLT_TEST_HOST)
    try:
        from pymongo import MongoClient

        client = MongoClient(host, serverSelectionTimeoutMS=timeout_ms)
        try:
            client.admin.command("ping")
        finally:
            client.close()
        return True
    except Exception:
        return False


def _requires_mongo(item):
    """Whether a collected item needs a live MongoDB to run.

    Every test under ``mongodol/tests`` exercises real collections, and every
    package-module doctest except those in :data:`_MONGO_FREE_DOCTEST_STEMS`
    demonstrates a live store.
    """
    path = pathlib.Path(str(getattr(item, "path", None) or item.fspath))
    if "tests" in path.parts:
        return path.stem not in _MONGO_FREE_TEST_STEMS
    if getattr(item, "name", None) in _MONGO_DOCTEST_NAMES:
        return True
    return path.stem not in _MONGO_FREE_DOCTEST_STEMS


def pytest_collection_modifyitems(config, items):
    """Drop MongoDB-dependent items when no server is reachable.

    Uses *deselection* rather than a skip marker: some MongoDB-store classes are
    built dynamically (via dol store decorators), so their doctest items have no
    resolvable source line, and pytest >= 9 raises an ``INTERNALERROR`` while
    building a *skip report* for such an item. Deselected items never reach
    report generation, so this keeps CI green without a server and is robust
    across pytest versions.
    """
    if _mongo_available():
        return
    kept, deselected = [], []
    for item in items:
        (deselected if _requires_mongo(item) else kept).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = kept


def pytest_collection_finish(session):
    """Claim the test database before the first test that needs a server, or stop."""
    if session.config.option.collectonly or not any(
        map(_requires_mongo, session.items)
    ):
        return
    from pymongo.errors import ServerSelectionTimeoutError

    from mongodol.tests.util import TestDatabaseInUse, claim_test_database

    try:
        session.config.stash[_DROP_TEST_DATABASE] = claim_test_database()
    except (TestDatabaseInUse, ServerSelectionTimeoutError) as error:
        raise pytest.UsageError(str(error)) from None


def pytest_sessionfinish(session):
    """Drop the test database, if this run claimed it."""
    session.config.stash.get(_DROP_TEST_DATABASE, lambda: None)()
