"""Helpers of the tests: the test database, and what the tests put in it.

The tests empty and fill collections of one database, ``DFLT_TEST_DB``. They only do it
in a database they made: see :func:`claim_test_database`.
"""

from functools import lru_cache

from pymongo import MongoClient
from pymongo.errors import CollectionInvalid

from mongodol.base import MongoCollectionPersister
from mongodol.tests import (
    data as test_data,
    NUMBER_MGC_NAME,
    FEATURE_CUBE_MGC_NAME,
    BDFL_MGC_NAME,
)
from mongodol.constants import (
    DFLT_MONGO_CLIENT_ARGS,
    DFLT_TEST_DB,
    DFLT_TEST_COLLECTION,
    ID,
)


#: The collection that says a test run has claimed the database.
CLAIM_COLLECTION = "claimed_by_a_test_run"


class TestDatabaseInUse(RuntimeError):
    """The database the tests want to empty and fill was there before them."""

    __test__ = False  # not a test class, whatever its name says


def claim_database(db):
    """Make the database ``db`` for this test run, or raise :class:`TestDatabaseInUse` if
    it has any collection: whatever is in there is not the tests' to empty.

    Nothing is written to a database that is refused. Of two runs that start together,
    one gets the claim, since a collection can only be created once.
    """
    found = sorted(db.list_collection_names())
    if not found:
        try:
            db.create_collection(CLAIM_COLLECTION)
            return db
        except CollectionInvalid:
            found = [CLAIM_COLLECTION]
    raise TestDatabaseInUse(
        f"The tests empty and fill the MongoDB database {db.name!r}, and it already has "
        f"collections: {', '.join(found)}. Nothing was changed. They may be yours, of a "
        "test run that is still going, or left by one that was killed. If nothing in "
        "there is wanted, drop that database and run again. To run only the tests that "
        "need no server, set MONGODOL_MONGO_PROBE_HOST=mongodb://localhost:1"
    )


@lru_cache(maxsize=None)
def _claimed_test_database():
    return claim_database(MongoClient(*DFLT_MONGO_CLIENT_ARGS)[DFLT_TEST_DB])


def claim_test_database():
    """The test database, claimed (:func:`claim_database`) the first time in a process."""
    return _claimed_test_database()


def drop_test_database():
    """Drop the test database, if this process claimed it."""
    if _claimed_test_database.cache_info().currsize:
        db = _claimed_test_database()
        db.client.drop_database(db.name)
        _claimed_test_database.cache_clear()


@lru_cache(maxsize=1)
def get_test_database(mongo_client_args=DFLT_MONGO_CLIENT_ARGS, db_name=DFLT_TEST_DB):
    claim_test_database()
    return MongoClient(*mongo_client_args)[db_name]


@lru_cache
def get_test_collection_object(
    mongo_client_args=DFLT_MONGO_CLIENT_ARGS,
    db_name=DFLT_TEST_DB,
    collection_name=DFLT_TEST_COLLECTION,
):
    db = get_test_database(mongo_client_args, db_name)
    return db[collection_name]


def get_test_collection_persister(
    mongo_client_args=DFLT_MONGO_CLIENT_ARGS,
    db_name=DFLT_TEST_DB,
    collection_name=DFLT_TEST_COLLECTION,
    *,
    iter_projection=(ID,),
):
    """Make a ``MongoCollectionPersister`` on the (default) test collection, for use in tests and examples."""
    mgc = get_test_collection_object(mongo_client_args, db_name, collection_name)
    return MongoCollectionPersister(mgc, iter_projection=iter_projection)


# TODO: Add some protection to clearing all store?
def clear_all_and_populate(docs=(), test_store=None):
    test_store = test_store or get_test_collection_persister()
    for k in test_store:
        del test_store[k]
    test_store.extend(docs)


def init_db():
    db = claim_test_database()
    for collection in db.list_collection_names():
        db[collection].delete_many({})

    db[NUMBER_MGC_NAME].insert_many(test_data.nums_and_lans)
    db[FEATURE_CUBE_MGC_NAME].insert_many(test_data.feature_cube)
    db[BDFL_MGC_NAME].insert_many(test_data.bdfl)


def populated_pymongo_collection(docs=test_data.nums_and_lans):
    """Get a pymongo collection that has been populated with docs."""
    test_store = get_test_collection_persister()
    clear_all_and_populate(docs, test_store)
    return test_store.mgc
