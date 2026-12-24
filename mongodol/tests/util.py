"""Helpers of the tests: the test database, and what the tests put in it.

The tests empty and fill collections of one database, ``DFLT_TEST_DB``. A pytest run only
does it in a database it made: see :func:`claim_test_database`.
"""

import uuid
from functools import lru_cache

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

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


@lru_cache(maxsize=1)
def get_test_database(mongo_client_args=DFLT_MONGO_CLIENT_ARGS, db_name=DFLT_TEST_DB):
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


#: The collection, and the document in it, that say which test run made the database.
CLAIM_COLLECTION = "claimed_by_a_test_run"
CLAIM_ID = "claim"


class TestDatabaseInUse(RuntimeError):
    """The database the tests want to empty and fill was there before them."""

    __test__ = False  # not a test class, whatever its name says


def claim_database(db):
    """Make the database ``db`` for one test run and return the function that drops it, or
    raise :class:`TestDatabaseInUse` if ``db`` has any collection: whatever is in there is
    not the tests' to empty, and nothing is written to it.

    Of two runs that start together, one gets the claim: ``_id`` is unique. A run drops
    the database only while the claim in it is its own.
    """
    claim = {"_id": CLAIM_ID, "run": uuid.uuid4().hex}
    found = sorted(db.list_collection_names())
    if not found:
        try:
            db[CLAIM_COLLECTION].insert_one(claim)
        except DuplicateKeyError:
            found = [CLAIM_COLLECTION]
    if found:
        host, port = db.client.address
        raise TestDatabaseInUse(
            f"The tests empty and fill the database {db.name!r} of the MongoDB server at "
            f"{host}:{port}, and it already has collections: {', '.join(found)}. Nothing "
            "was changed. They may be yours, of a test run that is still going, or left "
            "by one that was killed. If no run is going and you want nothing of what is "
            f"in {db.name!r}, drop it and run again. To run only the tests that need no "
            "server, set MONGODOL_MONGO_PROBE_HOST=mongodb://localhost:1"
        )

    def drop():
        if db[CLAIM_COLLECTION].find_one(claim):
            db.client.drop_database(db.name)

    return drop


def claim_test_database():
    """:func:`claim_database` on the database the tests use, on the server they use."""
    client = MongoClient(*DFLT_MONGO_CLIENT_ARGS, serverSelectionTimeoutMS=5000)
    return claim_database(client[DFLT_TEST_DB])


def init_db():
    client = MongoClient(*DFLT_MONGO_CLIENT_ARGS)
    db = client[DFLT_TEST_DB]
    for collection in db.list_collection_names():
        if collection != CLAIM_COLLECTION:
            db[collection].delete_many({})

    db[NUMBER_MGC_NAME].insert_many(test_data.nums_and_lans)
    db[FEATURE_CUBE_MGC_NAME].insert_many(test_data.feature_cube)
    db[BDFL_MGC_NAME].insert_many(test_data.bdfl)


def populated_pymongo_collection(docs=test_data.nums_and_lans):
    """Get a pymongo collection that has been populated with docs."""
    test_store = get_test_collection_persister()
    clear_all_and_populate(docs, test_store)
    return test_store.mgc
