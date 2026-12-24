"""The tests only empty and fill a database they made (``mongodol.tests.util``).

On a stand-in for a database, so that a refusal is never tried on real data.
"""

import pytest
from pymongo.errors import CollectionInvalid

from mongodol.tests import util
from mongodol.tests.util import CLAIM_COLLECTION, TestDatabaseInUse, claim_database


class FakeDatabase:
    """The calls a claim and a drop make, recorded. ``late`` appear after the listing."""

    name = "some_db"

    def __init__(self, *collections, late=()):
        self.collections = set(collections)
        self.late = set(late)
        self.written = []
        self.client = self

    def list_collection_names(self):
        names = list(self.collections)
        self.collections |= self.late
        return names

    def create_collection(self, name):
        if name in self.collections:
            raise CollectionInvalid(name)
        self.collections.add(name)
        self.written.append(("create", name))

    def drop_database(self, name):
        self.written.append(("drop", name))

    def __getitem__(self, name):
        assert name == util.DFLT_TEST_DB
        return self


@pytest.fixture
def server(monkeypatch):
    """Make ``util`` claim on a stand-in; the run's own claim is not touched."""

    def use(db):
        monkeypatch.setattr(util, "MongoClient", lambda *args: db)
        fresh = util.lru_cache(maxsize=None)(util._claimed_test_database.__wrapped__)
        monkeypatch.setattr(util, "_claimed_test_database", fresh)
        return db

    return use


def test_an_empty_database_is_claimed():
    db = FakeDatabase()
    assert claim_database(db) is db
    assert db.written == [("create", CLAIM_COLLECTION)]


@pytest.mark.parametrize("name", ["mongodol_test", "somebody_s", CLAIM_COLLECTION])
def test_a_database_with_a_collection_is_refused_and_not_written_to(name):
    db = FakeDatabase(name)
    with pytest.raises(TestDatabaseInUse, match=f"'some_db'.*{name}"):
        claim_database(db)
    assert db.written == []


def test_of_two_runs_that_start_together_one_is_refused():
    db = FakeDatabase(late=[CLAIM_COLLECTION])
    with pytest.raises(TestDatabaseInUse):
        claim_database(db)
    assert db.written == []


def test_the_database_is_claimed_once_and_dropped_once(server):
    db = server(FakeDatabase())
    assert util.claim_test_database() is util.claim_test_database() is db
    util.drop_test_database()
    util.drop_test_database()
    assert db.written == [("create", CLAIM_COLLECTION), ("drop", "some_db")]


def test_a_database_that_was_refused_is_not_dropped(server):
    db = server(FakeDatabase("somebody_s"))
    for helper in (util.claim_test_database, util.init_db):
        with pytest.raises(TestDatabaseInUse):
            helper()
    util.drop_test_database()
    assert db.written == []


def test_get_test_database_claims_first(server):
    db = server(FakeDatabase("somebody_s"))
    fresh = util.get_test_database.__wrapped__
    with pytest.raises(TestDatabaseInUse):
        fresh()
    assert db.written == []
