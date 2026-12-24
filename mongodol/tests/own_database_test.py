"""A test run only empties and fills a database it made (``mongodol.tests.util``).

On stand-ins, so that a refusal is never tried on real data.
"""

import importlib.util
import pathlib
from types import SimpleNamespace

import pytest
from pymongo.errors import DuplicateKeyError, ServerSelectionTimeoutError

import mongodol
from mongodol.tests import conftest as tests_conftest, util
from mongodol.tests.util import CLAIM_COLLECTION, TestDatabaseInUse, claim_database


class FakeDatabase:
    """What a claim and a drop use of a database, with the writes recorded. The
    collections in ``late`` appear just after the listing."""

    name = "some_db"
    address = ("some_host", 27017)

    def __init__(self, *collections, late=()):
        self.collections = {name: {} for name in collections}
        self.late = late
        self.writes = []
        self.client = self

    def list_collection_names(self):
        names = list(self.collections)
        self.collections.update(
            {name: {"claim": {"_id": "claim"}} for name in self.late}
        )
        return names

    def __getitem__(self, name):
        def insert_one(doc):
            docs = self.collections.setdefault(name, {})
            if doc["_id"] in docs:
                raise DuplicateKeyError(name)
            docs[doc["_id"]] = doc
            self.writes.append(("insert", name))

        def find_one(doc):
            found = self.collections.get(name, {}).get(doc["_id"])
            return found if found == doc else None

        def delete_many(filter):
            self.collections[name] = {}

        return SimpleNamespace(
            insert_one=insert_one,
            find_one=find_one,
            delete_many=delete_many,
            insert_many=lambda docs: None,
        )

    def drop_database(self, name):
        self.collections = {}
        self.writes.append(("drop", name))


CLAIMED = ("insert", CLAIM_COLLECTION)
DROPPED = ("drop", "some_db")


def test_an_empty_database_is_claimed_then_dropped_once():
    db = FakeDatabase()
    drop = claim_database(db)
    assert db.writes == [CLAIMED]
    drop()
    drop()
    assert db.writes == [CLAIMED, DROPPED]


@pytest.mark.parametrize("name", ["mongodol_test", "somebody_s", CLAIM_COLLECTION])
def test_a_database_with_a_collection_is_refused_and_not_written_to(name):
    db = FakeDatabase(name)
    with pytest.raises(TestDatabaseInUse, match=f"'some_db'.*some_host:27017.*{name}"):
        claim_database(db)
    assert db.writes == []


def test_of_two_runs_that_start_together_one_is_refused():
    db = FakeDatabase(late=[CLAIM_COLLECTION])
    with pytest.raises(TestDatabaseInUse):
        claim_database(db)
    assert db.writes == []


def test_a_run_does_not_drop_the_database_of_another():
    db = FakeDatabase()
    drop = claim_database(db)
    db.collections = {}  # dropped by hand, during the run
    claim_database(db)
    drop()
    assert DROPPED not in db.writes


def test_the_claimed_database_is_the_one_the_tests_use(monkeypatch):
    server = {util.DFLT_TEST_DB: FakeDatabase()}
    monkeypatch.setattr(util, "MongoClient", lambda *args, **kwargs: server)
    util.claim_test_database()
    assert server[util.DFLT_TEST_DB].writes == [CLAIMED]


def test_init_db_keeps_the_claim(monkeypatch):
    db = FakeDatabase()
    monkeypatch.setattr(util, "MongoClient", lambda *args: {util.DFLT_TEST_DB: db})
    drop = claim_database(db)
    db.collections["views_test"] = {1: {"_id": 1}}
    util.init_db()
    assert db.collections["views_test"] == {}
    drop()
    assert db.writes[-1] == DROPPED


# --------------------------------------------------------------------------------------
# The fixture of a run without the root conftest.py


def test_the_fixture_claims_and_drops(monkeypatch):
    db = FakeDatabase()
    monkeypatch.setattr(
        tests_conftest, "claim_test_database", lambda: claim_database(db)
    )
    running = tests_conftest.own_database(plugins=[])
    next(running)
    assert db.writes == [CLAIMED]
    assert next(running, "done") == "done"
    assert db.writes == [CLAIMED, DROPPED]


@pytest.mark.parametrize("error", [TestDatabaseInUse, ServerSelectionTimeoutError])
def test_the_fixture_lets_no_test_run_without_a_claim(monkeypatch, error):
    def refuse():
        raise error("no")

    monkeypatch.setattr(tests_conftest, "claim_test_database", refuse)
    with pytest.raises(error):
        next(tests_conftest.own_database(plugins=[]))


def test_the_fixture_leaves_it_to_the_root_conftest(hooks, monkeypatch):
    monkeypatch.setattr(
        tests_conftest, "claim_test_database", lambda: pytest.fail("claimed")
    )
    assert list(tests_conftest.own_database(plugins=[hooks])) == [None]


# --------------------------------------------------------------------------------------
# The hooks of the root conftest.py


@pytest.fixture
def hooks():
    path = pathlib.Path(mongodol.__file__).parents[1] / "conftest.py"
    if not path.exists():
        pytest.skip("an installed copy has no root conftest.py")
    spec = importlib.util.spec_from_file_location("root_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _session(*paths, collectonly=False):
    option = SimpleNamespace(collectonly=collectonly)
    items = [SimpleNamespace(path=path, name="a_test") for path in paths]
    config = SimpleNamespace(option=option, stash=pytest.Stash())
    return SimpleNamespace(config=config, items=items)


NEEDS_SERVER = "mongodol/tests/views_test.py"
NEEDS_NONE = "mongodol/tests/write_scope_test.py"


def test_a_run_claims_first_and_drops_last(hooks, monkeypatch):
    db = FakeDatabase()
    monkeypatch.setattr(util, "claim_test_database", lambda: claim_database(db))
    session = _session(NEEDS_NONE, NEEDS_SERVER)
    hooks.pytest_collection_finish(session)
    assert db.writes == [CLAIMED]
    hooks.pytest_sessionfinish(session)
    assert db.writes == [CLAIMED, DROPPED]


def test_a_refused_run_stops_and_drops_nothing(hooks, monkeypatch):
    db = FakeDatabase("somebody_s")
    monkeypatch.setattr(util, "claim_test_database", lambda: claim_database(db))
    session = _session(NEEDS_SERVER)
    with pytest.raises(pytest.UsageError, match="somebody_s"):
        hooks.pytest_collection_finish(session)
    hooks.pytest_sessionfinish(session)
    assert db.writes == []


def test_a_run_whose_server_does_not_answer_stops(hooks, monkeypatch):
    def no_answer():
        raise ServerSelectionTimeoutError("some_host:27017: refused")

    monkeypatch.setattr(util, "claim_test_database", no_answer)
    with pytest.raises(pytest.UsageError, match="some_host"):
        hooks.pytest_collection_finish(_session(NEEDS_SERVER))


@pytest.mark.parametrize(
    "session", [_session(NEEDS_NONE), _session(NEEDS_SERVER, collectonly=True)]
)
def test_a_run_that_needs_no_server_claims_nothing(hooks, monkeypatch, session):
    monkeypatch.setattr(util, "claim_test_database", lambda: pytest.fail("claimed"))
    hooks.pytest_collection_finish(session)
    hooks.pytest_sessionfinish(session)
