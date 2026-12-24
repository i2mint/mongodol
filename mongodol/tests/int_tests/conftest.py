import pytest

from mongodol.tests.util import init_db


@pytest.fixture(autouse=True)
def configure_test(own_test_database):  # only in a database the run claimed
    init_db()
