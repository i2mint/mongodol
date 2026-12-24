"""The claim of the test database, for a run that does not load the root ``conftest.py``
(an installed copy, ``--confcutdir``)."""

import pytest
from pymongo.errors import ServerSelectionTimeoutError

from mongodol.tests.util import claim_test_database


@pytest.fixture(scope="session", autouse=True)
def own_test_database(request):
    """Run the tests in a database they made, or not at all."""
    plugins = request.config.pluginmanager.get_plugins()
    if any(hasattr(plugin, "_DROP_TEST_DATABASE") for plugin in plugins):
        yield  # the root conftest.py is there, and knows which tests need a server
        return
    try:
        drop = claim_test_database()
    except ServerSelectionTimeoutError:  # no server, so nothing to protect
        yield
        return
    yield
    drop()
