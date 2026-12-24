"""The claim of the test database, for a run that does not load the root ``conftest.py``
(an installed copy, ``--confcutdir``)."""

import pytest

from mongodol.tests.util import claim_test_database


def own_database(plugins):
    """Claim the test database, then drop it; nothing if the root ``conftest.py`` is one
    of ``plugins``: it does it, and knows which tests need a server.

    A server that does not answer is an error here too: it may answer the next test.
    """
    if any(hasattr(plugin, "_DROP_TEST_DATABASE") for plugin in plugins):
        yield
        return
    drop = claim_test_database()
    yield
    drop()


@pytest.fixture(scope="session", autouse=True)
def own_test_database(request):
    """Run the tests in a database they made, or not at all."""
    yield from own_database(request.config.pluginmanager.get_plugins())
