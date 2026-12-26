import os
import pytest
from src.lakehouse import make_spark


@pytest.fixture(scope="session")
def spark(request):
    # Separate invocations in CI: pure Spark tests and Delta integration tests.
    delta = os.environ.get("RUN_DELTA_INTEGRATION") == "1"
    session = make_spark(local=True, with_delta=delta)
    yield session
    session.stop()
