import pytest

from dagtab_agent.client import _reset_circuit_breaker


@pytest.fixture(autouse=True)
def reset_client_circuit_breaker():
    _reset_circuit_breaker()
    yield
    _reset_circuit_breaker()
