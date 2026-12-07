import pytest
from evals import CASES, scenario

@pytest.mark.parametrize("name", CASES)
def test_synthetic_workflow_case(name):
    scenario(name)
