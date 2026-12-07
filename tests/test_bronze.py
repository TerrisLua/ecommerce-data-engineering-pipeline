import pytest
from src.bronze import validate_row_count


@pytest.mark.parametrize("source_count, bronze_count", [
    (100, 100),
    (0, 0)
])
def test_valid_row_count(source_count, bronze_count):
    assert validate_row_count(source_count, bronze_count) is True


@pytest.mark.parametrize("source_count, bronze_count", [
    (100, 90),
    (100, 110)
])
def test_invalid_row_count(source_count, bronze_count):
    with pytest.raises(ValueError, match="Row count mismatch"):
        validate_row_count(source_count, bronze_count)