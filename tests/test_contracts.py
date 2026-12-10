import pytest

from conftest import ACCOUNT_EUR, cost, write_csv
from flix_spend.contracts import COSTS
from flix_spend.errors import DataContractError


def test_valid_file_is_read(tmp_path):
    path = tmp_path / "costs.csv"
    write_csv(path, COSTS.columns, [cost("2025-01-10", ACCOUNT_EUR, "c1", 100)])

    rows = COSTS.read(path)

    assert rows[0]["METRICS_COST_MICROS"] == "100"


def test_missing_column_is_rejected(tmp_path):
    path = tmp_path / "costs.csv"
    write_csv(path, COSTS.columns[:-1], [cost("2025-01-10", ACCOUNT_EUR, "c1", 100)])

    with pytest.raises(DataContractError, match="METRICS_COST_MICROS"):
        COSTS.read(path)


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("SEGMENTS_DATE", "2025-02-30"),
        ("LAST_EXTRACTED_AT", "yesterday"),
        ("METRICS_COST_MICROS", "12.5"),
        ("CUSTOMER_ID", ""),
    ],
)
def test_invalid_value_is_rejected_with_line_number(tmp_path, column, value):
    path = tmp_path / "costs.csv"
    write_csv(path, COSTS.columns, [cost("2025-01-10", ACCOUNT_EUR, "c1", 100) | {column: value}])

    with pytest.raises(DataContractError, match=f"line 2 {column}"):
        COSTS.read(path)


def test_missing_file_is_rejected(tmp_path):
    with pytest.raises(DataContractError, match="not found"):
        COSTS.read(tmp_path / "absent.csv")
