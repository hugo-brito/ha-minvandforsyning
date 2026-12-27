"""Tests for the protobuf-net-data parser."""
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from custom_components.minvandforsyning.api_client import InvalidResponseError, parse_readings
from custom_components.minvandforsyning.protobuf_parser import (
    TYPE_DATE,
    TYPE_DECIMAL,
    parse_dataset,
)

from .payloads import supplier_response, varint

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 3, 31, tzinfo=timezone.utc)


def test_meter_data_matches_the_ground_truth():
    """The generator in fixtures/generator wrote both files from the same data."""
    tables = parse_dataset((FIXTURES / "meter_data.bin").read_bytes())
    expected = json.loads((FIXTURES / "ground_truth.json").read_text(encoding="utf-8"))

    assert [[column.name for column in table.columns] for table in tables] == [
        [column["name"] for column in table["columns"]] for table in expected
    ]
    assert [len(table.rows) for table in tables] == [0, 0, 0, 0, 0, 0, 168, 0]
    assert tables[6].rows == [
        {
            "ReadingDate": datetime.fromisoformat(row["ReadingDate"]),
            "Reading": Decimal(row["Reading"]),
            "Consumption": Decimal(row["Consumption"]),
            "OwingNext": Decimal(row["OwingNext"]),
        }
        for row in expected[6]["rows"]
    ]


def test_every_way_to_store_a_value():
    """The same generator wrote these; the other columns have types that are skipped."""
    [table] = parse_dataset((FIXTURES / "value_types.bin").read_bytes())

    assert table.rows == [
        {"Date": date, "Decimal": Decimal(number)}
        for date, number in [
            (datetime(2026, 3, 28), "103.052"),
            (datetime(2026, 3, 28, 13), "-0.001"),
            (datetime(2026, 3, 28, 13, 5), "0"),
            (datetime(2026, 3, 28, 13, 5, 7), "4294967296"),
            (datetime(2026, 3, 28, 13, 5, 7, 123000), "18446744073709551616"),
            (datetime(2026, 3, 28, 13, 5, 7, 123456), "1.5"),
            (datetime(1969, 12, 31, 23), "1"),
            (datetime.min, "1"),
            (datetime.max, "1"),
        ]
    ] + [{}]


def test_an_incomplete_response_is_rejected():
    """The last reading must never lose a part of its value."""
    response = supplier_response([
        (datetime(2026, 3, 30, 22), "103.046", "12"),
        (datetime(2026, 3, 30, 23), "103.050667", "4.667"),
    ])
    assert len(parse_readings(response, NOW)) == 2

    for length in range(len(response)):
        with pytest.raises(InvalidResponseError):
            parse_readings(response[:length], NOW)


def test_a_row_without_consumption_is_skipped():
    """A meter's first row has no earlier reading to compare with."""
    response = supplier_response([
        (datetime(2026, 3, 30, 22), "103.046", "12"),
        (datetime(2026, 3, 30, 23), "103.052", "6"),
    ])
    first_consumption = b"\x1b\x08" + varint(12) + b"\x1c"
    assert response.count(first_consumption) == 1

    [reading] = parse_readings(response.replace(first_consumption, b""), NOW)

    assert reading.reading == Decimal("103.052")

@pytest.mark.parametrize("name", [b"ReadingDate", b"Reading", b"Consumption"])
def test_a_reading_column_with_another_type_is_rejected(name):
    """Its values would be skipped, which would look like a meter without readings."""
    response = supplier_response([(datetime(2026, 3, 30, 23), "103.052", "6")])
    type_position = response.index(name + b"\x10") + len(name) + 1
    changed = response[:type_position] + b"\x09" + response[type_position + 1:]  # double

    with pytest.raises(InvalidResponseError, match="reading columns"):
        parse_readings(changed, NOW)


def _table(data_type: int, value: bytes) -> bytes:
    """Encode a table with one column and one row. The value includes its tags."""
    return b"\x0b\x13\x0a\x01A\x10" + varint(data_type) + b"\x14\x1b" + value + b"\x1c\x0c"


def test_the_largest_decimal_with_the_most_places():
    decimal = b"\x08" + varint(2**64 - 1) + b"\x10" + varint(2**32 - 1) + b"\x18" + varint(28 << 1)

    [table] = parse_dataset(_table(TYPE_DECIMAL, b"\x0b" + decimal + b"\x0c"))

    assert table.rows == [{"A": Decimal(2**96 - 1) / 10**28}]


@pytest.mark.parametrize(
    ("data", "error"),
    [
        pytest.param(_table(TYPE_DATE, b"\x0b\x10\x09\x0c"), "date unit 9", id="date_unit"),
        pytest.param(_table(TYPE_DATE, b"\x0b\x10\x0f\x0c"), "date unit 15", id="no_min_or_max"),
        pytest.param(
            _table(TYPE_DATE, b"\x0b\x08" + varint(2**63) + b"\x0c"), "out of range", id="far_date",
        ),
        pytest.param(_table(TYPE_DATE, b"\x08\x01"), "wire type 0", id="date_without_a_group"),
        pytest.param(
            # Dividing by 10**places would take minutes.
            _table(TYPE_DECIMAL, b"\x0b\x18" + varint(10**6 << 1) + b"\x0c"),
            "out of range",
            id="decimal_places",
        ),
        pytest.param(
            _table(TYPE_DECIMAL, b"\x0b\x10" + varint(2**32) + b"\x0c"), "out of range", id="decimal_size",
        ),
        pytest.param(_table(TYPE_DECIMAL, b"\x0b\x0a\x00\x0c"), "field 1", id="text_in_a_decimal"),
        pytest.param(_table(TYPE_DECIMAL, b"\x0b\x28\x07\x0c"), "field 5", id="field_in_a_decimal"),
        pytest.param(_table(TYPE_DECIMAL, b"\x0b\x08\x07\x08\x01\x0c"), "field 1", id="field_twice"),
        pytest.param(_table(TYPE_DECIMAL, b"\x03\x08\x07\x04"), "column 0", id="column_0"),
        pytest.param(_table(TYPE_DECIMAL, b"\x13\x08\x07\x14"), "column 2", id="column_2_of_1"),
        pytest.param(_table(TYPE_DECIMAL, b"\x0b\x08\x07\x1c"), "end tag of group 3", id="end_tag"),
        pytest.param(b"\x0c", "wire type 4", id="end_tag_without_a_group"),
        pytest.param(b"\x0e", "wire type 6", id="wire_type"),
        pytest.param(b"\xff" * 10, "varint", id="endless_varint"),
        pytest.param(b"\x0b" + b"\x23" * 100_000, "too deeply", id="deeply_nested_groups"),
    ],
)
def test_damaged_data_is_rejected(data, error):
    with pytest.raises(ValueError, match=error):
        parse_dataset(data)


def test_unknown_fields_are_skipped():
    """A newer protobuf-net-data could add fields of any kind."""
    # Most values have the byte of an end tag, 0x0c, which must not end anything.
    unknown = (
        b"\x20\x01"  # varint
        + b"\x21" + b"\x0c" * 8  # fixed64
        + b"\x22\x01\x0c"  # length-delimited, 1 byte
        + b"\x23\x0b\x08\x01\x0c\x24"  # group with a group in it
        + b"\x25" + b"\x0c" * 4  # fixed32
    )
    name = "Målernr".encode()
    column = b"\x13" + unknown + b"\x0a" + varint(len(name)) + name + b"\x10\x0c\x14"
    row = b"\x1b\x0b\x08\x07\x0c\x1c"

    [table] = parse_dataset(unknown + b"\x0b" + unknown + column + row + b"\x0c")

    assert table.rows == [{"Målernr": Decimal(7)}]
