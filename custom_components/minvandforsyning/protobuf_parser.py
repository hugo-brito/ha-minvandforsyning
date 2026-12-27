"""Parser for the supplier's meter data: a .NET DataSet, written by protobuf-net-data.

Protobuf data is a series of fields. Each starts with a tag, which has the field's number
and a wire type that tells how the value is stored. Everything here is made of groups,
which are the fields between a start tag and an end tag:

    table (field 1)
        column (field 2): 1 = name, 2 = data type
        row (field 3): 1 = value of the first column, 2 = of the second, and so on

    date: 1 = amount since 1970 (signed), 2 = unit, 3 = kind, which isn't needed
    decimal: 1 = lowest 64 bits, 2 = highest 32 bits, 3 = decimal places and sign

A row leaves out null values, and a date or decimal leaves out numbers that are 0.

Only dates and decimals are decoded. Values of other types are skipped.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal

# protobuf-net-data's numbers for the data types that are decoded
TYPE_DATE = 2
TYPE_DECIMAL = 12

# A .NET tick is 100 nanoseconds.
_TICKS_PER_MICROSECOND = 10
_TICKS_PER_DATE_UNIT = {
    0: 864_000_000_000,  # day
    1: 36_000_000_000,  # hour
    2: 600_000_000,  # minute
    3: 10_000_000,  # second
    4: 10_000,  # millisecond
    5: 1,  # tick
}
# With this unit, the amount is 1 for .NET's latest date and -1 for its earliest.
_DATE_UNIT_MIN_MAX = 15

# The limits of a .NET decimal
_MAX_DECIMAL_BITS = 96
_MAX_DECIMAL_PLACES = 28


class _WireType:
    """How a field's value is stored."""

    VARINT = 0
    FIXED64 = 1
    LENGTH_DELIMITED = 2
    START_GROUP = 3
    END_GROUP = 4
    FIXED32 = 5


@dataclass(slots=True)
class DataColumn:
    """A column's name and its protobuf-net-data type."""

    name: str
    data_type: int


@dataclass(slots=True)
class DataTable:
    """A table; each row maps column names to the dates and decimals it has."""

    columns: list[DataColumn] = field(default_factory=list)
    rows: list[dict[str, datetime | Decimal]] = field(default_factory=list)


class _Reader:
    """Reads protobuf fields, and raises ValueError where the data ends too early."""

    __slots__ = ("_data", "_field_number", "_pos")

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0
        self._field_number = 0

    def at_end(self) -> bool:
        return self._pos == len(self._data)

    def read_bytes(self, length: int) -> bytes:
        end = self._pos + length
        if end > len(self._data):
            raise ValueError("The data ends too early")
        value = self._data[self._pos:end]
        self._pos = end
        return value

    def read_varint(self) -> int:
        """Read an unsigned integer, stored in 7 bits per byte, lowest first."""
        value = shift = 0
        while shift < 70:
            if self._pos == len(self._data):
                raise ValueError("The data ends too early")
            byte = self._data[self._pos]
            self._pos += 1
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                return value
            shift += 7
        raise ValueError("A varint is longer than 10 bytes")

    def read_tag(self) -> tuple[int, int]:
        """Return the next field's number and wire type."""
        tag = self.read_varint()
        self._field_number = tag >> 3
        return tag >> 3, tag & 7

    def read_group(self) -> Iterator[tuple[int, int]]:
        """Yield the tag of each field in the group whose start tag was just read.

        The caller must read or skip each field's value before the next tag.
        """
        group_number = self._field_number
        while True:
            number, wire_type = self.read_tag()
            if wire_type == _WireType.END_GROUP:
                if number != group_number:
                    raise ValueError(f"Group {group_number} has the end tag of group {number}")
                return
            yield number, wire_type

    def skip(self, wire_type: int) -> None:
        """Skip a field's value, with everything in it if it's a group."""
        if wire_type == _WireType.VARINT:
            self.read_varint()
        elif wire_type == _WireType.FIXED64:
            self.read_bytes(8)
        elif wire_type == _WireType.LENGTH_DELIMITED:
            self.read_bytes(self.read_varint())
        elif wire_type == _WireType.START_GROUP:
            for _, inner_wire_type in self.read_group():
                self.skip(inner_wire_type)
        elif wire_type == _WireType.FIXED32:
            self.read_bytes(4)
        else:
            raise ValueError(f"Unexpected wire type {wire_type}")


def _read_numbers(reader: _Reader) -> dict[int, int]:
    """Read the numbers of a date or decimal, by field number."""
    numbers: dict[int, int] = {}
    for number, wire_type in reader.read_group():
        if wire_type != _WireType.VARINT or number not in (1, 2, 3) or number in numbers:
            raise ValueError(f"Unexpected field {number} in a date or decimal")
        numbers[number] = reader.read_varint()
    return numbers


def _read_date(reader: _Reader) -> datetime:
    numbers = _read_numbers(reader)
    # Signed numbers are stored as 0, -1, 1, -2, 2 and so on.
    zigzag = numbers.get(1, 0)
    amount = (zigzag >> 1) ^ -(zigzag & 1)
    unit = numbers.get(2, 0)
    if unit == _DATE_UNIT_MIN_MAX and amount in (-1, 1):
        return datetime.max if amount > 0 else datetime.min
    if unit not in _TICKS_PER_DATE_UNIT:
        raise ValueError(f"Unknown date unit {unit}")
    ticks = amount * _TICKS_PER_DATE_UNIT[unit]
    return datetime(1970, 1, 1) + timedelta(microseconds=ticks // _TICKS_PER_MICROSECOND)


def _read_decimal(reader: _Reader) -> Decimal:
    numbers = _read_numbers(reader)
    digits = numbers.get(2, 0) << 64 | numbers.get(1, 0)
    places_and_sign = numbers.get(3, 0)
    places = places_and_sign >> 1
    # Without a limit, dividing by 10**places could keep Home Assistant busy for minutes.
    if digits.bit_length() > _MAX_DECIMAL_BITS or places > _MAX_DECIMAL_PLACES:
        raise ValueError("A decimal is out of range")
    value = Decimal(digits) / 10**places
    return -value if places_and_sign & 1 else value


_DECODERS: dict[int, Callable[[_Reader], datetime | Decimal]] = {
    TYPE_DATE: _read_date,
    TYPE_DECIMAL: _read_decimal,
}


def _read_column(reader: _Reader) -> DataColumn:
    column = DataColumn("", 0)
    for tag in reader.read_group():
        match tag:
            case 1, _WireType.LENGTH_DELIMITED:
                column.name = reader.read_bytes(reader.read_varint()).decode()
            case 2, _WireType.VARINT:
                column.data_type = reader.read_varint()
            case _, wire_type:
                reader.skip(wire_type)
    return column


def _read_row(reader: _Reader, columns: list[DataColumn]) -> dict[str, datetime | Decimal]:
    row = {}
    for number, wire_type in reader.read_group():
        if not 1 <= number <= len(columns):
            raise ValueError(f"A row has a value for column {number} of {len(columns)}")
        column = columns[number - 1]
        decode = _DECODERS.get(column.data_type)
        if decode is None:
            reader.skip(wire_type)
        elif wire_type == _WireType.START_GROUP:
            row[column.name] = decode(reader)
        else:
            raise ValueError(f"Unexpected wire type {wire_type} in column {column.name}")
    return row


def _read_table(reader: _Reader) -> DataTable:
    table = DataTable()
    for tag in reader.read_group():
        match tag:
            case 2, _WireType.START_GROUP:
                table.columns.append(_read_column(reader))
            case 3, _WireType.START_GROUP:
                table.rows.append(_read_row(reader, table.columns))
            case _, wire_type:
                reader.skip(wire_type)
    return table


def parse_dataset(data: bytes) -> list[DataTable]:
    """Return the tables in the data. Raises ValueError if it's damaged or ends in a table."""
    reader = _Reader(data)
    tables = []
    try:
        while not reader.at_end():
            match reader.read_tag():
                case 1, _WireType.START_GROUP:
                    tables.append(_read_table(reader))
                case _, wire_type:
                    reader.skip(wire_type)
    except (OverflowError, RecursionError) as err:
        raise ValueError("A date is out of range, or groups are nested too deeply") from err
    return tables
